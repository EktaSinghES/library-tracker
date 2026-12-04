"""Library Tracker: book catalogue, borrowing and due dates.

Postgres stores books and loans. Redis caches catalogue reads (cache-aside).
Prometheus metrics cover HTTP traffic, cache hits/misses and library stats
(books on loan, overdue loans).
"""
import json
import logging
import os
import time
from datetime import datetime, timedelta, timezone

import redis
from flask import Flask, jsonify, render_template, request
from prometheus_client import CONTENT_TYPE_LATEST, REGISTRY, Counter, Histogram, generate_latest
from prometheus_client.core import GaugeMetricFamily
from sqlalchemy import DateTime, ForeignKey, Integer, String, create_engine, func, or_, select, text
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column

log = logging.getLogger("library")
logging.basicConfig(level=logging.INFO)

CACHE_TTL = int(os.getenv("CACHE_TTL_SECONDS", "60"))
DEMO_MODE = os.getenv("DEMO_MODE", "false").lower() == "true"
VERSION = os.getenv("APP_VERSION", "v1")

# ---------- Metrics ----------
HTTP_REQUESTS = Counter("http_requests_total", "HTTP requests", ["method", "endpoint", "status"])
HTTP_LATENCY = Histogram("http_request_duration_seconds", "Request latency", ["endpoint"])
CACHE_REQUESTS = Counter("library_cache_requests_total", "Catalogue cache lookups", ["result"])  # hit|miss|error
BORROWS = Counter("library_borrows_total", "Books borrowed")
RETURNS = Counter("library_returns_total", "Books returned", ["late"])


# ---------- Database ----------
class Base(DeclarativeBase):
    pass


class Book(Base):
    __tablename__ = "books"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    title: Mapped[str] = mapped_column(String(200))
    author: Mapped[str] = mapped_column(String(200))
    isbn: Mapped[str] = mapped_column(String(20), unique=True)
    copies: Mapped[int] = mapped_column(Integer, default=1)


class Loan(Base):
    __tablename__ = "loans"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    book_id: Mapped[int] = mapped_column(ForeignKey("books.id"), index=True)
    member: Mapped[str] = mapped_column(String(100))
    borrowed_at: Mapped[datetime] = mapped_column(DateTime)
    due_at: Mapped[datetime] = mapped_column(DateTime, index=True)
    returned_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)


SEED_BOOKS = [
    ("Pride and Prejudice", "Jane Austen", "9780141439518", 3),
    ("1984", "George Orwell", "9780451524935", 3),
    ("To Kill a Mockingbird", "Harper Lee", "9780061120084", 2),
    ("The Great Gatsby", "F. Scott Fitzgerald", "9780743273565", 2),
    ("Moby-Dick", "Herman Melville", "9781503280786", 2),
    ("Frankenstein", "Mary Shelley", "9780486282114", 3),
    ("The Hobbit", "J.R.R. Tolkien", "9780547928227", 3),
    ("Jane Eyre", "Charlotte Bronte", "9780141441146", 2),
    ("Crime and Punishment", "Fyodor Dostoevsky", "9780486415871", 2),
    ("The Alchemist", "Paulo Coelho", "9780062315007", 3),
    ("Wings of Fire", "A.P.J. Abdul Kalam", "9788173711466", 3),
    ("Sapiens", "Yuval Noah Harari", "9780062316097", 3),
]


def utcnow():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def database_url():
    if os.getenv("DATABASE_URL"):
        return os.environ["DATABASE_URL"]
    if os.getenv("DB_HOST"):
        return "postgresql+psycopg://{u}:{p}@{h}:5432/{d}".format(
            u=os.getenv("DB_USER", "library"), p=os.getenv("DB_PASSWORD", ""),
            h=os.environ["DB_HOST"], d=os.getenv("DB_NAME", "library"))
    return "sqlite:///library.db"


def init_db(engine, attempts=30):
    """Create tables and seed books, waiting for the database to come up."""
    for i in range(attempts):
        try:
            Base.metadata.create_all(engine)
            break
        except OperationalError:
            log.warning("database not ready (attempt %d/%d)", i + 1, attempts)
            time.sleep(2)
    else:
        raise RuntimeError("database never became ready")
    with Session(engine) as s:
        if s.scalar(select(func.count()).select_from(Book)):
            return
        for title, author, isbn, copies in SEED_BOOKS:
            s.add(Book(title=title, author=author, isbn=isbn, copies=copies))
        try:
            s.commit()
        except IntegrityError:  # another replica seeded at the same time
            s.rollback()


# ---------- Library stats as Prometheus gauges (computed at scrape time) ----------
class LibraryCollector:
    engine = None

    def describe(self):
        return []

    def collect(self):
        if self.engine is None:
            return
        try:
            stats = library_stats(self.engine)
        except Exception:  # never break /metrics because the DB is down
            log.exception("could not compute library stats")
            return
        for name, key, doc in [
            ("library_books_total", "total_copies", "Total book copies in the catalogue"),
            ("library_books_on_loan", "on_loan", "Copies currently borrowed"),
            ("library_books_overdue", "overdue", "Loans past their due date"),
            ("library_titles_total", "titles", "Distinct titles in the catalogue"),
        ]:
            yield GaugeMetricFamily(name, doc, value=stats[key])


_collector = LibraryCollector()
REGISTRY.register(_collector)


def library_stats(engine):
    now = utcnow()
    with Session(engine) as s:
        active = Loan.returned_at.is_(None)
        return {
            "titles": s.scalar(select(func.count()).select_from(Book)),
            "total_copies": s.scalar(select(func.coalesce(func.sum(Book.copies), 0))),
            "on_loan": s.scalar(select(func.count()).select_from(Loan).where(active)),
            "overdue": s.scalar(select(func.count()).select_from(Loan).where(active, Loan.due_at < now)),
        }


# ---------- App ----------
def create_app(db_url=None, redis_client="env"):
    app = Flask(__name__)
    engine = create_engine(db_url or database_url(), pool_pre_ping=True)
    init_db(engine)
    _collector.engine = engine

    if redis_client == "env":
        url = os.getenv("REDIS_URL")
        redis_client = redis.Redis.from_url(url, socket_timeout=0.5, socket_connect_timeout=0.5) if url else None
    cache = redis_client

    # ----- cache helpers (cache-aside; Redis failures fall back to the DB) -----
    def cache_get(key):
        if cache is None:
            CACHE_REQUESTS.labels("miss").inc()
            return None
        try:
            raw = cache.get(key)
        except redis.RedisError:
            CACHE_REQUESTS.labels("error").inc()
            return None
        if raw is None:
            CACHE_REQUESTS.labels("miss").inc()
            return None
        CACHE_REQUESTS.labels("hit").inc()
        return json.loads(raw)

    def cache_set(key, value):
        if cache is not None:
            try:
                cache.setex(key, CACHE_TTL, json.dumps(value))
            except redis.RedisError:
                pass

    def cache_invalidate():
        if cache is not None:
            try:
                keys = list(cache.scan_iter("catalog:*"))
                if keys:
                    cache.delete(*keys)
            except redis.RedisError:
                pass

    def catalogue(q=""):
        with Session(engine) as s:
            on_loan = (select(Loan.book_id, func.count().label("n"))
                       .where(Loan.returned_at.is_(None)).group_by(Loan.book_id).subquery())
            stmt = (select(Book, func.coalesce(on_loan.c.n, 0))
                    .outerjoin(on_loan, on_loan.c.book_id == Book.id).order_by(Book.title))
            if q:
                like = f"%{q.lower()}%"
                stmt = stmt.where(or_(func.lower(Book.title).like(like), func.lower(Book.author).like(like)))
            return [{"id": b.id, "title": b.title, "author": b.author, "isbn": b.isbn,
                     "copies": b.copies, "available": b.copies - n} for b, n in s.execute(stmt)]

    def loan_json(loan, book):
        return {"id": loan.id, "book_id": book.id, "title": book.title, "member": loan.member,
                "borrowed_at": loan.borrowed_at.isoformat(), "due_at": loan.due_at.isoformat(),
                "returned_at": loan.returned_at.isoformat() if loan.returned_at else None,
                "overdue": loan.returned_at is None and loan.due_at < utcnow()}

    # ----- request metrics -----
    @app.before_request
    def _start():
        request._t0 = time.time()

    @app.after_request
    def _record(resp):
        endpoint = request.url_rule.rule if request.url_rule else "unmatched"
        if endpoint != "/metrics":
            HTTP_LATENCY.labels(endpoint).observe(time.time() - request._t0)
            HTTP_REQUESTS.labels(request.method, endpoint, resp.status_code).inc()
        return resp

    # ----- routes -----
    @app.get("/")
    def index():
        return render_template("index.html", version=VERSION, demo=DEMO_MODE)

    @app.get("/livez")
    def livez():
        return jsonify(status="alive")

    @app.get("/health")
    def health():
        try:
            with engine.connect() as c:
                c.execute(text("SELECT 1"))
        except Exception:
            return jsonify(status="db unavailable"), 503
        return jsonify(status="ok", version=VERSION)

    @app.get("/api/books")
    def list_books():
        q = request.args.get("q", "").strip()
        key = f"catalog:books:{q.lower()}"
        books = cache_get(key)
        if books is None:
            books = catalogue(q)
            cache_set(key, books)
        return jsonify(books)

    @app.post("/api/books")
    def add_book():
        d = request.get_json(silent=True) or {}
        if not all(d.get(f) for f in ("title", "author", "isbn")):
            return jsonify(error="title, author and isbn are required"), 400
        with Session(engine) as s:
            book = Book(title=d["title"], author=d["author"], isbn=d["isbn"], copies=int(d.get("copies", 1)))
            s.add(book)
            try:
                s.commit()
            except IntegrityError:
                return jsonify(error="a book with this ISBN already exists"), 409
            book_id = book.id
        cache_invalidate()
        return jsonify(id=book_id), 201

    @app.post("/api/books/<int:book_id>/borrow")
    def borrow(book_id):
        d = request.get_json(silent=True) or {}
        member = (d.get("member") or "").strip()
        days = int(d.get("days", 14))
        if not member:
            return jsonify(error="member is required"), 400
        if not 1 <= days <= 60:
            return jsonify(error="days must be between 1 and 60"), 400
        with Session(engine) as s:
            book = s.get(Book, book_id)
            if book is None:
                return jsonify(error="book not found"), 404
            out = s.scalar(select(func.count()).select_from(Loan)
                           .where(Loan.book_id == book_id, Loan.returned_at.is_(None)))
            if out >= book.copies:
                return jsonify(error="no copies available"), 409
            now = utcnow()
            loan = Loan(book_id=book_id, member=member, borrowed_at=now, due_at=now + timedelta(days=days))
            s.add(loan)
            s.commit()
            result = loan_json(loan, book)
        BORROWS.inc()
        cache_invalidate()
        return jsonify(result), 201

    @app.post("/api/loans/<int:loan_id>/return")
    def return_loan(loan_id):
        with Session(engine) as s:
            loan = s.get(Loan, loan_id)
            if loan is None:
                return jsonify(error="loan not found"), 404
            if loan.returned_at is not None:
                return jsonify(error="already returned"), 409
            loan.returned_at = utcnow()
            late = loan.returned_at > loan.due_at
            s.commit()
            result = loan_json(loan, s.get(Book, loan.book_id))
        RETURNS.labels(str(late).lower()).inc()
        cache_invalidate()
        return jsonify(result)

    @app.get("/api/loans")
    def list_loans():
        status = request.args.get("status", "active")
        with Session(engine) as s:
            stmt = select(Loan, Book).join(Book, Book.id == Loan.book_id).order_by(Loan.due_at)
            if status in ("active", "overdue"):
                stmt = stmt.where(Loan.returned_at.is_(None))
            if status == "overdue":
                stmt = stmt.where(Loan.due_at < utcnow())
            return jsonify([loan_json(l, b) for l, b in s.execute(stmt).all()])

    @app.get("/api/stats")
    def stats():
        return jsonify(library_stats(engine))

    # ----- demo helpers (enable with DEMO_MODE=true) -----
    @app.post("/api/demo/overdue")
    def demo_overdue():
        """Create N loans that are already past their due date, to trigger the alert."""
        if not DEMO_MODE:
            return jsonify(error="demo mode disabled"), 403
        count = int((request.get_json(silent=True) or {}).get("count", 12))
        created = 0
        now = utcnow()
        with Session(engine) as s:
            for book in s.scalars(select(Book).order_by(Book.id)):
                out = s.scalar(select(func.count()).select_from(Loan)
                               .where(Loan.book_id == book.id, Loan.returned_at.is_(None)))
                for _ in range(book.copies - out):
                    if created == count:
                        break
                    created += 1
                    s.add(Loan(book_id=book.id, member=f"demo-member-{created}",
                               borrowed_at=now - timedelta(days=21), due_at=now - timedelta(days=7)))
            s.commit()
        cache_invalidate()
        return jsonify(created=created)

    @app.post("/api/demo/return-all")
    def demo_return_all():
        if not DEMO_MODE:
            return jsonify(error="demo mode disabled"), 403
        with Session(engine) as s:
            loans = s.scalars(select(Loan).where(Loan.returned_at.is_(None))).all()
            for loan in loans:
                loan.returned_at = utcnow()
            s.commit()
        cache_invalidate()
        return jsonify(returned=len(loans))

    @app.get("/metrics")
    def metrics():
        return generate_latest(), 200, {"Content-Type": CONTENT_TYPE_LATEST}

    return app
