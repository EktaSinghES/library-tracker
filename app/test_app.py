import fakeredis
import pytest
import redis
from prometheus_client import REGISTRY
from sqlalchemy.pool import StaticPool

import app as library


def metric(name, labels=None):
    return REGISTRY.get_sample_value(name, labels or {}) or 0


def make_client(monkeypatch, cache, demo=True):
    monkeypatch.setattr(library, "DEMO_MODE", demo)
    from unittest.mock import patch
    real = library.create_engine
    with patch.object(library, "create_engine",
                      lambda url, **kw: real(url, poolclass=StaticPool,
                                             connect_args={"check_same_thread": False})):
        flask_app = library.create_app("sqlite://", redis_client=cache)
    flask_app.config["TESTING"] = True
    return flask_app.test_client()


@pytest.fixture
def client(monkeypatch):
    return make_client(monkeypatch, fakeredis.FakeRedis())


def test_health_and_seed(client):
    assert client.get("/health").get_json()["status"] == "ok"
    books = client.get("/api/books").get_json()
    assert len(books) == len(library.SEED_BOOKS)


def test_catalogue_is_cached(client):
    hits = metric("library_cache_requests_total", {"result": "hit"})
    misses = metric("library_cache_requests_total", {"result": "miss"})
    client.get("/api/books")
    client.get("/api/books")
    assert metric("library_cache_requests_total", {"result": "miss"}) == misses + 1
    assert metric("library_cache_requests_total", {"result": "hit"}) == hits + 1


def test_search(client):
    books = client.get("/api/books?q=orwell").get_json()
    assert [b["title"] for b in books] == ["1984"]


def test_borrow_and_return_update_catalogue(client):
    book = client.get("/api/books?q=gatsby").get_json()[0]
    r = client.post(f"/api/books/{book['id']}/borrow", json={"member": "asha", "days": 7})
    assert r.status_code == 201
    loan = r.get_json()
    # cache was invalidated, so availability is fresh
    assert client.get("/api/books?q=gatsby").get_json()[0]["available"] == book["available"] - 1
    assert client.post(f"/api/loans/{loan['id']}/return").status_code == 200
    assert client.post(f"/api/loans/{loan['id']}/return").status_code == 409
    assert client.get("/api/books?q=gatsby").get_json()[0]["available"] == book["available"]


def test_no_copies_left(client):
    book = client.get("/api/books?q=gatsby").get_json()[0]
    for i in range(book["copies"]):
        assert client.post(f"/api/books/{book['id']}/borrow", json={"member": f"m{i}"}).status_code == 201
    assert client.post(f"/api/books/{book['id']}/borrow", json={"member": "late"}).status_code == 409


def test_validation(client):
    assert client.post("/api/books/1/borrow", json={}).status_code == 400
    assert client.post("/api/books/999/borrow", json={"member": "x"}).status_code == 404
    assert client.post("/api/books", json={"title": "x"}).status_code == 400
    r = client.post("/api/books", json={"title": "Dune", "author": "Frank Herbert", "isbn": "9780441172719"})
    assert r.status_code == 201
    assert client.post("/api/books", json={"title": "Dune", "author": "F", "isbn": "9780441172719"}).status_code == 409


def test_overdue_metrics(client):
    assert client.post("/api/demo/overdue", json={"count": 11}).get_json() == {"created": 11}
    assert client.get("/api/stats").get_json()["overdue"] == 11
    assert len(client.get("/api/loans?status=overdue").get_json()) == 11
    assert metric("library_books_overdue") == 11
    assert metric("library_books_on_loan") == 11
    client.post("/api/demo/return-all")
    assert metric("library_books_overdue") == 0


def test_demo_endpoints_disabled(monkeypatch):
    c = make_client(monkeypatch, fakeredis.FakeRedis(), demo=False)
    assert c.post("/api/demo/overdue").status_code == 403


def test_works_when_redis_is_down(monkeypatch):
    dead = redis.Redis(port=1, socket_connect_timeout=0.1, socket_timeout=0.1)
    c = make_client(monkeypatch, dead)
    errors = metric("library_cache_requests_total", {"result": "error"})
    assert c.get("/api/books").status_code == 200
    assert metric("library_cache_requests_total", {"result": "error"}) == errors + 1
