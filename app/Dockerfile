FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app.py wsgi.py ./
COPY templates ./templates
RUN useradd -u 10001 appuser
USER 10001
EXPOSE 5000
# One worker with threads: Prometheus counters live in process memory,
# so a single process per pod keeps the metrics consistent. Scale with replicas.
CMD ["gunicorn", "-b", "0.0.0.0:5000", "-w", "1", "--threads", "8", "wsgi:app"]
