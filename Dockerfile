FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    JOINLOG_DATA_DIR=/data \
    PORT=8000

WORKDIR /srv/app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY joinlog.py workvol.py app.py ./
COPY templates ./templates

# Pre-create every mount point so fresh named volumes inherit the right
# ownership (a volume mounted onto a path missing from the image is created
# root-owned, which would make the working volume look unavailable).
RUN mkdir -p /data/work-a/runs /data/work-b/runs /data/results \
    && useradd --system --uid 10001 --home /data appuser \
    && chown -R appuser /data

USER appuser

EXPOSE 8000

CMD ["python", "app.py"]
