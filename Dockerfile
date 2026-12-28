FROM python:3.11-slim

# Keep it small + predictable
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# Minimal deps
RUN pip install --no-cache-dir requests

# Copy your bridge script
COPY ark-revenium-bridge/bridge.py /app/bridge.py

# Non-root user (nice for client clusters too)
RUN useradd -u 10001 -m appuser && chown -R appuser:appuser /app
USER appuser

ENTRYPOINT ["python", "/app/bridge.py"]