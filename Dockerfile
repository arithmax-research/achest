FROM python:3.11-slim

WORKDIR /app

COPY pyproject.toml README.md ./
COPY achest ./achest

RUN pip install --no-cache-dir '.[all]' && pip install --no-cache-dir '.[eulerpool]'

EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health')" || exit 1
CMD ["uvicorn", "achest.server:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "2"]
