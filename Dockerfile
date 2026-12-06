FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# Install runtime dependencies from project metadata.
COPY pyproject.toml README.md ./
COPY main.py betfair_client.py matcher.py store.py ./
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir .

# Run as non-root. Runtime Betfair cert/key material is mounted at runtime and
# configured via environment variables; it is never baked into the image.
RUN useradd --create-home --uid 10001 appuser \
    && chown -R appuser:appuser /app
USER appuser

CMD ["python", "main.py"]
