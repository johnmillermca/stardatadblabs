FROM python:3.11-slim

WORKDIR /app

# Install OS deps (for asyncpg build, if needed)
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc libpq-dev \
    && rm -rf /var/lib/apt/lists/*

# Install Python deps
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# SQLMesh installed separately so we can pin it
RUN pip install --no-cache-dir sqlmesh==0.99.0

# Copy application source
COPY app/ ./app/

# Create models directory (will be overridden by PVC mount)
RUN mkdir -p /app/models/models /app/config

EXPOSE 8000

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "2"]
