FROM python:3.11-slim

# Never write .pyc files and store any that do get written outside the app tree.
# This ensures ConfigMap-mounted .py files always take priority over compiled
# bytecode baked into the image — without this, Python's import system prefers
# the stale __pycache__/*.pyc over the freshly-mounted source file.
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPYCACHEPREFIX=/tmp/pycache \
    PYTHONUNBUFFERED=1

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

# Remove any stale bytecode that may have been compiled during COPY
RUN find /app -name "*.pyc" -delete && find /app -name "__pycache__" -type d -exec rm -rf {} + 2>/dev/null || true

# Create models directory (will be overridden by PVC mount)
RUN mkdir -p /app/models/models /app/config

EXPOSE 8000

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "2"]
