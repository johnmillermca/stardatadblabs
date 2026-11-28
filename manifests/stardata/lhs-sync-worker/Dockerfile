# =============================================================================
# Dockerfile — LHS Sync Sidecar Worker
# =============================================================================
# Build + push (use git SHA tag so every code change forces a new image):
#   GIT_SHA=$(git rev-parse --short HEAD)
#   podman build -t 192.168.1.50:30500/lhs-sync-worker:${GIT_SHA} \
#     manifests/stardata/lhs-sync-worker/
#   podman push 192.168.1.50:30500/lhs-sync-worker:${GIT_SHA}
#   sed -i "s|lhs-sync-worker:.*|lhs-sync-worker:${GIT_SHA}|" \
#     manifests/stardata/lhs-sync-worker/deployment.yaml
# =============================================================================

FROM python:3.11-slim

# Non-interactive, deterministic locale
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    LANG=C.UTF-8

WORKDIR /app

# Install PyMySQL — the only runtime dependency.
# Pin to a known-good version for reproducibility.
RUN pip install --no-cache-dir "PyMySQL==1.1.1"

COPY sync_worker.py /app/sync_worker.py

# Run as non-root
RUN useradd -r -u 1001 -g root syncworker
USER 1001

ENTRYPOINT ["python", "/app/sync_worker.py"]
