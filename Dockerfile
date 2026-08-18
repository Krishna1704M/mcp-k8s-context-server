# ──────────────────────────────────────────────────────────────────────────────
# Dockerfile — MCP K8s Context Server
# ──────────────────────────────────────────────────────────────────────────────
# Builds a minimal image that runs the FastMCP server inside a Kubernetes Pod.
# The server relies on in-cluster ServiceAccount credentials (mounted
# automatically at /var/run/secrets/kubernetes.io/serviceaccount/) and does
# NOT need a kubeconfig file.
# ──────────────────────────────────────────────────────────────────────────────

FROM python:3.11-slim

# Prevent interactive apt prompts and cache .pyc files
ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# Create a non-root user for the server process (principle of least privilege)
RUN groupadd --gid 1001 mcpuser \
 && useradd  --uid 1001 --gid mcpuser --shell /bin/bash --create-home mcpuser

WORKDIR /app

# Install Python dependencies first (layer-cached if requirements.txt unchanged)
COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip \
 && pip install --no-cache-dir -r requirements.txt

# Copy application source
COPY k8s_mcp_server.py .

# SQLite database stored in a writable directory owned by mcpuser
# (mount a PersistentVolume here in production to retain analytics data)
RUN mkdir -p /data && chown mcpuser:mcpuser /data
ENV MCP_DB_PATH=/data/mcp_analytics.db

USER mcpuser

EXPOSE 8000

CMD ["python", "k8s_mcp_server.py"]
