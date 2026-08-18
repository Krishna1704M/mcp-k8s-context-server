"""
MCP K8s Context Server
======================
A FastMCP server exposing read-only Kubernetes tools plus a data-analytics layer.

Tools
-----
Read-only K8s tools:
  - list_pods(namespace)
  - get_pod_status(pod_name, namespace)
  - get_pod_logs(pod_name, namespace, tail_lines)
  - get_deployment_manifest(deployment_name, namespace)

Analytics tools:
  - analyze_pod_health(namespace, hours)
  - get_resource_trends(deployment_name, namespace)

In-cluster auth is attempted first (ServiceAccount token); falls back to
local kubeconfig for development.

SQLite database (mcp_analytics.db) persists resource-trend snapshots so
historical data accumulates across calls.
"""

from __future__ import annotations

import logging
import os
import re
import sqlite3
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from fastmcp import FastMCP
from kubernetes import client, config
from kubernetes.client import ApiException

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("mcp_k8s_server")

# ---------------------------------------------------------------------------
# FastMCP application
# ---------------------------------------------------------------------------
mcp = FastMCP(name="k8s-context-server")

# ---------------------------------------------------------------------------
# Kubernetes client initialisation (in-cluster → kubeconfig fallback)
# ---------------------------------------------------------------------------

def _init_k8s_client() -> None:
    """Load Kubernetes credentials once at startup."""
    try:
        config.load_incluster_config()
        logger.info("Using in-cluster Kubernetes config (ServiceAccount token)")
    except config.ConfigException:
        config.load_kube_config()
        logger.info("Using local kubeconfig for Kubernetes access")


_init_k8s_client()

# ---------------------------------------------------------------------------
# SQLite persistence helpers
# ---------------------------------------------------------------------------
_DB_PATH = Path(os.environ.get("MCP_DB_PATH", "mcp_analytics.db"))


def _get_db() -> sqlite3.Connection:
    """Return a connection to the SQLite analytics database."""
    conn = sqlite3.connect(_DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def _ensure_schema() -> None:
    """Create tables if they don't already exist."""
    with _get_db() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS resource_trends (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                ts          TEXT    NOT NULL,
                namespace   TEXT    NOT NULL,
                deployment  TEXT    NOT NULL,
                pod         TEXT    NOT NULL,
                cpu_milli   REAL,
                mem_mib     REAL,
                cpu_limit   REAL,
                mem_limit   REAL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS pod_health_snapshots (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                ts          TEXT    NOT NULL,
                namespace   TEXT    NOT NULL,
                pod         TEXT    NOT NULL,
                error_type  TEXT    NOT NULL,
                count       INTEGER NOT NULL
            )
            """
        )
        conn.commit()


_ensure_schema()


# ---------------------------------------------------------------------------
# ── Utility helpers ──────────────────────────────────────────────────────
# ---------------------------------------------------------------------------

def _parse_quantity(q: Optional[str]) -> Optional[float]:
    """
    Convert a Kubernetes quantity string into a numeric value.

    CPU  → millicores (e.g. "250m" → 250, "1" → 1000)
    Mem  → MiB       (e.g. "128Mi" → 128, "1Gi" → 1024)

    Returns None when the input is None or unparseable.
    """
    if q is None:
        return None
    q = q.strip()

    # CPU
    if q.endswith("m"):
        try:
            return float(q[:-1])          # already millicores
        except ValueError:
            return None

    # Memory suffixes
    memory_suffixes: Dict[str, float] = {
        "Ki": 1 / 1024,
        "Mi": 1.0,
        "Gi": 1024.0,
        "Ti": 1024.0 ** 2,
        "Pi": 1024.0 ** 3,
        "k":  1 / 1024,
        "M":  1.0,
        "G":  1024.0,
        "T":  1024.0 ** 2,
        "P":  1024.0 ** 3,
    }
    for suffix, factor in memory_suffixes.items():
        if q.endswith(suffix):
            try:
                return float(q[: -len(suffix)]) * factor
            except ValueError:
                return None

    # Plain integer → assume CPU cores → convert to millicores
    try:
        return float(q) * 1000
    except ValueError:
        return None


# ---------------------------------------------------------------------------
# ── Error-pattern extraction helpers ────────────────────────────────────
# ---------------------------------------------------------------------------

# Ordered list of (label, compiled-regex) for known error/crash patterns.
_ERROR_PATTERNS: List[tuple[str, re.Pattern]] = [
    ("OOMKilled",        re.compile(r"\bOOMKilled\b",               re.I)),
    ("CrashLoopBackOff", re.compile(r"\bCrashLoopBackOff\b",        re.I)),
    ("Python Exception", re.compile(
        r"\b(Traceback|Exception|Error|RuntimeError|ValueError|TypeError"
        r"|KeyError|AttributeError|ImportError|NameError)\b",        re.I)),
    ("Java Exception",   re.compile(r"\bException\s+in\s+thread\b", re.I)),
    ("Panic",            re.compile(r"\bpanic\b",                   re.I)),
    ("SIGSEGV/SIGKILL",  re.compile(r"\b(SIGSEGV|SIGKILL|SIGABRT)\b", re.I)),
    ("Connection Error", re.compile(
        r"\b(connection refused|ECONNREFUSED|connection timed out"
        r"|dial tcp.*refused)\b",                                    re.I)),
    ("Permission Denied",re.compile(r"\bpermission denied\b",       re.I)),
    ("Liveness Failure", re.compile(r"\bliveness probe.*fail\b",    re.I)),
    ("Readiness Failure",re.compile(r"\breadiness probe.*fail\b",   re.I)),
]


def _extract_error_patterns(log_text: str) -> Counter:
    """Return a Counter of {pattern_label: occurrence_count} for the given log text."""
    counts: Counter = Counter()
    for label, pattern in _ERROR_PATTERNS:
        hits = len(pattern.findall(log_text))
        if hits:
            counts[label] += hits
    return counts


# ---------------------------------------------------------------------------
# ── MCP Tools — Read-only K8s ────────────────────────────────────────────
# ---------------------------------------------------------------------------

@mcp.tool()
def list_pods(namespace: str = "default") -> Dict[str, Any]:
    """
    List all pods in *namespace* and return their name, phase, and ready status.

    Args:
        namespace: Kubernetes namespace to query (default: "default").

    Returns:
        A dict with keys:
          - namespace (str)
          - pod_count (int)
          - pods (list of {name, phase, ready, restart_count})
    """
    v1 = client.CoreV1Api()
    try:
        pod_list = v1.list_namespaced_pod(namespace=namespace)
    except ApiException as exc:
        return {"error": f"K8s API error: {exc.status} {exc.reason}"}

    pods = []
    for pod in pod_list.items:
        restart_count = 0
        if pod.status.container_statuses:
            restart_count = sum(
                cs.restart_count for cs in pod.status.container_statuses
            )
        ready = all(
            (cs.ready if cs.ready is not None else False)
            for cs in (pod.status.container_statuses or [])
        )
        pods.append(
            {
                "name":          pod.metadata.name,
                "phase":         pod.status.phase,
                "ready":         ready,
                "restart_count": restart_count,
            }
        )

    return {
        "namespace": namespace,
        "pod_count": len(pods),
        "pods":      pods,
    }


@mcp.tool()
def get_pod_status(pod_name: str, namespace: str = "default") -> Dict[str, Any]:
    """
    Return detailed status information for a specific pod.

    Args:
        pod_name:  Name of the pod.
        namespace: Kubernetes namespace (default: "default").

    Returns:
        A dict with keys: name, namespace, phase, conditions, containers,
        start_time, host_ip, pod_ip.
    """
    v1 = client.CoreV1Api()
    try:
        pod = v1.read_namespaced_pod(name=pod_name, namespace=namespace)
    except ApiException as exc:
        return {"error": f"K8s API error: {exc.status} {exc.reason}"}

    conditions = []
    if pod.status.conditions:
        conditions = [
            {
                "type":   c.type,
                "status": c.status,
                "reason": c.reason,
            }
            for c in pod.status.conditions
        ]

    containers = []
    if pod.status.container_statuses:
        for cs in pod.status.container_statuses:
            state_detail: Dict[str, Any] = {}
            if cs.state.running:
                state_detail = {
                    "state":      "running",
                    "started_at": str(cs.state.running.started_at),
                }
            elif cs.state.waiting:
                state_detail = {
                    "state":   "waiting",
                    "reason":  cs.state.waiting.reason,
                    "message": cs.state.waiting.message,
                }
            elif cs.state.terminated:
                state_detail = {
                    "state":       "terminated",
                    "exit_code":   cs.state.terminated.exit_code,
                    "reason":      cs.state.terminated.reason,
                    "finished_at": str(cs.state.terminated.finished_at),
                }
            containers.append(
                {
                    "name":          cs.name,
                    "ready":         cs.ready,
                    "restart_count": cs.restart_count,
                    "image":         cs.image,
                    **state_detail,
                }
            )

    return {
        "name":       pod_name,
        "namespace":  namespace,
        "phase":      pod.status.phase,
        "conditions": conditions,
        "containers": containers,
        "start_time": str(pod.status.start_time),
        "host_ip":    pod.status.host_ip,
        "pod_ip":     pod.status.pod_ip,
    }


@mcp.tool()
def get_pod_logs(
    pod_name: str,
    namespace: str = "default",
    tail_lines: int = 100,
) -> Dict[str, Any]:
    """
    Fetch the most recent log lines from a pod.

    Args:
        pod_name:   Name of the pod.
        namespace:  Kubernetes namespace (default: "default").
        tail_lines: Number of log lines to return (default: 100).

    Returns:
        A dict with keys: pod_name, namespace, tail_lines, logs (str).
    """
    v1 = client.CoreV1Api()
    try:
        logs = v1.read_namespaced_pod_log(
            name=pod_name,
            namespace=namespace,
            tail_lines=tail_lines,
            timestamps=True,
        )
    except ApiException as exc:
        return {"error": f"K8s API error: {exc.status} {exc.reason}"}

    return {
        "pod_name":   pod_name,
        "namespace":  namespace,
        "tail_lines": tail_lines,
        "logs":       logs,
    }


@mcp.tool()
def get_deployment_manifest(
    deployment_name: str,
    namespace: str = "default",
) -> Dict[str, Any]:
    """
    Return the full Kubernetes Deployment manifest as a JSON-serialisable dict.

    Args:
        deployment_name: Name of the deployment.
        namespace:       Kubernetes namespace (default: "default").

    Returns:
        The deployment manifest dict, or an error dict.
    """
    apps_v1 = client.AppsV1Api()
    try:
        deployment = apps_v1.read_namespaced_deployment(
            name=deployment_name, namespace=namespace
        )
    except ApiException as exc:
        return {"error": f"K8s API error: {exc.status} {exc.reason}"}

    # Convert to plain dict via JSON round-trip (handles datetime objects etc.)
    api_client = client.ApiClient()
    manifest = api_client.sanitize_for_serialization(deployment)
    return manifest  # type: ignore[return-value]


# ---------------------------------------------------------------------------
# ── MCP Tools — Analytics Layer ──────────────────────────────────────────
# ---------------------------------------------------------------------------

@mcp.tool()
def analyze_pod_health(
    namespace: str = "default",
    hours: int = 1,
) -> Dict[str, Any]:
    """
    Analyse pod health across an entire namespace.

    For each pod the tool:
    1. Fetches recent logs (up to 500 lines).
    2. Scans them for known error / crash patterns.
    3. Aggregates restart counts and error frequencies.
    4. Returns a ranked summary (unhealthiest pods first).

    Error patterns detected (in priority order):
      OOMKilled, CrashLoopBackOff, Python/Java Exceptions, Panic,
      SIGSEGV/SIGKILL, Connection Errors, Permission Denied,
      Liveness/Readiness probe failures.

    Args:
        namespace: Kubernetes namespace to analyse (default: "default").
        hours:     Not currently used to filter logs (Kubernetes log API does
                   not support time-window filtering natively); reserved for
                   future timestamp-based filtering.

    Returns:
        A dict with:
          - namespace (str)
          - analysis_window_hours (int)
          - analyzed_at (str ISO-8601)
          - total_pods (int)
          - unhealthy_pods (int)
          - pod_health_ranking (list, worst-first)
          - top_error_patterns (dict {pattern: total_count})
    """
    v1 = client.CoreV1Api()
    try:
        pod_list = v1.list_namespaced_pod(namespace=namespace)
    except ApiException as exc:
        return {"error": f"K8s API error listing pods: {exc.status} {exc.reason}"}

    analyzed_at = datetime.now(timezone.utc).isoformat()
    pod_reports = []
    global_error_counts: Counter = Counter()

    for pod in pod_list.items:
        pod_name = pod.metadata.name
        phase = pod.status.phase or "Unknown"

        restart_count = 0
        is_crash_looping = False
        if pod.status.container_statuses:
            for cs in pod.status.container_statuses:
                restart_count += cs.restart_count
                if cs.state and cs.state.waiting:
                    reason = (cs.state.waiting.reason or "").lower()
                    if "crashloopbackoff" in reason:
                        is_crash_looping = True

        # Pull logs; tolerate failures (e.g. pod not yet running)
        log_text = ""
        try:
            log_text = v1.read_namespaced_pod_log(
                name=pod_name,
                namespace=namespace,
                tail_lines=500,
                timestamps=True,
            ) or ""
        except ApiException:
            pass

        error_counts = _extract_error_patterns(log_text)
        total_errors = sum(error_counts.values())

        # Persist to SQLite
        if error_counts:
            ts = analyzed_at
            with _get_db() as conn:
                for pattern, count in error_counts.items():
                    conn.execute(
                        "INSERT INTO pod_health_snapshots "
                        "(ts, namespace, pod, error_type, count) VALUES (?,?,?,?,?)",
                        (ts, namespace, pod_name, pattern, count),
                    )
                conn.commit()

        # Determine health score (lower = worse)
        health_score = (
            0
            if is_crash_looping
            else max(0, 10 - restart_count - total_errors)
        )

        global_error_counts += error_counts

        pod_reports.append(
            {
                "pod":              pod_name,
                "phase":            phase,
                "restart_count":    restart_count,
                "crash_looping":    is_crash_looping,
                "error_patterns":   dict(error_counts),
                "total_log_errors": total_errors,
                "health_score":     health_score,
            }
        )

    # Sort: lowest health score (worst) first
    pod_reports.sort(key=lambda r: r["health_score"])

    unhealthy = sum(
        1 for r in pod_reports
        if r["crash_looping"] or r["restart_count"] > 0 or r["total_log_errors"] > 0
    )

    return {
        "namespace":              namespace,
        "analysis_window_hours":  hours,
        "analyzed_at":            analyzed_at,
        "total_pods":             len(pod_reports),
        "unhealthy_pods":         unhealthy,
        "pod_health_ranking":     pod_reports,
        "top_error_patterns":     dict(global_error_counts.most_common(10)),
    }


@mcp.tool()
def get_resource_trends(
    deployment_name: str,
    namespace: str = "default",
) -> Dict[str, Any]:
    """
    Pull current CPU/memory usage for all pods in a deployment from the
    Kubernetes Metrics API, compute trend statistics, and persist the snapshot
    to SQLite for historical tracking.

    Statistics returned (per deployment):
      - average CPU (millicores), peak CPU
      - average Memory (MiB), peak Memory
      - CPU % of limit (if limit is set in pod spec)
      - Memory % of limit (if limit is set in pod spec)
      - historical_snapshots: count of records in the DB for this deployment

    > **Note**: Requires `metrics-server` to be running in the cluster.
    > On minikube: `minikube addons enable metrics-server`.

    Args:
        deployment_name: Name of the Deployment.
        namespace:       Kubernetes namespace (default: "default").

    Returns:
        A dict with trend statistics and the raw per-pod measurements.
    """
    apps_v1  = client.AppsV1Api()
    custom   = client.CustomObjectsApi()
    v1       = client.CoreV1Api()
    ts_now   = datetime.now(timezone.utc).isoformat()

    # ── 1. Resolve the pod selector from the Deployment ────────────────────
    try:
        deployment = apps_v1.read_namespaced_deployment(
            name=deployment_name, namespace=namespace
        )
    except ApiException as exc:
        return {"error": f"K8s API error reading deployment: {exc.status} {exc.reason}"}

    match_labels = (deployment.spec.selector.match_labels or {})
    label_selector = ",".join(f"{k}={v}" for k, v in match_labels.items())

    # ── 2. Fetch pod specs to obtain resource limits ────────────────────────
    try:
        pod_list = v1.list_namespaced_pod(
            namespace=namespace, label_selector=label_selector
        )
    except ApiException as exc:
        return {"error": f"K8s API error listing pods: {exc.status} {exc.reason}"}

    # Build {pod_name: {cpu_limit_m, mem_limit_mib}}
    pod_limits: Dict[str, Dict[str, Optional[float]]] = {}
    for pod in pod_list.items:
        cpu_limit = mem_limit = None
        for c in (pod.spec.containers or []):
            if c.resources and c.resources.limits:
                lims = c.resources.limits
                cpu_limit = _parse_quantity(lims.get("cpu"))
                mem_limit = _parse_quantity(lims.get("memory"))
        pod_limits[pod.metadata.name] = {
            "cpu_limit_m":   cpu_limit,
            "mem_limit_mib": mem_limit,
        }

    # ── 3. Fetch metrics from Metrics API ──────────────────────────────────
    try:
        metrics_resp = custom.list_namespaced_custom_object(
            group="metrics.k8s.io",
            version="v1beta1",
            namespace=namespace,
            plural="pods",
            label_selector=label_selector,
        )
    except ApiException as exc:
        return {
            "error": (
                f"Metrics API unavailable: {exc.status} {exc.reason}. "
                "Ensure metrics-server is running "
                "(minikube addons enable metrics-server)."
            )
        }

    items = metrics_resp.get("items", [])
    if not items:
        return {
            "deployment": deployment_name,
            "namespace":  namespace,
            "message": (
                "No metrics available yet — "
                "metrics-server may still be warming up."
            ),
        }

    # ── 4. Parse metrics and persist to SQLite ─────────────────────────────
    pod_measurements = []
    with _get_db() as conn:
        for item in items:
            pod_name = item["metadata"]["name"]
            containers = item.get("containers", [])
            cpu_m = sum(
                _parse_quantity(c["usage"].get("cpu")) or 0
                for c in containers
            )
            mem_mib = sum(
                _parse_quantity(c["usage"].get("memory")) or 0
                for c in containers
            )

            limits = pod_limits.get(pod_name, {})
            cpu_limit_m   = limits.get("cpu_limit_m")
            mem_limit_mib = limits.get("mem_limit_mib")

            conn.execute(
                "INSERT INTO resource_trends "
                "(ts, namespace, deployment, pod, "
                "cpu_milli, mem_mib, cpu_limit, mem_limit) "
                "VALUES (?,?,?,?,?,?,?,?)",
                (ts_now, namespace, deployment_name, pod_name,
                 cpu_m, mem_mib, cpu_limit_m, mem_limit_mib),
            )

            cpu_pct = (
                round(cpu_m / cpu_limit_m * 100, 1)
                if cpu_limit_m else None
            )
            mem_pct = (
                round(mem_mib / mem_limit_mib * 100, 1)
                if mem_limit_mib else None
            )
            pod_measurements.append(
                {
                    "pod":           pod_name,
                    "cpu_milli":     round(cpu_m, 2),
                    "mem_mib":       round(mem_mib, 2),
                    "cpu_limit_m":   cpu_limit_m,
                    "mem_limit_mib": mem_limit_mib,
                    "cpu_pct":       cpu_pct,
                    "mem_pct":       mem_pct,
                }
            )
        conn.commit()

    # ── 5. Compute aggregated statistics ───────────────────────────────────
    cpu_vals = [p["cpu_milli"] for p in pod_measurements]
    mem_vals = [p["mem_mib"]   for p in pod_measurements]

    avg_cpu  = round(sum(cpu_vals) / len(cpu_vals), 2) if cpu_vals else 0
    peak_cpu = round(max(cpu_vals), 2)                 if cpu_vals else 0
    avg_mem  = round(sum(mem_vals) / len(mem_vals), 2) if mem_vals else 0
    peak_mem = round(max(mem_vals), 2)                 if mem_vals else 0

    # ── 6. Historical snapshot count ───────────────────────────────────────
    with _get_db() as conn:
        row = conn.execute(
            "SELECT COUNT(*) AS cnt FROM resource_trends "
            "WHERE deployment=? AND namespace=?",
            (deployment_name, namespace),
        ).fetchone()
        historical_count = row["cnt"] if row else 0

    return {
        "deployment":            deployment_name,
        "namespace":             namespace,
        "measured_at":           ts_now,
        "pod_count":             len(pod_measurements),
        "avg_cpu_milli":         avg_cpu,
        "peak_cpu_milli":        peak_cpu,
        "avg_mem_mib":           avg_mem,
        "peak_mem_mib":          peak_mem,
        "historical_snapshots":  historical_count,
        "per_pod":               pod_measurements,
    }


# ---------------------------------------------------------------------------
# ── Entry point ─────────────────────────────────────────────────────────
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    logger.info("Starting MCP K8s Context Server …")
    mcp.run(transport="streamable-http", host="0.0.0.0", port=8000)
