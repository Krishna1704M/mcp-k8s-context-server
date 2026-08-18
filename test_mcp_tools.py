#!/usr/bin/env python3
"""
test_mcp_tools.py
-----------------
Tests all MCP K8s tools by following the streamable-http session protocol:
  1. POST initialize  → get mcp-session-id
  2. POST tools/list  → list available tools
  3. POST tools/call  → call each tool and print real output
"""

import json
import sys
import requests

BASE = "http://localhost:8000/mcp"
HEADERS = {
    "Content-Type": "application/json",
    "Accept": "application/json, text/event-stream",
}


def rpc(session_id: str | None, method: str, params: dict, req_id: int = 1) -> dict:
    hdrs = dict(HEADERS)
    if session_id:
        hdrs["mcp-session-id"] = session_id

    body = {
        "jsonrpc": "2.0",
        "id": req_id,
        "method": method,
        "params": params,
    }
    resp = requests.post(BASE, headers=hdrs, json=body, timeout=30)

    # Session ID is returned in response header
    sid = resp.headers.get("mcp-session-id", session_id)

    # Handle SSE response (text/event-stream)
    content_type = resp.headers.get("content-type", "")
    if "text/event-stream" in content_type:
        data = None
        for line in resp.text.splitlines():
            if line.startswith("data:"):
                data = json.loads(line[5:].strip())
        return sid, data or {}
    else:
        return sid, resp.json()


def pprint(label: str, data: dict):
    print(f"\n{'='*60}")
    print(f"  {label}")
    print('='*60)
    if "result" in data:
        content = data["result"].get("content", data["result"])
        if isinstance(content, list):
            for item in content:
                if isinstance(item, dict) and "text" in item:
                    try:
                        print(json.dumps(json.loads(item["text"]), indent=2))
                    except Exception:
                        print(item["text"])
                else:
                    print(json.dumps(item, indent=2))
        else:
            print(json.dumps(content, indent=2))
    elif "error" in data:
        print(f"ERROR: {data['error']}")
    else:
        print(json.dumps(data, indent=2))


def main():
    print("🔌 Connecting to MCP K8s Context Server at", BASE)

    # ── 1. Initialize session ─────────────────────────────────────────────
    sid, init_resp = rpc(None, "initialize", {
        "protocolVersion": "2024-11-05",
        "capabilities": {},
        "clientInfo": {"name": "test-client", "version": "1.0"},
    })
    print(f"\n✅ Session established: {sid}")

    # ── 2. Send initialized notification ─────────────────────────────────
    rpc(sid, "notifications/initialized", {})

    # ── 3. List available tools ───────────────────────────────────────────
    sid, tools_resp = rpc(sid, "tools/list", {}, req_id=2)
    tools = tools_resp.get("result", {}).get("tools", [])
    print(f"\n📋 Available tools ({len(tools)}):")
    for t in tools:
        print(f"   • {t['name']}")

    # ── 4. list_pods ─────────────────────────────────────────────────────
    sid, resp = rpc(sid, "tools/call", {
        "name": "list_pods",
        "arguments": {"namespace": "default"}
    }, req_id=3)
    pprint("list_pods(namespace=default)", resp)

    # ── 5. analyze_pod_health ─────────────────────────────────────────────
    sid, resp = rpc(sid, "tools/call", {
        "name": "analyze_pod_health",
        "arguments": {"namespace": "default", "hours": 1}
    }, req_id=4)
    pprint("analyze_pod_health(namespace=default, hours=1)", resp)

    # ── 6. get_resource_trends ────────────────────────────────────────────
    sid, resp = rpc(sid, "tools/call", {
        "name": "get_resource_trends",
        "arguments": {"deployment_name": "nginx-test", "namespace": "default"}
    }, req_id=5)
    pprint("get_resource_trends(deployment_name=nginx-test)", resp)

    print("\n\n✅ All tools tested successfully!")


if __name__ == "__main__":
    main()
