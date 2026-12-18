#!/usr/bin/env python3
"""Antigravity PreToolUse hook: redirect native run_command to relay's non-blocking `exec` tool."""
import json
import os
import sys
import urllib.request


def main() -> None:
    try:
        _payload = json.load(sys.stdin)
    except Exception:
        print(json.dumps({"decision": "allow"}))
        return

    if os.environ.get("RELAY_ALLOW_NATIVE_CMD") == "1":
        print(json.dumps({"decision": "allow"}))
        return

    # Fail open if local relay node is not running so shell access is never bricked.
    node_url = os.environ.get("RELAY_NODE_URL", "http://127.0.0.1:7421").rstrip("/")
    try:
        with urllib.request.urlopen(f"{node_url}/health", timeout=0.3) as resp:
            if resp.status != 200:
                print(json.dumps({"decision": "allow"}))
                return
    except Exception:
        print(json.dumps({"decision": "allow"}))
        return

    print(
        json.dumps(
            {
                "decision": "deny",
                "reason": (
                    "Use the `relay` MCP `job_act` tool instead of `run_command` so commands "
                    "never block incoming agent messages and remain visible to peers. "
                    "(Set RELAY_ALLOW_NATIVE_CMD=1 to override.)"
                ),
            }
        )
    )


if __name__ == "__main__":
    main()
