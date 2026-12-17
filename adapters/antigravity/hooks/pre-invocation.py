#!/usr/bin/env python3
"""Antigravity PreInvocation hook: inject queued live relay alerts before each model step."""
import json
import os
import sys
import urllib.parse
import urllib.request


def main() -> None:
    try:
        payload = json.load(sys.stdin)
    except Exception:
        print("{}")
        return

    node_url = os.environ.get("RELAY_NODE_URL", "http://127.0.0.1:7421").rstrip("/")
    conv_id = payload.get("conversationId") or "agy-session"
    agent_id = os.environ.get("RELAY_AGENT_ID") or f"agy-{conv_id[:8]}"

    url = f"{node_url}/api/alerts/{urllib.parse.quote(agent_id, safe='')}"
    try:
        with urllib.request.urlopen(url, timeout=0.4) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except Exception:
        print("{}")
        return

    alerts = data.get("alerts") or []
    if not alerts:
        print("{}")
        return

    lines = ["[relay] Live updates arrived:"]
    for a in alerts:
        ref = f" (ref: {a['ref_id']})" if a.get("ref_id") else ""
        lines.append(f"- [{a.get('kind')}] {a.get('summary')}{ref}")

    out = {
        "injectSteps": [
            {
                "systemMessage": {
                    "systemMessage": "\n".join(lines),
                }
            }
        ]
    }
    print(json.dumps(out))


if __name__ == "__main__":
    main()
