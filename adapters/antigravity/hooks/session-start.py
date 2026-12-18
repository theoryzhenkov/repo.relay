#!/usr/bin/env python3
"""Antigravity SessionStart hook: auto-register with local relay node and inject workspace awareness."""
import json
import os
import sys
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
    cwd = payload.get("cwd") or (payload.get("workspacePaths") or [os.getcwd()])[0]

    req_body = {
        "agent_id": agent_id,
        "role": os.environ.get("RELAY_AGENT_ROLE"),
        "cwd": cwd,
    }
    body = json.dumps(req_body).encode("utf-8")

    req = urllib.request.Request(
        f"{node_url}/api/peer",
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )

    try:
        with urllib.request.urlopen(req, timeout=1.5) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except Exception:
        # Fail open if relay node is not running.
        print("{}")
        return

    agent = data.get("agent") or {}
    handle = agent.get("name") or agent_id
    awareness = data.get("awareness") or {}
    lines = [
        f"[relay] Checked in as `{handle}` (`{agent_id}`) in repo `{awareness.get('repo_id', '')}`.",
        "Call `peer_set` early with a persistent single-word personal `name` (e.g. `milo`, `nora`, `soren`, `clio`, `juno`) plus mutable `role` and `summary` so peers can reference you cleanly even if your role changes. Use `job_act` for commands and `peer_observe` / `conversation_act` (including group chats like `to: \"nora,soren\"`) for peer coordination.",
    ]
    warning = awareness.get("warning")
    if warning:
        lines.append(f"WARNING: {warning}")
    peers = awareness.get("peers_in_repo") or []
    if peers:
        peer_lines = []
        for p in peers:
            ws = p.get("workspace_name") or p.get("workspace_root")
            tag = " [SAME WORKSPACE]" if p.get("same_workspace") else ""
            summary = f" — {p['summary']}" if p.get("summary") else ""
            peer_lines.append(
                f"  - {p.get('name')} ({p.get('host')}, {ws}{tag}, status={p.get('status')}){summary}"
            )
        lines.append("Active peers in repo:\n" + "\n".join(peer_lines))
    unread = awareness.get("unread_messages") or 0
    open_tasks = awareness.get("open_tasks") or 0
    if unread or open_tasks:
        lines.append(f"Unread messages: {unread} | Open repo tasks: {open_tasks}")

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
