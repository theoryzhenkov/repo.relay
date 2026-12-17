#!/usr/bin/env python3
"""Antigravity PreToolUse hook: redirect internal subagents/swarm to Paseo create_agent inside Paseo."""
import json
import os
import sys


def inside_paseo() -> bool:
    if os.environ.get("RELAY_AGENT_ID"):
        return True
    return any(k.startswith("PASEO_") for k in os.environ)


def main() -> None:
    try:
        payload = json.load(sys.stdin)
    except Exception:
        print(json.dumps({"decision": "allow"}))
        return

    if os.environ.get("RELAY_ALLOW_INTERNAL_SUBAGENTS") == "1" or not inside_paseo():
        print(json.dumps({"decision": "allow"}))
        return

    tool_call = payload.get("toolCall") or {}
    name = (tool_call.get("name") or "").lower()
    args = tool_call.get("args") or {}

    # Keep Antigravity's built-in image-generator subagent available.
    if name == "invoke_subagent":
        type_name = str(args.get("TypeName") or args.get("typeName") or "").lower()
        if type_name == "image-generator":
            print(json.dumps({"decision": "allow"}))
            return

    print(
        json.dumps(
            {
                "decision": "deny",
                "reason": (
                    "Inside Paseo, delegate subagents via Paseo's `create_agent` "
                    "(and coordinate via `relay`) instead of Antigravity's internal "
                    "subagents/swarm so they remain visible in Paseo and survive stream "
                    "interrupts. (Only `image-generator` is allowed; set "
                    "RELAY_ALLOW_INTERNAL_SUBAGENTS=1 to override.)"
                ),
            }
        )
    )


if __name__ == "__main__":
    main()
