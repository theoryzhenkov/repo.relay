/**
 * Thin Pi extension bridging a standalone Pi session to a local `relay node`.
 *
 * Replaces `pi-intercom`:
 * - Subscribes to `ws://127.0.0.1:7421/ws/events?agent_id=...`
 * - Delivers wakeable events (`delivery === "wake" | "interrupt"`) directly into Pi
 *   via `pi.sendMessage(..., { triggerTurn: true, deliverAs: "steer" | "followUp" })`.
 *   These are custom messages, so the agent can tell a peer's words from the user's.
 * - Optionally intercepts Pi's built-in blocking `bash` tool so agents use `relay` MCP `job_act`.
 */

type DeliveryClass = "observe" | "passive_alert" | "wake" | "interrupt";

interface RelayEvent {
  id: string;
  kind: string;
  delivery?: DeliveryClass;
  source_agent?: string;
  target_agents: string[];
  urgent: boolean;
  summary: string;
  payload: Record<string, unknown>;
}

function isWakeDelivery(event: RelayEvent): boolean {
  if (event.delivery !== undefined) {
    return event.delivery === "wake" || event.delivery === "interrupt";
  }
  return event.urgent;
}

export default function relayExtension(pi: any) {
  const nodeUrl = (process.env.RELAY_NODE_URL ?? "http://127.0.0.1:7421").replace(/\/+$/, "");
  const agentId = process.env.RELAY_AGENT_ID ?? `pi-${process.pid}`;
  const blockNativeBash = process.env.RELAY_ALLOW_NATIVE_CMD !== "1";

  let ws: WebSocket | null = null;
  let timer: ReturnType<typeof setTimeout> | null = null;
  let stopped = false;

  function connect() {
    if (stopped) return;
    const wsUrl = `${nodeUrl.replace(/^https:/, "wss:").replace(/^http:/, "ws:")}/ws/events?agent_id=${encodeURIComponent(agentId)}`;
    try {
      ws = new WebSocket(wsUrl);
      ws.addEventListener("message", (ev) => {
        const text = typeof ev.data === "string" ? ev.data : String(ev.data);
        try {
          const event = JSON.parse(text) as RelayEvent;
          if (!isWakeDelivery(event)) return;
          const body =
            typeof event.payload?.body === "string" ? `\n\n${event.payload.body}` : "";
          const tail =
            typeof event.payload?.tail === "string" && event.payload.tail.trim()
              ? `\n\n\`\`\`\n${event.payload.tail.slice(-2000)}\n\`\`\``
              : "";
          const msg = `[relay:${event.kind}] ${event.summary}${body}${tail}`;
          pi.sendMessage(
            {
              customType: "relay",
              content: msg,
              display: true,
              details: { id: event.id, kind: event.kind, from: event.source_agent },
            },
            {
              triggerTurn: true,
              deliverAs:
                event.delivery === "interrupt" || event.urgent ? "steer" : "followUp",
            },
          );
        } catch {
          // ignore
        }
      });
      ws.addEventListener("close", () => {
        ws = null;
        if (!stopped && !timer) {
          timer = setTimeout(() => {
            timer = null;
            connect();
          }, 2000);
        }
      });
    } catch {
      if (!stopped && !timer) {
        timer = setTimeout(() => {
          timer = null;
          connect();
        }, 2000);
      }
    }
  }

  if (typeof pi.on === "function") {
    pi.on("session_start", async () => {
      connect();
    });

    pi.on("session_shutdown", async () => {
      stopped = true;
      if (timer) clearTimeout(timer);
      ws?.close();
    });

    if (blockNativeBash) {
      pi.on("tool_call", async (event: any) => {
        if (event?.toolName === "bash") {
          return {
            block: true,
            reason:
              "Use the `relay` MCP `job_act` tool instead of `bash` so commands never block incoming messages. (Set RELAY_ALLOW_NATIVE_CMD=1 to override.)",
          };
        }
      });
    }
  }
}
