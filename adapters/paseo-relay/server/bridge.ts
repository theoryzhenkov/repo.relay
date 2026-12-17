export interface PaseoAgentSender {
  agents: {
    ref(agentId: string): {
      send(
        prompt: string,
        options?: { activeTurnBehavior?: "steer" | "queue" | "interrupt" },
      ): Promise<unknown>;
    };
  };
}

export interface RelayEvent {
  id: string;
  kind: string;
  repo_id: string;
  source_agent?: string;
  target_agents: string[];
  urgent: boolean;
  summary: string;
  payload: Record<string, unknown>;
  timestamp: string;
}

const WAKE_EVENT_PREFIXES = ["msg.", "job.", "workspace.", "task."];

export class RelayBridge {
  private readonly nodeUrl: string;
  private paseo: PaseoAgentSender | null = null;
  private readonly activeAgents = new Set<string>();
  private ws: WebSocket | null = null;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private backoffMs = 1000;
  private stopped = false;

  constructor(nodeUrl?: string) {
    this.nodeUrl = (nodeUrl ?? process.env.RELAY_NODE_URL ?? "http://127.0.0.1:7421").replace(
      /\/+$/,
      "",
    );
  }

  get mcpUrl(): string {
    return `${this.nodeUrl}/mcp`;
  }

  get baseUrl(): string {
    return this.nodeUrl;
  }

  attachPaseo(paseo: PaseoAgentSender): void {
    this.paseo = paseo;
  }

  trackAgent(agentId: string): void {
    this.activeAgents.add(agentId);
  }

  untrackAgent(agentId: string): void {
    this.activeAgents.delete(agentId);
  }

  start(): void {
    this.stopped = false;
    this.connect();
  }

  stop(): void {
    this.stopped = true;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.ws) {
      try {
        this.ws.close();
      } catch {
        // ignore
      }
      this.ws = null;
    }
  }

  private connect(): void {
    if (this.stopped) return;
    const wsUrl = `${this.nodeUrl.replace(/^https:/, "wss:").replace(/^http:/, "ws:")}/ws/events`;

    try {
      const ws = new WebSocket(wsUrl);
      this.ws = ws;

      ws.addEventListener("open", () => {
        this.backoffMs = 1000;
        console.log(`[paseo-relay] connected to ${wsUrl}`);
      });

      ws.addEventListener("message", (ev) => {
        const text = typeof ev.data === "string" ? ev.data : String(ev.data);
        try {
          const event = JSON.parse(text) as RelayEvent;
          void this.handleEvent(event);
        } catch {
          // ignore malformed frames
        }
      });

      ws.addEventListener("close", () => {
        this.ws = null;
        this.scheduleReconnect();
      });

      ws.addEventListener("error", () => {
        // close event will trigger reconnect
      });
    } catch {
      this.scheduleReconnect();
    }
  }

  private scheduleReconnect(): void {
    if (this.stopped || this.reconnectTimer) return;
    const delay = this.backoffMs;
    this.backoffMs = Math.min(this.backoffMs * 2, 15_000);
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.connect();
    }, delay);
  }

  private async handleEvent(event: RelayEvent): Promise<void> {
    if (!this.paseo) return;
    if (!WAKE_EVENT_PREFIXES.some((p) => event.kind.startsWith(p))) return;

    const recipients = event.target_agents.filter(
      (id) =>
        this.activeAgents.has(id) &&
        (event.kind.startsWith("job.") || event.source_agent !== id),
    );
    if (recipients.length === 0) return;

    const prompt = formatEventPrompt(event);
    for (const agentId of recipients) {
      try {
        await this.paseo.agents.ref(agentId).send(prompt, {
          activeTurnBehavior: "queue",
        });
      } catch (err) {
        console.error(`[paseo-relay] failed to wake agent ${agentId}:`, err);
      }
    }
  }
}

function formatEventPrompt(event: RelayEvent): string {
  const header = `[relay:${event.kind}] ${event.summary}`;
  if (event.kind === "job.exited" || event.kind === "job.killed") {
    const tail = typeof event.payload.tail === "string" ? event.payload.tail.trim() : "";
    if (tail) {
      return `${header}\n\nOutput tail:\n\`\`\`\n${tail.slice(-2000)}\n\`\`\``;
    }
  }
  if (event.kind.startsWith("msg.")) {
    const body = typeof event.payload.body === "string" ? event.payload.body : "";
    const thread = typeof event.payload.thread_id === "string" ? ` (thread: ${event.payload.thread_id})` : "";
    if (body) {
      return `${header}${thread}\n\n${body}`;
    }
  }
  return header;
}
