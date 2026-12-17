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

interface AlertItem {
  kind: string;
  summary: string;
  ref_id?: string;
}

const WAKE_EVENT_PREFIXES = ["msg.", "job.", "workspace.", "task."];

export class RelayBridge {
  private readonly nodeUrl: string;
  private paseo: PaseoAgentSender | null = null;
  private readonly activeAgents = new Set<string>();
  private readonly agentProviders = new Map<string, string>();
  private readonly activeTurns = new Set<string>();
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

  trackAgent(agentId: string, provider?: string): void {
    this.activeAgents.add(agentId);
    if (provider) {
      this.agentProviders.set(agentId, provider);
    }
  }

  untrackAgent(agentId: string): void {
    this.activeAgents.delete(agentId);
    this.agentProviders.delete(agentId);
    this.activeTurns.delete(agentId);
  }

  onTurnStart(agentId: string, provider?: string): void {
    this.trackAgent(agentId, provider);
    this.activeTurns.add(agentId);
  }

  async onTurnEnd(agentId: string, provider?: string): Promise<void> {
    this.trackAgent(agentId, provider);
    this.activeTurns.delete(agentId);

    // If an Antigravity agent received events during its final step (after its last
    // PreInvocation hook ran), drain them now and wake the agent cleanly.
    if (!this.paseo) return;
    const alerts = await this.drainAlerts(agentId);
    if (alerts.length === 0) return;

    const lines = ["[relay] Unread events arrived before turn ended:"];
    for (const a of alerts) {
      const ref = a.ref_id ? ` (ref: ${a.ref_id})` : "";
      lines.push(`- [${a.kind}] ${a.summary}${ref}`);
    }
    try {
      await this.paseo.agents.ref(agentId).send(lines.join("\n"), {
        activeTurnBehavior: "steer",
      });
    } catch (err) {
      console.error(`[paseo-relay] failed to flush end-of-turn alerts for ${agentId}:`, err);
    }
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

  private async drainAlerts(agentId: string): Promise<AlertItem[]> {
    try {
      const resp = await fetch(
        `${this.nodeUrl}/api/alerts/${encodeURIComponent(agentId)}`,
        { signal: AbortSignal.timeout(1000) },
      );
      if (!resp.ok) return [];
      const data = (await resp.json()) as { alerts?: AlertItem[] };
      return Array.isArray(data.alerts) ? data.alerts : [];
    } catch {
      return [];
    }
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
      const isMidTurn = this.activeTurns.has(agentId);
      const provider = this.agentProviders.get(agentId) ?? "";
      const hasPreInvocationHook = provider.startsWith("antigravity");

      // While an Antigravity agent is actively mid-turn, its PreInvocation hook injects
      // relay alerts cleanly as a systemMessage before the very next model step (no fake
      // queued user messages). If the turn finishes before another step runs, onTurnEnd
      // flushes any remaining alerts automatically.
      if (isMidTurn && hasPreInvocationHook) {
        continue;
      }

      // When waking an idle agent (or steering a non-Antigravity agent mid-turn), drain
      // the pending alert queue so it isn't injected twice, then deliver via `steer`.
      await this.drainAlerts(agentId);
      try {
        await this.paseo.agents.ref(agentId).send(prompt, {
          activeTurnBehavior: "steer",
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
    const thread =
      typeof event.payload.thread_id === "string" ? ` (thread: ${event.payload.thread_id})` : "";
    if (body) {
      return `${header}${thread}\n\n${body}`;
    }
  }
  return header;
}
