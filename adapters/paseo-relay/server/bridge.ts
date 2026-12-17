import type { AgentWaitEntry, WaitStatesEvent } from "../shared/wait-state";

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

interface RawWaitState {
  agent_id: string;
  waiting: boolean;
  running_jobs?: Array<{ job_id: string; cmd: string; started_at_ms: number }>;
  pending_asks?: Array<{
    thread_id: string;
    to_target: string;
    preview: string;
    created_at_ms: number;
  }>;
  explicit_waiting?: boolean;
  note?: string | null;
}

async function fetchWithTimeout(
  url: string,
  init: { method?: string } = {},
  timeoutMs = 1500,
): Promise<Response> {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    return await fetch(url, { ...init, signal: controller.signal });
  } finally {
    clearTimeout(timer);
  }
}

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

function isWakeableEventKind(kind: string): boolean {
  if (kind.startsWith("msg.") || kind === "workspace.busy") return true;
  if (kind === "job.exited" || kind === "job.pattern_matched" || kind === "job.idle") return true;
  if (kind === "task.created") return true;
  return false;
}

function affectsWaitState(kind: string): boolean {
  return (
    kind.startsWith("job.") ||
    kind.startsWith("msg.") ||
    kind === "wait.updated" ||
    kind === "peer.status"
  );
}

export class RelayBridge {
  private readonly nodeUrl: string;
  private paseo: PaseoAgentSender | null = null;
  private readonly activeAgents = new Set<string>();
  private readonly agentProviders = new Map<string, string>();
  private readonly agentWorkspaces = new Map<string, string | null>();
  private readonly activeTurns = new Set<string>();
  private readonly waitSubscribers = new Set<(event: WaitStatesEvent) => void>();
  private latestWaitStates: WaitStatesEvent = { agents: [] };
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

  trackAgent(agentId: string, provider?: string, workspaceId?: string | null): void {
    this.activeAgents.add(agentId);
    if (provider) {
      this.agentProviders.set(agentId, provider);
    }
    if (workspaceId !== undefined) {
      this.agentWorkspaces.set(agentId, workspaceId);
    }
  }

  untrackAgent(agentId: string): void {
    this.activeAgents.delete(agentId);
    this.agentProviders.delete(agentId);
    this.agentWorkspaces.delete(agentId);
    this.activeTurns.delete(agentId);
    void this.refreshWaitStates();
  }

  onTurnStart(agentId: string, provider?: string, workspaceId?: string | null): void {
    this.trackAgent(agentId, provider, workspaceId);
    this.activeTurns.add(agentId);
    // Notify relay node so stale unanswered msg_ask threads clear from the waiting badge.
    void fetchWithTimeout(
      `${this.nodeUrl}/api/agents/${encodeURIComponent(agentId)}/turn-start`,
      { method: "POST" },
      1000,
    )
      .catch(() => {})
      .finally(() => {
        void this.refreshWaitStates();
      });
  }

  async onTurnEnd(agentId: string, provider?: string, workspaceId?: string | null): Promise<void> {
    this.trackAgent(agentId, provider, workspaceId);
    this.activeTurns.delete(agentId);
    void this.refreshWaitStates();

    // If an Antigravity agent received actionable events during its final step (after its last
    // PreInvocation hook ran), drain them now and wake the agent cleanly.
    if (!this.paseo) return;
    const alerts = (await this.drainAlerts(agentId)).filter((a) => isWakeableEventKind(a.kind));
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

  subscribeWaitStates(listener: (event: WaitStatesEvent) => void): () => void {
    this.waitSubscribers.add(listener);
    listener(this.latestWaitStates);
    void this.refreshWaitStates();
    return () => {
      this.waitSubscribers.delete(listener);
    };
  }

  async refreshWaitStates(): Promise<void> {
    if (this.waitSubscribers.size === 0) return;
    try {
      const resp = await fetchWithTimeout(`${this.nodeUrl}/api/wait-states`, {}, 1500);
      if (!resp.ok) return;
      const data = (await resp.json()) as { states?: Record<string, RawWaitState> };
      const raw = data.states ?? {};
      const agents: AgentWaitEntry[] = Object.values(raw).map((s) => ({
        agentId: s.agent_id,
        workspaceId: this.agentWorkspaces.get(s.agent_id) ?? null,
        isTurnActive: this.activeTurns.has(s.agent_id),
        runningJobs: (s.running_jobs ?? []).map((j) => ({
          jobId: j.job_id,
          cmd: j.cmd,
          startedAtMs: j.started_at_ms,
        })),
        pendingAsks: (s.pending_asks ?? []).map((a) => ({
          threadId: a.thread_id,
          toTarget: a.to_target,
          preview: a.preview,
          createdAtMs: a.created_at_ms,
        })),
        explicitWaiting: Boolean(s.explicit_waiting),
        note: s.note ?? null,
      }));
      const next: WaitStatesEvent = { agents };
      this.latestWaitStates = next;
      for (const listener of this.waitSubscribers) {
        listener(next);
      }
    } catch {
      // ignore transient node hiccups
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
    this.waitSubscribers.clear();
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
        void this.refreshWaitStates();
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
      const resp = await fetchWithTimeout(
        `${this.nodeUrl}/api/alerts/${encodeURIComponent(agentId)}`,
        {},
        1000,
      );
      if (!resp.ok) return [];
      const data = (await resp.json()) as { alerts?: AlertItem[] };
      return Array.isArray(data.alerts) ? data.alerts : [];
    } catch {
      return [];
    }
  }

  private async handleEvent(event: RelayEvent): Promise<void> {
    if (affectsWaitState(event.kind)) {
      void this.refreshWaitStates();
    }

    if (!this.paseo) return;
    if (!isWakeableEventKind(event.kind)) return;

    const recipients = event.target_agents.filter(
      (id) =>
        (this.activeAgents.has(id) || UUID_RE.test(id)) &&
        (event.kind.startsWith("job.") || event.source_agent !== id),
    );
    if (recipients.length === 0) return;

    const prompt = formatEventPrompt(event);
    for (const agentId of recipients) {
      const isMidTurn = this.activeTurns.has(agentId);
      const provider = this.agentProviders.get(agentId) ?? "";
      const hasPreInvocationHook = provider.startsWith("antigravity");

      if (isMidTurn && hasPreInvocationHook) {
        continue;
      }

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
