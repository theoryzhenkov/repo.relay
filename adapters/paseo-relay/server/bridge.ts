import type { AgentWaitEntry, WaitStatesEvent } from "../shared/wait-state";

export interface PaseoTimelineEntryLike {
  turnId?: string;
  item: {
    type: string;
    text?: string;
  };
}

export interface PaseoWorkspaceLike {
  id: string;
  name: string;
  title?: string | null;
  branch?: string | null;
  worktreeSlug?: string;
  workspaceDirectory?: string;
}

export interface PaseoAgentSnapshotLike {
  id: string;
  workspaceId?: string | null;
  cwd?: string | null;
  provider?: string;
  title?: string | null;
  status?: string;
  waitingOn?: number;
  pendingPermissions?: unknown[];
  activeTurn?: { startedAt?: string | null } | null;
  updatedAt?: string | null;
  background?: boolean;
  archivedAt?: string | null;
}

export interface PaseoAgentListEntryLike {
  agent?: PaseoAgentSnapshotLike;
  id?: string;
  workspaceId?: string | null;
  cwd?: string | null;
  provider?: string;
  title?: string | null;
  status?: string;
  waitingOn?: number;
  pendingPermissions?: unknown[];
  activeTurn?: { startedAt?: string | null } | null;
  updatedAt?: string | null;
  background?: boolean;
  archivedAt?: string | null;
}

export interface PaseoAgentSender {
  agents: {
    list?(options?: Record<string, unknown>): Promise<{ entries: PaseoAgentListEntryLike[] }>;
    ref(agentId: string): {
      send(
        prompt: string,
        options?: { activeTurnBehavior?: "steer" | "queue" | "interrupt" },
      ): Promise<unknown>;
      timeline?: {
        refetch(options?: {
          direction?: "tail" | "before" | "after";
          limit?: number;
          wholeTurns?: boolean;
        }): Promise<{ entries: PaseoTimelineEntryLike[] }>;
      };
    };
  };
  workspaces?: {
    list?(options?: Record<string, unknown>): Promise<{ entries: PaseoWorkspaceLike[] }>;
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

interface UnreadWakeup {
  message: {
    id: string;
    repo_id: string;
    thread_id?: string | null;
    from_agent: string;
    to_target: string;
    kind: string;
    priority: string;
    body: string;
    created_at: string;
  };
  target_agents: string[];
}

interface AskWatcherRecord {
  thread_id: string;
  repo_id: string;
  asker_agent: string;
  target_agent: string;
  created_at: string;
}

export interface AgentSyncInfo {
  id: string;
  cwd: string;
  title?: string | null;
  workspaceId?: string | null;
  provider?: string;
  status?: "working" | "waiting" | "idle" | "offline";
  turnState?: string;
  lastTurnAt?: string;
  pendingPermission?: boolean;
  lastActivity?: string;
}

async function fetchWithTimeout(
  url: string,
  init: { method?: string; headers?: Record<string, string>; body?: string } = {},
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

async function postJson(url: string, body: unknown, timeoutMs = 1500): Promise<Response> {
  return fetchWithTimeout(
    url,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    },
    timeoutMs,
  );
}

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const MAX_DELIVERED_CACHE = 500;

function isWakeableEventKind(kind: string): boolean {
  // Never push-wake agents on `workspace.busy`: newcomers get it synchronously in `checkin`,
  // and actively running peers see it passively via MCP `_alerts` / PreInvocation without
  // waking idle agents or orchestrators waiting on subagents.
  if (kind.startsWith("msg.")) return true;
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

function dedupeStrings(values: Array<string | null | undefined>, excludeId?: string): string[] {
  const seen = new Set<string>();
  const out: string[] = [];
  for (const v of values) {
    if (!v) continue;
    const trimmed = v.trim();
    if (!trimmed) continue;
    if (excludeId && trimmed === excludeId) continue;
    const key = trimmed.toLowerCase();
    if (!seen.has(key)) {
      seen.add(key);
      out.push(trimmed);
    }
  }
  return out;
}

export class RelayBridge {
  private readonly nodeUrl: string;
  private paseo: PaseoAgentSender | null = null;
  private readonly activeAgents = new Set<string>();
  private readonly agentProviders = new Map<string, string>();
  private readonly agentWorkspaces = new Map<string, string | null>();
  private readonly workspaceCache = new Map<string, PaseoWorkspaceLike>();
  private lastWorkspaceRefreshMs = 0;
  private hasInitialSync = false;
  private readonly activeTurns = new Set<string>();
  private readonly deliveredWakeKeys = new Set<string>();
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
    const firstAttach = this.paseo === null;
    this.paseo = paseo;
    if (firstAttach && !this.hasInitialSync) {
      this.hasInitialSync = true;
      void this.syncAllPaseoAgents();
    }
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

  cacheWorkspace(ws: { id: string; name?: string | null; cwd?: string }): void {
    if (!ws.id || !ws.name) return;
    this.workspaceCache.set(ws.id, {
      id: ws.id,
      name: ws.name,
      workspaceDirectory: ws.cwd,
    });
  }

  async refreshWorkspaces(force = false): Promise<void> {
    if (!this.paseo?.workspaces?.list) return;
    const now = Date.now();
    if (!force && now - this.lastWorkspaceRefreshMs < 5000 && this.workspaceCache.size > 0) {
      return;
    }
    this.lastWorkspaceRefreshMs = now;
    try {
      const res = await this.paseo.workspaces.list({ limit: 100 });
      for (const entry of res.entries ?? []) {
        if (entry?.id) {
          this.workspaceCache.set(entry.id, entry);
        }
      }
    } catch {
      // ignore transient paseo RPC errors
    }
  }

  private async resolveAliases(
    agentId: string,
    workspaceId?: string | null,
    title?: string | null,
  ): Promise<{ preferredName: string; aliases: string[] }> {
    if (workspaceId && !this.workspaceCache.has(workspaceId)) {
      await this.refreshWorkspaces(true);
    }
    const ws = workspaceId ? this.workspaceCache.get(workspaceId) : undefined;
    const wsTitle = ws?.title?.trim() || undefined;
    const wsName = ws?.name?.trim() || undefined;
    const wsSlug = ws?.worktreeSlug?.trim() || undefined;
    const agentTitle = title?.trim() || undefined;

    const aliases = dedupeStrings(
      [
        wsTitle,
        wsName,
        wsName ? `workspace:${wsName}` : undefined,
        wsTitle ? `workspace:${wsTitle}` : undefined,
        wsSlug,
        agentTitle,
      ],
      agentId,
    );
    const preferredName = wsTitle || wsName || agentTitle || agentId;
    return { preferredName, aliases };
  }

  async syncAgentRegistration(info: AgentSyncInfo): Promise<void> {
    if (!info.id || !info.cwd) return;
    this.trackAgent(info.id, info.provider, info.workspaceId);
    try {
      const { preferredName, aliases } = await this.resolveAliases(
        info.id,
        info.workspaceId,
        info.title,
      );
      await postJson(
        `${this.nodeUrl}/api/checkin`,
        {
          agent_id: info.id,
          name: preferredName,
          aliases,
          preserve_existing_name: true,
          preserve_existing_workspace: true,
          merge_aliases: true,
          cwd: info.cwd,
          status: info.status,
          turn_state: info.turnState,
          last_turn_at: info.lastTurnAt,
          pending_permission: info.pendingPermission,
          last_activity: info.lastActivity,
        },
        1500,
      );
    } catch {
      // best-effort background registration
    }
  }

  async syncAllPaseoAgents(): Promise<void> {
    if (!this.paseo) return;
    await this.refreshWorkspaces(true);
    if (!this.paseo.agents?.list) return;
    try {
      const res = await this.paseo.agents.list({ limit: 100 });
      let synced = 0;
      for (const raw of res.entries ?? []) {
        const a = raw?.agent ?? raw;
        if (!a?.id || !a.cwd || a.background || a.archivedAt) continue;
        const isWaitingSubagent = a.status === "running" && (a.waitingOn ?? 0) > 0;
        const status: "working" | "waiting" | "idle" =
          a.status === "running" ? (isWaitingSubagent ? "waiting" : "working") : "idle";
        const turnState =
          a.status === "running" ? (isWaitingSubagent ? "waiting_subagent" : "running") : "idle";
        const pendingPermission = Array.isArray(a.pendingPermissions)
          ? a.pendingPermissions.length > 0
          : false;
        const lastTurnAt = (a.activeTurn?.startedAt ?? a.updatedAt) || undefined;
        await this.syncAgentRegistration({
          id: a.id,
          cwd: a.cwd,
          title: a.title,
          workspaceId: a.workspaceId,
          provider: a.provider,
          status,
          turnState,
          lastTurnAt,
          pendingPermission,
        });
        synced++;
      }
      console.log(
        `[paseo-relay] synced ${synced} agent(s) across ${this.workspaceCache.size} workspace(s)`,
      );
    } catch (err) {
      console.error("[paseo-relay] syncAllPaseoAgents failed:", err);
    }
  }

  onPermissionPending(agentId: string, pending: boolean): void {
    void postJson(
      `${this.nodeUrl}/api/status`,
      { agent_id: agentId, pending_permission: pending },
      1000,
    ).catch(() => {});
  }

  onAgentClose(agentId: string): void {
    // Keep closed (but non-archived) agents addressable as idle so Relay can wake them on demand.
    this.activeTurns.delete(agentId);
    void postJson(
      `${this.nodeUrl}/api/status`,
      { agent_id: agentId, status: "idle", turn_state: "closed", pending_permission: false },
      1000,
    ).catch(() => {});
    void this.refreshWaitStates();
  }

  onAgentArchive(agentId: string): void {
    this.activeAgents.delete(agentId);
    this.agentProviders.delete(agentId);
    this.agentWorkspaces.delete(agentId);
    this.activeTurns.delete(agentId);
    void postJson(
      `${this.nodeUrl}/api/status`,
      { agent_id: agentId, status: "offline", turn_state: "offline", pending_permission: false },
      1000,
    ).catch(() => {});
    void this.refreshWaitStates();
  }

  onTurnStart(
    agentId: string,
    provider?: string,
    workspaceId?: string | null,
    cwd?: string,
    title?: string | null,
  ): void {
    this.trackAgent(agentId, provider, workspaceId);
    this.activeTurns.add(agentId);
    const nowIso = new Date().toISOString();
    // Prefer /api/status so an agent's explicit checkin(cwd) never gets snapped back to Paseo's initial cwd.
    void postJson(
      `${this.nodeUrl}/api/status`,
      {
        agent_id: agentId,
        status: "working",
        turn_state: "running",
        last_turn_at: nowIso,
        pending_permission: false,
      },
      1000,
    )
      .then((resp) => {
        if (!resp.ok && cwd) {
          return this.syncAgentRegistration({
            id: agentId,
            cwd,
            title,
            workspaceId,
            provider,
            status: "working",
            turnState: "running",
            lastTurnAt: nowIso,
            pendingPermission: false,
          });
        }
      })
      .catch(() => {});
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

  async onTurnEnd(
    agentId: string,
    provider?: string,
    workspaceId?: string | null,
    turnId?: string | null,
  ): Promise<void> {
    this.trackAgent(agentId, provider, workspaceId);
    this.activeTurns.delete(agentId);
    const nowIso = new Date().toISOString();

    const latestTurnText = await this.readLatestTurnText(agentId, turnId);
    const lastActivity = latestTurnText ? summarizeActivity(latestTurnText) : undefined;

    // Automatically flip working -> idle so finished agents don't trigger WORKSPACE_BUSY
    // (only_if_working preserves explicit waiting / offline states) and publish ground-truth turn_state + last_activity.
    void postJson(
      `${this.nodeUrl}/api/status`,
      {
        agent_id: agentId,
        status: "idle",
        only_if_working: true,
        turn_state: "idle",
        last_turn_at: nowIso,
        pending_permission: false,
        ...(lastActivity ? { last_activity: lastActivity } : {}),
      },
      1000,
    ).catch(() => {});
    void this.refreshWaitStates();

    if (!this.paseo) return;

    // 1. Fulfill any `msg_ask(..., notify_on_idle: true)` watchers if the agent didn't call msg_reply.
    await this.fulfillAskWatchers(agentId, latestTurnText);

    // 2. If an Antigravity agent received actionable events during its final step (after its last
    // PreInvocation hook ran), drain them now and wake the agent cleanly. Never wake an already-finished
    // turn for `workspace.busy`.
    const alerts = (await this.drainAlerts(agentId)).filter(
      (a) => a.kind !== "workspace.busy" && isWakeableEventKind(a.kind),
    );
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

  private async readLatestTurnText(agentId: string, turnId?: string | null): Promise<string | null> {
    if (!this.paseo) return null;
    try {
      const ref = this.paseo.agents.ref(agentId);
      if (!ref.timeline?.refetch) return null;
      const tl = await ref.timeline.refetch({
        direction: "tail",
        limit: 1,
        wholeTurns: true,
      });
      const entries = tl?.entries ?? [];
      const scoped = turnId ? entries.filter((e) => !e.turnId || e.turnId === turnId) : entries;
      for (let i = scoped.length - 1; i >= 0; i--) {
        const item = scoped[i]?.item;
        if (item?.type === "assistant_message" && typeof item.text === "string" && item.text.trim()) {
          return item.text.trim();
        }
      }
    } catch {
      // ignore timeline read failures
    }
    return null;
  }

  private async fulfillAskWatchers(agentId: string, latestTurnText: string | null): Promise<void> {
    if (!this.paseo) return;
    let watchers: AskWatcherRecord[] = [];
    try {
      const resp = await fetchWithTimeout(
        `${this.nodeUrl}/api/ask-watchers/${encodeURIComponent(agentId)}`,
        {},
        1500,
      );
      if (!resp.ok) return;
      watchers = (await resp.json()) as AskWatcherRecord[];
    } catch {
      return;
    }
    if (!Array.isArray(watchers) || watchers.length === 0) return;

    const replyText = latestTurnText ?? "(agent finished turn without a text response)";

    for (const w of watchers) {
      try {
        const consumeResp = await postJson(
          `${this.nodeUrl}/api/ask-watchers/${encodeURIComponent(w.thread_id)}/consume`,
          { target_agent: agentId },
          1500,
        );
        if (!consumeResp.ok) continue;
        const consumed = (await consumeResp.json()) as { consumed?: boolean };
        if (!consumed.consumed) continue;

        await postJson(
          `${this.nodeUrl}/api/threads/${encodeURIComponent(w.thread_id)}/reply`,
          {
            from_agent: agentId,
            body: `[auto-reply on turn end]\n\n${replyText.slice(0, 8000)}`,
            priority: "urgent",
          },
          2000,
        );
      } catch (err) {
        console.error(`[paseo-relay] failed to post notify_on_idle reply on ${w.thread_id}:`, err);
      }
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
    const wsUrl = `${this.nodeUrl.replace(/^https:/, "wss:").replace(/^http:/, "ws:")}/ws/events?adapter=paseo-relay`;

    try {
      const ws = new WebSocket(wsUrl);
      this.ws = ws;

      ws.addEventListener("open", () => {
        this.backoffMs = 1000;
        console.log(`[paseo-relay] connected to ${wsUrl}`);
        void this.refreshWaitStates();
        void this.syncAllPaseoAgents();
        void this.replayUnreadWakeups();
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

  private rememberDelivered(key: string): boolean {
    if (this.deliveredWakeKeys.has(key)) {
      return false;
    }
    if (this.deliveredWakeKeys.size >= MAX_DELIVERED_CACHE) {
      const oldest = this.deliveredWakeKeys.values().next().value;
      if (oldest) this.deliveredWakeKeys.delete(oldest);
    }
    this.deliveredWakeKeys.add(key);
    return true;
  }

  private async ackMessageWake(messageId: string, agentId: string): Promise<void> {
    try {
      await postJson(
        `${this.nodeUrl}/api/messages/${encodeURIComponent(messageId)}/ack-wake`,
        { agent_id: agentId },
        1000,
      );
    } catch {
      // best effort
    }
  }

  private async sendWakeReceipt(
    eventId: string,
    agentId: string,
    status: "woken" | "steered" | "queued" | "failed",
    detail?: string,
  ): Promise<void> {
    try {
      await postJson(
        `${this.nodeUrl}/api/wake-receipt`,
        { event_id: eventId, agent_id: agentId, status, detail },
        1000,
      );
    } catch {
      // best effort
    }
  }

  private async replayUnreadWakeups(): Promise<void> {
    if (!this.paseo) return;
    try {
      const resp = await fetchWithTimeout(`${this.nodeUrl}/api/unread-wakeups?since_secs=600`, {}, 2000);
      if (!resp.ok) return;
      const wakeups = (await resp.json()) as UnreadWakeup[];
      if (!Array.isArray(wakeups) || wakeups.length === 0) return;

      for (const item of wakeups) {
        const msg = item.message;
        const kind =
          msg.kind === "ask"
            ? "msg.ask"
            : msg.kind === "reply"
              ? "msg.reply"
              : "msg.received";
        const preview = msg.body.slice(0, 120);
        const synthetic: RelayEvent = {
          id: `replay_${msg.id}`,
          kind,
          repo_id: msg.repo_id,
          source_agent: msg.from_agent,
          target_agents: item.target_agents,
          urgent: msg.priority === "urgent" || msg.kind === "ask" || msg.kind === "reply",
          summary: `Message from ${msg.from_agent} to ${msg.to_target}: ${preview}`,
          payload: msg as unknown as Record<string, unknown>,
          timestamp: msg.created_at,
        };
        const prompt = formatEventPrompt(synthetic);
        for (const agentId of item.target_agents) {
          if (agentId === msg.from_agent) continue;
          if (!this.activeAgents.has(agentId) && !UUID_RE.test(agentId)) continue;
          const key = `${msg.id}:${agentId}`;
          if (!this.rememberDelivered(key)) continue;

          try {
            await this.drainAlerts(agentId);
            await this.paseo.agents.ref(agentId).send(prompt, {
              activeTurnBehavior: "steer",
            });
            await this.ackMessageWake(msg.id, agentId);
          } catch (err) {
            console.error(`[paseo-relay] failed to replay wakeup ${msg.id} for ${agentId}:`, err);
          }
        }
      }
    } catch {
      // ignore transient errors during reconnect replay
    }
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

    const msgId =
      event.kind.startsWith("msg.") && typeof event.payload.id === "string"
        ? event.payload.id
        : null;
    const prompt = formatEventPrompt(event);

    for (const agentId of recipients) {
      if (msgId && !this.rememberDelivered(`${msgId}:${agentId}`)) {
        continue;
      }

      const isMidTurn = this.activeTurns.has(agentId);
      const provider = this.agentProviders.get(agentId) ?? "";
      const hasPreInvocationHook = provider.startsWith("antigravity");

      if (isMidTurn && hasPreInvocationHook) {
        if (msgId) {
          void this.ackMessageWake(msgId, agentId);
        }
        void this.sendWakeReceipt(
          event.id,
          agentId,
          "steered",
          "queued for Antigravity PreInvocation / end-of-turn flush",
        );
        continue;
      }

      await this.drainAlerts(agentId);
      try {
        await this.paseo.agents.ref(agentId).send(prompt, {
          activeTurnBehavior: "steer",
        });
        if (msgId) {
          void this.ackMessageWake(msgId, agentId);
        }
        void this.sendWakeReceipt(event.id, agentId, isMidTurn ? "steered" : "woken");
      } catch (err) {
        console.error(`[paseo-relay] failed to wake agent ${agentId}:`, err);
        void this.sendWakeReceipt(event.id, agentId, "failed", String(err));
      }
    }
  }
}

function summarizeActivity(text: string): string {
  const singleLine = text.replace(/\s+/g, " ").trim();
  if (singleLine.length <= 220) return singleLine;
  return `${singleLine.slice(0, 217)}...`;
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
