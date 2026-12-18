import os from "node:os";
import path from "node:path";
import { execCommand } from "@getpaseo/plugin/server";
import type { AgentWaitEntry, WaitStatesEvent } from "../shared/wait-state";
import { RelayTransport, fetchWithTimeout, postJson } from "./transport";
import {
  type AdapterWsFrame,
  type AgentRuntimeSync,
  type AlertItem,
  type AskWatcherRecord,
  type PaseoAgentSender,
  type PaseoWorkspaceLike,
  type RawWaitState,
  type RelayEvent,
  type UnreadWakeup,
  isWakeDelivery,
} from "./types";

export type { AgentRuntimeSync, PaseoAgentSender, RelayEvent };

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const MAX_DELIVERED_CACHE = 500;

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
  private readonly transport: RelayTransport;
  private paseo: PaseoAgentSender | null = null;
  private readonly activeAgents = new Set<string>();
  private readonly agentProviders = new Map<string, string>();
  private readonly agentWorkspaces = new Map<string, string | null>();
  private readonly workspaceCache = new Map<string, PaseoWorkspaceLike>();
  private lastWorkspaceRefreshMs = 0;
  private hasInitialSync = false;
  private readonly activeTurns = new Set<string>();
  private readonly deliveredWakeKeys = new Set<string>();
  private readonly lastSyncedTitles = new Map<string, string>();
  private readonly waitSubscribers = new Set<(event: WaitStatesEvent) => void>();
  private latestWaitStates: WaitStatesEvent = { agents: [] };

  constructor(nodeUrl?: string) {
    this.nodeUrl = (nodeUrl ?? process.env.RELAY_NODE_URL ?? "http://127.0.0.1:7421").replace(
      /\/+$/,
      "",
    );
    this.transport = new RelayTransport(this.nodeUrl, {
      onOpen: () => {
        void this.refreshWaitStates();
        void this.syncAllPaseoAgents();
        void this.replayUnreadWakeups();
      },
      onEvent: (event) => {
        void this.handleEvent(event);
      },
    });
  }

  get mcpUrl(): string {
    return `${this.nodeUrl}/mcp`;
  }

  get baseUrl(): string {
    return this.nodeUrl;
  }

  start(): void {
    this.transport.start();
  }

  stop(): void {
    this.transport.stop();
    this.waitSubscribers.clear();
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

  private async resolveWorkspaceIdentity(
    agentId: string,
    workspaceId?: string | null,
    title?: string | null,
  ): Promise<{ defaultName?: string; aliases: string[] }> {
    if (workspaceId && !this.workspaceCache.has(workspaceId)) {
      await this.refreshWorkspaces(true);
    }
    const ws = workspaceId ? this.workspaceCache.get(workspaceId) : undefined;
    const wsTitle = ws?.title?.trim() || undefined;
    const wsName = ws?.name?.trim() || undefined;
    const wsSlug = ws?.worktreeSlug?.trim() || undefined;
    const agentTitle = title?.trim() || undefined;
    const shortTitle = agentTitle && agentTitle.length <= 32 ? agentTitle : undefined;

    const aliases = dedupeStrings(
      [
        wsTitle,
        wsName,
        wsName ? `workspace:${wsName}` : undefined,
        wsTitle ? `workspace:${wsTitle}` : undefined,
        wsSlug,
        shortTitle,
      ],
      agentId,
    );
    const defaultName = wsTitle || wsName || shortTitle;
    return { defaultName, aliases };
  }

  private sendRuntimeUpdate(frame: Extract<AdapterWsFrame, { type: "runtime_update" }>): void {
    if (this.transport.sendFrame(frame)) {
      return;
    }
    const { type: _type, ...body } = frame;
    void postJson(`${this.nodeUrl}/api/adapter/runtime`, body, 1500).catch(() => {});
  }

  private readSnapshotRuntimeMeta(agentId: string): {
    provider?: string;
    model?: string;
    modeId?: string;
    thinkingOptionId?: string;
  } {
    try {
      const snap = this.paseo?.agents.ref(agentId).current?.();
      if (!snap) return {};
      return {
        provider: snap.provider || undefined,
        model: snap.model ?? undefined,
        modeId: snap.currentModeId ?? undefined,
        thinkingOptionId: (snap.effectiveThinkingOptionId ?? snap.thinkingOptionId) ?? undefined,
      };
    } catch {
      return {};
    }
  }

  async syncAgentRuntime(info: AgentRuntimeSync): Promise<void> {
    if (!info.id) return;
    this.trackAgent(info.id, info.provider, info.workspaceId);
    try {
      const snapMeta = this.readSnapshotRuntimeMeta(info.id);
      const { defaultName, aliases } =
        info.workspaceId !== undefined || info.title !== undefined
          ? await this.resolveWorkspaceIdentity(info.id, info.workspaceId, info.title)
          : { defaultName: undefined, aliases: [] };
      this.sendRuntimeUpdate({
        type: "runtime_update",
        agent_id: info.id,
        default_name: defaultName,
        workspace_aliases: aliases.length > 0 ? aliases : undefined,
        default_cwd: info.cwd,
        turn_state: info.turnState,
        last_turn_at: info.lastTurnAt,
        pending_permission: info.pendingPermission,
        last_activity: info.lastActivity,
        provider: info.provider ?? snapMeta.provider,
        model: info.model ?? snapMeta.model,
        mode_id: info.modeId ?? snapMeta.modeId,
        thinking_option_id: info.thinkingOptionId ?? snapMeta.thinkingOptionId,
        turn_started: info.turnStarted,
      });
    } catch {
      // best-effort background sync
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
        const turnState =
          a.status === "running" ? (isWaitingSubagent ? "waiting_subagent" : "running") : "idle";
        const pendingPermission = Array.isArray(a.pendingPermissions)
          ? a.pendingPermissions.length > 0
          : false;
        const lastTurnAt = (a.activeTurn?.startedAt ?? a.updatedAt) || undefined;
        await this.syncAgentRuntime({
          id: a.id,
          cwd: a.cwd,
          title: a.title,
          workspaceId: a.workspaceId,
          provider: a.provider,
          model: a.model,
          modeId: a.currentModeId,
          thinkingOptionId: a.effectiveThinkingOptionId ?? a.thinkingOptionId,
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
    this.sendRuntimeUpdate({
      type: "runtime_update",
      agent_id: agentId,
      pending_permission: pending,
    });
  }

  onAgentClose(agentId: string): void {
    // Keep closed (but non-archived) agents addressable as idle so Relay can wake them on demand.
    this.activeTurns.delete(agentId);
    this.lastSyncedTitles.delete(agentId);
    this.sendRuntimeUpdate({
      type: "runtime_update",
      agent_id: agentId,
      turn_state: "closed",
      pending_permission: false,
    });
    void this.refreshWaitStates();
  }

  onAgentArchive(agentId: string): void {
    this.activeAgents.delete(agentId);
    this.agentProviders.delete(agentId);
    this.agentWorkspaces.delete(agentId);
    this.activeTurns.delete(agentId);
    this.lastSyncedTitles.delete(agentId);
    this.sendRuntimeUpdate({
      type: "runtime_update",
      agent_id: agentId,
      turn_state: "offline",
      pending_permission: false,
    });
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
    // Harness runtime updates never clobber an agent's explicit `name` or checked-in `cwd`.
    void this.syncAgentRuntime({
      id: agentId,
      cwd,
      title,
      workspaceId,
      provider,
      turnState: "running",
      lastTurnAt: nowIso,
      pendingPermission: false,
      turnStarted: true,
    }).finally(() => {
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
    const snapMeta = this.readSnapshotRuntimeMeta(agentId);

    this.sendRuntimeUpdate({
      type: "runtime_update",
      agent_id: agentId,
      turn_state: "idle",
      last_turn_at: nowIso,
      pending_permission: false,
      last_activity: lastActivity,
      provider: provider ?? snapMeta.provider,
      model: snapMeta.model,
      mode_id: snapMeta.modeId,
      thinking_option_id: snapMeta.thinkingOptionId,
    });
    void this.refreshWaitStates();

    if (!this.paseo) return;

    // 1. Fulfill any `conversation_act(..., notify_on_idle: true)` watchers if the agent didn't reply.
    await this.fulfillAskWatchers(agentId, latestTurnText);

    // 2. If an Antigravity agent received wakeable events during its final step (after its last
    // PreInvocation hook ran), drain them now and wake the agent cleanly. Passive alerts stay silent.
    const alerts = (await this.drainAlerts(agentId)).filter((a) => isWakeDelivery(a.delivery));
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
        `${this.nodeUrl}/api/adapter/ask-watchers/${encodeURIComponent(agentId)}`,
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
          `${this.nodeUrl}/api/adapter/ask-watchers/${encodeURIComponent(w.thread_id)}/consume`,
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

  private ackMessageWake(messageId: string, agentId: string): void {
    if (this.transport.sendFrame({ type: "ack_wake", message_id: messageId, agent_id: agentId })) {
      return;
    }
    void postJson(
      `${this.nodeUrl}/api/adapter/ack-wake`,
      { message_id: messageId, agent_id: agentId },
      1000,
    ).catch(() => {});
  }

  private sendWakeReceipt(
    eventId: string,
    agentId: string,
    status: "woken" | "steered" | "queued" | "failed",
    detail?: string,
  ): void {
    if (
      this.transport.sendFrame({
        type: "wake_receipt",
        event_id: eventId,
        agent_id: agentId,
        status,
        detail,
      })
    ) {
      return;
    }
    void postJson(
      `${this.nodeUrl}/api/adapter/wake-receipt`,
      { event_id: eventId, agent_id: agentId, status, detail },
      1000,
    ).catch(() => {});
  }

  private async replayUnreadWakeups(): Promise<void> {
    if (!this.paseo) return;
    try {
      const resp = await fetchWithTimeout(
        `${this.nodeUrl}/api/adapter/unread-wakeups?since_secs=600`,
        {},
        2000,
      );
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
        const urgent = msg.priority === "urgent" || msg.kind === "ask" || msg.kind === "reply";
        const synthetic: RelayEvent = {
          id: `replay_${msg.id}`,
          kind,
          delivery: urgent ? "interrupt" : "wake",
          repo_id: msg.repo_id,
          source_agent: msg.from_agent,
          target_agents: item.target_agents,
          urgent,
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
            this.ackMessageWake(msg.id, agentId);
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

  private async maybeSyncAgentTitle(event: RelayEvent): Promise<void> {
    if (!this.paseo) return;
    if (
      event.payload?.source !== "peer_set" ||
      event.payload?.identity_updated !== true ||
      event.payload?.has_explicit_name !== true
    ) {
      return;
    }
    const peer = event.payload.peer as
      | { id?: unknown; name?: unknown; role?: unknown }
      | undefined;
    if (!peer || typeof peer.id !== "string" || typeof peer.name !== "string") {
      return;
    }
    const agentId = peer.id.trim();
    const name = peer.name.trim();
    if (!agentId || !name || name === agentId || UUID_RE.test(name)) {
      return;
    }
    if (!this.activeAgents.has(agentId) && !UUID_RE.test(agentId)) {
      return;
    }
    const role = typeof peer.role === "string" ? peer.role.trim() : "";
    const rawTitle = role ? `${name} · ${role}` : name;
    const desiredTitle = rawTitle.slice(0, 60);

    if (this.lastSyncedTitles.get(agentId) === desiredTitle) {
      return;
    }
    try {
      const snap = this.paseo.agents.ref(agentId).current?.();
      if (snap?.title?.trim() === desiredTitle) {
        this.lastSyncedTitles.set(agentId, desiredTitle);
        return;
      }
    } catch {
      // ignore snapshot lookup errors
    }

    const localBin = path.join(os.homedir(), ".local", "bin");
    const currentPath = process.env.PATH ?? "";
    const envPath = currentPath.split(path.delimiter).includes(localBin)
      ? currentPath
      : [localBin, currentPath].filter(Boolean).join(path.delimiter);

    try {
      await execCommand("paseo", ["agent", "update", agentId, "--name", desiredTitle], {
        env: { ...process.env, PATH: envPath },
        timeout: 5000,
      });
      this.lastSyncedTitles.set(agentId, desiredTitle);
    } catch (err) {
      console.warn(`[paseo-relay] failed to auto-title agent ${agentId} to "${desiredTitle}":`, err);
    }
  }

  private async handleEvent(event: RelayEvent): Promise<void> {
    if (affectsWaitState(event.kind)) {
      void this.refreshWaitStates();
    }

    if (
      event.payload?.source === "peer_set" &&
      event.payload?.identity_updated === true &&
      event.payload?.has_explicit_name === true
    ) {
      void this.maybeSyncAgentTitle(event);
    }

    if (!this.paseo) return;
    if (!isWakeDelivery(event.delivery, event.urgent)) return;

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
          this.ackMessageWake(msgId, agentId);
        }
        this.sendWakeReceipt(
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
          this.ackMessageWake(msgId, agentId);
        }
        this.sendWakeReceipt(event.id, agentId, isMidTurn ? "steered" : "woken");
      } catch (err) {
        console.error(`[paseo-relay] failed to wake agent ${agentId}:`, err);
        this.sendWakeReceipt(event.id, agentId, "failed", String(err));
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
