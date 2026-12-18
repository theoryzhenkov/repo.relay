// Structural Paseo interfaces (avoid importing client packages across the server plugin boundary)
// and Relay node event / bidirectional WebSocket DTOs.

export type DeliveryClass = "observe" | "passive_alert" | "wake" | "interrupt";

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
  model?: string | null;
  currentModeId?: string | null;
  thinkingOptionId?: string | null;
  effectiveThinkingOptionId?: string | null;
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
  model?: string | null;
  currentModeId?: string | null;
  thinkingOptionId?: string | null;
  effectiveThinkingOptionId?: string | null;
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
      current?(): PaseoAgentSnapshotLike | null;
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
  delivery?: DeliveryClass;
  repo_id: string;
  source_agent?: string;
  target_agents: string[];
  urgent: boolean;
  summary: string;
  payload: Record<string, unknown>;
  timestamp: string;
}

export interface AlertItem {
  kind: string;
  delivery?: DeliveryClass;
  summary: string;
  ref_id?: string;
}

export interface RawWaitState {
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

export interface UnreadWakeup {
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

export interface AskWatcherRecord {
  thread_id: string;
  repo_id: string;
  asker_agent: string;
  target_agent: string;
  created_at: string;
}

export interface AgentRuntimeSync {
  id: string;
  cwd?: string;
  title?: string | null;
  workspaceId?: string | null;
  provider?: string;
  model?: string | null;
  modeId?: string | null;
  thinkingOptionId?: string | null;
  turnState?: string;
  lastTurnAt?: string;
  pendingPermission?: boolean;
  lastActivity?: string;
  turnStarted?: boolean;
}

export type AdapterWsFrame =
  | {
      type: "wake_receipt";
      event_id: string;
      agent_id: string;
      status: "woken" | "steered" | "queued" | "failed";
      detail?: string;
    }
  | {
      type: "ack_wake";
      message_id: string;
      agent_id: string;
    }
  | {
      type: "runtime_update";
      agent_id: string;
      default_name?: string;
      workspace_aliases?: string[];
      default_cwd?: string;
      turn_state?: string;
      last_turn_at?: string;
      pending_permission?: boolean;
      last_activity?: string;
      provider?: string;
      model?: string;
      mode_id?: string;
      thinking_option_id?: string;
      turn_started?: boolean;
    };

export function isWakeDelivery(delivery?: DeliveryClass, fallbackUrgent = false): boolean {
  if (delivery !== undefined) {
    return delivery === "wake" || delivery === "interrupt";
  }
  return fallbackUrgent;
}
