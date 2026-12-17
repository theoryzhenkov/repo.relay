import type { AgentWaitEntry, WaitStatesEvent } from "../shared/wait-state";

type Listener = () => void;

class WaitStateStore {
  private snapshot: WaitStatesEvent = { agents: [] };
  private readonly listeners = new Set<Listener>();

  update(next: WaitStatesEvent): void {
    this.snapshot = next;
    for (const listener of this.listeners) {
      listener();
    }
  }

  subscribe = (listener: Listener): (() => void) => {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  };

  getSnapshot = (): WaitStatesEvent => {
    return this.snapshot;
  };

  getAgent(agentId: string): AgentWaitEntry | undefined {
    return this.snapshot.agents.find((a) => a.agentId === agentId);
  }

  getIdleWaitingForWorkspace(workspaceId: string): AgentWaitEntry[] {
    return this.snapshot.agents.filter(
      (a) => a.workspaceId === workspaceId && !a.isTurnActive,
    );
  }
}

export const waitStateStore = new WaitStateStore();
