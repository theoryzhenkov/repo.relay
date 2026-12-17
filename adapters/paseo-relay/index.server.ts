import type { PluginServerContext } from "@getpaseo/plugin/server";
import { RelayBridge } from "./server/bridge";
import { waitStatesSubscription } from "./shared/wait-state";

export default function contribute(server: PluginServerContext) {
  const bridge = new RelayBridge();
  bridge.start();

  server.handle(waitStatesSubscription, (_input, { push, signal }) => {
    const unsub = bridge.subscribeWaitStates((event) => {
      if (!signal.aborted) {
        void push(event);
      }
    });
    return () => {
      unsub();
    };
  });

  const stopOpen = server.addHook("agent.open.before", async ({ request }, { paseo }) => {
    bridge.attachPaseo(paseo);
    if (request.background) return;
    bridge.trackAgent(request.agentId, request.provider, request.workspaceId);

    return {
      ...request,
      env: {
        ...request.env,
        RELAY_AGENT_ID: request.agentId,
        RELAY_AGENT_NAME: request.title ?? request.agentId,
        RELAY_NODE_URL: bridge.baseUrl,
      },
      ...(request.capabilities.appendSystemPrompt
        ? {
            appendSystemPrompt: [
              ...(request.appendSystemPrompt ?? []),
              `Your relay coordination agent_id is "${request.agentId}". Call relay checkin with your cwd if not already checked in, and use relay exec for commands so you stay reachable for live messages.`,
            ],
          }
        : {}),
      ...(request.capabilities.mcpServers
        ? {
            mcpServers: {
              ...request.mcpServers,
              relay: {
                type: "http",
                url: bridge.mcpUrl,
                headers: { "X-Relay-Agent": request.agentId },
              },
            },
          }
        : {}),
    };
  });

  const stopTurnBefore = server.addHook("agent.turn.before", async ({ agent }, { paseo }) => {
    bridge.attachPaseo(paseo);
    if (agent.background) return;
    bridge.onTurnStart(agent.id, agent.provider, agent.workspaceId);
  });

  const stopTurnAfter = server.addHook("agent.turn.after", async ({ agent }, { paseo }) => {
    bridge.attachPaseo(paseo);
    if (agent.background) return;
    await bridge.onTurnEnd(agent.id, agent.provider, agent.workspaceId);
  });

  const stopClose = server.addHook("agent.close.after", async ({ agent }) => {
    bridge.untrackAgent(agent.id);
  });

  const stopArchive = server.addHook("agent.archive.after", async ({ agent }) => {
    bridge.untrackAgent(agent.id);
  });

  return () => {
    stopOpen();
    stopTurnBefore();
    stopTurnAfter();
    stopClose();
    stopArchive();
    bridge.stop();
  };
}
