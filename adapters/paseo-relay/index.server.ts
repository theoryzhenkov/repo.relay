import type { PluginServerContext } from "@getpaseo/plugin/server";
import { RelayBridge } from "./server/bridge";
import { waitStatesSubscription } from "./shared/wait-state";

export default function contribute(server: PluginServerContext) {
  const bridge = new RelayBridge();
  bridge.start();

  server.handle(waitStatesSubscription, (_input, { paseo, push, signal }) => {
    bridge.attachPaseo(paseo);
    const unsub = bridge.subscribeWaitStates((event) => {
      if (!signal.aborted) {
        void push(event);
      }
    });
    return () => {
      unsub();
    };
  });

  const stopWsCreate = server.addHook("workspace.create.after", async ({ workspace }, { paseo }) => {
    bridge.attachPaseo(paseo);
    bridge.cacheWorkspace(workspace);
  });

  const stopOpen = server.addHook("agent.open.before", async ({ request }, { paseo }) => {
    bridge.attachPaseo(paseo);
    if (request.background) return;
    bridge.trackAgent(request.agentId, request.provider, request.workspaceId);
    // Fire-and-forget registration with workspace aliases; never block agent.open.before.
    void bridge.syncAgentRegistration({
      id: request.agentId,
      cwd: request.cwd,
      title: request.title,
      workspaceId: request.workspaceId,
      provider: request.provider,
      status: "idle",
      turnState: "idle",
    });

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
              `Your relay coordination agent_id is "${request.agentId}". Use Relay MCP (\`peers_list\`, \`peer_inspect\`, \`msg_send\`, \`msg_ask\`, \`msg_reply\`) for all peer discovery and agent-to-agent messaging, and \`exec\` for commands so you stay reachable for live messages.`,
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
    bridge.onTurnStart(agent.id, agent.provider, agent.workspaceId, agent.cwd, agent.title);
  });

  const stopTurnAfter = server.addHook("agent.turn.after", async ({ agent, turnId }, { paseo }) => {
    bridge.attachPaseo(paseo);
    if (agent.background) return;
    await bridge.onTurnEnd(agent.id, agent.provider, agent.workspaceId, turnId);
  });

  const stopPermBefore = server.addHook("agent.permission.before", async ({ agent }, { paseo }) => {
    bridge.attachPaseo(paseo);
    if (agent.background) return;
    bridge.onPermissionPending(agent.id, true);
  });

  const stopPermAfter = server.addHook("agent.permission.after", async ({ agent }, { paseo }) => {
    bridge.attachPaseo(paseo);
    if (agent.background) return;
    bridge.onPermissionPending(agent.id, false);
  });

  const stopClose = server.addHook("agent.close.after", async ({ agent }) => {
    if (agent.background) return;
    bridge.onAgentClose(agent.id);
  });

  const stopArchive = server.addHook("agent.archive.after", async ({ agent }) => {
    bridge.onAgentArchive(agent.id);
  });

  return () => {
    stopWsCreate();
    stopOpen();
    stopTurnBefore();
    stopTurnAfter();
    stopPermBefore();
    stopPermAfter();
    stopClose();
    stopArchive();
    bridge.stop();
  };
}
