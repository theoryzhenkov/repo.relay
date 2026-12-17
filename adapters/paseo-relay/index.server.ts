import type { PluginServerContext } from "@getpaseo/plugin/server";
import { RelayBridge } from "./server/bridge";

export default function contribute(server: PluginServerContext) {
  const bridge = new RelayBridge();
  bridge.start();

  const stopOpen = server.addHook("agent.open.before", async ({ request }, { paseo }) => {
    bridge.attachPaseo(paseo);
    if (request.background) return;
    bridge.trackAgent(request.agentId);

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

  const stopClose = server.addHook("agent.close.after", async ({ agent }) => {
    bridge.untrackAgent(agent.id);
  });

  const stopArchive = server.addHook("agent.archive.after", async ({ agent }) => {
    bridge.untrackAgent(agent.id);
  });

  return () => {
    stopOpen();
    stopClose();
    stopArchive();
    bridge.stop();
  };
}
