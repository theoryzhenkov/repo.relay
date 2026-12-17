import {
  type PluginChatFooterItemProps,
  type PluginClientContext,
  type PluginWorkspaceRowBadgeItemProps,
  useAgent,
} from "@getpaseo/plugin/client";
import { WorkspaceRowBadge } from "@getpaseo/plugin/client/ui";
import { useEffect, useState, useSyncExternalStore } from "react";
import { ActivityIndicator, Text, View } from "react-native";
import { waitStateStore } from "./client/wait-store";
import { waitStatesSubscription } from "./shared/wait-state";

function formatElapsed(startedAtMs: number, nowMs: number): string {
  const secs = Math.max(0, Math.floor((nowMs - startedAtMs) / 1000));
  if (secs < 60) return `${secs}s`;
  const mins = Math.floor(secs / 60);
  const rem = secs % 60;
  return `${mins}m ${rem}s`;
}

function truncateCmd(cmd: string, max = 56): string {
  const oneLine = cmd.replace(/\s+/g, " ").trim();
  return oneLine.length <= max ? oneLine : `${oneLine.slice(0, max - 1)}…`;
}

function SpinnerIcon({ color }: { size?: number; color?: string }) {
  return <ActivityIndicator size="small" color={color} />;
}

function WorkspaceWaitingBadge({ workspaceId }: PluginWorkspaceRowBadgeItemProps) {
  useSyncExternalStore(waitStateStore.subscribe, waitStateStore.getSnapshot);
  const waiting = waitStateStore.getIdleWaitingForWorkspace(workspaceId);
  if (waiting.length === 0) return null;

  let totalJobs = 0;
  let totalAsks = 0;
  for (const a of waiting) {
    totalJobs += a.runningJobs.length;
    totalAsks += a.pendingAsks.length;
  }

  const parts: string[] = [];
  if (totalJobs > 0) parts.push(`${totalJobs} ${totalJobs === 1 ? "job" : "jobs"}`);
  if (totalAsks > 0) parts.push(`${totalAsks} ${totalAsks === 1 ? "ask" : "asks"}`);
  const label = parts.length > 0 ? `waiting · ${parts.join(", ")}` : "waiting";

  return (
    <WorkspaceRowBadge
      icon={SpinnerIcon}
      label={label}
      tone="info"
      accessibilityLabel={`Relay ${label}`}
    />
  );
}

function AgentWaitingFooter({ agentId, theme }: PluginChatFooterItemProps) {
  const status = useAgent(agentId, (agent) => agent.status);
  useSyncExternalStore(waitStateStore.subscribe, waitStateStore.getSnapshot);
  const entry = waitStateStore.getAgent(agentId);

  const isVisible = Boolean(entry) && status !== "running";
  const [nowMs, setNowMs] = useState(() => Date.now());

  useEffect(() => {
    if (!isVisible) return;
    setNowMs(Date.now());
    const id = setInterval(() => setNowMs(Date.now()), 1000);
    return () => clearInterval(id);
  }, [isVisible]);

  if (!isVisible || !entry) return null;

  const lines: string[] = [];
  for (const job of entry.runningJobs) {
    lines.push(
      `Background job: ${truncateCmd(job.cmd)} (${formatElapsed(job.startedAtMs, nowMs)})`,
    );
  }
  for (const ask of entry.pendingAsks) {
    lines.push(
      `Waiting for ${ask.toTarget}: ${truncateCmd(ask.preview, 48)} (${formatElapsed(ask.createdAtMs, nowMs)})`,
    );
  }
  if (lines.length === 0) {
    lines.push(entry.note ? `Waiting: ${entry.note}` : "Waiting for relay event");
  }

  const baseSize = theme.fontSize?.sm ?? 12;

  return (
    <View
      style={{
        marginTop: 8,
        paddingHorizontal: 12,
        paddingVertical: 10,
        borderRadius: 8,
        borderWidth: 1,
        borderColor: theme.colors.border,
        backgroundColor: theme.colors.surface1,
        flexDirection: "row",
        alignItems: "center",
        gap: 10,
      }}
    >
      <ActivityIndicator size="small" color={theme.colors.accent} />
      <View style={{ flex: 1, gap: 2 }}>
        {lines.map((line, idx) => (
          <Text
            key={idx}
            style={{
              color: theme.colors.foreground,
              fontSize: baseSize,
              fontWeight: idx === 0 ? "500" : "400",
            }}
          >
            {line}
          </Text>
        ))}
        <Text
          style={{
            color: theme.colors.foregroundMuted,
            fontSize: Math.max(11, baseSize - 1),
          }}
        >
          Asleep — will wake automatically when ready
        </Text>
      </View>
    </View>
  );
}

export default function contribute(client: PluginClientContext) {
  const sub = client.subscribe(waitStatesSubscription, {}, (event) => {
    waitStateStore.update(event);
  });

  const stopBadge = client.addWorkspaceRowBadgeItem({
    id: "relay-waiting",
    title: "Relay waiting status",
    icon: "Clock",
    Component: WorkspaceWaitingBadge,
  });

  const stopFooter = client.addChatFooterItem
    ? client.addChatFooterItem({
        id: "relay-waiting-footer",
        Component: AgentWaitingFooter,
      })
    : () => {};

  return () => {
    stopFooter();
    stopBadge();
    sub();
  };
}
