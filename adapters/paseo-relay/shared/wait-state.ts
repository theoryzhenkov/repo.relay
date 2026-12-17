import { defineSubscription } from "@getpaseo/plugin";
import { z } from "zod";

export const WaitingJobSchema = z.object({
  jobId: z.string(),
  cmd: z.string(),
  startedAtMs: z.number(),
});

export const PendingAskSchema = z.object({
  threadId: z.string(),
  toTarget: z.string(),
  preview: z.string(),
  createdAtMs: z.number(),
});

export const AgentWaitEntrySchema = z.object({
  agentId: z.string(),
  workspaceId: z.string().nullable(),
  isTurnActive: z.boolean(),
  runningJobs: z.array(WaitingJobSchema),
  pendingAsks: z.array(PendingAskSchema),
  explicitWaiting: z.boolean(),
  note: z.string().nullable(),
});

export const WaitStatesEventSchema = z.object({
  agents: z.array(AgentWaitEntrySchema),
});

export type AgentWaitEntry = z.infer<typeof AgentWaitEntrySchema>;
export type WaitStatesEvent = z.infer<typeof WaitStatesEventSchema>;

export const waitStatesSubscription = defineSubscription({
  name: "relay.wait_states",
  input: z.object({}),
  event: WaitStatesEventSchema,
});
