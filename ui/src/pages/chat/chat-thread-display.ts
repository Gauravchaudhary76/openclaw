import { asNullableRecord } from "@openclaw/normalization-core/record-coerce";
import { messageSubagentCompletions } from "../../../../src/shared/subagent-completion.js";
import type { ChatItem, MessageGroup } from "../../lib/chat/chat-types.ts";
import type { SlashCommandDef } from "../../lib/chat/commands.ts";
import { userTurnRunId } from "../../lib/chat/history-message-identity.ts";
import { extractToolCardsCached } from "../../lib/chat/tool-cards.ts";
import { hasTerminalRunOutcome } from "./chat-assistant-reply.ts";
import { projectRunFailureStreaks } from "./chat-run-failure-streaks.ts";
import { projectSessionsYieldItems } from "./chat-sessions-yield.ts";
import { projectSubagentCompletions } from "./chat-subagent-completions.ts";
import type { ChatItemsFacts } from "./chat-thread-facts.ts";
import { groupMessages } from "./chat-thread-grouping.ts";
import { timestampAfterVisibleItems } from "./chat-thread-items.ts";
import { transcriptRunId } from "./chat-thread-run-identity.ts";
import { coalesceToolActivityMessages } from "./chat-tool-activity-coalesce.ts";
import type { TranscriptSearchQuery } from "./chat-transcript-query.ts";
import {
  assistantMessageIsDeliveredSend,
  chatItemStartsUserTurn,
  readProjectedContinuation,
} from "./chat-turn-boundary.ts";
import type { ChatReasoning } from "./tool-stream-contract.ts";

export type ChatThreadDisplayProps = {
  runId?: string | null;
  soleActiveRunId?: string;
  reasoning?: ChatReasoning | null;
  showReasoning?: boolean;
  stream: string | null;
  streamStartedAt: number | null;
  showToolCalls: boolean;
  searchOpen?: boolean;
  searchQuery?: TranscriptSearchQuery;
  skillCommands?: readonly SlashCommandDef[];
  runWorking?: boolean;
  historyHasMore?: boolean;
  replyPeople?: readonly string[];
  replyLocalPerson?: string;
};

type TranscriptHistory = readonly Extract<ChatItem, { kind: "message" }>[];

function resolveResumedRuns(history: TranscriptHistory, historyHasMore?: boolean) {
  const origins = new Map<string, string | null>();
  const pending = new Set<string>();
  const launches = new Map<string | null, Set<string>>();
  const sessions = new Map<string, { origin: string | null; call: string }>();
  const polls = new Map<string, string>();
  let promptCount = 0;
  let turnRun: string | null = null;
  let current: string | undefined;
  let resuming: ReturnType<typeof readProjectedContinuation>;
  for (const item of history) {
    if (chatItemStartsUserTurn(item)) {
      const prompt = userTurnRunId(item.message);
      turnRun = pending.size === 0 ? prompt : null;
      if (prompt) {
        promptCount++;
        pending.add(prompt);
      }
      current = undefined;
      resuming = undefined;
      continue;
    }
    if (assistantMessageIsDeliveredSend(item.message)) {
      continue;
    }
    resuming ??= readProjectedContinuation(item.message);
    const runId = transcriptRunId(item.message);
    if (!historyHasMore && !resuming) {
      for (const tool of extractToolCardsCached(item.message)) {
        const owner = tool.runId ?? runId ?? current ?? turnRun;
        const origin = owner && (origins.get(owner) ?? owner);
        const key = tool.callId ?? tool.id;
        const details = asNullableRecord(tool.details);
        if (tool.name === "process") {
          const pollKey = JSON.stringify([owner, key]);
          const args = asNullableRecord(tool.args);
          if (args?.action === "poll" && typeof args.sessionId === "string") {
            polls.set(pollKey, args.sessionId);
          }
          const session = polls.get(pollKey);
          const launch = session && sessions.get(session);
          if (
            launch &&
            (tool.exitCode !== undefined ||
              tool.outputText?.match(
                /(?:^|\n\n)Process (?:exited with (?:signal (?:SIG[A-Z0-9]+|\d+)|unknown exit code)|stopped by request \((?:signal (?:SIG[A-Z0-9]+|\d+)|unknown exit code)\))\.(?: Cleanup failed; use process log for details\.)?(?:\n\nThe command was terminated, but [^\n]+)?$/u,
              ))
          ) {
            const calls = launches.get(launch.origin);
            calls?.delete(launch.call);
            if (!calls?.size) {
              launches.delete(launch.origin);
            }
            sessions.delete(session);
            polls.delete(pollKey);
          }
          continue;
        }
        const mcp = tool.name.includes("__")
          ? tool.outputText?.match(
              /^The MCP server is still working on this call; it now runs in the background as session ([^\s.]+)\./,
            )?.[1]
          : undefined;
        if (tool.name !== "exec" && !mcp) {
          continue;
        }
        const calls = launches.get(origin) ?? new Set<string>();
        if (
          tool.exitCode !== undefined ||
          typeof details?.durationMs === "number" ||
          details?.status === "completed" ||
          details?.status === "failed" ||
          tool.isError === true
        ) {
          calls.delete(key);
        } else {
          calls.add(key);
          const session =
            details?.sessionId ??
            tool.outputText?.match(/^Command still running \(session ([^,\s]+), pid /m)?.[1];
          if (tool.name === "exec" && typeof session === "string") {
            sessions.set(session, { origin, call: key });
          }
        }
        if (calls.size) {
          launches.set(origin, calls);
        } else {
          launches.delete(origin);
        }
      }
    }
    if (!runId) {
      const candidate = current ?? turnRun;
      if (candidate && hasTerminalRunOutcome(item.message, candidate)) {
        pending.delete(candidate);
        if (!launches.has(candidate)) {
          turnRun = null;
          current = undefined;
        }
      }
      continue;
    }
    if (resuming && current !== runId && !origins.has(runId)) {
      const supported =
        resuming !== "exec" ||
        (!historyHasMore &&
          current &&
          (launches.size === 0
            ? promptCount === 1 && pending.has(current)
            : launches.size === 1 && launches.has(current)));
      const origin = supported && current === turnRun ? turnRun : null;
      origins.set(runId, origin);
      if (
        resuming === "exec" &&
        launches.size === 1 &&
        launches.values().next().value?.size === 1
      ) {
        launches.clear();
      }
    }
    resuming = undefined;
    current = origins.get(runId) ?? runId;
    if (current !== turnRun) {
      turnRun = null;
    }
    if (hasTerminalRunOutcome(item.message, runId)) {
      pending.delete(current);
    } else {
      pending.add(current);
    }
  }
  return origins;
}

export function groupChatDisplayItems(
  props: ChatThreadDisplayProps,
  sourceItems: ChatItem[],
  hidden?: ReadonlySet<string>,
  facts?: ChatItemsFacts,
  streamOnset?: Extract<ChatItem, { kind: "stream" }>,
  history?: TranscriptHistory,
): Array<ChatItem | MessageGroup> {
  const projectYields = (source: ChatItem[], complete?: ChatItem[]) =>
    projectSessionsYieldItems(source, props.showToolCalls, complete);
  const completionHidden = hidden ? new Set(hidden) : undefined;
  const items = projectRunFailureStreaks(
    projectSubagentCompletions(
      sourceItems,
      props.showToolCalls,
      completionHidden,
      hidden ? props.searchQuery?.matches : undefined,
      props.soleActiveRunId,
    ),
  );
  if (facts) {
    facts.completionIds = new Set(
      items.flatMap((item) =>
        item.kind === "message"
          ? messageSubagentCompletions(item.message).map(({ sessionKey, runId }) =>
              JSON.stringify([sessionKey, runId]),
            )
          : [],
      ),
    );
  }
  const complete = hidden ? projectYields(coalesceToolActivityMessages(items)) : undefined;
  const projected = projectYields(coalesceToolActivityMessages(items, completionHidden), complete);
  const onset =
    streamOnset &&
    !complete &&
    !projected.some((item) => item.kind === "notice" && item.handoffBoundary)
      ? streamOnset
      : undefined;
  if (onset) {
    projected.splice(
      projected.findIndex((item) => item.kind === "reading-indicator" && item.key === onset.key),
      0,
      onset,
    );
  }
  const grouped = groupMessages(
    projected,
    {
      items: complete,
      resolveResumedRuns: history
        ? () => resolveResumedRuns(history, props.historyHasMore)
        : undefined,
      people: props.replyPeople,
      localPerson: props.replyLocalPerson,
      facts,
    },
    props.showReasoning ? props.reasoning : undefined,
    props.showReasoning,
  );
  if (facts && onset) {
    facts.streamOnset = onset;
    grouped.splice(grouped.indexOf(onset), 1);
  }
  return grouped;
}

export function prepareChatStreamOnset(
  props: ChatThreadDisplayProps,
  items: ChatItem[],
  indicator: Extract<ChatItem, { kind: "reading-indicator" }>,
  hasEmptyLiveStream: boolean,
): Extract<ChatItem, { kind: "stream" }> | undefined {
  if (
    props.runWorking === true &&
    (hasEmptyLiveStream || (props.stream === null && props.runId != null)) &&
    props.streamStartedAt !== null
  ) {
    return {
      ...indicator,
      kind: "stream",
      text: "",
      startedAt: timestampAfterVisibleItems(items, props.streamStartedAt),
      isStreaming: true,
    };
  }
  return undefined;
}
