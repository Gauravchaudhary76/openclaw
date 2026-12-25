import { messageSubagentCompletions } from "../../../../src/shared/subagent-completion.js";
import type { ChatItem, MessageGroup } from "../../lib/chat/chat-types.ts";
import type { SlashCommandDef } from "../../lib/chat/commands.ts";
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
import { chatItemStartsUserTurn, readProjectedContinuation } from "./chat-turn-boundary.ts";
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
  replyPeople?: readonly string[];
  replyLocalPerson?: string;
};

type TranscriptHistory = readonly Extract<ChatItem, { kind: "message" }>[];

function resolveResumedRuns(history: TranscriptHistory) {
  const origins = new Map<string, string | null>();
  const pending = new Set<string>();
  let current: string | undefined;
  let resuming = false;
  for (const item of history) {
    if (chatItemStartsUserTurn(item)) {
      current = undefined;
      resuming = false;
      continue;
    }
    resuming ||= Boolean(readProjectedContinuation(item.message));
    const runId = transcriptRunId(item.message);
    if (!runId) {
      if (current && hasTerminalRunOutcome(item.message, current)) {
        pending.delete(current);
        current = undefined;
      }
      continue;
    }
    if (resuming && current !== runId && !origins.has(runId)) {
      origins.set(runId, current && pending.size === 1 && pending.has(current) ? current : null);
    }
    resuming = false;
    current = origins.get(runId) ?? runId;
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
      resumedRuns:
        history &&
        (complete ?? projected).some((item) => item.kind === "notice" && item.handoffBoundary)
          ? resolveResumedRuns(history)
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
