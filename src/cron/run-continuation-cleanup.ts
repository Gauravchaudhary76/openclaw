import { hasPendingGeneratedMediaTaskForSessionKey } from "../agents/media-generation-activity.js";
import { assertSubagentReadContext } from "../agents/subagents/registry/subagent-registry-read-cache.js";
import { getRuntimeConfig } from "../config/config.js";
import { resolveSessionStorePathCore } from "../config/sessions/paths.js";
import { deleteSessionEntryLifecycle } from "../config/sessions/session-accessor.js";
import {
  readSessionEntriesFromStoreInWorker,
  withSessionEntriesFromStoreInWorker,
} from "../config/sessions/session-entry-read-runtime.js";
import { isPinnableSessionEntry } from "../config/sessions/session-pin-policy.js";
import { SessionAncestryChangedError } from "../config/sessions/session-registry-maintenance.js";
import type { SessionEntry } from "../config/sessions/types.js";
import { racePromiseWithAbortSignal } from "../infra/abort-signal.js";
import { getAgentEventLifecycleGeneration } from "../infra/agent-events.js";
import { loadPendingSessionDeliveries } from "../infra/session-delivery-queue-storage.js";
import { resolveAgentIdFromSessionKey } from "../routing/session-key.js";
import {
  hasSessionControllerQueuedWork,
  isCompetingSessionControllerWorkActive,
  runSessionMutation,
} from "../sessions/session-controller.lifecycle.js";
import { parseCronRunScopeSuffix } from "../sessions/session-key-utils.js";
import { captureOpenClawStateWorkerContext } from "../state/openclaw-state-worker-context.js";
import type { OpenClawStateWorkerContext } from "../state/openclaw-state-worker-context.types.js";
import { prepareCronDescendantDeletion } from "./isolated-agent/run-subagent-registry.runtime.js";
import { withCronRunMaintenance } from "./session-maintenance-inventory.js";

function canRemoveCronRunContinuation(marker: SessionEntry["cronRunContinuation"]): boolean {
  if (!marker || marker.basePersisted !== true) {
    return false;
  }
  if (marker.phase === "ready") {
    return !marker.ownerRunId;
  }
  if (marker.phase !== "continuing" || !marker.ownerRunId) {
    return false;
  }
  const ownerLifecycleGeneration = marker.ownerLifecycleGeneration?.trim();
  return Boolean(
    ownerLifecycleGeneration && ownerLifecycleGeneration !== getAgentEventLifecycleGeneration(),
  );
}

export async function removeCronRunContinuationSessionIfIdle(
  sessionKey: string,
  settledDeliveryId?: string,
  queueContext?: OpenClawStateWorkerContext,
  capturedStorePath?: string,
): Promise<void> {
  const { baseSessionKey, runId } = parseCronRunScopeSuffix(sessionKey);
  if (!baseSessionKey || !runId || hasPendingGeneratedMediaTaskForSessionKey(sessionKey)) {
    return;
  }
  const context = queueContext ?? captureOpenClawStateWorkerContext();
  const assertCurrent = () => assertSubagentReadContext(context);
  const agentId = resolveAgentIdFromSessionKey(sessionKey);
  const storePath =
    capturedStorePath ??
    resolveSessionStorePathCore(getRuntimeConfig().session?.store, {
      agentId,
      env: context.environment,
    });
  const read = await readSessionEntriesFromStoreInWorker({
    agentId,
    sessionKeys: [sessionKey, baseSessionKey],
    storePath,
    env: context.environment,
  });
  assertCurrent();
  const original = read.entries.find((row) => row.sessionKey === sessionKey)?.entry;
  if (
    !original ||
    !read.entries.some((row) => row.sessionKey === baseSessionKey) ||
    (original.pinnedAt !== undefined && isPinnableSessionEntry(sessionKey, original)) ||
    !canRemoveCronRunContinuation(original.cronRunContinuation)
  ) {
    return;
  }
  await withIdleCronRun(
    { sessionKey, sessionId: original.sessionId, storePath, context, settledDeliveryId },
    async (assertIdle) => {
      let deletionStarted = false;
      return withCronRunMaintenance(
        {
          stores: [{ agentId, storePath }],
          env: context.environment,
          assertCurrent,
        },
        async ({ deletedAgents, readAncestors, assertCurrent: assertAncestryCurrent }) => {
          if (deletedAgents.has(agentId)) {
            return;
          }
          const parents = await readAncestors([{ sessionKey, entry: original }]);
          if (parents.has(sessionKey)) {
            return;
          }
          deletionStarted = true;
          await deleteSessionEntryLifecycle({
            agentId,
            env: context.environment,
            commitGuard: () => {
              assertAncestryCurrent();
              assertIdle();
            },
            archiveTranscript: false,
            expectedEntry: original,
            expectedLifecycleRevision: original.lifecycleRevision,
            expectedSessionId: original.sessionId,
            expectedUpdatedAt: original.updatedAt,
            requireWriteSuccess: true,
            storePath,
            target: { canonicalKey: sessionKey, storeKeys: [sessionKey] },
          });
        },
      ).catch((error: unknown) => {
        if (deletionStarted && !(error instanceof SessionAncestryChangedError)) {
          throw error;
        }
        assertCurrent();
        return false;
      });
    },
  );
}

async function withIdleCronRun(
  params: {
    sessionKey: string;
    sessionId: string;
    storePath: string;
    context: OpenClawStateWorkerContext;
    settledDeliveryId?: string;
    signal?: AbortSignal;
  },
  consume: (assertIdle: () => void) => Promise<boolean>,
) {
  const { sessionKey, sessionId, storePath, context, settledDeliveryId, signal } = params;
  const assertCurrent = () => assertSubagentReadContext(context);
  return runSessionMutation({
    diagnosticLabel: "cron-cleanup",
    signal,
    scope: storePath,
    identities: [sessionKey, sessionId],
    run: async () => {
      if (
        isCompetingSessionControllerWorkActive(storePath, [sessionKey, sessionId]) ||
        hasSessionControllerQueuedWork(storePath, [sessionKey, sessionId])
      ) {
        return false;
      }
      const pendingSessionDeliveries = await racePromiseWithAbortSignal(
        () => loadPendingSessionDeliveries(context),
        signal,
        (aborted) => aborted.reason,
      );
      if (
        hasPendingGeneratedMediaTaskForSessionKey(sessionKey) ||
        pendingSessionDeliveries.some(
          (entry) =>
            entry.sessionKey === sessionKey &&
            entry.id !== settledDeliveryId &&
            entry.settlementOutcome === undefined &&
            entry.acknowledgedAt === undefined,
        )
      ) {
        return false;
      }
      const descendants = await racePromiseWithAbortSignal(
        () => prepareCronDescendantDeletion([sessionKey], context),
        signal,
        (aborted) => aborted.reason,
      );
      assertCurrent();
      if (descendants.hasUnsettled(sessionKey)) {
        return false;
      }
      return consume(() => {
        assertCurrent();
        if (
          descendants.hasUnsettled(sessionKey) ||
          hasPendingGeneratedMediaTaskForSessionKey(sessionKey)
        ) {
          throw new Error("cron run continuation still has unsettled background work");
        }
      });
    },
  });
}

export async function retireIdleCronRunPlacement(
  { sessionKey, storePath }: { sessionKey: string; storePath: string },
  sessionId: string,
  retire: (assertIdle: () => void) => Promise<boolean>,
  signal?: AbortSignal,
) {
  signal?.throwIfAborted();
  const { baseSessionKey, runId } = parseCronRunScopeSuffix(sessionKey);
  if (!baseSessionKey || !runId) {
    return false;
  }
  const context = captureOpenClawStateWorkerContext();
  const agentId = resolveAgentIdFromSessionKey(sessionKey);
  return withIdleCronRun(
    { sessionKey, sessionId, storePath, context, signal },
    async (assertIdle) => {
      const { entries } = await withSessionEntriesFromStoreInWorker(
        {
          agentId,
          storePath,
          sessionKeys: [sessionKey, baseSessionKey],
          env: context.environment,
          projection: "sharing",
        },
        async (read) => read.result,
        true,
        undefined,
        signal,
      );
      signal?.throwIfAborted();
      const run = entries.find((row) => row.sessionKey === sessionKey)?.entry;
      const base = entries.find((row) => row.sessionKey === baseSessionKey)?.entry;
      if (
        !run ||
        run.sessionId !== sessionId ||
        base?.sessionId === sessionId ||
        !canRemoveCronRunContinuation(run.cronRunContinuation)
      ) {
        return false;
      }
      assertIdle();
      return retire(assertIdle);
    },
  );
}
