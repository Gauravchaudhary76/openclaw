import path from "node:path";
import {
  buildPendingGeneratedMediaSessionKeySet,
  hasPendingGeneratedMediaTaskForSessionKey,
} from "../agents/media-generation-activity.js";
import { assertSubagentReadContext } from "../agents/subagents/registry/subagent-registry-read-cache.js";
import { parseDurationMs } from "../cli/parse-duration.js";
import {
  applySessionEntryLifecycleMutation,
  type SessionEntrySummary,
  type SessionEntryLifecycleRemoval,
} from "../config/sessions/session-accessor.js";
import { readExpiredCronRunEntriesInWorker } from "../config/sessions/session-entry-read-maintenance.js";
import { readSessionEntriesFromStoreInWorker } from "../config/sessions/session-entry-read-runtime.js";
import type { SessionStoreTarget } from "../config/sessions/targets.js";
import type { CronConfig } from "../config/types.cron.js";
import { formatErrorMessage } from "../infra/errors.js";
import { normalizeAgentId, parseAgentSessionKey } from "../routing/session-key.js";
import { isCompetingSessionControllerWorkActive } from "../sessions/session-controller.lifecycle.js";
import { isCronRunSessionKey } from "../sessions/session-key-utils.js";
import {
  sessionChanges,
  sessionChangeScopeAffectsStoredRows,
} from "../sessions/session-row-changes.js";
import { resolveGlobalSingleton } from "../shared/global-singleton.js";
import { captureOpenClawStateWorkerContext } from "../state/openclaw-state-worker-context.js";
import type { CronAgentAvailability } from "./agent-availability.js";
import { prepareCronDescendantDeletion } from "./isolated-agent/run-subagent-registry.runtime.js";
import { deleteCronSessionViaGateway } from "./isolated-agent/session-cleanup.js";
import { resolveCronAgentSessionKey } from "./isolated-agent/session-key.js";
import type { Logger } from "./service/state.js";
import { withCronRunMaintenance } from "./session-maintenance-inventory.js";

const DEFAULT_RETENTION_MS = 24 * 3_600_000;

const MIN_SWEEP_INTERVAL_MS = 5 * 60_000;

type ReaperTarget = {
  agentId: string;
  retentionMs: number;
  lastSweepAtMs: number;
  nextSweepAtMs: number;
};

const reaper = resolveGlobalSingleton<{
  targets: Map<string, ReaperTarget>;
  unsubscribe?: () => void;
}>(
  Symbol.for("openclaw.cronSessionReaper"),
  () => ({ targets: new Map() }),
  (state) => {
    state.unsubscribe?.();
    state.unsubscribe = undefined;
    state.targets.clear();
  },
);

function ensureReaperSubscription(): void {
  reaper.unsubscribe ??= sessionChanges.subscribeFacts((change) => {
    if (!sessionChangeScopeAffectsStoredRows(change)) {
      return;
    }
    if (!("all" in change) && !isCronRunSessionKey(change.sessionKey)) {
      return;
    }
    const agentId = "all" in change ? undefined : parseAgentSessionKey(change.sessionKey)?.agentId;
    for (const target of reaper.targets.values()) {
      if (!agentId || target.agentId === normalizeAgentId(agentId)) {
        target.nextSweepAtMs = 0;
      }
    }
  });
}

function reaperTargetKey(agentId: string, storePath: string): string {
  return `${normalizeAgentId(agentId)}\0${path.resolve(storePath)}`;
}

function resolveRetentionMs(cronConfig?: CronConfig): number | null {
  if (cronConfig?.sessionRetention === false) {
    return null;
  }
  const raw = cronConfig?.sessionRetention;
  if (typeof raw === "string" && raw.trim()) {
    try {
      const ms = parseDurationMs(raw.trim(), { defaultUnit: "h" });
      if (ms <= 0) {
        return null;
      }
      return ms;
    } catch {
      return DEFAULT_RETENTION_MS;
    }
  }
  return DEFAULT_RETENTION_MS;
}

type ReaperResult = {
  swept: boolean;
  pruned: number;
};

export async function removeCronJobBaseSession(params: {
  agentId: string;
  jobId: string;
  sessionStorePath: string;
}): Promise<boolean> {
  const sessionKey = resolveCronAgentSessionKey({
    agentId: params.agentId,
    sessionKey: `cron:${params.jobId}`,
  });
  const context = captureOpenClawStateWorkerContext();
  const read = await readSessionEntriesFromStoreInWorker({
    agentId: params.agentId,
    storePath: params.sessionStorePath,
    sessionKeys: [sessionKey],
    env: context.environment,
  });
  assertSubagentReadContext(context);
  const existing = read.entries.find((row) => row.sessionKey === sessionKey)?.entry;
  if (!existing) {
    return false;
  }
  const sessionId = existing.sessionId.trim();
  if (sessionId) {
    return await deleteCronSessionViaGateway({
      agentSessionKey: sessionKey,
      sessionId,
      lifecycleRevision: existing.lifecycleRevision,
      sessionUpdatedAt: existing.updatedAt,
    });
  }
  const result = await applySessionEntryLifecycleMutation({
    agentId: params.agentId,
    env: context.environment,
    commitGuard: () => assertSubagentReadContext(context),
    storePath: params.sessionStorePath,
    removals: [{ sessionKey, archiveRemovedTranscript: true, expectedEntry: existing }],
  });
  return result.removedEntries > 0;
}

type SweepOptions = {
  cronConfig?: CronConfig;
  isAgentAvailable?: CronAgentAvailability;
  nowMs?: number;
  log: Logger;
};

type SweepStore = SessionStoreTarget & {
  target: ReaperTarget;
  entries: SessionEntrySummary[];
};

function admitStore({ agentId, storePath }: SessionStoreTarget, retentionMs: number, now: number) {
  const targetKey = reaperTargetKey(agentId, storePath);
  const previous = reaper.targets.get(targetKey);

  if (
    previous?.retentionMs === retentionMs &&
    now >= previous.lastSweepAtMs &&
    (now - previous.lastSweepAtMs < MIN_SWEEP_INTERVAL_MS || now < previous.nextSweepAtMs)
  ) {
    return undefined;
  }

  ensureReaperSubscription();
  const target: ReaperTarget = {
    agentId: normalizeAgentId(agentId),
    retentionMs,
    lastSweepAtMs: now,
    nextSweepAtMs: Infinity,
  };
  reaper.targets.set(targetKey, target);

  return target;
}

export async function sweepCronRunSessions(
  params: SweepOptions & { agentId: string; sessionStorePath: string },
): Promise<ReaperResult> {
  return sweepCronRunSessionStores({
    ...params,
    stores: [{ agentId: params.agentId, storePath: params.sessionStorePath }],
  });
}

export async function sweepCronRunSessionStores(
  params: SweepOptions & { stores: readonly SessionStoreTarget[] },
): Promise<ReaperResult> {
  const retentionMs = resolveRetentionMs(params.cronConfig);
  if (retentionMs === null) {
    return { swept: false, pruned: 0 };
  }
  const now = params.nowMs ?? Date.now();
  const context = captureOpenClawStateWorkerContext();
  const assertCurrent = () => assertSubagentReadContext(context);
  const plans: SweepStore[] = [];
  let swept = false;
  let pruned = 0;
  const failed = (target: ReaperTarget, err: unknown) => {
    target.nextSweepAtMs = 0;
    params.log.warn({ err: String(err) }, "cron-reaper: failed to sweep session store");
  };
  const due = params.stores.flatMap((store) => {
    const target = admitStore(store, retentionMs, now);
    return target ? [{ ...store, target }] : [];
  });
  if (!due.length) {
    return { swept, pruned };
  }
  try {
    const complete = await withCronRunMaintenance(
      {
        stores: params.stores,
        env: context.environment,
        assertCurrent,
      },
      async ({ deletedAgents, readAncestors, assertCurrent: assertAncestryCurrent }) => {
        const singleStore = due.length === 1;
        for (const store of due) {
          const { agentId, storePath, target } = store;
          try {
            if (
              deletedAgents.has(normalizeAgentId(agentId)) ||
              params.isAgentAvailable?.(agentId, { deletionBlocked: false }) === false
            ) {
              params.log.debug({ agentId }, "cron-reaper: skipped unavailable agent");
              target.nextSweepAtMs = 0;
              continue;
            }
            const cutoff = now - retentionMs;
            const { entries: expiredEntries, nextCronRunUpdatedAt } =
              await readExpiredCronRunEntriesInWorker({
                agentId,
                storePath,
                env: context.environment,
                updatedBefore: cutoff,
                ...(singleStore ? { readAncestors } : {}),
              });
            target.nextSweepAtMs = Math.min(
              target.nextSweepAtMs,
              nextCronRunUpdatedAt === null
                ? Infinity
                : nextCronRunUpdatedAt === undefined
                  ? 0
                  : nextCronRunUpdatedAt + retentionMs + 1,
            );
            if (expiredEntries.length) {
              plans.push({ ...store, target, entries: expiredEntries });
            } else {
              swept = true;
            }
          } catch (err) {
            failed(target, err);
          }
        }
        const parents = singleStore
          ? undefined
          : await readAncestors(plans.flatMap((plan) => plan.entries));
        for (const plan of plans) {
          try {
            const expiredEntries = parents
              ? plan.entries.filter(({ sessionKey }) => !parents.has(sessionKey))
              : plan.entries;
            pruned += await pruneExpiredRuns(
              plan,
              expiredEntries,
              context.environment,
              assertAncestryCurrent,
              params.log,
            );
            swept = true;
          } catch (err) {
            failed(plan.target, err);
          }
        }
      },
    );
    if (!complete) {
      for (const { target } of due) {
        target.nextSweepAtMs = 0;
      }
    }
  } catch (err) {
    for (const { target } of due) {
      target.nextSweepAtMs = 0;
    }
    params.log.warn({ err: String(err) }, "cron-reaper: child inventory unavailable");
  }
  if (pruned > 0) {
    params.log.info(
      { pruned, retentionMs },
      `cron-reaper: pruned ${pruned} expired cron run session(s)`,
    );
  }
  return { swept, pruned };
}

async function pruneExpiredRuns(
  { agentId, storePath }: SessionStoreTarget,
  expiredEntries: SweepStore["entries"],
  env: NodeJS.ProcessEnv,
  assertCurrent: () => void,
  log: Logger,
) {
  let pendingMediaSessionKeys: Set<string> | undefined;
  const removals: SessionEntryLifecycleRemoval[] = [];
  const continuationKeys = expiredEntries.flatMap(({ sessionKey, entry }) =>
    entry.cronRunContinuation ? [sessionKey] : [],
  );
  const descendants =
    continuationKeys.length > 0 ? await prepareCronDescendantDeletion(continuationKeys) : undefined;
  for (const { sessionKey, entry } of expiredEntries) {
    if (entry.cronRunContinuation) {
      pendingMediaSessionKeys ??= buildPendingGeneratedMediaSessionKeySet();
      if (pendingMediaSessionKeys.has(sessionKey) || descendants?.hasUnsettled(sessionKey)) {
        continue;
      }
    }
    if (
      entry.sessionId &&
      isCompetingSessionControllerWorkActive(storePath, [sessionKey, entry.sessionId])
    ) {
      continue;
    }
    removals.push({
      sessionKey,
      expectedEntry: entry,
      ...(entry.sessionId ? { expectedSessionId: entry.sessionId } : {}),
      expectedUpdatedAt: entry.updatedAt,
      archiveRemovedTranscript: true,
    });
  }
  if (removals.length > 0) {
    const result = await applySessionEntryLifecycleMutation({
      agentId,
      env,
      storePath,
      removals,
      commitGuard: () => {
        assertCurrent();
        for (const removal of removals) {
          if (
            removal.expectedEntry?.cronRunContinuation &&
            (descendants?.hasUnsettled(removal.sessionKey) ||
              hasPendingGeneratedMediaTaskForSessionKey(removal.sessionKey))
          ) {
            throw new Error(
              `Cannot prune cron run continuation while subagents await settlement for ${removal.sessionKey}`,
            );
          }
        }
      },
      captureArtifactCleanupError: true,
    });
    if (result.artifactCleanupError) {
      log.warn(
        { err: formatErrorMessage(result.artifactCleanupError) },
        "cron-reaper: transcript cleanup failed",
      );
    }
    return result.removedEntries;
  }
  return 0;
}

function resetReaperThrottle(): void {
  reaper.unsubscribe?.();
  reaper.unsubscribe = undefined;
  reaper.targets.clear();
}

if (process.env.VITEST || process.env.NODE_ENV === "test") {
  (globalThis as Record<PropertyKey, unknown>)[Symbol.for("openclaw.cronSessionReaperTestApi")] = {
    resetReaperThrottle,
  };
}
