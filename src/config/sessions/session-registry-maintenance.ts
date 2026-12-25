import fs from "node:fs";
import { parseAgentSessionKey } from "../../sessions/session-key-utils.js";
import {
  sessionChanges,
  sessionChangeScopeAffectsStoredRows,
} from "../../sessions/session-row-changes.js";
import {
  applySessionEntryLifecycleMutation,
  type SessionEntryLifecycleRemoval,
  type SessionEntrySummary,
} from "./session-accessor.js";
import { readPreparedSessionEntryChange } from "./session-accessor.sqlite-entry-cache-publication.js";
import {
  collectSessionAncestors,
  withSessionRegistryEntriesInWorker,
} from "./session-entry-read-maintenance.js";
import { resolveSqliteTargetFromSessionStorePath } from "./session-sqlite-target.js";
import { collectActiveSessionWorkAdmissionKeys } from "./store-maintenance-preserve.js";
import { pruneStaleEntries, shouldPreserveMaintenanceEntry } from "./store-maintenance.js";
import type { SessionStoreTarget } from "./targets.js";
import type { SessionEntry } from "./types.js";

export class SessionAncestryChangedError extends Error {
  constructor() {
    super("Session ancestry changed before cron registry cleanup");
  }
}

type SessionRegistryMaintenanceStoreSummary = {
  preservedRunning: number;
  pruned: number;
  nextSweepAtMs: number | null;
};

type SessionRegistryMaintenanceStoreOptions = SessionStoreTarget & {
  apply: boolean;
  retentionMs: number;
  runningCronJobIds: ReadonlySet<string>;
  childStores?: readonly SessionStoreTarget[];
  assertCurrent?: () => void;
};

export function watchSessionAncestry() {
  const observedKeys = new Set<string>();
  let changed = false;
  const unsubscribe = sessionChanges.subscribeFacts((change) => {
    if (changed || !observedKeys.size || !sessionChangeScopeAffectsStoredRows(change)) {
      return;
    }
    if ("all" in change || change.factsInvalidated === true) {
      changed = true;
      return;
    }
    const kind = change.facts?.kind;
    if (kind === "removed") {
      changed = observedKeys.has(change.sessionKey);
    } else if (kind === "entry" || kind === "replacement") {
      const entry = readPreparedSessionEntryChange(change, change.sessionKey)?.entry;
      changed =
        !entry ||
        observedKeys.has(change.sessionKey) ||
        (entry.spawnedBy !== undefined && observedKeys.has(entry.spawnedBy));
    }
  });
  return {
    observedKeys,
    [Symbol.dispose]: unsubscribe,
    assertCurrent() {
      if (changed) {
        throw new SessionAncestryChangedError();
      }
    },
  };
}

async function pruneSessionRegistryStore(
  params: SessionRegistryMaintenanceStoreOptions & {
    store: Record<string, SessionEntry>;
    observedKeys: Set<string>;
  },
) {
  const { store, storePath } = params;
  const preserveKeys =
    collectActiveSessionWorkAdmissionKeys({ storePath, store }) ?? new Set<string>();
  let preservedRunning = 0;
  for (const key of Object.keys(store)) {
    const parsed = parseAgentSessionKey(key);
    const jobId = /^cron:([^:]+):run:[^:]+(?:$|:)/u.exec(parsed?.rest ?? "")?.[1];
    if (jobId && params.runningCronJobIds.has(jobId)) {
      preserveKeys.add(key);
      preservedRunning += 1;
    }
  }
  const candidates: SessionEntrySummary[] = [];
  pruneStaleEntries(store, params.retentionMs, {
    log: false,
    onPruned: ({ key, entry }) => candidates.push({ sessionKey: key, entry }),
    preserveKeys,
  });
  await collectSessionAncestors({
    ...params,
    candidates,
    preserveKeys,
    childStores: params.childStores ?? [{ agentId: params.agentId, storePath }],
  });
  const removals: SessionEntryLifecycleRemoval[] = [];
  for (const { sessionKey, entry } of candidates) {
    if (preserveKeys.has(sessionKey)) {
      store[sessionKey] = entry;
    } else {
      removals.push({ sessionKey, expectedEntry: entry, archiveRemovedTranscript: true });
    }
  }
  const now = Date.now();
  let nextSweepAtMs: number | null = null;
  for (const [key, entry] of Object.entries(store)) {
    if (
      shouldPreserveMaintenanceEntry({ key, entry }) ||
      typeof entry.updatedAt !== "number" ||
      !Number.isFinite(entry.updatedAt)
    ) {
      continue;
    }
    const expiresAt = entry.updatedAt + params.retentionMs + 1;
    const deadline = expiresAt <= now ? now + 60_000 : expiresAt;
    nextSweepAtMs = Math.min(nextSweepAtMs ?? Infinity, deadline);
  }
  return { preservedRunning, pruned: removals.length, nextSweepAtMs, removals };
}

export async function runSessionRegistryMaintenanceForStore(
  params: SessionRegistryMaintenanceStoreOptions,
): Promise<SessionRegistryMaintenanceStoreSummary> {
  params.assertCurrent?.();
  const { agentId, storePath } = params;
  const summary: SessionRegistryMaintenanceStoreSummary = {
    preservedRunning: 0,
    pruned: 0,
    nextSweepAtMs: null,
  };
  const sqliteTarget = resolveSqliteTargetFromSessionStorePath(storePath, { agentId });
  if (sqliteTarget.path && !fs.existsSync(sqliteTarget.path)) {
    return summary;
  }
  await withSessionRegistryEntriesInWorker(
    { agentId, storePath },
    async (entries, assertReaderCurrent) => {
      const assertCurrent = () => {
        params.assertCurrent?.();
        assertReaderCurrent();
      };
      assertCurrent();
      const store = Object.fromEntries(entries.map(({ sessionKey, entry }) => [sessionKey, entry]));
      using ancestry = watchSessionAncestry();
      const planned = await pruneSessionRegistryStore({
        ...params,
        store,
        assertCurrent,
        observedKeys: ancestry.observedKeys,
      });
      const { removals, preservedRunning } = planned;
      let { pruned, nextSweepAtMs } = planned;
      if (params.apply && removals.length > 0) {
        const mutation = await applySessionEntryLifecycleMutation({
          agentId,
          storePath,
          removals,
          skipMaintenance: true,
          commitGuard() {
            assertCurrent();
            ancestry.assertCurrent();
          },
        });
        assertCurrent();
        if (mutation.removedEntries !== pruned) {
          nextSweepAtMs = Date.now() + 60_000;
        }
        pruned = mutation.removedEntries;
      }
      summary.preservedRunning += preservedRunning;
      summary.pruned += pruned;
      if (nextSweepAtMs !== null) {
        summary.nextSweepAtMs = Math.min(summary.nextSweepAtMs ?? Infinity, nextSweepAtMs);
      }
    },
  );
  return summary;
}
