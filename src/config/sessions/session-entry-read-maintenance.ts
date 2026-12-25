import { normalizeAgentId } from "../../routing/session-key.js";
import { assertAgentDatabaseAdmitted } from "../../state/agent-database-admission.js";
import { getRuntimeConfigSnapshot } from "../runtime-snapshot.js";
import type { SessionEntrySummary } from "./session-accessor.types.js";
import { listSessionChildEntriesReadOnly } from "./session-entry-children-read.js";
import { readSessionEntryPages } from "./session-entry-read-pages.js";
import { withSessionStoreReaderInWorker } from "./session-entry-read-runtime.js";
import type { SessionStoreWorkerReadScope } from "./session-entry-read-runtime.types.js";
import { sessionStoreLane } from "./session-transcript-worker-resources.js";
import { resolveAllAgentSessionStoreTargetsAsync } from "./targets-runtime.js";
import type { SessionStoreTarget } from "./targets.js";

async function resolveChildStores(
  params: SessionStoreWorkerReadScope & { assertCurrent?: () => void },
) {
  const config = getRuntimeConfigSnapshot();
  const targets = config
    ? await resolveAllAgentSessionStoreTargetsAsync(config, {
        env: params.env,
        assertCurrent: params.assertCurrent,
      })
    : [];
  if (
    !targets.some(
      ({ agentId, storePath }) => agentId === params.agentId && storePath === params.storePath,
    )
  ) {
    targets.push({ agentId: params.agentId, storePath: params.storePath });
  }
  return targets;
}

export async function collectSessionAncestors(
  params: SessionStoreTarget & {
    childStores?: readonly SessionStoreTarget[];
    candidates: readonly SessionEntrySummary[];
    preserveKeys?: Set<string>;
    observedKeys?: Set<string>;
    assertCurrent?: () => void;
    env?: NodeJS.ProcessEnv;
  },
) {
  const { candidates, preserveKeys = new Set<string>() } = params;
  if (!candidates.length) {
    return preserveKeys;
  }
  const childStores = params.childStores ?? (await resolveChildStores(params));
  const pending = candidates.map(({ sessionKey }) => sessionKey);
  const seen = params.observedKeys ?? new Set<string>();
  for (const key of pending) {
    seen.add(key);
  }
  const parents = new Map<string, string>();
  for (let offset = 0; offset < pending.length;) {
    const keys = pending.slice(offset, offset + 32);
    const batch = candidates.slice(offset, offset + keys.length);
    offset += keys.length;
    for (const target of childStores) {
      const children = await listSessionChildEntriesReadOnly(
        { ...target, env: params.env, sessionKey: "", projection: "list" },
        keys,
      );
      params.assertCurrent?.();
      for (const { sessionKey, entry } of [...batch, ...children]) {
        const parent = entry.spawnedBy;
        if (!parent || !keys.includes(parent)) {
          continue;
        }
        parents.set(sessionKey, parent);
        if (entry.archivedAt === undefined) {
          preserveKeys.add(parent);
        } else if (!seen.has(sessionKey)) {
          seen.add(sessionKey);
          pending.push(sessionKey);
        }
      }
    }
  }
  for (const key of preserveKeys) {
    const parent = parents.get(key);
    if (parent) {
      preserveKeys.add(parent);
    }
  }
  return preserveKeys;
}

export function withSessionRegistryEntriesInWorker(
  input: SessionStoreWorkerReadScope,
  consume: (entries: SessionEntrySummary[], assertCurrent: () => void) => Promise<void>,
): Promise<void> {
  assertAgentDatabaseAdmitted(input.agentId, { env: input.env });
  return withSessionStoreReaderInWorker(
    input,
    async (source) => {
      const { database, assertCurrent: assertReaderCurrent } = source;
      const assertCurrent = () => {
        assertAgentDatabaseAdmitted(input.agentId, { env: database.env });
        assertAgentDatabaseAdmitted(database.agentId, { env: database.env });
        assertReaderCurrent();
      };
      for await (const { entries } of readSessionEntryPages(
        { ...source, assertCurrent },
        {
          agentId: database.agentId,
          storePath: database.path,
          env: database.env,
          cronRetention: { limit: 32 },
        },
      )) {
        if (entries.length > 0) {
          await consume(entries, assertCurrent);
        }
      }
    },
    { lane: sessionStoreLane },
  );
}

export async function readExpiredCronRunEntriesInWorker(
  input: SessionStoreWorkerReadScope & { updatedBefore: number; observedKeys?: Set<string> },
) {
  const expiredCronRuns = {
    agentId: normalizeAgentId(input.agentId),
    updatedBefore: input.updatedBefore,
  };
  assertAgentDatabaseAdmitted(expiredCronRuns.agentId, { env: input.env });
  return withSessionStoreReaderInWorker(
    input,
    async (source) => {
      const { database } = source;
      const entries: SessionEntrySummary[] = [];
      let nextCronRunUpdatedAt: number | null = null;
      for await (const page of readSessionEntryPages(source, {
        agentId: database.agentId,
        storePath: database.path,
        env: database.env,
        expiredCronRuns,
      })) {
        for (const entry of page.entries) {
          entries.push(entry);
        }
        if (page.nextCronRunUpdatedAt != null) {
          nextCronRunUpdatedAt = Math.min(
            nextCronRunUpdatedAt ?? page.nextCronRunUpdatedAt,
            page.nextCronRunUpdatedAt,
          );
        }
      }
      const parents = await collectSessionAncestors({
        ...input,
        candidates: entries,
        assertCurrent: source.assertCurrent,
      });
      return {
        entries: entries.filter(({ sessionKey }) => !parents.has(sessionKey)),
        nextCronRunUpdatedAt,
      };
    },
    { lane: sessionStoreLane, dataOnly: true },
  );
}
