import { normalizeAgentId } from "../../routing/session-key.js";
import { assertAgentDatabaseAdmitted } from "../../state/agent-database-admission.js";
import type { SessionEntrySummary } from "./session-accessor.types.js";
import { listSessionChildEntriesReadOnly } from "./session-entry-children-read.js";
import { readSessionEntryPages } from "./session-entry-read-pages.js";
import { withSessionStoreReaderInWorker } from "./session-entry-read-runtime.js";
import type { SessionStoreWorkerReadScope } from "./session-entry-read-runtime.types.js";
import { sessionStoreLane } from "./session-transcript-worker-resources.js";
import type { SessionStoreTarget } from "./targets.js";

export type SessionChildPreview = (
  target: SessionStoreTarget,
) => ReadonlyMap<string, "archived" | "removed"> | undefined;

export async function collectSessionAncestors(params: {
  childPreview?: SessionChildPreview;
  evictedChildren?: ReadonlyMap<string, readonly string[]>;
  childStores: readonly SessionStoreTarget[];
  candidates: readonly SessionEntrySummary[];
  additionalKeys?: readonly string[];
  preserveKeys?: Set<string>;
  observedKeys?: Set<string>;
  assertCurrent?: () => void;
  env?: NodeJS.ProcessEnv;
}) {
  const { candidates, preserveKeys = new Set<string>() } = params;
  if (!candidates.length) {
    return preserveKeys;
  }
  const { childStores } = params;
  const pending = candidates.map(({ sessionKey }) => sessionKey);
  pending.push(...(params.additionalKeys ?? []));
  const seen = params.observedKeys ?? new Set<string>();
  for (const key of pending) {
    seen.add(key);
  }
  const parents = new Map<string, Set<string>>();
  const visit = (sessionKey: string, parent: string, open: boolean) => {
    const links = parents.get(sessionKey);
    if (links) {
      links.add(parent);
    } else {
      parents.set(sessionKey, new Set([parent]));
    }
    if (open) {
      preserveKeys.add(parent);
    } else if (!seen.has(sessionKey)) {
      seen.add(sessionKey);
      pending.push(sessionKey);
    }
  };
  for (let offset = 0; offset < pending.length;) {
    const keys = pending.slice(offset, offset + 32);
    const batch = candidates.slice(offset, offset + keys.length);
    offset += keys.length;
    if (params.evictedChildren?.size) {
      for (const parent of keys) {
        for (const child of params.evictedChildren.get(parent) ?? []) {
          visit(child, parent, false);
        }
      }
    }
    for (const target of childStores) {
      const children = await listSessionChildEntriesReadOnly(
        { ...target, env: params.env, sessionKey: "", projection: "list" },
        keys,
      );
      params.assertCurrent?.();
      const preview = children.length ? params.childPreview?.(target) : undefined;
      for (const { sessionKey, entry } of [...batch, ...children]) {
        const parent = entry.spawnedBy;
        if (!parent || !keys.includes(parent)) {
          continue;
        }
        const state = preview?.get(sessionKey);
        if (state === "removed") {
          continue;
        }
        visit(sessionKey, parent, entry.archivedAt === undefined && state !== "archived");
      }
    }
  }
  for (const key of preserveKeys) {
    for (const parent of parents.get(key) ?? []) {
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
  input: SessionStoreWorkerReadScope & {
    updatedBefore: number;
    readAncestors?: (entries: readonly SessionEntrySummary[]) => Promise<Set<string>>;
  },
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
      if (input.readAncestors && entries.length) {
        const parents = await input.readAncestors(entries);
        source.assertCurrent();
        return {
          entries: entries.filter(({ sessionKey }) => !parents.has(sessionKey)),
          nextCronRunUpdatedAt,
        };
      }
      return { entries, nextCronRunUpdatedAt };
    },
    { lane: sessionStoreLane, dataOnly: true },
  );
}
