import { iterateProjectedAgentRunSessionKeys } from "../../infra/agent-run-projection.js";
import { buildProjectedAgentRunIndex } from "../../infra/agent-run-registry.js";
import type { RetainedWorkerTransactionAdmission } from "../../infra/sqlite-worker-operation-settlement.js";
import {
  collectSessionControllerTargets,
  collectSessionMutationIdentities,
} from "../../sessions/session-controller.lifecycle.js";
import { parseCronRunScopeSuffix } from "../../sessions/session-key-utils.js";
import { prepareUnfinishedGitHubPublicationKeys } from "../../state/github-publication-session-lifecycles.js";
import { resolveExplicitIncognitoAgentSqliteTarget } from "../../state/openclaw-agent-db.paths.js";
import { preparePersonalSessionPins } from "../../state/user-preferences-session-pins.js";
import type { OpenClawConfig } from "../types.openclaw.js";
import type { SessionEntryRemovalPlan } from "./session-accessor.sqlite-lifecycle-types.js";
import type { SessionChildPreview } from "./session-entry-read-maintenance.js";
import { SqliteSessionMutationConflictError } from "./session-mutation-conflict-error.js";
import {
  addSessionMaintenancePreserveKeys,
  collectSessionWorkAdmissionKeysFromSnapshot,
  resolveSessionMaintenancePreserveKeys,
} from "./store-maintenance-preserve-snapshot.js";
import type { SessionMaintenancePreservationSnapshot } from "./store-maintenance-preserve-snapshot.types.js";
import type { SessionStoreTarget } from "./targets.js";
import type { SessionEntry } from "./types.js";

type PreparedSessionMaintenancePreserveKeys = {
  capture(): Iterable<string> | undefined;
  isPending?(): boolean;
  refreshCandidates?(sessionKeys: readonly string[]): Iterable<string> | undefined;
  dispose(): void;
};

type PrepareSessionMaintenancePreserveKeys = (options: {
  native?: boolean;
  env?: NodeJS.ProcessEnv;
}) => Promise<PreparedSessionMaintenancePreserveKeys>;

export type PreparedSessionMaintenancePreservation = {
  capture(
    this: void,
    operation?: RetainedWorkerTransactionAdmission,
  ): SessionMaintenancePreservationSnapshot;
  refreshCandidates(
    this: void,
    sessionKeys: readonly string[],
  ): SessionMaintenancePreservationSnapshot;
  dispose(this: void): void;
};

const preserveKeysProviders = new Set<{ prepare: PrepareSessionMaintenancePreserveKeys }>();

export function registerSessionMaintenancePreserveKeysProvider(
  prepare: PrepareSessionMaintenancePreserveKeys,
): () => void {
  const registration = { prepare };
  preserveKeysProviders.add(registration);
  return () => {
    preserveKeysProviders.delete(registration);
  };
}

registerSessionMaintenancePreserveKeysProvider(async ({ env }) => {
  const publication = await prepareUnfinishedGitHubPublicationKeys(env);
  return {
    capture() {
      if (!publication.isCurrent()) {
        throw new SqliteSessionMutationConflictError("unfinished GitHub publications changed");
      }
      return publication.sessionKeys;
    },
    dispose() {},
  };
});

export function collectActiveSessionWorkAdmissionKeys(params: {
  storePath: string;
  store: Record<string, SessionEntry>;
}): Set<string> | undefined {
  const keys = collectSessionWorkAdmissionKeysFromSnapshot(params.store, [
    ...(collectSessionControllerTargets(undefined, params.storePath).get(params.storePath) ?? []),
  ]);
  return keys.size > 0 ? keys : undefined;
}

export async function prepareSessionMaintenancePreservation(
  storePath: string,
  options: {
    native?: boolean;
    env?: NodeJS.ProcessEnv;
    capPreserveKeys?: ReadonlySet<string>;
  } = {},
  storePaths: Iterable<string> = [storePath],
): Promise<PreparedSessionMaintenancePreservation> {
  const target = resolveExplicitIncognitoAgentSqliteTarget(storePath, { env: options.env });
  const env = target?.env ?? options.env;
  const personalPins = await preparePersonalSessionPins({ env });
  const registrations = [...preserveKeysProviders];
  const prepared: PreparedSessionMaintenancePreserveKeys[] = [];
  let disposed = false;
  const dispose = () => {
    if (disposed) {
      return;
    }
    disposed = true;
    for (const facts of prepared.toReversed()) {
      facts.dispose();
    }
  };
  const assertProvidersCurrent = () => {
    if (disposed) {
      throw new Error("Session maintenance preparation was released");
    }
    if (
      preserveKeysProviders.size !== registrations.length ||
      registrations.some((registration) => !preserveKeysProviders.has(registration))
    ) {
      throw new SqliteSessionMutationConflictError("session maintenance");
    }
  };
  try {
    for (const registration of registrations) {
      prepared.push(await registration.prepare({ ...options, env }));
      assertProvidersCurrent();
    }
    const capture = (
      sessionKeys?: readonly string[],
      operation?: RetainedWorkerTransactionAdmission,
    ): SessionMaintenancePreservationSnapshot => {
      assertProvidersCurrent();
      if (!personalPins.isCurrent()) {
        throw new SqliteSessionMutationConflictError("personal session pins changed");
      }
      if (operation) {
        personalPins.retainOperation(operation);
      }
      const keys = new Set<string>(personalPins.sessionKeys);
      if (options.capPreserveKeys) {
        addSessionMaintenancePreserveKeys(keys, options.capPreserveKeys);
      }
      let archivingDeferred = false;
      addSessionMaintenancePreserveKeys(
        keys,
        iterateProjectedAgentRunSessionKeys(buildProjectedAgentRunIndex()),
      );
      for (const facts of prepared) {
        archivingDeferred ||= facts.isPending?.() === true;
        const values =
          sessionKeys !== undefined && facts.refreshCandidates
            ? facts.refreshCandidates(sessionKeys)
            : facts.capture();
        addSessionMaintenancePreserveKeys(keys, values);
      }
      assertProvidersCurrent();
      const work = new Set<string>();
      const lifecycle = new Set<string>();
      for (const scope of storePaths) {
        for (const id of collectSessionControllerTargets(undefined, scope).get(scope) ?? []) {
          work.add(id);
        }
        for (const id of collectSessionMutationIdentities(scope)) {
          lifecycle.add(id);
        }
      }
      return {
        providerKeys: [...keys].toSorted(),
        workIdentities: [...work].toSorted(),
        lifecycleIdentities: [...lifecycle].toSorted(),
        ...(archivingDeferred ? { archivingDeferred: true as const } : {}),
      };
    };
    return {
      dispose,
      capture: (operation) => capture(undefined, operation),
      refreshCandidates: capture,
    };
  } catch (error) {
    dispose();
    throw error;
  }
}

export async function collectSessionMaintenancePreserveKeysForStore(params: {
  storePath: string;
  store: Record<string, SessionEntry>;
  baseKeys?: Iterable<string | undefined>;
}): Promise<{ keys: Set<string> | undefined; deferArchiving: boolean }> {
  const prepared = await prepareSessionMaintenancePreservation(params.storePath);
  try {
    const snapshot = prepared.capture();
    const keys = resolveSessionMaintenancePreserveKeys({ ...params, snapshot });
    return {
      keys: keys.size > 0 ? keys : undefined,
      deferArchiving: snapshot.archivingDeferred === true,
    };
  } finally {
    prepared.dispose();
  }
}

export type CleanupSessionInventory = {
  cfg: OpenClawConfig;
  targets: readonly SessionStoreTarget[];
  childPreview?: SessionChildPreview;
  evictedChildren?: ReadonlyMap<string, readonly string[]>;
};

export async function prepareCronParentPreservation(
  scope: {
    agentId: string;
    storePath?: string;
    env?: NodeJS.ProcessEnv;
    inventory?: CleanupSessionInventory;
  },
  removals: readonly SessionEntryRemovalPlan[],
  alternatives: readonly string[] = [],
) {
  const candidates = removals.flatMap(({ sessionKey, expectedEntry }) =>
    expectedEntry && parseCronRunScopeSuffix(sessionKey).runId
      ? [{ sessionKey, entry: expectedEntry }]
      : [],
  );
  if (!candidates.length) {
    return undefined;
  }
  const { withCronRunMaintenance } = await import("../../cron/session-maintenance-inventory.js");
  const { watchSessionAncestry } = await import("./session-registry-maintenance.js");
  const ancestry = watchSessionAncestry();
  let parents: Set<string> | undefined;
  try {
    await withCronRunMaintenance(
      {
        env: scope.env ?? process.env,
        cfg: scope.inventory?.cfg,
        childPreview: scope.inventory?.childPreview,
        evictedChildren: scope.inventory?.evictedChildren,
        stores:
          scope.inventory?.targets ??
          (scope.storePath ? [{ agentId: scope.agentId, storePath: scope.storePath }] : []),
        ancestry,
        assertCurrent: () => ancestry.assertCurrent(),
      },
      async ({ readAncestors, deletedAgents, assertCurrent }) => {
        if (deletedAgents.has(scope.agentId)) {
          return;
        }
        parents = await readAncestors(candidates, alternatives);
        assertCurrent();
      },
    );
  } catch {
    parents = undefined;
  }
  const keys = new Set(
    [...candidates.map(({ sessionKey }) => sessionKey), ...alternatives].filter(
      (key) => !parents || parents.has(key),
    ),
  );
  const needsGuard = candidates.some(({ sessionKey }) => !keys.has(sessionKey));
  return {
    keys,
    assertCurrent() {
      if (needsGuard) {
        ancestry.assertCurrent();
      }
    },
    [Symbol.dispose]: ancestry[Symbol.dispose],
  };
}
