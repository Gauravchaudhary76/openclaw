import { formatCliCommand } from "../cli/command-format.js";
import { getRuntimeConfigSnapshot } from "../config/runtime-snapshot.js";
import { resolveSessionStorePathCore } from "../config/sessions/paths.js";
import type { SessionEntrySummary } from "../config/sessions/session-accessor.types.js";
import {
  collectSessionAncestors,
  type SessionChildPreview,
} from "../config/sessions/session-entry-read-maintenance.js";
import { watchSessionAncestry } from "../config/sessions/session-registry-maintenance.js";
import { resolveSqliteTargetFromSessionStorePath } from "../config/sessions/session-sqlite-target.js";
import { resolveAllAgentSessionStoreTargetsAsync } from "../config/sessions/targets-runtime.js";
import {
  resolveConfiguredAgentDatabaseTargets,
  type SessionStoreTarget,
} from "../config/sessions/targets.js";
import type { OpenClawConfig } from "../config/types.openclaw.js";
import { createSubsystemLogger } from "../logging/subsystem.js";
import {
  listAgentDatabaseAdmissionRefusals,
  readAgentDatabaseAdmissionRefusal,
  type AgentDatabaseAdmissionRefusal,
} from "../state/agent-database-admission.js";
import { createRetainedAgentDatabaseMatcherFromSnapshot } from "../state/agent-deletion-discovery.js";
import { prepareAgentDatabaseDeletionSnapshotRead } from "../state/agent-deletion-journal.read.js";
import { OPENCLAW_AGENT_SCHEMA_VERSION } from "../state/openclaw-agent-db-contract.js";
import { listClosingAgentDatabaseTargets } from "../state/openclaw-agent-db-resources.js";

const log = createSubsystemLogger("cron/maintenance");

export type SessionRegistryMaintenanceStoreSummary =
  | (SessionStoreTarget & {
      pruned: number;
      preservedRunning: number;
      nextSweepAtMs: number | null;
    })
  | (SessionStoreTarget & {
      skippedReason:
        | "agent-deletion-pending"
        | "agent-deletion-complete"
        | "agent-database-closing"
        | AgentDatabaseAdmissionRefusal["code"];
    })
  | (SessionStoreTarget & {
      skippedReason: "agent-store-held";
      warning: string;
    });

export async function withSessionMaintenanceInventory<T>(
  params: { env: NodeJS.ProcessEnv; cfg: OpenClawConfig; assertCurrent?: () => void },
  consume: (inventory: {
    stores: SessionRegistryMaintenanceStoreSummary[];
    targets: SessionStoreTarget[];
    deletedAgents: ReadonlySet<string>;
    skippedReason?: string;
    assertCurrent: () => void;
  }) => Promise<T>,
): Promise<T> {
  const { env, cfg } = params;
  return await prepareAgentDatabaseDeletionSnapshotRead({ env }).withCurrentSnapshot(
    async (snapshot, assertSnapshotCurrent) => {
      const stores: SessionRegistryMaintenanceStoreSummary[] = listAgentDatabaseAdmissionRefusals({
        env,
      })
        .filter((refusal) => readAgentDatabaseAdmissionRefusal(refusal.agentId, { env }))
        .flatMap((refusal) =>
          refusal.paths.map((storePath) => ({
            agentId: refusal.agentId,
            storePath,
            skippedReason: refusal.code,
          })),
        );
      const assertCurrent = () => {
        params.assertCurrent?.();
        assertSnapshotCurrent();
      };
      assertCurrent();
      const registeredDatabases = (snapshot?.registeredAgentDatabases ?? []).filter(
        (entry) => entry.schemaVersion >= OPENCLAW_AGENT_SCHEMA_VERSION,
      );
      const isRetained = createRetainedAgentDatabaseMatcherFromSnapshot(
        env,
        () => resolveConfiguredAgentDatabaseTargets(cfg, { env, registeredDatabases }),
        snapshot,
      );
      const deletedAgents = new Map(
        snapshot?.deletedAgents.map(({ agentId, status }) => [agentId, status]),
      );
      const closing = listClosingAgentDatabaseTargets();
      if (closing.hasGlobalFence || closing.rootPaths.size > 0) {
        return consume({
          stores,
          targets: [],
          deletedAgents: new Set(deletedAgents.keys()),
          skippedReason: "agent database closing",
          assertCurrent,
        });
      }
      const excludeAgentIds = new Set<string>([...deletedAgents.keys(), ...closing.agentIds]);
      const excludeDatabasePaths = new Set<string>(closing.paths);
      for (const [agentId, status] of deletedAgents) {
        if (status === "pending") {
          stores.push({
            agentId,
            storePath: resolveSessionStorePathCore(cfg.session?.store, { agentId, env }),
            skippedReason: "agent-deletion-pending",
          });
        }
      }
      for (const agentId of closing.agentIds) {
        if (!deletedAgents.has(agentId)) {
          stores.push({
            agentId,
            storePath: resolveSessionStorePathCore(cfg.session?.store, { agentId, env }),
            skippedReason: "agent-database-closing",
          });
        }
      }
      if (
        closing.pathOnlyPaths.size ||
        [...closing.agentIds].some((agentId) => !deletedAgents.has(agentId))
      ) {
        return consume({
          stores,
          targets: [],
          deletedAgents: new Set(deletedAgents.keys()),
          skippedReason: "session child inventory incomplete",
          assertCurrent,
        });
      }
      const targets = await resolveAllAgentSessionStoreTargetsAsync(cfg, {
        env,
        registeredDatabases,
        excludeAgentIds,
        excludeDatabasePaths,
        requireComplete: true,
        assertCurrent,
      });
      const eligibleTargets: typeof targets = [];
      for (const target of targets) {
        assertCurrent();
        const deletion = deletedAgents.get(target.agentId) ?? "absent";
        const databasePath =
          deletion !== "absent"
            ? target.storePath
            : resolveSqliteTargetFromSessionStorePath(target.storePath, {
                agentId: target.agentId,
                env,
                registeredDatabases,
              }).path;
        const retained =
          deletion === "absent" ? isRetained(databasePath, target.agentId) : undefined;
        if (deletion !== "absent" || typeof retained === "object") {
          stores.push({
            ...target,
            skippedReason:
              deletion === "pending" ? "agent-deletion-pending" : "agent-deletion-complete",
          });
          continue;
        }
        if (retained) {
          const reason =
            retained === "held"
              ? "deletion journal reconstruction"
              : "deletion journal unavailable";
          const warning = `Held agent ${target.agentId} database ${databasePath} (${reason}); skipped session retention. Run "${formatCliCommand("openclaw doctor --fix", env)}" for explicit restoration guidance.`;
          log.warn(warning);
          stores.push({ ...target, skippedReason: "agent-store-held", warning });
          continue;
        }
        eligibleTargets.push(target);
      }
      const incompleteInventory = stores.some(
        (store) =>
          "skippedReason" in store &&
          store.skippedReason !== "agent-deletion-pending" &&
          store.skippedReason !== "agent-deletion-complete" &&
          !deletedAgents.has(store.agentId),
      );
      return consume({
        stores,
        targets: eligibleTargets,
        deletedAgents: new Set(deletedAgents.keys()),
        skippedReason: incompleteInventory ? "session child inventory incomplete" : undefined,
        assertCurrent,
      });
    },
  );
}

export async function withCronRunMaintenance(
  params: {
    env: NodeJS.ProcessEnv;
    assertCurrent: () => void;
    cfg?: OpenClawConfig;
    stores: readonly SessionStoreTarget[];
    ancestry?: ReturnType<typeof watchSessionAncestry>;
    childPreview?: SessionChildPreview;
    evictedChildren?: ReadonlyMap<string, readonly string[]>;
  },
  consume: (inventory: {
    deletedAgents: ReadonlySet<string>;
    assertCurrent: () => void;
    readAncestors: (
      entries: readonly SessionEntrySummary[],
      additionalKeys?: readonly string[],
    ) => Promise<Set<string>>;
  }) => Promise<void>,
) {
  return withSessionMaintenanceInventory(
    { ...params, cfg: params.cfg ?? getRuntimeConfigSnapshot() ?? {} },
    async ({ targets, deletedAgents, skippedReason, assertCurrent }) => {
      if (skippedReason) {
        return false;
      }
      const known = new Set(targets.map(({ agentId, storePath }) => `${agentId}\0${storePath}`));
      for (const { agentId, storePath } of params.stores) {
        if (!deletedAgents.has(agentId) && !known.has(`${agentId}\0${storePath}`)) {
          targets.push({ agentId, storePath });
        }
      }
      using owned = params.ancestry ? undefined : watchSessionAncestry();
      const ancestry = params.ancestry ?? owned!;
      await consume({
        deletedAgents,
        assertCurrent() {
          assertCurrent();
          ancestry.assertCurrent();
        },
        readAncestors: (candidates, additionalKeys) =>
          collectSessionAncestors({
            childStores: targets,
            childPreview: params.childPreview,
            evictedChildren: params.evictedChildren,
            candidates,
            additionalKeys,
            env: params.env,
            assertCurrent,
            observedKeys: ancestry.observedKeys,
          }),
      });
      return true;
    },
  );
}
