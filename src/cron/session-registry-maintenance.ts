import { getRuntimeConfig } from "../config/config.js";
import { runSessionRegistryMaintenanceForStore } from "../config/sessions/session-registry-maintenance.js";
import { formatErrorMessage } from "../infra/errors.js";
import {
  withSessionMaintenanceInventory,
  type SessionRegistryMaintenanceStoreSummary,
} from "./session-maintenance-inventory.js";
import { loadCronJobsStoreWithConfigJobsReadOnly } from "./store/read-only.js";

const SESSION_REGISTRY_RETENTION_MS = 7 * 24 * 60 * 60_000;

type SessionRegistryMaintenanceSummary = {
  retentionMs: number;
  runningCronJobs: number;
  pruned: number;
  skippedStores: number;
  stores: SessionRegistryMaintenanceStoreSummary[];
  nextSweepAtMs: number | null;
  skippedReason?: string;
};

function resolveExplicitCronSessionSegment(sessionKey: string | undefined): string | undefined {
  const match = /^(?:agent:[^:]+:)?cron:([^:]+)$/u.exec(sessionKey?.trim() ?? "");
  return match?.[1]?.toLowerCase();
}

type RunningCronJobIds =
  | { ok: true; ids: Set<string>; count: number }
  | { ok: false; reason: string };

async function readRunningCronJobIds(cronStorePath: string): Promise<RunningCronJobIds> {
  try {
    const runningJobs = (
      await loadCronJobsStoreWithConfigJobsReadOnly(cronStorePath)
    ).store.jobs.filter((job) => typeof job.state?.runningAtMs === "number");
    const ids = new Set<string>();
    for (const job of runningJobs) {
      ids.add(job.id.toLowerCase());
      if (job.sessionTarget === "main") {
        continue;
      }
      const explicitSessionSegment = resolveExplicitCronSessionSegment(job.sessionKey);
      if (explicitSessionSegment) {
        ids.add(explicitSessionSegment);
      }
    }
    return {
      ok: true,
      ids,
      count: runningJobs.length,
    };
  } catch (err) {
    return { ok: false, reason: formatErrorMessage(err) };
  }
}

export async function runSessionRegistryMaintenance(params: {
  apply: boolean;
  cronStorePath: string;
  assertCurrent?: () => void;
}): Promise<SessionRegistryMaintenanceSummary> {
  params.assertCurrent?.();
  const cfg = getRuntimeConfig();
  const runningCronJobs = await readRunningCronJobIds(params.cronStorePath);
  params.assertCurrent?.();
  if (!runningCronJobs.ok) {
    return {
      retentionMs: SESSION_REGISTRY_RETENTION_MS,
      runningCronJobs: 0,
      pruned: 0,
      skippedStores: 0,
      stores: [],
      nextSweepAtMs: Date.now() + 60_000,
      skippedReason: `cron store unreadable: ${runningCronJobs.reason}`,
    };
  }
  return withSessionMaintenanceInventory(
    { env: process.env, cfg, assertCurrent: params.assertCurrent },
    async ({ stores, targets: eligibleTargets, skippedReason, assertCurrent }) => {
      for (const target of skippedReason ? [] : eligibleTargets) {
        assertCurrent();
        const result = await runSessionRegistryMaintenanceForStore({
          ...target,
          apply: params.apply,
          retentionMs: SESSION_REGISTRY_RETENTION_MS,
          runningCronJobIds: runningCronJobs.ids,
          childStores: eligibleTargets,
          assertCurrent,
        });
        assertCurrent();
        stores.push({
          agentId: target.agentId,
          storePath: target.storePath,
          pruned: result.pruned,
          preservedRunning: result.preservedRunning,
          nextSweepAtMs: result.nextSweepAtMs,
        });
      }
      const deadlines = stores.flatMap((store) =>
        "nextSweepAtMs" in store
          ? store.nextSweepAtMs === null
            ? []
            : [store.nextSweepAtMs]
          : store.skippedReason === "agent-deletion-pending"
            ? [Date.now() + 60_000]
            : [],
      );
      if (skippedReason) {
        deadlines.push(Date.now() + 60_000);
      }
      return {
        nextSweepAtMs: deadlines.length > 0 ? Math.min(...deadlines) : null,
        ...(skippedReason ? { skippedReason } : {}),
        retentionMs: SESSION_REGISTRY_RETENTION_MS,
        runningCronJobs: runningCronJobs.count,
        pruned: stores.reduce((total, store) => total + ("pruned" in store ? store.pruned : 0), 0),
        skippedStores: stores.filter((store) => "skippedReason" in store).length,
        stores,
      };
    },
  );
}
