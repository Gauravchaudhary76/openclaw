import { registerSessionMaintenancePreserveKeysProvider } from "../../config/sessions/store-maintenance-preserve.js";
import { racePromiseWithAbortSignal } from "../../infra/abort-signal.js";
import {
  sessionChanges,
  sessionChangeScopeAffectsStoredRows,
} from "../../sessions/session-row-changes.js";
import type {
  WorkerSessionPlacementIdentity,
  WorkerSessionPlacementRecord,
} from "./placement-record.js";
import type { WorkerSessionPlacementStore } from "./placement-store.js";
import { isFailedWorkerPlacementEnvironmentGone } from "./placement-target.js";
import type { WorkerEnvironmentService } from "./service.js";

export type PlacementSessionEvidence =
  | "current"
  | "absent"
  | "unknown"
  | { kind: "retained-cron"; sessionKey: string; storePath: string };
export type PlacementSessionEvidenceResolver = (
  placement: WorkerSessionPlacementIdentity,
) => Promise<PlacementSessionEvidence>;

type PlacementSessionRetirementDeps = {
  placements: Pick<
    WorkerSessionPlacementStore,
    | "prepareRuntimeRefresh"
    | "getAsync"
    | "getManyAsync"
    | "listSessionIdentitiesAsync"
    | "retireSessionPlacementAsync"
  >;
  environments: Pick<WorkerEnvironmentService, "get">;
  reclaimRetainedCron?: (
    placement: Extract<WorkerSessionPlacementRecord, { state: "active" }>,
    evidence: Extract<PlacementSessionEvidence, { kind: "retained-cron" }>,
    signal?: AbortSignal,
  ) => Promise<void>;
  forceDestroyEnvironment: (
    environmentId: string,
    onCleanupError?: (error: unknown) => void,
  ) => Promise<unknown>;
  createSessionEvidenceResolver: (
    placements: readonly WorkerSessionPlacementIdentity[],
    signal?: AbortSignal,
  ) => Promise<PlacementSessionEvidenceResolver>;
  reportChanges: (operation: () => Promise<void>) => Promise<void>;
  warn: (message: string) => void;
};

export function createPlacementSessionRetirement(deps: PlacementSessionRetirementDeps) {
  const pending = new Set<string>();
  let fullScanPending = true;
  const markPending = (sessionId: string) => {
    pending.add(sessionId);
  };
  const invalidateAll = () => {
    fullScanPending = true;
  };
  const installMaintenancePreservation = (
    placements: Pick<WorkerSessionPlacementStore, "prepareMaintenancePlacements">,
  ) => {
    const unsubscribeFacts = sessionChanges.subscribeFacts((change) => {
      if ("all" in change) {
        if (change.scope === "config" || sessionChangeScopeAffectsStoredRows(change)) {
          invalidateAll();
        }
      } else if (
        change.factsInvalidated === true &&
        change.scope !== "transcript" &&
        sessionChangeScopeAffectsStoredRows(change)
      ) {
        invalidateAll();
      }
    });
    const unregisterPreservation = registerSessionMaintenancePreserveKeysProvider(async () => {
      const prepared = await placements.prepareMaintenancePlacements();
      return {
        *capture() {
          for (const placement of prepared.placements) {
            if (
              placement.state !== "failed" ||
              !isFailedWorkerPlacementEnvironmentGone({
                environmentService: deps.environments,
                placement,
              })
            ) {
              yield placement.sessionKey;
            }
          }
        },
        dispose: prepared.release,
      };
    });
    return () => {
      unsubscribeFacts();
      unregisterPreservation();
    };
  };
  const retirableState = (placement: WorkerSessionPlacementRecord) => {
    if (placement.turnClaim) {
      return undefined;
    }
    if (
      placement.environmentId !== null &&
      placement.state !== "reclaimed" &&
      (placement.state !== "failed" ||
        !isFailedWorkerPlacementEnvironmentGone({
          environmentService: deps.environments,
          placement,
        }))
    ) {
      return undefined;
    }
    return placement.state === "provisioning" ? undefined : placement.state;
  };
  const retireCurrent = async (
    placement: WorkerSessionPlacementRecord,
    reason: "absent" | "retained-cron",
  ): Promise<boolean> => {
    const expectedState = retirableState(placement);
    if (!expectedState) {
      return false;
    }
    await deps.placements.retireSessionPlacementAsync({
      sessionId: placement.sessionId,
      expectedState,
      expectedGeneration: placement.generation,
    });
    if (reason === "absent" && placement.state === "requested") {
      deps.warn(
        `Retired ownerless worker placement ${placement.sessionId} because its authoritative session is absent (${placement.state}@${placement.generation})`,
      );
    }
    return true;
  };

  const reconcilePlacement = async (
    placement: WorkerSessionPlacementIdentity,
    resolveSessionEvidence: PlacementSessionEvidenceResolver,
    signal?: AbortSignal,
  ): Promise<boolean> => {
    const evidence = await resolveSessionEvidence(placement);
    signal?.throwIfAborted();
    if (typeof evidence === "object") {
      const reading = deps.placements.prepareRuntimeRefresh(placement.sessionId);
      const facts = await racePromiseWithAbortSignal(
        reading,
        signal,
        (aborted) => aborted.reason,
      ).catch((error: unknown) => {
        if (signal?.aborted) {
          void reading.then(
            (late) => late.release(),
            () => {},
          );
        }
        throw error;
      });
      try {
        const current = facts.placement;
        if (!current) {
          return true;
        }
        if (
          current.turnClaim ||
          facts.pendingResult ||
          facts.move ||
          current.sessionKey !== placement.sessionKey ||
          current.agentId !== placement.agentId
        ) {
          return false;
        }
        if (current.state === "active") {
          await deps.reclaimRetainedCron?.(current, evidence, signal);
          return false;
        }
        if (!retirableState(current)) {
          return false;
        }
        const { retireIdleCronRunPlacement } =
          await import("../../cron/run-continuation-cleanup.js");
        return await retireIdleCronRunPlacement(
          evidence,
          placement.sessionId,
          async (assertIdle) => {
            signal?.throwIfAborted();
            facts.assertCurrent();
            assertIdle();
            return retireCurrent(current, evidence.kind);
          },
          signal,
        );
      } finally {
        facts.release();
      }
    }
    if (evidence !== "absent") {
      return evidence === "current";
    }

    let current = await deps.placements.getAsync(placement.sessionId);
    signal?.throwIfAborted();
    if (!current) {
      return true;
    }
    try {
      if (await retireCurrent(current, "absent")) {
        return true;
      }
    } catch {
      return false;
    }

    signal?.throwIfAborted();
    const environmentId = current.environmentId;
    if (!environmentId) {
      return false;
    }
    try {
      await deps.forceDestroyEnvironment(environmentId, (error) => {
        deps.warn(
          `Worker placement orphan cleanup deferred for ${current?.sessionId ?? placement.sessionId}: ${String(error)}`,
        );
      });
    } catch (error) {
      deps.warn(
        `Worker placement orphan teardown failed for ${current.sessionId}: ${String(error)}`,
      );
      return false;
    }

    current = await deps.placements.getAsync(placement.sessionId);
    if (!current) {
      return true;
    }
    try {
      return await retireCurrent(current, "absent");
    } catch {
      return false;
    }
  };

  const reconcile = async (signal?: AbortSignal): Promise<void> => {
    if (signal?.aborted) {
      return;
    }
    const readAll = fullScanPending;
    const sessionIds = [...pending];
    fullScanPending = false;
    pending.clear();
    if (!readAll && sessionIds.length === 0) {
      return;
    }
    try {
      const placements = readAll
        ? await deps.placements.listSessionIdentitiesAsync()
        : [...(await deps.placements.getManyAsync(sessionIds)).values()];
      if (placements.length === 0) {
        return;
      }
      await deps.reportChanges(async () => {
        signal?.throwIfAborted();
        const resolveSessionEvidence = await deps.createSessionEvidenceResolver(placements, signal);
        for (const placement of placements) {
          signal?.throwIfAborted();
          try {
            if (!(await reconcilePlacement(placement, resolveSessionEvidence, signal))) {
              markPending(placement.sessionId);
            }
          } catch (error) {
            if (signal?.aborted && error === signal.reason) {
              throw error;
            }
            markPending(placement.sessionId);
            deps.warn(
              `Worker placement session evidence check failed for ${placement.sessionId}: ${String(error)}`,
            );
          }
        }
      });
    } catch (error) {
      fullScanPending ||= readAll;
      sessionIds.forEach(markPending);
      if (signal?.aborted && error === signal.reason) {
        return;
      }
      throw error;
    }
  };

  return { reconcile, markPending, installMaintenancePreservation };
}
