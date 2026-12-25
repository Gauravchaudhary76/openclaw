import { parseDurationMs } from "../../cli/parse-duration.js";
import { captureSessionActorStorageOwner } from "../../config/sessions/session-actor-storage-binding.js";
import type { OpenClawConfig } from "../../config/types.js";
import { formatErrorMessage } from "../../infra/errors.js";
import {
  hasSessionControllerQueuedWork,
  isSessionControllerWorkActive,
} from "../../sessions/session-controller.lifecycle.js";
import type { WorkerPlacementDispatchService } from "./placement-dispatch.js";
import type {
  WorkerSessionPlacementIdentity,
  WorkerSessionPlacementRecord,
} from "./placement-record.js";
import type { WorkerSessionPlacementStore } from "./placement-store.js";
import type { WorkerEnvironmentService } from "./service.js";

class WorkerPlacementAutoSuspendBusyError extends Error {}

export function createWorkerPlacementIdleSweep(options: {
  placements: WorkerSessionPlacementStore;
  environments: Pick<WorkerEnvironmentService, "get">;
  isWorkspaceBusy?: (environmentId: string) => boolean;
  hasDesktopSession?: (environmentId: string, ownerEpoch: number) => boolean;
  dispatch: Pick<WorkerPlacementDispatchService, "reclaim">;
  reportChanges: (operation: () => Promise<void>) => Promise<void>;
  getConfig: () => OpenClawConfig;
  info: (message: string) => void;
  warn: (message: string) => void;
  isStopping?: () => boolean;
  isPlacementOperationInFlight?: (sessionId: string) => boolean;
  getSessionWorkAdmissionCheck?: (
    identity: WorkerSessionPlacementIdentity,
    signal?: AbortSignal,
  ) => Promise<() => boolean>;
  loadSessionRuntime?: () => Promise<
    Pick<
      typeof import("../session-utils-store-worker.js"),
      "resolveGatewaySessionStoreTargetInWorker"
    >
  >;
}) {
  const loadSessionRuntime = options.loadSessionRuntime;
  const getSessionWorkAdmissionCheck =
    options.getSessionWorkAdmissionCheck ??
    (loadSessionRuntime &&
      (async (
        { sessionId, sessionKey, agentId }: WorkerSessionPlacementIdentity,
        signal?: AbortSignal,
      ) => {
        signal?.throwIfAborted();
        const memory = captureSessionActorStorageOwner(
          { sessionKey, agentId },
          {
            assertCurrent() {},
            authorize() {},
          },
        );
        if (memory) {
          const identities = [sessionKey, sessionId];
          return () =>
            isSessionControllerWorkActive(memory.path, identities, memory.agentId) ||
            hasSessionControllerQueuedWork(memory.path, identities, memory.agentId);
        }
        const sessionRuntime = await loadSessionRuntime();
        const target = await sessionRuntime.resolveGatewaySessionStoreTargetInWorker({
          cfg: options.getConfig(),
          key: sessionKey,
          agentId,
          exactRead: true,
          projection: "list",
          readOnly: true,
          signal,
          assertActive: () => signal?.throwIfAborted(),
        });
        const identities = [sessionKey, target.canonicalKey, ...target.storeKeys, sessionId];
        return () =>
          isSessionControllerWorkActive(target.storePath, identities, target.agentId) ||
          hasSessionControllerQueuedWork(target.storePath, identities, target.agentId);
      }));

  type ActivePlacement = Extract<WorkerSessionPlacementRecord, { state: "active" }>;
  const reclaim = async (
    placement: ActivePlacement,
    profileId: string,
    suspendAfter: string | undefined,
    signal?: AbortSignal,
    cron?: { sessionKey: string; storePath: string },
  ) => {
    try {
      const request = {
        sessionId: placement.sessionId,
        sessionKey: placement.sessionKey,
        agentId: placement.agentId,
      };
      const hasSessionWork = await getSessionWorkAdmissionCheck?.(
        cron ? { ...request, sessionKey: cron.sessionKey } : request,
        signal,
      );
      if (signal?.aborted || options.isStopping?.()) {
        return;
      }
      let assertCronIdle: (() => void) | undefined;
      const assertCurrent = () => {
        assertCronIdle?.();
        const profile = options.getConfig().cloudWorkers?.profiles?.[profileId];
        if (
          !profile ||
          profile.suspendAfter !== suspendAfter ||
          (cron && options.isWorkspaceBusy?.(placement.environmentId)) ||
          options.hasDesktopSession?.(placement.environmentId, placement.activeOwnerEpoch) ||
          hasSessionWork?.()
        ) {
          throw new WorkerPlacementAutoSuspendBusyError();
        }
      };
      const beforeDrain = Object.assign(
        () => {
          if (signal?.aborted || options.isStopping?.()) {
            throw new WorkerPlacementAutoSuspendBusyError();
          }
          assertCurrent();
          const current = options.placements.get(placement.sessionId);
          if (
            current?.state !== "active" ||
            current.generation !== placement.generation ||
            current.environmentId !== placement.environmentId ||
            current.activeOwnerEpoch !== placement.activeOwnerEpoch ||
            current.updatedAtMs !== placement.updatedAtMs ||
            current.turnClaim
          ) {
            throw new WorkerPlacementAutoSuspendBusyError();
          }
        },
        { assertCurrent, retainedCron: cron },
      );
      if (cron) {
        beforeDrain();
        const { retireIdleCronRunPlacement } =
          await import("../../cron/run-continuation-cleanup.js");
        const idle = await retireIdleCronRunPlacement(
          cron,
          placement.sessionId,
          async (assertIdle) => {
            assertCronIdle = assertIdle;
            return true;
          },
          signal,
        );
        if (!idle) {
          return;
        }
        beforeDrain();
      }
      await options.dispatch.reclaim(request, undefined, beforeDrain);
      options.info(
        cron
          ? `reclaimed settled cron worker for ${placement.sessionKey}`
          : `auto-suspended ${placement.sessionKey} after ${suspendAfter} idle; wakes on next message`,
      );
    } catch (error) {
      if (signal?.aborted && error === signal.reason) {
        return;
      }
      if (error instanceof WorkerPlacementAutoSuspendBusyError) {
        return;
      }
      options.warn(
        `Worker auto-suspend failed (${placement.sessionKey}): ${formatErrorMessage(error)}`,
      );
    }
  };
  return {
    async reclaimRetainedCron(
      this: void,
      placement: ActivePlacement,
      evidence: { sessionKey: string; storePath: string },
      signal?: AbortSignal,
    ) {
      const environment = options.environments.get(placement.environmentId);
      const profile =
        environment && options.getConfig().cloudWorkers?.profiles?.[environment.profileId];
      if (
        !environment ||
        environment.retention ||
        !profile ||
        (profile.suspendAfter &&
          (placement.sessionKey === evidence.sessionKey ||
            Date.now() - placement.updatedAtMs < parseDurationMs(profile.suspendAfter))) ||
        signal?.aborted ||
        options.isStopping?.() ||
        options.hasDesktopSession?.(placement.environmentId, placement.activeOwnerEpoch) ||
        options.isWorkspaceBusy?.(placement.environmentId) ||
        options.isPlacementOperationInFlight?.(placement.sessionId)
      ) {
        return;
      }
      const projection = await options.placements.readProjection([placement.sessionId], {
        current: true,
      });
      if (
        projection.workspaceRecoveryPendingSessionIds.has(placement.sessionId) ||
        projection.moves.has(placement.sessionId) ||
        projection.pendingResults.has(placement.sessionId)
      ) {
        return;
      }
      await reclaim(placement, environment.profileId, profile.suspendAfter, signal, evidence);
    },
    async sweep(signal?: AbortSignal): Promise<void> {
      if (signal?.aborted || options.isStopping?.()) {
        return;
      }
      const profiles = options.getConfig().cloudWorkers?.profiles;
      if (!profiles || !Object.values(profiles).some((profile) => profile.suspendAfter)) {
        return;
      }
      await options.reportChanges(async () => {
        const candidates = await options.placements.readRecoveryCandidates();
        const projection = await options.placements.readProjection(
          candidates.map(({ sessionId }) => sessionId),
          { current: true },
        );

        for (const { sessionId } of candidates) {
          if (signal?.aborted || options.isStopping?.()) {
            return;
          }
          const placement = projection.placements.get(sessionId);
          if (placement?.state !== "active" || placement.turnClaim) {
            continue;
          }
          const environment = options.environments.get(placement.environmentId);
          const suspendAfter = environment && profiles[environment.profileId]?.suspendAfter;
          if (!environment || environment.retention || !suspendAfter) {
            continue;
          }
          if (Date.now() - placement.updatedAtMs < parseDurationMs(suspendAfter)) {
            continue;
          }
          if (
            projection.workspaceRecoveryPendingSessionIds.has(placement.sessionId) ||
            projection.moves.has(placement.sessionId) ||
            options.isPlacementOperationInFlight?.(placement.sessionId)
          ) {
            continue;
          }

          await reclaim(placement, environment.profileId, suspendAfter, signal);
        }
      });
    },
  };
}
