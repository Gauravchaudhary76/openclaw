import { composeSessionSourceAssertion } from "../../config/sessions/session-source-authority.js";
import type { SessionEntry } from "../../config/sessions/types.js";
import { createSubsystemLogger } from "../../logging/subsystem.js";
import { emitSessionLifecycleEvent } from "../../sessions/session-lifecycle-events.js";
import { captureAgentWorkspaceReadiness } from "../workspace-readiness.js";
import { worktreePathExists } from "./git.js";
import { captureWorktreeRegistryReadGuard, readRegistryWorktree } from "./registry-read.js";
import { retireMissingRegistryWorktree } from "./registry-retirement.js";
import { captureWorktreeRunEndContext } from "./run-end-lifecycle.js";
import {
  observeMissingSessionWorktree,
  type SessionWorktreeRecoveryTarget,
} from "./session-recovery.js";
import { SessionWorktreeUnavailableError } from "./session-unavailable-error.js";
import type { ManagedWorktreeRecord } from "./types.js";

const log = createSubsystemLogger("agents/worktrees");

export type SessionWorktreeAvailability =
  | "ready"
  | "removed-snapshot"
  | "removed-fresh"
  | "unavailable";

export type SessionWorktreeObservation = {
  record: ManagedWorktreeRecord | undefined;
  missing?: true;
  freshRestorable?: true;
  storageUnavailable?: true;
};

export function sessionWorktreeAvailability(
  observation: SessionWorktreeObservation | null | undefined,
  sessionKey?: string,
): SessionWorktreeAvailability | undefined {
  if (observation?.storageUnavailable) {
    return undefined;
  }
  const record = observation?.record;
  if (!record && sessionKey && captureAgentWorkspaceReadiness(sessionKey)?.isReady?.() === false) {
    return undefined;
  }
  if (record && record.removedAt === undefined && !observation?.missing) {
    return "ready";
  }
  if (record?.snapshotRef) {
    return "removed-snapshot";
  }
  if (record || observation?.freshRestorable) {
    return "removed-fresh";
  }
  return "unavailable";
}

export async function reconcileSessionWorktreeAvailability(
  record: ManagedWorktreeRecord | undefined,
  env: NodeJS.ProcessEnv,
  assertCurrent: () => void,
  recoveryTarget?: SessionWorktreeRecoveryTarget,
): Promise<SessionWorktreeObservation> {
  if (record && record.removedAt === undefined && !(await worktreePathExists(record.path))) {
    assertCurrent();
    const { hasLocalWorkspaceProjection } =
      await import("../../gateway/worker-environments/local-workspace-store.js");
    const protectedByProjection = await hasLocalWorkspaceProjection(record.id, env);
    assertCurrent();
    if (protectedByProjection) {
      return { record, missing: true };
    }
    const retirement = await retireMissingRegistryWorktree(env, record, Date.now(), assertCurrent);
    if (retirement.protection === "checkout-reappeared") {
      return { record: retirement.record };
    }
    return {
      record: retirement.record,
      missing: true,
      ...(retirement.protection === "storage-unavailable" ? { storageUnavailable: true } : {}),
    };
  }
  if (!record && recoveryTarget) {
    if (captureAgentWorkspaceReadiness(recoveryTarget.sessionKey)?.isReady?.() === false) {
      return { record: undefined };
    }
    try {
      return await observeMissingSessionWorktree(recoveryTarget, env, assertCurrent);
    } catch (error) {
      assertCurrent();
      log.warn("Could not recover the missing worktree record", {
        worktreeId: recoveryTarget.binding.id,
        error: String(error),
      });
      return { record: undefined };
    }
  }
  return { record };
}

export async function resolveSessionWorktree(params: {
  binding: NonNullable<SessionEntry["worktree"]>;
  label: string | undefined;
  sessionKey: string;
  createdAt?: number;
  updatedAt?: number;
  assertCurrent: () => void;
  turn?: boolean;
}) {
  const { binding, sessionKey } = params;
  const context = captureWorktreeRunEndContext(process.env);
  const accept = params.turn
    ? undefined
    : captureWorktreeRegistryReadGuard(context, "lifecycle", {
        id: binding.id,
        ownerKind: "session",
        ownerId: sessionKey,
      });
  let worktree = await readRegistryWorktree(context, binding.id);
  const initiallyMissing = !worktree;
  let assertOwner = accept?.(worktree);
  let assertCurrent = assertOwner
    ? composeSessionSourceAssertion([params.assertCurrent], (assertSource) => {
        assertSource();
        assertOwner?.();
      })
    : params.assertCurrent;
  assertCurrent();
  if (!worktree && params.turn) {
    const readiness = captureAgentWorkspaceReadiness(sessionKey);
    if (readiness?.isReady?.() === false) {
      readiness.assertCurrent();
      return undefined;
    }
  }
  if (
    worktree &&
    (worktree.ownerKind !== "session" ||
      worktree.ownerId !== sessionKey ||
      worktree.repoRoot !== binding.repoRoot ||
      worktree.branch !== binding.branch)
  ) {
    throw new Error("Session worktree owner changed");
  }
  const observation = await reconcileSessionWorktreeAvailability(
    worktree,
    context.environment,
    params.assertCurrent,
    {
      sessionKey,
      binding,
      createdAt: params.createdAt,
      updatedAt: params.updatedAt,
    },
  );
  worktree = observation.record;
  if (initiallyMissing && worktree && !params.turn) {
    assertOwner = captureWorktreeRegistryReadGuard(context, "lifecycle", worktree)(worktree);
    assertCurrent = composeSessionSourceAssertion([params.assertCurrent], (assertSource) => {
      assertSource();
      assertOwner?.();
    });
  }
  const availability = sessionWorktreeAvailability(observation);
  if (!worktree || availability !== "ready") {
    if (observation.missing && worktree?.removedAt === undefined) {
      emitSessionLifecycleEvent({ sessionKey, reason: "workspace" });
    }
    const reason = observation.storageUnavailable
      ? "storage-unavailable"
      : availability === "removed-snapshot" || availability === "removed-fresh"
        ? "restore-required"
        : "unavailable";
    log.warn("Session worktree unavailable", { worktreeId: binding.id, reason });
    throw new SessionWorktreeUnavailableError(reason, params.label);
  }
  return { worktree, assertCurrent, context };
}
