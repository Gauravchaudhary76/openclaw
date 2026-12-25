import fsSync from "node:fs";
import path from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { createEnteredGate } from "../agents/entered-gate.test-support.js";
import { resolveSessionStorePathCore } from "../config/sessions/paths.js";
import * as deliveryQueue from "../infra/session-delivery-queue-storage.js";
import { enqueueUnclaimedSessionDeliveryFixture } from "../infra/session-delivery-queue.test-helpers.js";
import * as lifecycle from "../sessions/session-controller.lifecycle.js";
import { captureOpenClawStateWorkerContext } from "../state/openclaw-state-worker-context.js";
import { requireNativeSqliteDatabase } from "../test-utils/native-sqlite.js";

const evidenceWarnSpy = vi.hoisted(() => vi.fn());
vi.mock("../logging/subsystem.js", async () => {
  const actual =
    await vi.importActual<typeof import("../logging/subsystem.js")>("../logging/subsystem.js");
  return {
    ...actual,
    createSubsystemLogger: (subsystem: string) => {
      const logger = actual.createSubsystemLogger(subsystem);
      return subsystem === "gateway/placement-session-evidence"
        ? { ...logger, warn: evidenceWarnSpy }
        : logger;
    },
  };
});
import { trackSqliteStatementExecutions } from "../../test/helpers/sqlite-statement-execution-counter.js";
import { createTempDirTracker } from "../../test/helpers/temp-dir.js";
import { resetConfigRuntimeState, setRuntimeConfigSnapshot } from "../config/config.js";
import * as sessionAccessor from "../config/sessions/session-accessor.js";
import { readSessionIdentityEvidenceInDatabase as readEvidence } from "../config/sessions/session-accessor.sqlite-entry-availability.js";
import type { OpenClawConfig } from "../config/types.openclaw.js";
import { readGatewayLockProcessNamespace } from "../infra/gateway-lock-payload.js";
import { acquireGatewayStateOwner } from "../infra/gateway-state-owner.js";
import * as registryListing from "../state/openclaw-agent-db-registry-listing.js";
import {
  closeOpenClawAgentDatabasesForTest,
  closeOpenClawAgentDatabasesAsync,
  openOpenClawAgentDatabase,
} from "../state/openclaw-agent-db.js";
import {
  closeOpenClawStateDatabaseForTest,
  closeOpenClawStateDatabaseAsync,
  openOpenClawStateDatabase,
} from "../state/openclaw-state-db.js";
import { resolveOpenClawStateSqlitePath } from "../state/openclaw-state-db.paths.js";
import { withEnvAsync } from "../test-utils/env.js";
import { observeMainThreadFs } from "../test-utils/main-thread-fs-spies.test-support.js";
import { observeMainThreadSql } from "../test-utils/main-thread-sql-spies.test-support.js";
import { createDesktopSessionRegistry } from "./desktop/session-registry.js";
import { createGatewayWorkerPlacementReclaimBarriers } from "./server-worker-placement-reclaim.js";
import { createWorkerPlacementSessionEvidenceResolver as createResolver } from "./server-worker-placement-session-evidence.js";
import {
  createWorkerWorkspaceRecoveryPreparer,
  loadWorkerPlacementSessionRuntimeModule,
} from "./server-worker-placement-session-target.js";
import * as sessionStoreKey from "./session-store-key.js";
import { REQUEST } from "./worker-environments/placement-dispatch-test-fixtures.js";
import { createHarness } from "./worker-environments/placement-dispatch-test-harness.js";
import { createWorkerPlacementIdleSweep } from "./worker-environments/placement-idle-sweep.js";
import type { WorkerSessionPlacementRecord } from "./worker-environments/placement-record.js";
import { createPlacementSessionRetirement } from "./worker-environments/placement-session-retirement.js";
import { createWorkerSessionPlacementStore } from "./worker-environments/placement-store.js";
import { localPlacement as createLocalPlacement } from "./worker-environments/placement-suite.test-support.js";
import { createWorkerWorkspaceOperationCoordinator } from "./worker-environments/workspace-operation-coordinator.js";

const tempDirs = createTempDirTracker();
afterEach(async () => {
  await closeOpenClawAgentDatabasesAsync();
  await closeOpenClawStateDatabaseAsync();
  closeOpenClawAgentDatabasesForTest();
  closeOpenClawStateDatabaseForTest();
  resetConfigRuntimeState();
  evidenceWarnSpy.mockClear();
  tempDirs.cleanup();
});

function localPlacement(
  sessionId: string,
  sessionKey: string,
  agentId = "main",
): Extract<WorkerSessionPlacementRecord, { state: "local" }> {
  return { ...createLocalPlacement(sessionId), sessionKey, agentId };
}

async function resolvePlacementEvidence(placement: WorkerSessionPlacementRecord) {
  const resolve = await createResolver([placement]);
  return resolve(placement);
}

function withEvidenceState(run: (stateDir: string) => Promise<void>) {
  const stateDir = tempDirs.make("openclaw-placement-evidence-");
  return withEnvAsync({ OPENCLAW_STATE_DIR: stateDir }, () => run(stateDir));
}

function configureStore(store: string, agents?: OpenClawConfig["agents"]) {
  const cfg: OpenClawConfig = { session: { store }, ...(agents ? { agents } : {}) };
  setRuntimeConfigSnapshot(cfg, cfg);
}

function writeSession(
  identity: Parameters<typeof sessionAccessor.upsertSessionEntryCore>[0] & { sessionId: string },
  entry: Partial<Parameters<typeof sessionAccessor.upsertSessionEntryCore>[1]> = {},
) {
  return sessionAccessor.upsertSessionEntryCore(identity, {
    sessionId: identity.sessionId,
    updatedAt: 1,
    ...entry,
  });
}

function mixedSubjects() {
  return [
    localPlacement("disk", "agent:main:disk"),
    localPlacement("private", "agent:main:dashboard:incognito-current"),
    localPlacement("missing", "agent:main:dashboard:incognito-missing"),
  ] as const;
}

describe("worker placement session evidence", () => {
  it.each([
    { count: 12, prompt: "saved prompt ".repeat(16_384) },
    { count: 401, prompt: "" },
  ])(
    "reads bounded metadata without duplicating exact-current payloads for $count placements",
    ({ count, prompt }) =>
      withEvidenceState(async () => {
        setRuntimeConfigSnapshot({});
        const placements = Array.from({ length: count }, (_, index) =>
          localPlacement(`exact-current-${index}`, `agent:main:exact-current-${index}`),
        );
        for (const placement of placements) {
          await writeSession(placement, { skillsSnapshot: { prompt, skills: [] } });
        }
        const database = openOpenClawAgentDatabase({ agentId: "main" });
        readEvidence(database, placements);
        const statements = trackSqliteStatementExecutions(
          requireNativeSqliteDatabase(database.db),
          ["exact", "fallback"],
          (sql) => {
            const normalized = sql.toLowerCase().replaceAll(/\s+/g, " ");
            if (!normalized.includes('from "session_nodes"')) {
              return null;
            }
            if (normalized.includes('where "session_key" in')) {
              return "exact";
            }
            return normalized.includes('where "current_session_id" in') ? "fallback" : null;
          },
        );
        try {
          expect(readEvidence(database, placements).map((row) => row.status)).toEqual(
            placements.map(() => "current"),
          );
          expect(statements.rowCounts.exact).toBe(count);
          expect(statements.textBytes.exact).toBeLessThan(count * 512);
          expect(statements.textBytes.fallback, JSON.stringify(statements)).toBeLessThan(16_384);
        } finally {
          statements.restore();
        }
      }),
  );

  it.each([undefined, "1m"])(
    "reclaims a rolled-over base placement through the Gateway barriers without draining its successor (suspendAfter: %s)",
    (suspendAfter) =>
      withEvidenceState(async (stateDir) => {
        setRuntimeConfigSnapshot({});
        const base = { ...REQUEST, sessionKey: "agent:main:cron:job" };
        const run = { ...base, sessionKey: `${base.sessionKey}:run:${base.sessionId}` };
        const successor = { ...base, sessionId: "later" };
        await writeSession(run, {
          worktree: { id: "old-tree", branch: "test", repoRoot: stateDir },
          cronRunContinuation: { lifecycleRevision: "rev", phase: "ready", basePersisted: true },
        });
        await writeSession(successor);
        const database = openOpenClawStateDatabase();
        const startedAt = Date.now();
        const placements = createWorkerSessionPlacementStore({ database, now: () => startedAt });
        const cancel = vi.fn<
          Parameters<typeof createGatewayWorkerPlacementReclaimBarriers>[0]["cancelSessionWork"]
        >(async () => {});
        const warn = vi.fn();
        const runtime = await loadWorkerPlacementSessionRuntimeModule();
        const loadSessionRuntime = async () => ({
          ...runtime,
          managedWorktrees: {
            findLiveByOwner: async () => ({
              id: "old-tree",
              ownerId: run.sessionKey,
              path: stateDir,
            }),
          },
        });
        const barriers = createGatewayWorkerPlacementReclaimBarriers({
          placements,
          loadSessionRuntime,
          cancelSessionWork: cancel,
          revokeSessionAuthority: vi.fn(),
        });
        const withPreparedRecovery = createWorkerWorkspaceRecoveryPreparer({
          loadSessionRuntime,
          getConfig: () => ({}),
        });
        const harness = await createHarness(database, placements, {
          workspacePath: stateDir,
          ...barriers,
          withPreparedRecovery,
        });
        const active = await harness.service.dispatch(base);
        const evidence = await resolvePlacementEvidence(active);
        expect(evidence).toMatchObject({
          kind: "retained-cron",
          sessionKey: run.sessionKey,
        });
        const idle = createWorkerPlacementIdleSweep({
          placements,
          environments: harness.environments,
          dispatch: harness.service,
          loadSessionRuntime: loadWorkerPlacementSessionRuntimeModule,
          reportChanges: (operation) => operation(),
          getConfig: () => ({
            cloudWorkers: { profiles: { [REQUEST.profileId]: { provider: "fake", suspendAfter } } },
          }),
          info: vi.fn(),
          warn,
        });
        const retirement = createPlacementSessionRetirement({
          placements,
          environments: harness.environments,
          forceDestroyEnvironment: vi.fn(),
          createSessionEvidenceResolver: createResolver,
          reportChanges: (operation) => operation(),
          warn,
          reclaimRetainedCron: idle.reclaimRetainedCron,
        });
        if (suspendAfter) {
          await retirement.reconcile();
          expect(cancel).not.toHaveBeenCalled();
          expect((await placements.getAsync(base.sessionId))?.state).toBe("active");
        }
        using clock = vi.spyOn(Date, "now");
        clock.mockReturnValue(startedAt + 60_001);
        if (typeof evidence !== "object" || active.state !== "active") {
          throw new Error("Expected active retained cron");
        }
        const wrongStore = path.join(stateDir, "wrong.sqlite");
        await expect(
          withPreparedRecovery(
            { ...run, expectedStorePath: wrongStore },
            () => {},
            async () => {},
          ),
        ).rejects.toThrow("changed before workspace recovery");
        await idle.reclaimRetainedCron(active, {
          ...evidence,
          storePath: wrongStore,
        });
        expect(cancel).not.toHaveBeenCalled();
        expect((await placements.getAsync(base.sessionId))?.state).toBe("active");
        warn.mockClear();
        await retirement.reconcile();
        expect(warn).not.toHaveBeenCalled();
        expect(await placements.getAsync(base.sessionId)).toMatchObject({
          state: "reclaimed",
          sessionKey: base.sessionKey,
        });
        const saved = harness.log.indexOf("workspace:reconcile");
        expect(saved).toBeGreaterThanOrEqual(0);
        expect(harness.log.indexOf("teardown:destroy")).toBeGreaterThan(saved);
        expect(cancel).toHaveBeenCalled();
        for (const call of cancel.mock.calls) {
          expect(call[0]).toMatchObject({
            sessionId: run.sessionId,
            sessionKeys: expect.arrayContaining([run.sessionKey]),
          });
          expect(call[0].sessionKeys).not.toContain(base.sessionKey);
        }
        expect(sessionAccessor.loadSessionEntry(base)?.sessionId).toBe(successor.sessionId);
        expect(sessionAccessor.loadSessionEntry(run)?.sessionId).toBe(run.sessionId);
      }),
  );

  it("saves a settled cron workspace after desktop use without profile suspension", () =>
    withEvidenceState(async (stateDir) => {
      setRuntimeConfigSnapshot({});
      const run = { ...REQUEST, sessionKey: `agent:main:cron:job:run:${REQUEST.sessionId}` };
      await writeSession(run, {
        cronRunContinuation: { lifecycleRevision: "rev", phase: "ready", basePersisted: true },
      });
      const database = openOpenClawStateDatabase();
      const placements = createWorkerSessionPlacementStore({ database, now: () => 1000 });
      const workspaceOperations = createWorkerWorkspaceOperationCoordinator();
      const harness = await createHarness(database, placements, {
        workspacePath: stateDir,
        workspaceOperations,
      });
      const active = await harness.service.dispatch(run);
      const desktop = createDesktopSessionRegistry();
      const warn = vi.fn();
      const idle = createWorkerPlacementIdleSweep({
        placements,
        environments: harness.environments,
        hasDesktopSession: desktop.hasSession,
        isWorkspaceBusy: workspaceOperations.isBusy,
        dispatch: harness.service,
        reportChanges: (operation) => operation(),
        getConfig: () => ({
          cloudWorkers: { profiles: { [REQUEST.profileId]: { provider: "fake" } } },
        }),
        info: vi.fn(),
        warn,
      });
      const destroy = vi.fn();
      const retirement = createPlacementSessionRetirement({
        placements,
        environments: harness.environments,
        forceDestroyEnvironment: destroy,
        createSessionEvidenceResolver: createResolver,
        reportChanges: (operation) => operation(),
        warn,
        reclaimRetainedCron: idle.reclaimRetainedCron,
      });
      await desktop.activate({
        sourceKey: active.environmentId,
        ownerEpoch: active.activeOwnerEpoch,
      });
      try {
        using reads = vi.spyOn(deliveryQueue, "loadPendingSessionDeliveries");
        await retirement.reconcile();
        await idle.sweep();
        expect(reads).not.toHaveBeenCalled();
        expect((await placements.getAsync(run.sessionId))?.state).toBe("active");
        await desktop.stopAll();
        const gate = createEnteredGate();
        const holding = workspaceOperations.run(active.environmentId, gate.wait);
        try {
          await gate.entered;
          await retirement.reconcile();
          expect(reads).not.toHaveBeenCalled();
          expect((await placements.getAsync(run.sessionId))?.state).toBe("active");
        } finally {
          gate.release();
          await holding;
        }
        const context = captureOpenClawStateWorkerContext();
        const delivery = await enqueueUnclaimedSessionDeliveryFixture(
          { kind: "systemEvent", sessionKey: run.sessionKey, text: "resume" },
          context,
        );
        await retirement.reconcile();
        expect((await placements.getAsync(run.sessionId))?.state).toBe("active");
        await deliveryQueue.completeSessionDelivery(delivery, context);
        await retirement.reconcile();
        await idle.sweep();
        expect(warn).not.toHaveBeenCalled();
        expect(destroy).not.toHaveBeenCalled();
        expect((await placements.getAsync(run.sessionId))?.state).toBe("reclaimed");
        expect(harness.log).toEqual(
          expect.arrayContaining([
            "workspace:reconcile",
            "teardown:destroy",
            "placement:reclaimed",
          ]),
        );
        expect(sessionAccessor.loadSessionEntry(run)?.sessionId).toBe(run.sessionId);
      } finally {
        await desktop.stopAll();
      }
    }));

  it.each([false, true])(
    "leaves an attached retained cron worker to idle reclaim (workspace busy: %s)",
    (busy) =>
      withEvidenceState(async (stateDir) => {
        setRuntimeConfigSnapshot({});
        const run = { ...REQUEST, sessionKey: `agent:main:cron:job:run:${REQUEST.sessionId}` };
        await writeSession(run, {
          cronRunContinuation: { lifecycleRevision: "rev", phase: "ready", basePersisted: true },
        });
        const database = openOpenClawStateDatabase();
        const placements = createWorkerSessionPlacementStore({ database, now: () => 1000 });
        const workspaceOperations = createWorkerWorkspaceOperationCoordinator();
        const harness = await createHarness(database, placements, {
          workspaceOperations,
          workspacePath: stateDir,
        });
        const active = await harness.service.dispatch(run);
        expect(await resolvePlacementEvidence(active)).toMatchObject({
          kind: "retained-cron",
          sessionKey: run.sessionKey,
        });
        const desktop = createDesktopSessionRegistry();
        await desktop.activate({
          sourceKey: active.environmentId,
          ownerEpoch: active.activeOwnerEpoch,
        });
        const gate = createEnteredGate();
        const holding = busy ? workspaceOperations.run(active.environmentId, gate.wait) : undefined;
        if (holding) {
          await gate.entered;
        }
        const attempted = Promise.withResolvers<void>();
        const destroy = vi.fn(
          (...args: Parameters<typeof harness.service.forceDestroyEnvironment>) => {
            attempted.resolve();
            return harness.service.forceDestroyEnvironment(...args);
          },
        );
        const retirement = createPlacementSessionRetirement({
          placements,
          environments: harness.environments,
          forceDestroyEnvironment: destroy,
          createSessionEvidenceResolver: createResolver,
          reportChanges: (operation) => operation(),
          warn: vi.fn(),
        });
        const abort = new AbortController();
        using reads = vi.spyOn(deliveryQueue, "loadPendingSessionDeliveries");
        const reconciling = retirement.reconcile(abort.signal);
        try {
          if (busy) {
            await Promise.race([attempted.promise, reconciling]);
            abort.abort();
            expect(
              await Promise.race([
                reconciling.then(() => "settled"),
                new Promise<string>((resolve) => {
                  setImmediate(() => resolve("blocked"));
                }),
              ]),
            ).toBe("settled");
          }
          await reconciling;
          expect(destroy).not.toHaveBeenCalled();
          expect(reads).not.toHaveBeenCalled();
          expect((await placements.getAsync(run.sessionId))?.state).toBe("active");
        } finally {
          gate.release();
          await Promise.all([holding, reconciling]);
          await desktop.stopAll();
        }
      }),
  );

  it("withdraws queued cron retirement on drain without waiting for the active mutation", () =>
    withEvidenceState(async () => {
      setRuntimeConfigSnapshot({});
      const run = localPlacement("old", "agent:main:cron:job:run:old");
      const active = createEnteredGate();
      const original = lifecycle.runSessionMutation;
      const holding = original({
        scope: resolveSessionStorePathCore(undefined, { agentId: "main" }),
        identities: [run.sessionKey, run.sessionId],
        diagnosticLabel: "cron-cleanup",
        run: active.wait,
      });
      await active.entered;
      const abort = new AbortController();
      const queued = Promise.withResolvers<void>();
      using admission = vi
        .spyOn(lifecycle, "runSessionMutation")
        .mockImplementationOnce((params) => {
          const result = original(params);
          queued.resolve();
          return result;
        });
      const placements = createWorkerSessionPlacementStore({
        database: openOpenClawStateDatabase(),
        now: () => 1000,
      });
      await placements.startDispatch({
        agentId: run.agentId,
        sessionKey: run.sessionKey,
        sessionId: run.sessionId,
      });
      const destroy = vi.fn();
      const retirement = createPlacementSessionRetirement({
        placements,
        environments: { get: () => undefined },
        forceDestroyEnvironment: destroy,
        createSessionEvidenceResolver: async () => async () => ({
          kind: "retained-cron",
          sessionKey: run.sessionKey,
          storePath: resolveSessionStorePathCore(undefined, { agentId: "main" }),
        }),
        reportChanges: (operation) => operation(),
        warn: vi.fn(),
      });
      const reconciling = retirement.reconcile(abort.signal);
      try {
        await queued.promise;
        expect(admission).toHaveBeenCalledOnce();
        abort.abort();
        const result = await Promise.race([
          reconciling.then(() => "withdrawn"),
          new Promise<string>((resolve) => {
            setImmediate(() => resolve("blocked"));
          }),
        ]);
        expect(result).toBe("withdrawn");
        expect(await placements.getAsync(run.sessionId)).toMatchObject({ state: "requested" });
        expect(destroy).not.toHaveBeenCalled();
      } finally {
        active.release();
        await Promise.all([holding, reconciling]);
      }
    }));

  it("does not treat an unreadable cron base as a removed job", () =>
    withEvidenceState(async () => {
      setRuntimeConfigSnapshot({});
      const base = localPlacement("old", "agent:main:cron:job");
      const run = localPlacement("old", `${base.sessionKey}:run:old`);
      await writeSession(base);
      await writeSession(run, {
        cronRunContinuation: { lifecycleRevision: "rev", phase: "ready", basePersisted: true },
      });
      const { db } = openOpenClawAgentDatabase({ agentId: "main" });
      db.prepare(
        "UPDATE session_nodes SET entry_json = ?, entry_valid = 0 WHERE session_key = ?",
      ).run("{", base.sessionKey);
      const absent = localPlacement("absent", "agent:main:dashboard:absent");
      const healthy = localPlacement("done", "agent:main:cron:healthy:run:done");
      await writeSession(healthy, {
        cronRunContinuation: { lifecycleRevision: "rev", phase: "ready", basePersisted: true },
      });
      const resolve = await createResolver([run, absent, healthy]);
      expect(await resolve(run)).toBe("unknown");
      expect(await resolve(absent)).toBe("absent");
      expect(await resolve(healthy)).toMatchObject({
        kind: "retained-cron",
        sessionKey: healthy.sessionKey,
      });
    }));

  it.each([false, true])(
    "retires an idle retained run after its job base is removed (store changed: %s)",
    (changed) =>
      withEvidenceState(async (stateDir) => {
        setRuntimeConfigSnapshot({});
        const run = localPlacement("old", "agent:main:cron:job:run:old");
        const child = localPlacement("child", "agent:main:dashboard:open");
        await writeSession(run, {
          cronRunContinuation: { lifecycleRevision: "rev", phase: "ready", basePersisted: true },
        });
        await writeSession(child, { spawnedBy: run.sessionKey, parentSessionId: run.sessionId });
        if (changed) {
          configureStore(
            path.join(stateDir, "custom", "agents", "{agentId}", "sessions", "sessions.json"),
          );
        }
        expect(await resolvePlacementEvidence(run)).toMatchObject({
          kind: "retained-cron",
          sessionKey: run.sessionKey,
        });
        const placements = createWorkerSessionPlacementStore({
          database: openOpenClawStateDatabase(),
          now: () => 1000,
        });
        await placements.startDispatch({
          agentId: run.agentId,
          sessionKey: run.sessionKey,
          sessionId: run.sessionId,
        });
        const retirement = createPlacementSessionRetirement({
          placements,
          environments: { get: () => undefined },
          forceDestroyEnvironment: vi.fn(),
          createSessionEvidenceResolver: createResolver,
          reportChanges: (operation) => operation(),
          warn: vi.fn(),
        });
        await retirement.reconcile();
        expect(await placements.getAsync(run.sessionId)).toBeUndefined();
        expect(sessionAccessor.loadSessionEntry(run)?.sessionId).toBe("old");
        expect(sessionAccessor.loadSessionEntry(child)?.spawnedBy).toBe(run.sessionKey);
      }),
  );

  it("retires a settled cron placement after rollover without deleting its lineage", () =>
    withEvidenceState(async () => {
      setRuntimeConfigSnapshot({});
      const base = localPlacement("old", "agent:main:cron:job");
      const run = localPlacement("old", `${base.sessionKey}:run:old`);
      const continuation = { lifecycleRevision: "rev", basePersisted: true };
      await writeSession(base);
      await writeSession(run, { cronRunContinuation: { ...continuation, phase: "ready" } });
      expect(await resolvePlacementEvidence(run)).toBe("current");
      await writeSession({ ...base, sessionId: "next" });
      const resolve = await createResolver([base, run]);
      const retained = {
        kind: "retained-cron",
        sessionKey: run.sessionKey,
        storePath: resolveSessionStorePathCore(undefined, { agentId: "main" }),
      };
      expect(await resolve(run)).toEqual(retained);
      expect(await resolve(base)).toEqual(retained);
      const placements = createWorkerSessionPlacementStore({
        database: openOpenClawStateDatabase(),
        now: () => 1000,
      });
      const claim = await placements.claimTurn({
        agentId: run.agentId,
        sessionId: run.sessionId,
        sessionKey: run.sessionKey,
        owner: { kind: "local" },
        claimId: "claimed",
        runId: "work",
      });
      await placements.startDispatch({
        agentId: run.agentId,
        sessionKey: run.sessionKey,
        sessionId: run.sessionId,
      });
      const retirement = createPlacementSessionRetirement({
        placements,
        environments: { get: () => undefined },
        forceDestroyEnvironment: vi.fn(),
        createSessionEvidenceResolver: createResolver,
        reportChanges: (operation) => operation(),
        warn: vi.fn(),
      });
      await retirement.reconcile();
      expect(placements.get(run.sessionId)?.turnClaim?.claimId).toBe(claim.claimId);
      const context = captureOpenClawStateWorkerContext();
      const delivery = await enqueueUnclaimedSessionDeliveryFixture(
        { kind: "systemEvent", sessionKey: run.sessionKey, text: "resume" },
        context,
      );
      await placements.releaseTurn(claim);
      await retirement.reconcile();
      expect(placements.get(run.sessionId)?.sessionId).toBe(run.sessionId);
      expect(sessionAccessor.loadSessionEntry(run)?.sessionId).toBe("old");
      await deliveryQueue.completeSessionDelivery(delivery, context);
      await retirement.reconcile();
      expect(placements.get(run.sessionId)).toBeUndefined();
      expect(sessionAccessor.loadSessionEntry(run)?.sessionId).toBe("old");
      await writeSession(run, {
        cronRunContinuation: { ...continuation, phase: "continuing", ownerRunId: "active" },
      });
      expect(await resolvePlacementEvidence(run)).toBe("current");
    }));

  it("retires absent ownerless placements while retaining valid, unreadable, and claimed sessions", () =>
    withEvidenceState(async () => {
      setRuntimeConfigSnapshot({});
      const placements = createWorkerSessionPlacementStore({
        database: openOpenClawStateDatabase(),
        now: () => 1_000,
      });
      const identities = ["current", "unreadable", "absent", "claimed"].map((kind) => ({
        agentId: "main",
        sessionId: `session-${kind}`,
        sessionKey: `agent:main:${kind}`,
      }));
      const claim = await placements.claimTurn({
        ...identities[3]!,
        owner: { kind: "local" },
        claimId: "live-claim",
        runId: "live-run",
      });
      const requested: WorkerSessionPlacementRecord[] = [];
      for (const identity of identities) {
        requested.push(await placements.startDispatch(identity));
      }
      for (const identity of identities.slice(0, 2)) {
        await writeSession(identity);
      }
      const database = openOpenClawAgentDatabase({ agentId: "main" });
      expect(readEvidence(database, identities.slice(0, 2)).map((row) => row.status)).toEqual([
        "current",
        "current",
      ]);
      database.db
        .prepare("UPDATE session_nodes SET entry_json = ?, entry_valid = 0 WHERE session_key = ?")
        .run("{", identities[1]!.sessionKey);
      const forceDestroyEnvironment = vi.fn();
      const retirement = createPlacementSessionRetirement({
        placements,
        environments: { get: () => undefined },
        forceDestroyEnvironment,
        createSessionEvidenceResolver: createResolver,
        reportChanges: (operation) => operation(),
        warn: vi.fn(),
      });

      await retirement.reconcile();

      expect(placements.get(identities[0]!.sessionId)).toEqual(requested[0]);
      expect(placements.get(identities[1]!.sessionId)).toEqual(requested[1]);
      expect(placements.get(identities[2]!.sessionId)).toBeUndefined();
      expect(placements.get(identities[3]!.sessionId)).toMatchObject({
        state: "requested",
        generation: requested[3]!.generation,
        turnClaim: { owner: "local", claimId: claim.claimId, runId: claim.runId },
      });
      expect(forceDestroyEnvironment).not.toHaveBeenCalled();
    }));

  it("keeps ordinary database discovery failures independent from incognito evidence", () =>
    withEvidenceState(async (stateDir) => {
      const placements = mixedSubjects();
      const store = path.join(stateDir, "unreadable.sqlite");
      fsSync.mkdirSync(store);
      configureStore(store);
      await writeSession(placements[1]);
      const resolve = await createResolver(placements);
      await expect(Promise.all(placements.map(resolve))).resolves.toEqual([
        "unknown",
        "current",
        "absent",
      ]);
    }));

  it.each(["ops", "main"])(
    "resolves a migrated default-main placement persisted under %s",
    (agentId) =>
      withEvidenceState(async (stateDir) => {
        configureStore(path.join(stateDir, "agents", "{agentId}", "sessions", "sessions.json"), {
          entries: { ops: {} },
        });
        const placement = localPlacement("session-canonical-main", "agent:main:main", "ops");
        await writeSession({
          agentId,
          sessionKey: `agent:${agentId}:main`,
          sessionId: placement.sessionId,
        });
        await expect(resolvePlacementEvidence(placement)).resolves.toBe("current");
      }),
  );

  it("preserves placement evidence when the registry is unreadable", () =>
    withEvidenceState(async (stateDir) => {
      fsSync.mkdirSync(path.join(stateDir, "state", "openclaw.sqlite"), { recursive: true });
      setRuntimeConfigSnapshot({});
      await expect(
        resolvePlacementEvidence(
          localPlacement("session-missing", "agent:retired:missing", "retired"),
        ),
      ).resolves.toBe("unknown");
    }));

  it("preserves registry failure boundaries for fixed sessions", () =>
    withEvidenceState(async (stateDir) => {
      const storePath = path.join(stateDir, "fixed", "shared.json");
      configureStore(storePath, { entries: { main: {} } });
      const requested = mixedSubjects();
      const [disk, incognito] = requested;
      await writeSession({ ...disk, storePath });
      await writeSession(incognito);
      const read = vi.fn(async () => ({
        result: { status: "unavailable" as const },
        assertCurrent() {},
        followRegistration() {
          throw new Error("Unavailable placement registry reads cannot follow registration");
        },
      }));
      const prepareRegistry = registryListing.prepareOpenClawAgentDatabaseRegistrySnapshotRead;
      const registry = vi
        .spyOn(registryListing, "prepareOpenClawAgentDatabaseRegistrySnapshotRead")
        .mockImplementation((...args) => ({
          ...prepareRegistry(...args),
          read,
          assertCurrent() {},
        }));
      try {
        const resolve = await createResolver(requested);
        expect(await Promise.all(requested.map(resolve))).toEqual(["unknown", "current", "absent"]);
        expect(read).toHaveBeenCalledOnce();
      } finally {
        registry.mockRestore();
      }
    }));

  it("keeps strict fresh admission for a migration-invalid session database", () =>
    withEvidenceState(async () => {
      setRuntimeConfigSnapshot({});
      const current = localPlacement("current", "agent:main:current");
      await writeSession(current);
      const database = openOpenClawAgentDatabase({ agentId: "main" });
      database.db.exec("PRAGMA user_version = 999;");
      closeOpenClawAgentDatabasesForTest();
      const resolve = await createResolver([current]);
      expect(await resolve(current)).toBe("unknown");
    }));

  it("warns instead of silently swallowing resolver pipeline failures", () =>
    withEvidenceState(async (stateDir) => {
      configureStore(path.join(stateDir, "fixed", "shared.json"));
      const prepareRegistry = registryListing.prepareOpenClawAgentDatabaseRegistrySnapshotRead;
      const registry = vi
        .spyOn(registryListing, "prepareOpenClawAgentDatabaseRegistrySnapshotRead")
        .mockImplementationOnce((...args) => ({
          ...prepareRegistry(...args),
          assertCurrent() {},
          read: async () => {
            throw new Error("evidence pipeline exploded");
          },
        }));
      const placement = localPlacement(
        "session-pipeline-failure",
        "agent:retired:pipeline-failure",
        "retired",
      );

      await expect(resolvePlacementEvidence(placement)).resolves.toBe("unknown");
      expect(evidenceWarnSpy).toHaveBeenCalledOnce();
      expect(evidenceWarnSpy).toHaveBeenCalledWith(
        expect.stringContaining("session evidence resolution failed"),
        { error: expect.objectContaining({ message: "evidence pipeline exploded" }) },
      );
      registry.mockRestore();
    }));

  it.each(["cold", "warm"] as const)(
    "resolves a %s multi-agent disk batch without caller-thread SQLite",
    (mode) =>
      withEvidenceState(async (stateDir) => {
        const gateway = acquireGatewayStateOwner({
          databasePath: resolveOpenClawStateSqlitePath(),
          payload: {
            pid: process.pid,
            createdAt: new Date().toISOString(),
            configPath: path.join(stateDir, "openclaw.json"),
            role: "gateway",
            processNamespace: readGatewayLockProcessNamespace(),
          },
        });
        try {
          setRuntimeConfigSnapshot({});
          const placements = Array.from({ length: 20 }, (_, index) => {
            const agentId = index % 2 === 0 ? "main" : "ops";
            const sessionId = `session-${index}`;
            const sessionKey = `agent:${agentId}:placement-${index}`;
            return localPlacement(sessionId, sessionKey, agentId);
          });
          for (const placement of placements) {
            await writeSession(placement);
          }
          await closeOpenClawAgentDatabasesAsync();
          if (mode === "warm") {
            const databases = new Map(
              ["main", "ops"].map((agentId) => [agentId, openOpenClawAgentDatabase({ agentId })]),
            );
            expect(
              sessionAccessor
                .readSessionIdentityEvidenceBatch(
                  placements.map((placement) => ({
                    ...placement,
                    storePath: databases.get(placement.agentId)!.path,
                  })),
                )
                .map((row) => row.status),
            ).toEqual(placements.map(() => "current"));
          }

          registryListing.invalidateRegisteredAgentDatabasesMemo({ env: process.env });
          const resolveOwner = vi.spyOn(sessionStoreKey, "resolveSessionStoreAgentId");
          const observation = observeMainThreadSql();
          try {
            observation.calibrate();
            using filesystem = observeMainThreadFs();
            const resolve = await createResolver(placements);
            await expect(Promise.all(placements.map(resolve))).resolves.toEqual(
              placements.map(() => "current"),
            );
            observation.expectIdle();
            expect(filesystem.calls()).toEqual({});
            expect(resolveOwner).not.toHaveBeenCalled();
          } finally {
            resolveOwner.mockRestore();
            observation.restore();
          }
        } finally {
          try {
            await closeOpenClawAgentDatabasesAsync();
          } finally {
            gateway.release();
          }
        }
      }),
  );
});
