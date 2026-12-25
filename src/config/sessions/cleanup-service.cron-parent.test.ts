import path from "node:path";
import { afterEach, expect, it, vi } from "vitest";
import {
  type OpenClawTestState,
  withOpenClawTestState,
} from "../../test-utils/openclaw-test-state.js";
import { clearRuntimeConfigSnapshot, setRuntimeConfigSnapshot } from "../runtime-snapshot.js";
import { runSessionsCleanup } from "./cleanup-service.js";
import {
  type SessionAccessScope,
  deleteSessionEntryLifecycle,
  loadSessionEntry,
  patchSessionEntryCore,
  replaceSessionEntry,
  upsertSessionEntryCore,
} from "./session-accessor.js";
import { observeSessionMaintenanceCompletion } from "./session-accessor.sqlite-maintenance-completion.test-support.js";
import * as children from "./session-entry-children-read.js";
import { resolveSqliteTargetFromSessionStorePath } from "./session-sqlite-target.js";
import * as targets from "./targets-runtime.js";
import type { SessionEntry } from "./types.js";

const day = 86_400_000;
afterEach(() => {
  vi.restoreAllMocks();
  clearRuntimeConfigSnapshot();
});

function seed(scope: SessionAccessScope, entry: SessionEntry) {
  return patchSessionEntryCore(scope, () => entry, {
    fallbackEntry: entry,
    replaceEntry: true,
    skipMaintenance: true,
  });
}

async function setup(
  state: OpenClawTestState,
  pressure: "age" | "cap" | "read failure",
  mode: "warn" | "enforce",
) {
  const cfg = {
    agents: { entries: { main: {}, research: {} }, ownership: "explicit" as const },
    session: {
      maintenance: {
        mode,
        pruneAfter: "30d",
        maxEntries: pressure === "cap" ? 1 : 5000,
        maxDiskBytes: false as const,
      },
    },
  };
  setRuntimeConfigSnapshot(cfg, cfg);
  const main = {
    agentId: "main",
    storePath: path.join(state.sessionsDir("main"), "sessions.json"),
  };
  const parent = { ...main, sessionKey: "agent:main:cron:check:run:old" };
  const child = { agentId: "research", sessionKey: "agent:research:dashboard:open" };
  const sibling = {
    ...main,
    sessionKey:
      pressure === "read failure" ? "agent:main:hook:unused" : "agent:main:cron:check:run:unused",
  };
  const now = Date.now();
  const updatedAt = now - (pressure === "cap" ? 2 : 31) * day;
  await seed(parent, { sessionId: "old", updatedAt });
  await seed(child, {
    sessionId: "open",
    updatedAt: now - day,
    spawnedBy: parent.sessionKey,
    parentSessionId: "old",
  });
  await seed(sibling, { sessionId: "unused", updatedAt: updatedAt - 1 });
  return { cfg, main, parent, child, sibling, now };
}

it.each(["age", "cap", "read failure"] as const)(
  "keeps an exact cron parent across agents during cleanup: %s",
  (pressure) =>
    withOpenClawTestState({ scenario: "minimal" }, async (state) => {
      const { cfg, main, parent, child, sibling, now } = await setup(state, pressure, "warn");
      await replaceSessionEntry(
        { ...main, sessionKey: "agent:main:main" },
        { sessionId: "main", updatedAt: now },
      );
      const lookup = vi.spyOn(children, "listSessionChildEntriesReadOnly");
      if (pressure === "read failure") {
        lookup.mockRejectedValue(new Error("unavailable children"));
      }
      const run = (dryRun = false) =>
        runSessionsCleanup({ cfg, opts: { enforce: true, dryRun }, targets: [main] });
      const preview = (await run(true)).previewResults[0];
      await run();
      expect(loadSessionEntry(parent)?.sessionId).toBe("old");
      expect(loadSessionEntry(child)?.spawnedBy).toBe(parent.sessionKey);
      expect(loadSessionEntry(sibling)).toBeUndefined();
      expect(pressure === "cap" ? preview?.cappedKeys : preview?.staleKeys).toEqual(
        new Set([sibling.sessionKey]),
      );
      expect(lookup).toHaveBeenCalled();
      lookup.mockRestore();
      if (pressure === "read failure") {
        await deleteSessionEntryLifecycle({
          agentId: child.agentId,
          storePath: path.join(state.sessionsDir(child.agentId), "sessions.json"),
          target: { canonicalKey: child.sessionKey, storeKeys: [child.sessionKey] },
          archiveTranscript: false,
        });
        expect(loadSessionEntry(child)).toBeUndefined();
      } else {
        await replaceSessionEntry(child, { ...loadSessionEntry(child)!, archivedAt: now });
      }
      const retry = (await run(true)).previewResults[0];
      expect(pressure === "cap" ? retry?.cappedKeys : retry?.staleKeys).toEqual(
        new Set([parent.sessionKey]),
      );
      await run();
      expect(loadSessionEntry(parent)).toBeUndefined();
    }),
);

it("does not discover child stores without an exact cron removal candidate", () =>
  withOpenClawTestState({ scenario: "minimal" }, async (state) => {
    const cfg = {
      session: {
        maintenance: { mode: "warn" as const, pruneAfter: "30d", maxDiskBytes: false as const },
      },
    };
    setRuntimeConfigSnapshot(cfg, cfg);
    const main = {
      agentId: "main",
      storePath: path.join(state.sessionsDir("main"), "sessions.json"),
    };
    const recent = { ...main, sessionKey: "agent:main:cron:check:run:recent" };
    const sibling = { ...main, sessionKey: "agent:main:hook:old" };
    await replaceSessionEntry(recent, { sessionId: "recent", updatedAt: Date.now() });
    await replaceSessionEntry(sibling, { sessionId: "unused", updatedAt: Date.now() - 31 * day });
    const discover = vi.spyOn(targets, "resolveAllAgentSessionStoreTargetsAsync");
    const lookup = vi.spyOn(children, "listSessionChildEntriesReadOnly");
    for (const dryRun of [true, false]) {
      await runSessionsCleanup({ cfg, opts: { enforce: true, dryRun }, targets: [main] });
    }
    expect(loadSessionEntry(sibling)).toBeUndefined();
    expect(loadSessionEntry(recent)?.sessionId).toBe("recent");
    expect(discover).not.toHaveBeenCalled();
    expect(lookup).not.toHaveBeenCalled();
  }));

it.each(["age", "cap"] as const)(
  "protects a cross-agent parent on a write-triggered %s sweep",
  (pressure) =>
    withOpenClawTestState({ scenario: "minimal" }, async (state) => {
      const { main, parent, child, sibling, now } = await setup(state, pressure, "enforce");
      const sqlite = resolveSqliteTargetFromSessionStorePath(main.storePath, {
        agentId: main.agentId,
      }).path;
      const swept = observeSessionMaintenanceCompletion(sqlite, { automatic: true });
      await upsertSessionEntryCore(
        { ...main, sessionKey: "agent:main:main" },
        { sessionId: "main", updatedAt: now },
      );
      await swept;
      expect(loadSessionEntry(sibling)).toBeUndefined();
      expect(loadSessionEntry(parent)?.sessionId).toBe("old");
      expect(loadSessionEntry(child)?.spawnedBy).toBe(parent.sessionKey);
    }),
);

it.each(["manual", "automatic"] as const)(
  "selects the next cap victim after a protected oldest run: %s",
  (mode) =>
    withOpenClawTestState({ scenario: "minimal" }, async (state) => {
      const { cfg, main, parent, child, sibling, now } = await setup(
        state,
        "cap",
        mode === "manual" ? "warn" : "enforce",
      );
      cfg.session.maintenance.maxEntries = 2;
      setRuntimeConfigSnapshot(cfg, cfg);
      await seed(sibling, { sessionId: "unused", updatedAt: now - day });
      const recent = { ...main, sessionKey: "agent:main:cron:check:run:recent" };
      const entry = { sessionId: "recent", updatedAt: now };
      if (mode === "manual") {
        await seed(recent, entry);
        const run = (dryRun: boolean) =>
          runSessionsCleanup({ cfg, opts: { enforce: true, dryRun }, targets: [main] });
        const preview = (await run(true)).previewResults[0];
        const applied = await run(false);
        expect.soft(applied.appliedSummaries[0]).toMatchObject({ capped: 1, afterCount: 2 });
        expect.soft(preview?.cappedKeys).toEqual(new Set([sibling.sessionKey]));
      } else {
        const sqlite = resolveSqliteTargetFromSessionStorePath(main.storePath, {
          agentId: main.agentId,
        }).path;
        const swept = observeSessionMaintenanceCompletion(sqlite, {
          automatic: true,
          accept: (result) => result.capped === 1,
        });
        await upsertSessionEntryCore(recent, entry);
        await swept;
      }
      expect(loadSessionEntry(sibling)).toBeUndefined();
      expect(loadSessionEntry(parent)?.sessionId).toBe("old");
      expect(loadSessionEntry(child)?.spawnedBy).toBe(parent.sessionKey);
      expect(loadSessionEntry(recent)?.sessionId).toBe("recent");
    }),
);

it.each(["config", "target"] as const)(
  "uses the cleanup %s to find children outside the runtime inventory",
  (source) =>
    withOpenClawTestState({ scenario: "minimal" }, async (state) => {
      const cfg = {
        agents: { entries: { main: {}, research: {} }, ownership: "explicit" as const },
        session: {
          maintenance: { mode: "warn" as const, pruneAfter: "30d", maxDiskBytes: false as const },
        },
      };
      setRuntimeConfigSnapshot(cfg, cfg);
      const store = state.statePath("custom/{agentId}/sessions.json");
      const main = { agentId: "main", storePath: store.replace("{agentId}", "main") };
      const research = { agentId: "research", storePath: store.replace("{agentId}", "research") };
      const parent = { ...main, sessionKey: "agent:main:cron:check:run:old" };
      const child = { ...research, sessionKey: "agent:research:dashboard:open" };
      const now = Date.now();
      await seed(parent, { sessionId: "old", updatedAt: now - 31 * day });
      await seed(child, {
        sessionId: "open",
        updatedAt: now,
        spawnedBy: parent.sessionKey,
        parentSessionId: "old",
      });
      const run = (dryRun: boolean) =>
        runSessionsCleanup({
          cfg: source === "config" ? { ...cfg, session: { ...cfg.session, store } } : cfg,
          opts: { enforce: true, dryRun },
          targets: source === "config" ? [main] : [main, research],
        });
      const preview = await run(true);
      await run(false);
      expect.soft(preview.previewResults[0]?.staleKeys).toEqual(new Set());
      expect(loadSessionEntry(child)?.spawnedBy).toBe(parent.sessionKey);
      expect(loadSessionEntry(parent)?.sessionId).toBe("old");
    }),
);

it.each([
  "same store",
  "same store cap",
  "child first",
  "parent first",
  "open grandchild",
] as const)("previews the parent using the child archive state at enforcement: %s", (scenario) =>
  withOpenClawTestState({ scenario: "minimal" }, async (state) => {
    const cap = scenario === "same store cap";
    const cfg = {
      agents: { entries: { main: {}, research: {} }, ownership: "explicit" as const },
      session: {
        maintenance: {
          mode: "warn" as const,
          pruneAfter: "30d",
          maxEntries: cap ? 1 : 5000,
          maxDiskBytes: false as const,
        },
      },
    };
    setRuntimeConfigSnapshot(cfg, cfg);
    const store = (agentId: string) => ({
      agentId,
      storePath: path.join(state.sessionsDir(agentId), "sessions.json"),
    });
    const main = store("main");
    const research = store("research");
    const parent = { ...main, sessionKey: "agent:main:cron:check:run:old" };
    const target =
      scenario === "same store" || cap || scenario === "open grandchild" ? main : research;
    const child = { ...target, sessionKey: `agent:${target.agentId}:dashboard:child` };
    const now = Date.now();
    const updatedAt = now - (cap ? 2 : 31) * day;
    if (cap) {
      await seed({ ...main, sessionKey: "agent:main:main" }, { sessionId: "main", updatedAt: now });
    }
    await seed(parent, { sessionId: "old", updatedAt });
    await seed(child, {
      sessionId: "child",
      updatedAt,
      spawnedBy: parent.sessionKey,
      parentSessionId: "old",
    });
    if (scenario === "open grandchild") {
      await seed(
        { ...research, sessionKey: "agent:research:dashboard:open" },
        {
          sessionId: "open",
          updatedAt: now,
          spawnedBy: child.sessionKey,
          parentSessionId: "child",
        },
      );
    }
    const cleanupTargets =
      target === main ? [main] : scenario === "child first" ? [research, main] : [main, research];
    const run = (dryRun: boolean) =>
      runSessionsCleanup({ cfg, opts: { enforce: true, dryRun }, targets: cleanupTargets });
    const preview = (await run(true)).previewResults;
    expect(loadSessionEntry(child)?.archivedAt).toBeUndefined();
    expect(loadSessionEntry(parent)?.sessionId).toBe("old");
    const applied = (await run(false)).appliedSummaries;
    const shouldPrune = cap || scenario === "same store" || scenario === "child first";
    expect(loadSessionEntry(child)?.archivedAt).toBeDefined();
    expect(loadSessionEntry(parent)?.sessionId).toBe(shouldPrune ? undefined : "old");
    const summary = applied.find((x) => x.agentId === "main");
    expect(cap ? summary?.capped : summary?.pruned).toBe(cap ? 2 : Number(shouldPrune));
    const planned = preview.find((x) => x.summary.agentId === "main");
    expect(cap ? planned?.cappedKeys : planned?.staleKeys).toEqual(
      new Set(shouldPrune ? [parent.sessionKey] : []),
    );
  }),
);

it("keeps the previewed cron parent for one pass when an earlier store evicts an archived link", () =>
  withOpenClawTestState({ scenario: "minimal" }, async (state) => {
    const cfg = {
      agents: { entries: { main: {}, research: {} }, ownership: "explicit" as const },
      session: {
        maintenance: {
          mode: "warn" as const,
          pruneAfter: "30d",
          maxDiskBytes: 1,
          highWaterBytes: 1,
        },
      },
    };
    setRuntimeConfigSnapshot(cfg, cfg);
    const store = (agentId: string) => ({
      agentId,
      storePath: path.join(state.sessionsDir(agentId), "sessions.json"),
    });
    const main = store("main"),
      research = store("research");
    const parent = { ...research, sessionKey: "agent:research:cron:check:run:old" },
      child = { ...main, sessionKey: "agent:main:dashboard:child" },
      leaf = { ...main, sessionKey: "agent:main:dashboard:open" };
    const now = Date.now();
    await seed(parent, { sessionId: "old", updatedAt: now - 31 * day });
    await seed(child, {
      sessionId: "child",
      updatedAt: now - 3 * day,
      spawnedBy: parent.sessionKey,
      parentSessionId: "old",
      archivedAt: now - 2 * day,
      archiveReason: "active-session-cap",
    });
    await seed(leaf, {
      sessionId: "open",
      updatedAt: now,
      spawnedBy: child.sessionKey,
      parentSessionId: "child",
    });
    const run = (dryRun: boolean) =>
      runSessionsCleanup({
        cfg,
        opts: { enforce: true, dryRun, allAgents: true },
        targets: [main, research],
      });
    const preview = (await run(true)).previewResults;
    const applied = (await run(false)).appliedSummaries;
    expect(preview[1]?.summary.pruned).toBe(0);
    expect(applied[1]?.pruned).toBe(0);
    expect(applied[0]?.diskBudget?.removedEntries).toBe(1);
    expect(loadSessionEntry(child)).toBeUndefined();
    expect(loadSessionEntry(leaf)).toBeDefined();
    expect(loadSessionEntry(parent)?.sessionId).toBe("old");
    expect((await run(true)).previewResults[1]?.staleKeys).toEqual(new Set([parent.sessionKey]));
  }));
