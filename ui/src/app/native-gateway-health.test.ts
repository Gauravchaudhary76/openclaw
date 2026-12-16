/* @vitest-environment jsdom */

import { afterEach, describe, expect, it, vi } from "vitest";
import {
  createGatewayStoreTestStore,
  GATEWAY_STORE_TEST_HELLO,
} from "./gateway-store.test-support.ts";
import {
  countUnreadSessions,
  startNativeGatewayHealthReporting,
  type UnreadSessionsSource,
} from "./native-gateway-health.runtime.ts";

const HEALTH = "__OPENCLAW_NATIVE_GATEWAY_HEALTH__";
const EVENT = "openclaw:native-gateway-health-changed";
const cleanups: (() => void)[] = [];

afterEach(async () => {
  cleanups
    .splice(0)
    .toReversed()
    .forEach((cleanup) => cleanup());
  await vi.dynamicImportSettled();
  Reflect.deleteProperty(window, HEALTH);
  localStorage.clear();
  sessionStorage.clear();
  vi.restoreAllMocks();
});

function connectedStore() {
  const store = createGatewayStoreTestStore();
  cleanups.push(() => store.gateway.stop());
  store.gateway.start();
  store.current().testOptions.onHello?.(GATEWAY_STORE_TEST_HELLO);
  return store;
}

describe("native dashboard connection health", () => {
  it.each([false, true])(
    "reports failure until recovery or intentional stop (admitted=%s)",
    (admitted) => {
      const { gateway, current } = createGatewayStoreTestStore();
      cleanups.push(() => gateway.stop());
      gateway.start();
      if (admitted) {
        current().testOptions.onHello?.(GATEWAY_STORE_TEST_HELLO);
      }
      const events = vi.fn();
      window.addEventListener(EVENT, events);
      cleanups.push(() => window.removeEventListener(EVENT, events));
      const stop = startNativeGatewayHealthReporting({ gateway });
      cleanups.push(stop);
      const gatewayUrl = gateway.connection.gatewayUrl;
      if (admitted) {
        expect(Reflect.get(window, HEALTH)).toEqual({ gatewayUrl, health: "ok" });
        expect(events).toHaveBeenCalledOnce();
        gateway.setSessionKey("agent:main:another");
        expect(events).toHaveBeenCalledOnce();
      }
      current().testOptions.onClose?.(
        admitted
          ? { code: 1006, reason: "socket lost", willRetry: true }
          : { code: 4008, reason: "connect failed", willRetry: false },
      );
      expect(Reflect.get(window, HEALTH)).toEqual({ gatewayUrl, health: "error" });
      if (admitted) {
        current().testOptions.onHello?.(GATEWAY_STORE_TEST_HELLO);
        expect(Reflect.get(window, HEALTH)).toEqual({ gatewayUrl, health: "ok" });
      } else {
        expect(gateway.snapshot.phase).toBe("stopped");
        expect(gateway.snapshot.lastError).toContain("4008");
      }
      gateway.stop();
      expect(Reflect.get(window, HEALTH)).toEqual({ gatewayUrl, health: "unknown" });
      stop();
      events.mockClear();
      gateway.start();
      current().testOptions.onHello?.(GATEWAY_STORE_TEST_HELLO);
      expect(events).not.toHaveBeenCalled();
      expect(Reflect.get(window, HEALTH)).toEqual({ gatewayUrl, health: "unknown" });
    },
  );

  it("counts distinct unread sessions, including children and visible home sessions", () => {
    type Row = { key: string; unread: boolean; children: Row[] };
    const row = (key: string, unread: boolean, children: Row[] = []): Row => ({
      key,
      unread,
      children,
    });
    const homes = new Map<string, Row & { metadataVisible: boolean }>([
      ["main", { ...row("home", true), metadataVisible: true }],
      ["shared", { ...row("home", true), metadataVisible: true }],
      ["listed", { ...row("parent", true), metadataVisible: true }],
      ["hidden", { ...row("hidden", true), metadataVisible: false }],
    ]);
    const host = {
      expandedAgentId: () => "main",
      mainSessionRow: (id: string) => homes.get(id) ?? null,
      projectHomeSession: (home: Row & { metadataVisible: boolean }) => home,
    };
    const child = row("child", true);
    const parent = row("parent", true, [child]);
    const agents = ["main", "shared", "listed", "hidden", "absent"];
    expect(countUnreadSessions(host, agents, [parent, row("read", false), child])).toBe(3);
    expect(countUnreadSessions(host, agents, [row("parent", false)])).toBe(1);
    expect(countUnreadSessions(host, undefined, [])).toBe(1);
    expect(countUnreadSessions(host, [], [])).toBe(0);
  });

  it.each(["visible", "hidden"] as const)(
    "wakes the Dock only for distinct totals on a live connection (%s window)",
    async (visibility) => {
      vi.spyOn(document, "visibilityState", "get").mockReturnValue(visibility);
      const { gateway, current } = connectedStore();
      const context: Parameters<typeof startNativeGatewayHealthReporting>[0] = { gateway };
      const stop = startNativeGatewayHealthReporting(context);
      cleanups.push(stop);
      const events = vi.fn();
      window.addEventListener(EVENT, events);
      cleanups.push(() => window.removeEventListener(EVENT, events));
      const readRows = vi.fn();
      const source: UnreadSessionsSource = {
        isConnected: true,
        snapshot: { synchronize: () => undefined },
        sidebarSnapshot: null,
        rosterSessionSource: null,
        expandedAgentId: () => "main",
        unreadCandidateRows: readRows,
        mainSessionRow: () => null,
        projectHomeSession: vi.fn(),
      };
      const settle = () =>
        visibility === "hidden"
          ? Promise.resolve()
          : new Promise((resolve) => {
              requestAnimationFrame(resolve);
            });
      const report = async (count: number) => {
        readRows.mockClear();
        readRows.mockReturnValue(
          Array.from({ length: count }, (_, i) => ({ key: `${i}`, unread: true, children: [] })),
        );
        context.reportUnreadSessions?.(source);
        context.reportUnreadSessions?.(source);
        await settle();
      };
      const unread = () => Reflect.get(window, HEALTH).unreadSessions;
      await report(2);
      expect(readRows).toHaveBeenCalledOnce();
      gateway.setSessionKey("agent:main:another");
      await report(2);
      expect(events).toHaveBeenCalledOnce();
      expect(unread()).toBe(2);
      await report(0);
      expect(unread()).toBeUndefined();
      await report(1);
      expect(unread()).toBe(1);
      current().testOptions.onClose?.({ code: 1006, reason: "lost", willRetry: true });
      await report(5);
      expect(unread()).toBeUndefined();
      current().testOptions.onHello?.(GATEWAY_STORE_TEST_HELLO);
      expect(unread()).toBeUndefined();
      context.reportUnreadSessions?.(source);
      stop();
      await settle();
      expect(context.reportUnreadSessions).toBeUndefined();
      expect(Reflect.get(window, HEALTH).health).toBe("unknown");
      expect(unread()).toBeUndefined();
    },
  );

  it("reports endpoint changes and cannot be overwritten by a replaced client", () => {
    const { gateway, current } = connectedStore();
    const stop = startNativeGatewayHealthReporting({ gateway });
    cleanups.push(stop);
    const oldClient = current();
    const gatewayUrl = "wss://other.example/control";
    gateway.connect({ gatewayUrl });
    expect(Reflect.get(window, HEALTH)).toEqual({ gatewayUrl, health: "unknown" });
    current().testOptions.onHello?.(GATEWAY_STORE_TEST_HELLO);
    oldClient.testOptions.onClose?.({ code: 1006, reason: "old socket", willRetry: false });
    expect(Reflect.get(window, HEALTH)).toEqual({ gatewayUrl, health: "ok" });
    stop();
    expect(Reflect.get(window, HEALTH)).toEqual({ gatewayUrl, health: "unknown" });
  });
});
