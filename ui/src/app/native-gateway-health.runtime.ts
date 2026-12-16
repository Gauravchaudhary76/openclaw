import type { GatewaySessionRow } from "../api/types.ts";
import type { ApplicationContext } from "./context-types.ts";
import type { NativeGateway } from "./native-gateways.runtime.ts";

type NativeGatewaysWindow = Window & {
  __OPENCLAW_NATIVE_GATEWAY_HEALTH__?: {
    gatewayUrl: string;
    health: NativeGateway["health"];
    unreadSessions?: number;
  };
};

type UnreadRow = {
  key: string;
  unread?: boolean;
  children: readonly UnreadRow[];
};

type HomeSessionHost<Row> = {
  expandedAgentId(): string;
  mainSessionRow(agentId: string): Row | null;
  projectHomeSession(row: Row, agentId: string): UnreadRow & { metadataVisible: boolean };
};

export interface UnreadSessionsSource extends HomeSessionHost<GatewaySessionRow> {
  readonly isConnected: boolean;
  readonly snapshot: { synchronize(): void };
  readonly sidebarSnapshot: object | null;
  readonly rosterSessionSource: { readonly agentIds: readonly string[] } | null;
  unreadCandidateRows(): readonly UnreadRow[];
}

export function countUnreadSessions<Row>(
  host: HomeSessionHost<Row>,
  agentIds: readonly string[] | undefined,
  rows: readonly UnreadRow[],
): number {
  const seen = new Set<string>();
  const unread = new Set<string>();
  const pending = [...rows];
  for (const row of pending) {
    if (seen.has(row.key)) {
      continue;
    }
    seen.add(row.key);
    if (row.unread) {
      unread.add(row.key);
    }
    pending.push(...row.children);
  }
  for (const agentId of agentIds ?? [host.expandedAgentId()]) {
    const main = host.mainSessionRow(agentId);
    const home = main && host.projectHomeSession(main, agentId);
    if (home?.metadataVisible && home.unread && !seen.has(home.key)) {
      unread.add(home.key);
    }
  }
  return unread.size;
}

type ReportingContext = Pick<ApplicationContext, "gateway" | "reportUnreadSessions">;

export function startNativeGatewayHealthReporting(context: ReportingContext): () => void {
  // SAFETY: The native document owns these optional globals; this reporter writes the typed health value.
  const nativeWindow = window as NativeGatewaysWindow;
  const { gateway } = context;
  let queued: UnreadSessionsSource | undefined;
  let client = gateway.snapshot.client;
  let user = gateway.snapshot.selfUser?.id;
  const publish = (health: NativeGateway["health"], unreadSessions?: number) => {
    const gatewayUrl = gateway.connection.gatewayUrl;
    const previous = nativeWindow["__OPENCLAW_NATIVE_GATEWAY_HEALTH__"];
    if (
      previous?.gatewayUrl === gatewayUrl &&
      previous.health === health &&
      previous.unreadSessions === unreadSessions
    ) {
      return;
    }
    nativeWindow["__OPENCLAW_NATIVE_GATEWAY_HEALTH__"] = { gatewayUrl, health, unreadSessions };
    window.dispatchEvent(new Event("openclaw:native-gateway-health-changed"));
  };
  const refresh = () => {
    const snapshot = gateway.snapshot;
    const previous = nativeWindow["__OPENCLAW_NATIVE_GATEWAY_HEALTH__"];
    const sameScope =
      client === snapshot.client &&
      user === snapshot.selfUser?.id &&
      previous?.gatewayUrl === gateway.connection.gatewayUrl;
    client = snapshot.client;
    user = snapshot.selfUser?.id;
    publish(
      snapshot.phase === "connected" ? "ok" : snapshot.lastError ? "error" : "unknown",
      snapshot.phase === "connected" && sameScope ? previous?.unreadSessions : undefined,
    );
  };
  const reportQueued = () => {
    const sidebar = queued;
    queued = undefined;
    if (!sidebar?.isConnected || gateway.snapshot.phase !== "connected") {
      return;
    }
    sidebar.snapshot.synchronize();
    if (!sidebar.sidebarSnapshot) {
      const count = countUnreadSessions(
        sidebar,
        sidebar.rosterSessionSource?.agentIds,
        sidebar.unreadCandidateRows(),
      );
      publish("ok", count || undefined);
    }
  };
  const unsubscribe = gateway.subscribe(refresh);
  refresh();
  context.reportUnreadSessions = (sidebar: UnreadSessionsSource) => {
    const scheduled = queued !== undefined;
    queued = sidebar;
    if (document.visibilityState === "hidden") {
      queueMicrotask(reportQueued);
    } else if (!scheduled) {
      requestAnimationFrame(reportQueued);
    }
  };
  return () => {
    context.reportUnreadSessions = undefined;
    queued = undefined;
    unsubscribe();
    publish("unknown");
  };
}
