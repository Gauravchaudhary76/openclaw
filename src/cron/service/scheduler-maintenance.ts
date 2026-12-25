import { normalizeAgentId } from "../../routing/session-key.js";
import { tryResolveCronJobEffectiveAgentId } from "../agent-id.js";
import { sweepCronRunSessionStores } from "../session-reaper.js";
import type { CronServiceState } from "./state.js";
import { ensureLoaded } from "./store.js";

export async function runCronSchedulerMaintenance(state: CronServiceState): Promise<void> {
  try {
    if (state.deps.resolveSessionStorePath || state.deps.sessionStorePath) {
      if (!state.store) {
        try {
          await ensureLoaded(state);
        } catch (err) {
          state.deps.log.warn({ err: String(err) }, "cron: session reaper inventory unavailable");
        }
      }
      const configuredDefaultAgentId = (
        state.deps.resolveDefaultAgentId?.() ?? state.deps.defaultAgentId
      )?.trim();
      const defaultAgentId = configuredDefaultAgentId
        ? normalizeAgentId(configuredDefaultAgentId)
        : undefined;
      const reaperAgentIds = new Set(
        ((await state.deps.resolveSessionStoreAgentIds?.()) ?? []).map(normalizeAgentId),
      );
      for (const job of state.store?.jobs ?? []) {
        const agentId = tryResolveCronJobEffectiveAgentId(job, defaultAgentId);
        if (agentId) {
          reaperAgentIds.add(agentId);
        }
      }
      if (defaultAgentId) {
        reaperAgentIds.add(defaultAgentId);
      }
      const nowMs = state.deps.nowMs();
      const stores = Array.from(reaperAgentIds).flatMap((agentId) => {
        const storePath = state.deps.resolveSessionStorePath
          ? state.deps.resolveSessionStorePath(agentId)
          : state.deps.sessionStorePath;
        return storePath ? [{ agentId, storePath }] : [];
      });
      await sweepCronRunSessionStores({
        stores,
        cronConfig: state.deps.cronConfig,
        isAgentAvailable: state.deps.isAgentAvailable,
        nowMs,
        log: state.deps.log,
      });
    }
  } catch (err) {
    state.deps.log.warn({ err: String(err) }, "cron: session reaper preparation failed");
  }
}
