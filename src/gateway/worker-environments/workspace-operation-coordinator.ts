import { enqueueKeyedTask } from "../../plugin-sdk/keyed-async-queue.js";
import { raceNodeWorkerOperation } from "./node-worker-abort.js";

export type WorkerWorkspaceOperationCoordinator = {
  run<T>(environmentId: string, operation: () => Promise<T>, signal?: AbortSignal): Promise<T>;
};

export function createWorkerWorkspaceOperationCoordinator(): WorkerWorkspaceOperationCoordinator & {
  isBusy: (environmentId: string) => boolean;
} {
  const tails = new Map<string, Promise<void>>();
  return {
    isBusy: (environmentId) => tails.has(environmentId),
    async run<T>(
      environmentId: string,
      operation: () => Promise<T>,
      signal?: AbortSignal,
    ): Promise<T> {
      let entered = false;
      const result = enqueueKeyedTask({
        tails,
        key: environmentId,
        task: () => {
          signal?.throwIfAborted();
          entered = true;
          return operation();
        },
      });
      try {
        return await raceNodeWorkerOperation(result, signal);
      } catch (error) {
        if (entered) {
          return await result;
        }
        throw error;
      }
    },
  };
}
