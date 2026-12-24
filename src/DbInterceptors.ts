// src/pipeline/dbInterceptors.ts

export function dbProgressInterceptor(repo: any) {
  return {
    type: "PIPE_INTERCEPTOR",
    key: "db-progress",
    fn: async (memory: any, runObj: any, meta: { row: number; col: number }) => {
      const { taskId } = memory;
      await repo.updatePipelineProgress(taskId, memory.step, memory);
      return memory;
    }
  };
}

export function dbCompletionInterceptor(repo: any) {
  return {
    type: "PIPE_INTERCEPTOR",
    key: "db-completion",
    fn: async (memory: any) => {
      const {taskId} = memory;
      await repo.updateState(taskId, "processed", memory);
      return memory;
    }
  };
}

export function dbErrorInterceptor(repo: any) {
  return {
    type: "PIPE_INTERCEPTOR",
    key: "db-error",
    fn: async (memory: any) => {
      const { taskId } = memory;
      await repo.updateState(taskId, "failed", undefined, memory?.error.message);
      throw memory.error; // rethrow to stop pipeline
    }
  };
}