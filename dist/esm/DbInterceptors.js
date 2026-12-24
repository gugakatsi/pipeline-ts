// src/pipeline/dbInterceptors.ts
export function dbProgressInterceptor(repo) {
    return {
        type: "PIPE_INTERCEPTOR",
        key: "db-progress",
        fn: async (memory, runObj, meta) => {
            const { taskId } = memory;
            await repo.updatePipelineProgress(taskId, memory.step, memory);
            return memory;
        }
    };
}
export function dbCompletionInterceptor(repo) {
    return {
        type: "PIPE_INTERCEPTOR",
        key: "db-completion",
        fn: async (memory) => {
            const { taskId } = memory;
            await repo.updateState(taskId, "processed", memory);
            return memory;
        }
    };
}
export function dbErrorInterceptor(repo) {
    return {
        type: "PIPE_INTERCEPTOR",
        key: "db-error",
        fn: async (memory) => {
            const { taskId } = memory;
            await repo.updateState(taskId, "failed", undefined, memory?.error.message);
            throw memory.error; // rethrow to stop pipeline
        }
    };
}
//# sourceMappingURL=DbInterceptors.js.map