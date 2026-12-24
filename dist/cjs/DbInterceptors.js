"use strict";
// src/pipeline/dbInterceptors.ts
Object.defineProperty(exports, "__esModule", { value: true });
exports.dbProgressInterceptor = dbProgressInterceptor;
exports.dbCompletionInterceptor = dbCompletionInterceptor;
exports.dbErrorInterceptor = dbErrorInterceptor;
function dbProgressInterceptor(repo) {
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
function dbCompletionInterceptor(repo) {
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
function dbErrorInterceptor(repo) {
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