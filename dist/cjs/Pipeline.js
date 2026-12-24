"use strict";
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
exports.Pipeline = void 0;
// pipeline.ts
const crypto_1 = __importDefault(require("crypto"));
const shopnotifications_1 = require("@desire_rawr/shopnotifications");
const ALLOWED_TYPES = [
    "PIPE_INTERCEPTOR",
    "PIPE_TRANSFORMER",
    "PIPE_RETURNVAL",
];
class PipelineError extends Error {
    constructor(message, info) {
        super(message);
        this.info = info;
        this.name = "PipelineError";
    }
}
class Pipeline {
    constructor(registry, errorHandler, bus, id) {
        this.runObj = [];
        this.memory = {};
        this.meta = { row: 0, col: 0 };
        this.running = false;
        this.cancelled = false; // 🔥 NEW
        this.completed = 0;
        this.total = 0;
        // 🔥 NEW: arbitrary metadata (taskIndex, accountId, etc.)
        this.extraMeta = {};
        this.errorHandler = errorHandler;
        this.registry = registry;
        this.id = id ?? crypto_1.default.randomUUID();
        this.bus = bus ?? shopnotifications_1.ShopBus;
    }
    // -------------------------------------------------
    // META API (for attaching taskIndex, etc.)
    // -------------------------------------------------
    setMeta(meta) {
        this.extraMeta = meta || {};
        return this;
    }
    // -------------------------------------------------
    // CANCELLATION API
    // -------------------------------------------------
    cancel() {
        this.cancelled = true;
        this.running = false;
    }
    // ---- builder API ----
    setMemory(mem) {
        this.memory = mem;
        return this;
    }
    setRunObj(runObj) {
        this.runObj = runObj;
        this.total = runObj.reduce((acc, row) => acc + row.length, 0);
        return this;
    }
    interceptors(arr) {
        this.runObj.push(arr);
        this.total += arr.length;
        return this;
    }
    transformers(arr) {
        this.runObj.push(arr);
        this.total += arr.length;
        return this;
    }
    return(el) {
        this.runObj.push([el]);
        this.total += 1;
        return this;
    }
    // ---- control ----
    pause() {
        this.running = false;
    }
    resume() {
        if (!this.running) {
            this.running = true;
        }
    }
    resumeFrom(row, col) {
        this.meta = { row, col };
        this.resume();
        return this.execute();
    }
    getMeta() {
        return { ...this.meta };
    }
    getReturnValue() {
        return this.lastReturn;
    }
    // ---- validation ----
    validateRunObj(strict = true) {
        if (!Array.isArray(this.runObj) || this.runObj.length === 0) {
            throw new PipelineError("runObj must be a non-empty array of rows");
        }
        let returnCount = 0;
        this.runObj.forEach((rowArr, rowIdx) => {
            if (!Array.isArray(rowArr) || rowArr.length === 0) {
                throw new PipelineError("Each row in runObj must be a non-empty array", {
                    row: rowIdx,
                });
            }
            rowArr.forEach((el, colIdx) => {
                if (!el || typeof el !== "object") {
                    throw new PipelineError("Invalid element in runObj (expected object)", {
                        row: rowIdx,
                        col: colIdx,
                    });
                }
                if (typeof el.key !== "string" || !el.key.trim()) {
                    throw new PipelineError('Each element must have a non-empty string "key"', {
                        row: rowIdx,
                        col: colIdx,
                    });
                }
                if (!ALLOWED_TYPES.includes(el.type)) {
                    throw new PipelineError(`Invalid "type" "${el.type}"`, {
                        row: rowIdx,
                        col: colIdx,
                        allowed: ALLOWED_TYPES,
                    });
                }
                const entry = this.registry.getFromRegistry(el.key);
                if (!entry) {
                    throw new PipelineError(`Registry missing key "${el.key}"`, {
                        row: rowIdx,
                        col: colIdx,
                    });
                }
                if (typeof entry.fn !== "function") {
                    throw new PipelineError(`Registry entry "${el.key}" has no callable "fn"`, {
                        row: rowIdx,
                        col: colIdx,
                    });
                }
                if (el.type === "PIPE_RETURNVAL") {
                    returnCount += 1;
                    if (strict && returnCount > 1) {
                        throw new PipelineError("Multiple PIPE_RETURNVAL elements detected (strict mode)", {
                            row: rowIdx,
                            col: colIdx,
                        });
                    }
                }
            });
        });
        if (strict && returnCount === 0) {
            throw new PipelineError("No PIPE_RETURNVAL element in runObj (strict mode)");
        }
    }
    // ---- notify progress ----
    notifyProgress(evt) {
        this.bus?.notify({
            ...evt,
            ...this.extraMeta, // 🔥 inject meta (e.g. taskIndex)
            pipelineId: this.id,
            completed: this.completed,
            total: this.total,
        });
    }
    // -------------------------------------------------
    // EXECUTE
    // -------------------------------------------------
    async execute() {
        this.validateRunObj(true);
        this.running = true;
        this.cancelled = false; // fresh run
        let { row, col } = this.meta;
        this.lastReturn = undefined;
        this.completed = 0;
        while (this.running && !this.cancelled && row < this.runObj.length) {
            const line = this.runObj[row];
            let finishedRow = true;
            for (let i = col; i < line.length; i++) {
                if (!this.running || this.cancelled) {
                    finishedRow = false;
                    break;
                }
                this.meta = { row, col: i };
                col = i;
                const meta = line[i];
                const entry = this.registry.getFromRegistry(meta.key);
                if (!entry) {
                    throw new PipelineError(`No registry entry for key "${meta.key}"`, {
                        row,
                        col: i,
                    });
                }
                // 🚀 emit start
                this.notifyProgress({
                    phase: "start",
                    row,
                    col: i,
                    key: meta.key,
                    type: meta.type,
                });
                // 🔥 cancellation hook before calling fn
                if (this.cancelled) {
                    const err = {
                        type: "Error",
                        error_type: "CANCELLED",
                        message: "Pipeline was cancelled",
                        id: `cancel-${Date.now()}`,
                        postRunFn: undefined,
                    };
                    this.errorHandler?.set(err);
                    this.running = false;
                    throw err;
                }
                const result = await entry.fn(this.memory, this.runObj, this.meta);
                // 🔥 cancellation hook after async fn
                if (this.cancelled) {
                    const err = {
                        type: "Error",
                        error_type: "CANCELLED",
                        message: "Pipeline was cancelled",
                        id: `cancel-${Date.now()}`,
                        postRunFn: undefined,
                    };
                    this.errorHandler?.set(err);
                    this.running = false;
                    throw err;
                }
                // ---- Error object support ----
                if (result && typeof result === "object" && result.type === "Error") {
                    const internalErr = {
                        ...result,
                        postRunFn: async () => this.resumeFrom(this.meta.row, this.meta.col),
                    };
                    this.errorHandler?.set(internalErr);
                    this.notifyProgress({
                        phase: "error",
                        row,
                        col: i,
                        key: meta.key,
                        type: meta.type,
                    });
                    this.running = false;
                    const safeErr = {
                        ...result,
                        postRunFn: undefined,
                    };
                    throw safeErr;
                }
                this.completed++;
                // 🚀 emit end
                this.notifyProgress({
                    phase: "end",
                    row,
                    col: i,
                    key: meta.key,
                    type: meta.type,
                });
                if (meta.type === "PIPE_RETURNVAL") {
                    this.lastReturn = result;
                    this.running = false;
                    return this.lastReturn;
                }
            }
            if (!this.running || this.cancelled || !finishedRow)
                break;
            row += 1;
            col = 0;
        }
        this.running = false;
        this.meta = { row, col };
        return this.lastReturn;
    }
}
exports.Pipeline = Pipeline;
//# sourceMappingURL=Pipeline.js.map