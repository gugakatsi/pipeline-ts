// pipeline.ts
import crypto from "crypto";
import { ShopBus } from "@desire_rawr/shopnotifications";
import {
  PipeRunObj,
  PipeableEl,
  PipeMemory,
  PipelineRegistry,
  PipelineRegistryEntry,
  PipeType,
} from "./Types";

const ALLOWED_TYPES: ReadonlyArray<PipeType> = [
  "PIPE_INTERCEPTOR",
  "PIPE_TRANSFORMER",
  "PIPE_RETURNVAL",
];

class PipelineError extends Error {
  constructor(message: string, public readonly info?: Record<string, unknown>) {
    super(message);
    this.name = "PipelineError";
  }
}

export interface PipelineProgress {
  pipelineId: string;
  phase: "start" | "end" | "error";
  row: number;
  col: number;
  key: string;
  type: "PIPE_TRANSFORMER" | "PIPE_INTERCEPTOR" | "PIPE_RETURNVAL";
  completed: number;
  total: number;
}

export class Pipeline {
  private bus?: any;
  private errorHandler?: any;
  private registry: PipelineRegistry;

  runObj: PipeRunObj = [];
  memory: PipeMemory = {};
  meta = { row: 0, col: 0 };

  running = false;
  cancelled = false; 

  lastReturn: any;
  readonly id: string;

  private completed = 0;
  private total = 0;

  private extraMeta: Record<string, any> = {};

  constructor(
    registry: PipelineRegistry,
    errorHandler?: any,
    bus?: any,
    id?: string
  ) {
    this.errorHandler = errorHandler;
    this.registry = registry;
    this.id = id ?? crypto.randomUUID();
    this.bus = bus ?? ShopBus;
  }

  // -------------------------------------------------
  // META API (for attaching taskIndex, etc.)
  // -------------------------------------------------
  setMeta(meta: Record<string, any>) {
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
  setMemory(mem: PipeMemory) {
    this.memory = mem;
    return this;
  }

  setRunObj(runObj: PipeRunObj) {
    this.runObj = runObj;
    this.total = runObj.reduce((acc, row) => acc + row.length, 0);
    return this;
  }

  interceptors(arr: PipeableEl[]) {
    this.runObj.push(arr);
    this.total += arr.length;
    return this;
  }

  transformers(arr: PipeableEl[]) {
    this.runObj.push(arr);
    this.total += arr.length;
    return this;
  }

  return(el: PipeableEl) {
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

  resumeFrom(row: number, col: number) {
    this.meta = { row, col };
    this.resume();
    return this.execute();
  }

  getMeta() {
    return { ...this.meta };
  }

  getReturnValue<T = any>(): T {
    return this.lastReturn as T;
  }

  // ---- validation ----
  validateRunObj(strict = true): void {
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
          throw new PipelineError(`Invalid "type" "${(el as any).type}"`, {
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

        if (typeof (entry as PipelineRegistryEntry).fn !== "function") {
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
  private notifyProgress(
    evt: Omit<PipelineProgress, "pipelineId" | "completed" | "total">
  ) {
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
  async execute(): Promise<any> {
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

      if (!this.running || this.cancelled || !finishedRow) break;

      row += 1;
      col = 0;
    }

    this.running = false;
    this.meta = { row, col };
    return this.lastReturn;
  }
}