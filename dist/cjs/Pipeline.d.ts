import { PipeRunObj, PipeableEl, PipeMemory, PipelineRegistry } from "./Types";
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
export declare class Pipeline {
    private bus?;
    private errorHandler?;
    private registry;
    runObj: PipeRunObj;
    memory: PipeMemory;
    meta: {
        row: number;
        col: number;
    };
    running: boolean;
    cancelled: boolean;
    lastReturn: any;
    readonly id: string;
    private completed;
    private total;
    private extraMeta;
    constructor(registry: PipelineRegistry, errorHandler?: any, bus?: any, id?: string);
    setMeta(meta: Record<string, any>): this;
    cancel(): void;
    setMemory(mem: PipeMemory): this;
    setRunObj(runObj: PipeRunObj): this;
    interceptors(arr: PipeableEl[]): this;
    transformers(arr: PipeableEl[]): this;
    return(el: PipeableEl): this;
    pause(): void;
    resume(): void;
    resumeFrom(row: number, col: number): Promise<any>;
    getMeta(): {
        row: number;
        col: number;
    };
    getReturnValue<T = any>(): T;
    validateRunObj(strict?: boolean): void;
    private notifyProgress;
    execute(): Promise<any>;
}
//# sourceMappingURL=Pipeline.d.ts.map