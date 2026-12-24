// types.ts
export type PipeType = 'PIPE_INTERCEPTOR' | 'PIPE_TRANSFORMER' | 'PIPE_RETURNVAL';

export type PipeableEl = {
  key: string;
  type: PipeType;
  displayName?: string,
};

export type PipeRunObj = Array<Array<PipeableEl>>;
export type PipeMemory = Record<string, any>;

export interface PipelineRegistryEntry {
  fn: (mem: PipeMemory, runObj: PipeRunObj, meta: { row: number; col: number }) => any | Promise<any>;
}

export interface PipelineRegistry {
  registry: Record<string, PipelineRegistryEntry>;
  add(key: string, entry: PipelineRegistryEntry): void;
  remove(key: string): void;
  getFromRegistry(key: string): PipelineRegistryEntry | undefined;
}

export class SimpleRegistry implements PipelineRegistry {
  registry: Record<string, PipelineRegistryEntry> = {};
  add(key: string, entry: PipelineRegistryEntry) { this.registry[key] = entry; }
  remove(key: string) { delete this.registry[key]; }
  getFromRegistry(key: string) { return this.registry[key]; }
}

