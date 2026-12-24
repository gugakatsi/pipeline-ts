import { describe, it, expect, vi } from 'vitest';

// Adjust these import paths to match your project structure
import { Pipeline } from '../src/Pipeline';
import {
  SimpleRegistry,
  type PipeableEl,
  type PipeRunObj,
  type PipelineRegistryEntry,
  type PipeMemory,
} from '../src/Types';

function sleep(ms: number) {
  return new Promise(res => setTimeout(res, ms));
}

class TestErrorHandler {
  errors: any[] = [];
  set(err: any) { this.errors.push(err); }
  getAll() { return this.errors; }
}

describe('Pipeline (minimal, builder-style)', () => {
  it('runs in strict order, supports async, returns PIPE_RETURNVAL result', async () => {
    const reg = new SimpleRegistry();

    const calls: string[] = [];
    const seenMeta: Array<{ key: string; row: number; col: number }> = [];

    const makeEntry = (key: string, impl: PipelineRegistryEntry['fn']): PipelineRegistryEntry => ({
      fn: async (mem, runObj, meta) => {
        calls.push(key);
        seenMeta.push({ key, row: meta.row, col: meta.col });
        return impl(mem, runObj, meta);
      }
    });

    reg.add('tA', makeEntry('tA', async (mem) => { mem.a = 1; }));
    reg.add('tB', makeEntry('tB', async (mem) => { await sleep(10); mem.b = 2; }));
    reg.add('logger', makeEntry('logger', async (mem) => { (mem.logs ||= []).push({ t: Date.now(), msg: 'log' }); }));
    reg.add('ret', makeEntry('ret', (mem) => ({ a: mem.a, b: mem.b, logs: (mem.logs ?? []).length })));

    const runObj: PipeRunObj = [
      [{ key: 'tA', type: 'PIPE_TRANSFORMER' }, { key: 'tB', type: 'PIPE_TRANSFORMER' }],
      [{ key: 'logger', type: 'PIPE_INTERCEPTOR' }],
      [{ key: 'ret', type: 'PIPE_RETURNVAL' }],
    ];

    const mem: PipeMemory = { input: { raw: true } };
    const pipe = new Pipeline(reg).setMemory(mem).setRunObj(runObj);

    const out = await pipe.execute();

    expect(out).toEqual({ a: 1, b: 2, logs: 1 });
    expect(pipe.getReturnValue()).toEqual(out);
    expect(calls).toEqual(['tA', 'tB', 'logger', 'ret']);
    expect(seenMeta).toEqual([
      { key: 'tA', row: 0, col: 0 },
      { key: 'tB', row: 0, col: 1 },
      { key: 'logger', row: 1, col: 0 },
      { key: 'ret', row: 2, col: 0 },
    ]);
    expect(mem.a).toBe(1);
    expect(mem.b).toBe(2);
    expect(mem.logs?.length).toBe(1);
  });

  it('pause() mid-row and resumeFrom(row,col) continues exactly where left off', async () => {
    const reg = new SimpleRegistry();

    const events: string[] = [];
    let pipeline: Pipeline;

    reg.add('x1', { fn: async (_mem, _runObj, meta) => { events.push(`x1@${meta.row}:${meta.col}`); } });
    reg.add('x2', {
      fn: async (_mem, _runObj, meta) => {
        events.push(`x2@${meta.row}:${meta.col}`);
        await sleep(5);
        pipeline.pause();
      }
    });
    reg.add('x3', { fn: async (_mem, _runObj, meta) => { events.push(`x3@${meta.row}:${meta.col}`); } });
    reg.add('ret', { fn: () => 'DONE' });

    const runObj: PipeRunObj = [
      [
        { key: 'x1', type: 'PIPE_TRANSFORMER' },
        { key: 'x2', type: 'PIPE_TRANSFORMER' },
        { key: 'x3', type: 'PIPE_TRANSFORMER' }
      ],
      [{ key: 'ret', type: 'PIPE_RETURNVAL' }],
    ];

    pipeline = new Pipeline(reg).setMemory({}).setRunObj(runObj);

    const p1 = pipeline.execute();
    await expect(p1).resolves.toBeUndefined();

    const metaAfterPause = pipeline.getMeta();
    expect(events).toEqual(['x1@0:0', 'x2@0:1']);
    expect(metaAfterPause).toEqual({ row: 0, col: 1 });

    const out = await pipeline.resumeFrom(0, 2);
    expect(events).toEqual(['x1@0:0', 'x2@0:1', 'x3@0:2']);
    expect(out).toBe('DONE');
    expect(pipeline.getReturnValue()).toBe('DONE');
  });

  it('validateRunObj(): throws when runObj is empty', async () => {
    const reg = new SimpleRegistry();
    const pipe = new Pipeline(reg).setMemory({}).setRunObj([]);
    await expect(pipe.execute()).rejects.toMatchObject({
      name: 'PipelineError',
      message: expect.stringContaining('runObj must be a non-empty array'),
    });
  });

  it('validateRunObj(): throws when a row is empty', async () => {
    const reg = new SimpleRegistry();
    reg.add('noop', { fn: async () => {} });
    const runObj: PipeRunObj = [
      [{ key: 'noop', type: 'PIPE_INTERCEPTOR' }],
      [],
      [{ key: 'noop', type: 'PIPE_RETURNVAL' }],
    ];
    const pipe = new Pipeline(reg).setMemory({}).setRunObj(runObj);
    await expect(pipe.execute()).rejects.toMatchObject({
      name: 'PipelineError',
      message: expect.stringContaining('Each row in runObj must be a non-empty array'),
      info: { row: 1 },
    } as any);
  });

  it('validateRunObj(): throws on invalid element shape', async () => {
    const reg = new SimpleRegistry();
    reg.add('noop', { fn: async () => {} });
    const runObj: any = [
      [{ key: 'noop', type: 'PIPE_TRANSFORMER' }],
      [null],
      [{ key: 'noop', type: 'PIPE_RETURNVAL' }],
    ];
    const pipe = new Pipeline(reg).setMemory({}).setRunObj(runObj);
    await expect(pipe.execute()).rejects.toMatchObject({
      name: 'PipelineError',
      message: expect.stringContaining('Invalid element in runObj'),
      info: { row: 1, col: 0 },
    } as any);
  });

  it('validateRunObj(): throws on invalid type', async () => {
    const reg = new SimpleRegistry();
    reg.add('noop', { fn: async () => {} });

    const runObj: any = [
      [{ key: 'noop', type: 'PIPE_TRANSFORMER' }],
      [{ key: 'noop', type: 'NOT_A_TYPE' }],
      [{ key: 'noop', type: 'PIPE_RETURNVAL' }],
    ];
    const pipe = new Pipeline(reg).setMemory({}).setRunObj(runObj);
    const err = await pipe.execute().catch(e => e);

    expect(err?.name).toBe('PipelineError');
    expect(String(err?.message)).toContain('Invalid "type"');
    expect(err?.info).toMatchObject({ row: 1, col: 0 });
    expect(err?.info?.allowed).toBeDefined();
  });

  it('validateRunObj(): throws when registry is missing a key', async () => {
    const reg = new SimpleRegistry();
    reg.add('logger', { fn: async () => {} });

    const runObj: PipeRunObj = [
      [{ key: 'missingKey', type: 'PIPE_TRANSFORMER' }],
      [{ key: 'logger', type: 'PIPE_INTERCEPTOR' }],
      [{ key: 'logger', type: 'PIPE_RETURNVAL' }],
    ];

    const pipe = new Pipeline(reg).setMemory({}).setRunObj(runObj);
    const err = await pipe.execute().catch(e => e);

    expect(err?.name).toBe('PipelineError');
    expect(String(err?.message)).toContain('Registry missing key "missingKey"');
    expect(err?.info).toMatchObject({ row: 0, col: 0 });
  });

  it('validateRunObj(strict): throws on multiple PIPE_RETURNVAL', async () => {
    const reg = new SimpleRegistry();
    reg.add('noop', { fn: async () => {} });
    reg.add('ret1', { fn: () => 'R1' });
    reg.add('ret2', { fn: () => 'R2' });

    const runObj: PipeRunObj = [
      [{ key: 'noop', type: 'PIPE_TRANSFORMER' }],
      [{ key: 'ret1', type: 'PIPE_RETURNVAL' }, { key: 'ret2', type: 'PIPE_RETURNVAL' }],
    ];
    const pipe = new Pipeline(reg).setMemory({}).setRunObj(runObj);
    const err = await pipe.execute().catch(e => e);

    expect(err?.name).toBe('PipelineError');
    expect(String(err?.message)).toContain('Multiple PIPE_RETURNVAL elements detected');
    expect(err?.info).toMatchObject({ row: 1, col: 1 });
  });

  it('runtime safety: defensive missing key check still fires (if registry changes between validate and execute)', async () => {
    const reg = new SimpleRegistry();
    reg.add('t', { fn: async () => {} });
    reg.add('ret', { fn: () => 'ok' });

    const runObj: PipeRunObj = [
      [{ key: 't', type: 'PIPE_TRANSFORMER' }],
      [{ key: 'ret', type: 'PIPE_RETURNVAL' }],
    ];

    const pipe = new Pipeline(reg).setMemory({}).setRunObj(runObj);

    const realGet = reg.getFromRegistry.bind(reg);
    const spy = vi.spyOn(reg, 'getFromRegistry').mockImplementation((k: string) => {
      if (k === 't') return realGet(k);
      if (k === 'ret') { reg.remove('ret'); }
      return realGet(k);
    });

    const err = await pipe.execute().catch(e => e);
    spy.mockRestore();

    expect(err?.name).toBe('PipelineError');
    expect(String(err?.message)).toContain('No registry entry for key "ret"');
    expect(err?.info).toMatchObject({ row: 1, col: 0 });
  });

  it('return value can be any JS value (object, string, number, null)', async () => {
    const reg = new SimpleRegistry();
    reg.add('t', { fn: async (mem) => { mem.x = 42; } });
    reg.add('retObj', { fn: (mem) => ({ x: mem.x }) });
    reg.add('retStr', { fn: () => 'hello' });
    reg.add('retNum', { fn: () => 123 });
    reg.add('retNull', { fn: () => null });

    let pipe = new Pipeline(reg).setMemory({})
      .transformers([{ key: 't', type: 'PIPE_TRANSFORMER' }])
      .return({ key: 'retObj', type: 'PIPE_RETURNVAL' });
    expect(await pipe.execute()).toEqual({ x: 42 });

    pipe = new Pipeline(reg).setMemory({})
      .transformers([{ key: 't', type: 'PIPE_TRANSFORMER' }])
      .return({ key: 'retStr', type: 'PIPE_RETURNVAL' });
    expect(await pipe.execute()).toBe('hello');

    pipe = new Pipeline(reg).setMemory({})
      .transformers([{ key: 't', type: 'PIPE_TRANSFORMER' }])
      .return({ key: 'retNum', type: 'PIPE_RETURNVAL' });
    expect(await pipe.execute()).toBe(123);

    pipe = new Pipeline(reg).setMemory({})
      .transformers([{ key: 't', type: 'PIPE_TRANSFORMER' }])
      .return({ key: 'retNull', type: 'PIPE_RETURNVAL' });
    expect(await pipe.execute()).toBeNull();
  });

  // --- NEW TESTS FOR ERROR OBJECT HANDLING ---

  it('handles error objects: saves to ErrorHandler, attaches postRunFn, and throws', async () => {
    const reg = new SimpleRegistry();
    reg.add('failStep', {
      fn: async () => ({
        type: 'Error',
        id: 'fail::0',
        error_type: 'TEST_ERROR',
        message: 'simulated failure',
        data: { foo: 'bar' }
      })
    });
    reg.add('ret', { fn: () => 'SHOULD_NOT_REACH' });

    const runObj: PipeRunObj = [
      [{ key: 'failStep', type: 'PIPE_TRANSFORMER' }],
      [{ key: 'ret', type: 'PIPE_RETURNVAL' }],
    ];

    const handler = new TestErrorHandler();
    const pipe = new Pipeline(reg, handler).setMemory({}).setRunObj(runObj);

    const err = await pipe.execute().catch(e => e);
    expect(err.type).toBe('Error');
    expect(err.error_type).toBe('TEST_ERROR');
    expect(typeof err.postRunFn).toBe('function');
    expect(handler.getAll().length).toBe(1);
  });

  it('stops pipeline immediately on error object (later steps skipped)', async () => {
    const reg = new SimpleRegistry();
    const calls: string[] = [];

    reg.add('fail', {
      fn: async () => ({
        type: 'Error',
        id: 'stop-early',
        error_type: 'STOP',
        message: 'fail now'
      })
    });
    reg.add('shouldNotRun', { fn: async () => { calls.push('ran'); } });
    reg.add('ret', { fn: () => 'DONE' });

    const runObj: PipeRunObj = [
      [
        { key: 'fail', type: 'PIPE_TRANSFORMER' },
        { key: 'shouldNotRun', type: 'PIPE_TRANSFORMER' }
      ],
      [{ key: 'ret', type: 'PIPE_RETURNVAL' }]
    ];

    const pipe = new Pipeline(reg).setMemory({}).setRunObj(runObj);
    const err = await pipe.execute().catch(e => e);

    expect(err.type).toBe('Error');
    expect(calls).toEqual([]);
    expect(pipe.getReturnValue()).toBeUndefined();
  });

  it('recovers with postRunFn: swaps handler after failure and continues pipeline', async () => {
    const reg = new SimpleRegistry();
    let firstRun = true;

    reg.add('maybeFail', {
      fn: async () => {
        if (firstRun) {
          firstRun = false;
          return {
            type: 'Error',
            id: 'retry-test',
            error_type: 'RETRYABLE',
            message: 'fail once'
          };
        }
        return 'ok';
      }
    });
    reg.add('ret', { fn: () => 'SUCCESS' });

    const runObj: PipeRunObj = [
      [{ key: 'maybeFail', type: 'PIPE_TRANSFORMER' }],
      [{ key: 'ret', type: 'PIPE_RETURNVAL' }]
    ];

    const handler = new TestErrorHandler();
    const pipe = new Pipeline(reg, handler).setMemory({}).setRunObj(runObj);

    const err = await pipe.execute().catch(e => e);
    expect(err.type).toBe('Error');
    expect(handler.getAll().length).toBe(1);

    const out = await err.postRunFn();
    expect(out).toBe('SUCCESS');
    expect(pipe.getReturnValue()).toBe('SUCCESS');
  });
});