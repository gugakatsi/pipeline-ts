// tests/pipeline.progress.test.ts
import { describe, it, expect, beforeEach } from "vitest";
import { Pipeline } from "../src/Pipeline";
import { ShopBus } from "@desire_rawr/shopnotifications/src/ShopNotifications";
import { SimpleRegistry, type PipeRunObj } from "../src/Types";

function collectProgressDuring<T>(
  fn: () => Promise<T>,
  timeout = 10
): Promise<{ result: T; events: any[] }> {
  const events: any[] = [];
  const unsub = ShopBus.subscribe((evt) => events.push(evt));
  return new Promise(async (resolve, reject) => {
    try {
      const result = await fn();
      setTimeout(() => {
        unsub();
        resolve({ result, events });
      }, timeout);
    } catch (err) {
      setTimeout(() => {
        unsub();
        reject(err);
      }, timeout);
    }
  });
}

describe("Pipeline progress integration", () => {
  beforeEach(() => {
    ShopBus.clear(); // reset bus before each test
  });

  it("emits start/end for each element and final return", async () => {
    const reg = new SimpleRegistry();
    reg.add("t1", { fn: async (mem) => (mem.a = 1) });
    reg.add("t2", { fn: async (mem) => (mem.b = 2) });
    reg.add("ret", { fn: (mem) => ({ sum: mem.a + mem.b }) });

    const runObj: PipeRunObj = [
      [
        { key: "t1", type: "PIPE_TRANSFORMER" },
        { key: "t2", type: "PIPE_TRANSFORMER" },
      ],
      [{ key: "ret", type: "PIPE_RETURNVAL" }],
    ];

    const pipe = new Pipeline(reg).setMemory({}).setRunObj(runObj);

    const { result, events } = await collectProgressDuring(() => pipe.execute());
    expect(result).toEqual({ sum: 3 });

    const phases = events.map((e) => `${e.phase}:${e.key}`);
    expect(phases).toEqual([
      "start:t1",
      "end:t1",
      "start:t2",
      "end:t2",
      "start:ret",
      "end:ret",
    ]);
  });

  it("emits error when a step returns error object", async () => {
    const reg = new SimpleRegistry();
    reg.add("fail", {
      fn: async () => ({
        type: "Error",
        id: "X1",
        error_type: "TEST",
        message: "boom",
      }),
    });
    reg.add("ret", { fn: () => "SHOULD_NOT_RUN" });

    const runObj: PipeRunObj = [
      [{ key: "fail", type: "PIPE_TRANSFORMER" }],
      [{ key: "ret", type: "PIPE_RETURNVAL" }],
    ];

    const pipe = new Pipeline(reg).setMemory({}).setRunObj(runObj);

    const { events } = await collectProgressDuring(() =>
      pipe.execute().catch((e) => e)
    );

    const phases = events.map((e) => `${e.phase}:${e.key}`);
    expect(phases).toEqual(["start:fail", "error:fail"]);
  });

  it("attaches pipelineId consistently across events", async () => {
    const reg = new SimpleRegistry();
    reg.add("t", { fn: (mem) => (mem.x = 42) });
    reg.add("ret", { fn: (mem) => mem.x });

    const runObj: PipeRunObj = [
      [{ key: "t", type: "PIPE_TRANSFORMER" }],
      [{ key: "ret", type: "PIPE_RETURNVAL" }],
    ];

    const pipe = new Pipeline(reg).setMemory({}).setRunObj(runObj);

    const { result, events } = await collectProgressDuring(() => pipe.execute());
    expect(result).toBe(42);

    const ids = new Set(events.map((e) => e.pipelineId));
    expect(ids.size).toBe(1);
    expect([...ids][0]).toBe(pipe.id);
  });

  it("supports multiple pipelines emitting concurrently", async () => {
    const reg = new SimpleRegistry();
    reg.add("t", { fn: (mem) => (mem.done = true) });
    reg.add("ret", { fn: (mem) => mem.done });

    const runObj: PipeRunObj = [
      [{ key: "t", type: "PIPE_TRANSFORMER" }],
      [{ key: "ret", type: "PIPE_RETURNVAL" }],
    ];

    const pipe1 = new Pipeline(reg).setMemory({}).setRunObj(runObj);
    const pipe2 = new Pipeline(reg).setMemory({}).setRunObj(runObj);

    const { events } = await collectProgressDuring(() =>
      Promise.all([pipe1.execute(), pipe2.execute()])
    );

    const ids = new Set(events.map((e) => e.pipelineId));
    expect(ids.size).toBe(2);
  });

  it("emits progress for logger interceptors", async () => {
    const reg = new SimpleRegistry();
    reg.add("transform", { fn: (mem) => (mem.value = "x") });
    reg.add("logger", {
      fn: (mem) => {
        mem.logs = (mem.logs || []).concat("logged");
      },
    });
    reg.add("ret", { fn: (mem) => mem });
  
    const runObj: PipeRunObj = [
      [{ key: "transform", type: "PIPE_TRANSFORMER" }],
      [{ key: "logger", type: "PIPE_INTERCEPTOR" }],
      [{ key: "ret", type: "PIPE_RETURNVAL" }],
    ];
  
    const pipe = new Pipeline(reg).setMemory({}).setRunObj(runObj);
  
    const { result, events } = await collectProgressDuring(() => pipe.execute());
    expect(result.value).toBe("x");
    expect(result.logs).toEqual(["logged"]);
  
    const loggerEvents = events.filter((e) => e.key === "logger");
    expect(loggerEvents.length).toBeGreaterThan(0);
    expect(loggerEvents[loggerEvents.length - 1].phase).toBe("end");
  });

  it("progress stream can be used as structured logs", async () => {
    const reg = new SimpleRegistry();
    reg.add("step1", { fn: (mem) => (mem.a = 1) });
    reg.add("step2", { fn: (mem) => (mem.b = 2) });
    reg.add("ret", { fn: (mem) => mem });

    const runObj: PipeRunObj = [
      [
        { key: "step1", type: "PIPE_TRANSFORMER" },
        { key: "step2", type: "PIPE_TRANSFORMER" },
      ],
      [{ key: "ret", type: "PIPE_RETURNVAL" }],
    ];

    const pipe = new Pipeline(reg).setMemory({}).setRunObj(runObj);

    const { result, events } = await collectProgressDuring(() => pipe.execute());
    expect(result).toMatchObject({ a: 1, b: 2 });

    const logs = events.map(
      (e) =>
        `[${e.pipelineId}] ${e.phase.toUpperCase()} ${e.key} (${e.completed}/${e.total})`
    );

    expect(logs[0]).toContain("START step1");
    expect(logs[logs.length - 1]).toContain("END ret");
  });
});