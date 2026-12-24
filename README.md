# Pipeliner

A lightweight, registry-driven pipeline execution engine for TypeScript and Node.js.

Pipeliner separates **what to execute** from **how to execute it**. Define a workflow as a collection of named steps, register their implementations, and execute them against shared memory. Pipelines can report progress, pause, resume from a specific position, and recover from structured failures.

Useful for automation workflows, data processing, background jobs, and multi-step operations.

## Installation

```bash
npm install @desire_rawr/pipeliner
```

## Quick start

```ts
import { Pipeline, SimpleRegistry } from "@desire_rawr/pipeliner";

const registry = new SimpleRegistry();

registry.add("normalize", {
  fn: (memory) => {
    memory.name = memory.name.trim();
  },
});

registry.add("uppercase", {
  fn: (memory) => {
    memory.name = memory.name.toUpperCase();
  },
});

registry.add("log", {
  fn: (memory) => {
    console.log("Processed:", memory.name);
  },
});

registry.add("result", {
  fn: (memory) => ({ name: memory.name }),
});

const pipeline = new Pipeline(registry)
  .setMemory({ name: "  Pipeliner  " })
  .transformers([
    { key: "normalize", type: "PIPE_TRANSFORMER" },
    { key: "uppercase", type: "PIPE_TRANSFORMER" },
  ])
  .interceptors([
    { key: "log", type: "PIPE_INTERCEPTOR" },
  ])
  .return({ key: "result", type: "PIPE_RETURNVAL" });

const result = await pipeline.execute();
console.log(result); // { name: "PIPELINER" }
```

## Core concepts

| Concept | Purpose |
| --- | --- |
| Registry | Maps unique step keys to synchronous or asynchronous functions. |
| Run object | A two-dimensional array describing the order of execution. |
| Memory | A shared mutable object available to every step. |
| Metadata | The current zero-based row and column of execution. |
| Progress bus | Receives notifications when steps start, finish, or return a structured error. |

### Step types

| Type | Purpose |
| --- | --- |
| `PIPE_TRANSFORMER` | Performs work or updates shared memory. |
| `PIPE_INTERCEPTOR` | Performs side effects such as logging, validation, or persistence. |
| `PIPE_RETURNVAL` | Returns the final result and ends execution. |

Transformers and interceptors have the same execution semantics. Their return values are not automatically assigned to memory; update memory explicitly. A return-value step uses its function's return value as the pipeline result.

### Execution model

```text
                   Shared memory
                         |
     Row 0      [fetch] -> [normalize]
                              |
     Row 1                  [log]
                              |
     Row 2                 [return]
                              |
                           Result
```

Steps run sequentially, from left to right and then top to bottom. Asynchronous functions are awaited before execution continues. Rows organize steps; they do not execute in parallel.

## Declarative workflows

Instead of using the fluent builder, provide a run object directly:

```ts
import { Pipeline, SimpleRegistry, type PipeRunObj } from "@desire_rawr/pipeliner";

const registry = new SimpleRegistry();

registry.add("increment", {
  fn: (memory) => {
    memory.count += 1;
  },
});

registry.add("finish", {
  fn: (memory) => memory.count,
});

const workflow: PipeRunObj = [
  [{ key: "increment", type: "PIPE_TRANSFORMER" }],
  [{ key: "increment", type: "PIPE_TRANSFORMER" }],
  [{ key: "finish", type: "PIPE_RETURNVAL" }],
];

const pipeline = new Pipeline(registry)
  .setMemory({ count: 0 })
  .setRunObj(workflow);

console.log(await pipeline.execute()); // 2
```

Because a run object contains step descriptors rather than functions, it can be serialized as JSON and stored separately from its implementation. Your application is responsible for restoring memory and recreating the registry.

## Real-world example: batch catalog processing

Pipeliner was built for multi-step automation workflows: processing input folders, uploading assets, mapping records to different external schemas, and exporting the results in batches.

The following self-contained example simulates that workflow with ordinary product inventory. The same registered steps and workflow are reused for every record, while each pipeline gets its own memory.

```text
Input record
    |
    v
Normalize data
    |
    v
Upload images (async)
    |
    v
Map to catalog row -> Map to inventory row
    |
    v
Return mapped records
    |
    v
Collect results for bulk export
```

```ts
import { Pipeline, SimpleRegistry, type PipeMemory, type PipeRunObj } from "@desire_rawr/pipeliner";

type Product = {
  sku: string;
  title: string;
  price: number;
  images: string[];
};

const products: Product[] = [
  {
    sku: "BK-001",
    title: "  Notebook  ",
    price: 12.50,
    images: ["notebook-front.jpg"],
  },
  {
    sku: "PN-002",
    title: "  Fountain Pen ",
    price: 25,
    images: ["pen.jpg"],
  },
];

// Demo adapter: replace with your asynchronous asset service.
async function uploadImages(paths: string[]): Promise<string[]> {
  return paths.map(
    (path) => `https://example.com/assets/${encodeURIComponent(path)}`,
  );
}

const registry = new SimpleRegistry();

registry.add("normalize", {
  fn: (mem: PipeMemory) => {
    mem.product = {
      ...mem.input,
      title: mem.input.title.trim(),
    };
  },
});

registry.add("uploadImages", {
  fn: async (mem: PipeMemory) => {
    mem.result.imageUrls = await uploadImages(mem.product.images);
  },
});

registry.add("mapToCatalog", {
  fn: (mem: PipeMemory) => {
    mem.result.catalogRow = {
      id: mem.product.sku,
      name: mem.product.title,
      price: mem.product.price,
      images: mem.result.imageUrls,
    };
  },
});

registry.add("mapToInventory", {
  fn: (mem: PipeMemory) => {
    mem.result.inventoryRow = {
      SKU: mem.product.sku,
      Title: mem.product.title,
      UnitPrice: mem.product.price,
    };
  },
});

registry.add("returnResult", {
  fn: (mem: PipeMemory) => mem.result,
});

const workflow: PipeRunObj = [
  [{ key: "normalize", type: "PIPE_TRANSFORMER" }],
  [{ key: "uploadImages", type: "PIPE_TRANSFORMER" }],
  [
    { key: "mapToCatalog", type: "PIPE_TRANSFORMER" },
    { key: "mapToInventory", type: "PIPE_TRANSFORMER" },
  ],
  [{ key: "returnResult", type: "PIPE_RETURNVAL" }],
];

const catalogRows = [];
const inventoryRows = [];

for (const product of products) {
  const pipeline = new Pipeline(registry)
    .setMeta({ sku: product.sku })
    .setMemory({ input: product, result: {} })
    .setRunObj(workflow);

  const result = await pipeline.execute();

  catalogRows.push(result.catalogRow);
  inventoryRows.push(result.inventoryRow);
}

console.log(catalogRows);
console.log(inventoryRows);

// Pass the collected rows to your own CSV/XLSX exporters or API clients.
```

This separation lets you add, remove, or reorder workflow steps without rewriting the individual implementations. For instance, you can omit image uploads when an export does not need image URLs, provided the remaining steps do not depend on them.

File reading, API calls, export formats, and persistence are application-level concerns. Pipeliner orchestrates them rather than implementing those services itself.

## Step functions

Each registered function receives the pipeline memory, complete run object, and current execution position:

```ts
registry.add("inspect", {
  fn: async (memory, runObj, meta) => {
    console.log("Position:", meta.row, meta.col);
    console.log("Workflow:", runObj);
    console.log("Memory:", memory);
  },
});
```

Functions may be synchronous or asynchronous.

## Progress tracking

Pipeliner sends progress events through a notification bus. By default it uses the shared `ShopBus` from `@desire_rawr/shopnotifications`. You can also inject your own object with a `notify(event)` method.

```ts
import { Pipeline, SimpleRegistry, type PipelineProgress } from "@desire_rawr/pipeliner";

const registry = new SimpleRegistry();

registry.add("work", {
  fn: (memory) => {
    memory.done = true;
  },
});

registry.add("finish", {
  fn: (memory) => memory.done,
});

const bus = {
  notify(event: PipelineProgress) {
    console.log(
      event.pipelineId,
      event.phase,
      event.key,
      event.completed + "/" + event.total,
    );
  },
};

const pipeline = new Pipeline(registry, undefined, bus)
  .setMeta({ taskId: "task-123" })
  .transformers([{ key: "work", type: "PIPE_TRANSFORMER" }])
  .return({ key: "finish", type: "PIPE_RETURNVAL" });

await pipeline.execute();
```

Progress events include:

- `pipelineId`: unique identifier for the pipeline.
- `phase`: `start`, `end`, or `error`.
- `row` and `col`: zero-based execution position.
- `key` and `type`: current step.
- `completed` and `total`: completed step count for the current execution and total configured steps.

Additional context can be attached using `setMeta()`. Use custom keys that do not conflict with built-in progress fields.

## Pause and resume

A pipeline can pause cooperatively and resume from an explicit position:

```ts
import { Pipeline, SimpleRegistry } from "@desire_rawr/pipeliner";

const registry = new SimpleRegistry();
const pipeline = new Pipeline(registry);

registry.add("prepare", {
  fn: (memory) => {
    memory.prepared = true;
    pipeline.pause();
  },
});

registry.add("finish", {
  fn: (memory) => memory.prepared,
});

pipeline
  .transformers([{ key: "prepare", type: "PIPE_TRANSFORMER" }])
  .return({ key: "finish", type: "PIPE_RETURNVAL" });

await pipeline.execute();

console.log(pipeline.getMeta()); // { row: 0, col: 0 }

const result = await pipeline.resumeFrom(1, 0);
console.log(result); // true
```

`resumeFrom(row, col)` starts execution at the supplied coordinates, including the specified step. Use the next step's coordinates after a successful pause, or the failed step's coordinates when retrying. `resume()` alone sets the running flag; it does not start a new execution.

## Error handling and recovery

A step can return a structured error object with `type: "Error"`. Pipeliner stops execution, reports an error progress event, and rejects the execution promise.

```ts
import { Pipeline, SimpleRegistry } from "@desire_rawr/pipeliner";

const registry = new SimpleRegistry();
let retry: (() => Promise<unknown>) | undefined;

const errorHandler = {
  set(error: { postRunFn?: () => Promise<unknown> }) {
    retry = error.postRunFn;
  },
};

registry.add("validate", {
  fn: (memory) => {
    if (!memory.valid) {
      return {
        type: "Error",
        error_type: "VALIDATION_ERROR",
        id: "invalid-input",
        message: "Input failed validation",
      };
    }
  },
});

registry.add("finish", {
  fn: () => "Success",
});

const pipeline = new Pipeline(registry, errorHandler)
  .setMemory({ valid: false })
  .transformers([{ key: "validate", type: "PIPE_TRANSFORMER" }])
  .return({ key: "finish", type: "PIPE_RETURNVAL" });

try {
  await pipeline.execute();
} catch (error) {
  console.error(error);
  pipeline.memory.valid = true;

  // The recovery callback is provided to the error handler.
  if (retry) {
    console.log(await retry()); // Success
  }
}
```

The thrown structured error does not include the executable recovery callback. Ordinary thrown exceptions and rejected step promises propagate to the caller; they do not use this structured-error recovery mechanism automatically.

## Cancellation

Call `pipeline.cancel()` to request cancellation of an active execution.

Cancellation is cooperative: it does not interrupt arbitrary asynchronous work already running inside a step. The engine checks for cancellation around step execution. If cancellation must stop an underlying request or operation, implement that behavior inside the registered function.

## API reference

```ts
new Pipeline(registry, errorHandler?, bus?, id?)
```

### Pipeline

| Method | Description |
| --- | --- |
| `setMemory(memory)` | Set shared pipeline memory. |
| `setRunObj(runObj)` | Set the workflow definition. |
| `transformers(steps)` | Append a row of step descriptors. |
| `interceptors(steps)` | Append a row of step descriptors. |
| `return(step)` | Append the return-value step. |
| `setMeta(meta)` | Set additional context for progress events. |
| `execute()` | Validate and execute the configured workflow. |
| `pause()` | Request a pause. |
| `resume()` | Set the execution running flag. |
| `resumeFrom(row, col)` | Execute from the specified position. |
| `cancel()` | Request cancellation. |
| `getMeta()` | Get a copy of the current position. |
| `getReturnValue<T>()` | Get the last return value. |
| `validateRunObj(strict?)` | Validate the workflow and registered steps. |

### SimpleRegistry

| Method | Description |
| --- | --- |
| `add(key, entry)` | Register or replace a step implementation. |
| `remove(key)` | Remove a registered step. |
| `getFromRegistry(key)` | Retrieve a registered entry, if present. |

### Workflow validation

Before execution, Pipeliner checks that the workflow has non-empty rows, every step has a non-empty key and supported type, every key has a callable registered implementation, and exactly one return-value step is present in strict mode.

Place your return-value step at the end of the workflow, because execution stops when it is reached.

## Development

```bash
npm install
npm run build
npm test -- --run
```

The package is written in TypeScript and uses Vitest for testing.

## License

ISC.
