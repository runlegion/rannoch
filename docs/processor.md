# Processor

A processor does one thing to one event. It implements rannoch-processor's root trait, and the queue calls it for every event of the ty it is wired to.

```
  process(event, ctx)
     1. read the payload            where the walk is
     2. read the store              what has happened since (its own queries)
     3. do its one thing
     4. ctx.store(row)              rows for its tables
        ctx.emit(next)              next events
        ctx.emit_after(next, ms)    next events for later
     -> Ok:  the event's 2 is written with its rows and nexts, in one transaction
     -> Err: nothing is written; the system retries by the ty's settings
```

## The root

The root trait knows nothing about what processors do. It gives every processor the same things:

- `Processor::process(&Event, &mut Ctx) -> Result<(), String>`
- `Ctx::store`, `Ctx::emit`, `Ctx::emit_after` and `Ctx::now`
- `FlowState`, to read a payload's state and give the payload at another state

The root imports no processor crate.

## Store and emit

A processor's rows and next events are not written when it calls `store` or `emit`. They go with the event's 2 to the append, which writes the 2, the rows and the nexts in one transaction, many events to a commit. An event that has its 2 has its rows and nexts. A processor that returns an error writes none of them. See [inbox.md](inbox.md).

Each insert is `INSERT ... ON CONFLICT DO NOTHING`, so a table's own keys decide whether a rerun adds a row. A row the table refuses fails its own event with a -1, not the batch.

## Queries and options

Each processor keeps its SQL in its own `queries.rs`. Each query is prepared once and run with different values. Each processor's options are a typed struct. At load, every processor's options are parsed, and every query is prepared against the migrated schema. Any error fails the load, and the load lists every error.

## Failure

A processor that fails returns an error. It never names a retry: the system retries by the ty's settings. See [queue.md](queue.md).

## Processor crates

rannoch-processor-agent, rannoch-processor-onnx and rannoch-processor-retrieve are processors on the same trait. Each checks its own input and output, and a mismatch is its error.

Requirements: FR-RANNOCH-119, FR-RANNOCH-124, FR-RANNOCH-120 to 122. Design: RESEARCH 01a248a0-425c (the flow walk).
