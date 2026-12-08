# Processor

A processor does one thing to one event. It implements rannoch-processor's root trait, and the queue calls it for every event of the ty it is wired to.

```
  process(event, ctx)
     1. read the payload            where the walk is
     2. read the store              what has happened since (its own queries)
     3. do its one thing
     4. ctx.store()                 the event's own transaction: writes through
                                    its crate's queries.rs
        ctx.out(outlet, next)       next events, on a named outlet
        ctx.out_after(outlet, next, ms)   next events for later
     -> Ok:  its writes, its nexts and the event's 2 commit together
     -> -1:  nothing is written; it goes to the dead letter queue
```

## The root

The root trait knows nothing about what processors do. It gives every processor the same things:

- `Processor::process(&Event, &mut Ctx) -> Result<(), String>`
- `Event`: its id, ty, data and source. The source is the id of the event whose step put this one out, or none for an event from outside (rannoch-core's `Event::source`). It is the event's own data, so a step may write it into the app's rows; `why` reads it there ([reading.md](reading.md)). The toy's `Event` lacks it until round 8.
- `Processor::outlets`, the named outlets it may put events on
- `Ctx::store`, `Ctx::out`, `Ctx::out_after` and `Ctx::now`
- `Ctx::answer`, a query's result for its caller ([query.md](query.md)); round 7 added it, since a query needs one and an event has no caller
- `FlowState`, to read a payload's state and give the payload at another state

The root imports no processor crate.

## Store and emit

`store` is the event's own transaction. A processor writes through it, and its writes, its next events and the event's 2 commit together. A processor puts each next event on one of its outlets, and the wiring ([flow.md](flow.md)) sends it to an event type. A processor that returns -1 writes none of them.

## Queries and options

Each `processor-*` crate keeps the SQL its processors run in one `queries.rs`. Each query is prepared once in the event's transaction and run with different values: kessel's 44,754-row facefx unit is one prepared insert per table. Each processor's options are a typed struct. At load, every processor's options are parsed, and every query is prepared against the migrated schema. Any error fails the load, and the load lists every error.

## Failure

A processor that fails returns -1, and the -1 goes to the dead letter queue, which retries it by the system's settings. Neither the processor nor the flow names a retry. An event that ends with an error is a 2 whose data is the error message, and it is done. See [queue.md](queue.md).

## Processor crates

rannoch-processor-agent, rannoch-processor-onnx and rannoch-processor-retrieve are processors on the same trait. Each checks its own input and output, and a mismatch is its -1.

Requirements: FR-RANNOCH-119, FR-RANNOCH-124, FR-RANNOCH-120 to 122. Design: RESEARCH 01a248a0-425c (the flow walk).
