# Processor

A processor is a step: it does one thing to one event and finishes it. The event's 2, its -1 and its nexts are events, so a step is a producer too ([event.md](event.md)). It implements rannoch-processor's root trait, and the queue calls it for every event of the type it is wired to.

```
  process(event, ctx)
     1. read the payload       where the flow is
     2. read the store         what has happened since
     3. do its one thing
     4. ctx.store()                      write the app's rows
        ctx.out(outlet, data)            put what it made on an outlet;
        ctx.out_after(outlet, data, ms)  the flow sends it on by that
                                         outlet's next (flow.md)
     -> Ok:  its writes, its nexts and the event's 2
     -> Err: a -1, to the dead letter queue
```

## The root

- `Processor::process(&Event, &mut Ctx) -> Result<(), String>`
- `Processor::outlets`, the named outlets it may put events on
- `Event`: its id, ty and data
- `Ctx::store`, `Ctx::out`, `Ctx::out_after` and `Ctx::now`
- `Ctx::answer`, a query's result for its caller ([query.md](query.md))

The root knows nothing about what processors do, and imports no processor crate.

Requirements: FR-RANNOCH-119, FR-RANNOCH-124.
