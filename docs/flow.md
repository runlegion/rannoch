# Flow

A flow is the app's steps, wired: each event type goes to one step, and each of a step's named outlets goes to an event type. The wiring is checked at load, and the load lists every error.

| Event type | Step | Outlet | Goes to |
|---|---|---|---|
| order placed | accept_order | accepted | payment due |
| | | refused | order refused |
| payment due | take_payment | paid | ship order |
| | | late | payment due |
| ship order | ship | | |
| order refused | notify | | |

## The step

A step does one thing to one event and finishes it ([event.md](event.md)). It implements rannoch-processor's root trait:

```
  process(event, ctx)
     1. read the payload      where the flow is
     2. read the store        what has happened since
     3. do its one thing
     4. ctx.store()                      write the app's rows
        ctx.out(outlet, data)            emit a next
        ctx.out_after(outlet, data, ms)  emit a next with a run_at
     -> Ok:  its 2, with its writes and its nexts
     -> Err: its -1, to the dead letter queue
```

- `Processor::process(&Event, &mut Ctx) -> Result<(), String>`
- `Processor::outlets`: the named outlets it may emit on
- `Event`: its id, type and data
- `Ctx::store`, `Ctx::out`, `Ctx::out_after`, `Ctx::now`, and `Ctx::answer` for a query ([reading.md](reading.md))

The root knows nothing about what steps do, and imports no step's crate.

## Control structures

- **Sequence:** an outlet goes to the next event type: `paid` to ship order.
- **Branch:** the step emits on one outlet or another: `accepted` or `refused`.
- **Loop:** an outlet goes back to an earlier event type, or to its own: `late` to payment due.
- **Wait:** a next with a `run_at`: `late`, a day later.
- **Fan-out:** the step emits many nexts.
- **Join:** each arrival records itself in the store, and the one that finds them all emits the next.
- **End:** the step emits nothing: ship and notify.
- **Error:** the step returns `Err`, and its -1 goes to the dead letter queue, which retries it by the system's settings. An event that ends with an error is a 2 whose data is the error message, and it is done.

## Patterns

An app builds the rest from these and a read of its store:

| Pattern | How | Proven by |
|---|---|---|
| Guard | A step that acts on the world first reads the store for what has happened since. | round 2, F5; round 3, W6 |
| Deadline | The step emits a check with a later `run_at`; the check reads whether the thing happened. | round 1, P2, P4; round 5, D1 |
| Settle | Each change emits a check with a later `run_at`; a check that finds a newer change emits nothing. | round 5, T1 |
| Latest per key | Each change writes a row for its key; a step that finds a newer one for its key emits nothing. | round 5, T1 |
| Schedule | The step emits itself for its next run time, computed from now. | round 2, F11 |

The guard: a cancel can land between `paid` and `ship`, and the payload cannot know, so `ship` reads the store first. Without that read, 150 of 300 orders paid and cancelled at the same instant shipped after their stock was released; with it, none did.

```rust
impl Processor for Ship {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let order = ev.data["order"].as_str().unwrap_or_default();
        let released: i64 = ctx.store().query_row(q::RELEASED, [order], |r| r.get(0)).map_err(e)?;
        let write = if released > 0 { q::INSERT_REFUND } else { q::INSERT_SHIPMENT };
        ctx.store().execute(write, [order]).map_err(e)?;
        Ok(())
    }
}
```

## The queue is an event queue

| Instead of | Write |
|---|---|
| A flow run with state, joined to its reply by a correlation id | The reply as an event carrying the key it answers; a join reads the store by that key. |
| Asking the queue to coalesce, skip or replace events it holds | Events stay events. The step reads the store and, when its event is stale, emits nothing. |
| An outside system as the queue, with rannoch holding nothing | The outside system is a producer; its reports arrive as events. |
| Running to empty and stopping | A queue runs for the life of the app. Waiting events cost nothing. |
| Several steps sharing values inside one event | One step, as large as the work, or two steps with the value in the payload. |

Proof: rannoch branch `toys/processor-root`, rounds 1 to 3, 5 and 6. Requirements: FR-RANNOCH-119, FR-RANNOCH-124.
