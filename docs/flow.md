# Flow

A flow is its steps. Each step takes one event type and gives event types, as a typed function takes its input and gives its output. An event runs the step that takes its type, and the events that step emits run the steps that take theirs. No one draws or wires the flow: it follows from what each step takes and gives, so it holds thousands of steps, and a person or an agent adds one by saying what it takes and gives. The load checks the types and lists every error: each type is taken by one step, and each type a step gives is taken by a step.

| Step | Takes | Gives |
|---|---|---|
| accept_order | order placed | payment due, order refused |
| take_payment | payment due | ship order, payment due |
| ship | ship order | |
| notify | order refused | |

Design: [Workflows with TypeScript and Deno](https://sean.silvius.me/posts/typescript-workflows/) (2022).

## The step

A step does one thing to one event and finishes it ([event.md](event.md)). It implements rannoch-processor's root trait:

```
  process(event, ctx)
     1. read the payload      where the flow is
     2. read the store        what has happened since
     3. do its one thing
     4. ctx.store()                  write the app's rows
        ctx.out(ty, data)            emit an event of a type it gives
        ctx.out_after(ty, data, ms)  emit one with a run_at
     -> Ok:  its 2, with its writes and the events it emits
     -> Err: its -1, to the dead letter queue
```

- `Processor::process(&Event, &mut Ctx) -> Result<(), String>`
- `Processor::takes` and `Processor::gives`: the type it takes and the types it gives
- `Event`: its id, type and data
- `Ctx::store`, `Ctx::out`, `Ctx::out_after`, `Ctx::now`, and `Ctx::answer` for a query ([reading.md](reading.md))

The root knows nothing about what steps do, and imports no step's crate.

## Control structures

- **Sequence:** a step gives the type the next step takes: take_payment gives ship order.
- **Branch:** the step emits one type or another: accept_order emits payment due or order refused.
- **Loop:** a step gives a type taken earlier, or its own: take_payment gives payment due.
- **Wait:** an event emitted with a `run_at`: when a payment is late, take_payment emits payment due a day later.
- **Fan-out:** the step emits many events.
- **Join:** each arrival records itself in the store, and the one that finds them all there emits the event that follows.
- **End:** the step gives nothing: ship and notify.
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
