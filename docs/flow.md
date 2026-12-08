# Flow

A flow is how an app's events move through its steps. Its document is wiring: each event type goes to one step, and each of that step's named outlets goes to an event type. Reading the wiring shows the whole flow. Each event runs one step, and its payload says where the flow is.

```
  event (ty, payload: state = place)
     |
     v
  the step wired to ty --> reads the payload: state = place
     |                     reads the store: what has happened since
     |                     does its one thing
     |                     chooses an outlet: accepted
     v
  its writes, its event on outlet "accepted" (wired to ty 131), and its 2, committed together
     |
     v
  event (ty 131, payload: state = check) --> the step wired to 131 --> ...
```

## The wiring

| On event type | Step | Outlet | To event type |
|---|---|---|---|
| order placed | accept_order | accepted | payment due |
| | | refused | order refused |
| payment due | take_payment | paid | order paid |
| | | late | payment check, later |

- One event type goes to one step.
- A step declares its outlets and puts each event on one by name (`ctx.out("accepted", payload)`); the wiring decides which event type it becomes.
- The wiring is checked at load, and the load lists every error: a declared outlet that is not wired, a wired outlet the step does not declare, an outlet to an event type no step takes, an event type wired twice, and a step that does not exist. An event put on an outlet the step never declared fails, and nothing it wrote is kept.
- A step that emits nothing ends that line of the flow.
- A step may emit many events on one outlet: an archive's units, one per unit.

Proven on rannoch branch `toys/processor-root`, round 6, which wires its steps from a JSON list of `{"on": ty, "step": name, "out": {outlet: ty}}`; the document's file format is not settled here.

## The rules

1. An event type goes to one step.
2. A step's named outlets go to event types, checked at load.
3. One event runs one step. Its writes, its emitted events and its 2 commit together, in the event's own transaction.
4. The payload says where the flow is.
5. A delay is a `run_at`.
6. A -1 goes to the dead letter queue, which retries it by the system's settings. An event that ends with an error is a 2 whose data is the error message, and it is done.

Every other behaviour a flow needs, an app builds as steps from these rules, a read of the store, and `run_at`: branch, fan-out, gather, join, guard, latest per key, settle, deadline, schedule. [processor-crates.md](processor-crates.md) shows each, proven.

## The rule for acting

The payload says where the flow is; the store says what has happened since. A step that acts on the world (ships, charges, sends) first reads the store with one query of its own. Without that read, a cancel that lands between `paid` and `ship` lets the order ship after its stock is released.

## Replays

Sending a flow's first event again changes nothing it stores: the tables' own keys decide whether a row is new. Anything that reaches outside rannoch keys its own effect, because a replayed flow sends its outside requests again.

See [processor.md](processor.md) for what a step is, [processor-crates.md](processor-crates.md) for writing one, [ontology.md](ontology.md) for what a step writes, and [queue.md](queue.md) for how an event reaches it.

Requirements: FR-RANNOCH-119. Design: RESEARCH 01a248a0-425c (the flow walk).
