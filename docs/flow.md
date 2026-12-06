# Flow

A flow is a walk. Each event is one step of it, and its payload says where the walk is. A processor reads the payload, does its one thing, and emits the next event with the payload updated. The walk ends when a processor emits nothing.

```
  event (ty, payload: state = place)
     |
     v
  processor for ty --> reads the payload: state = place
     |                 reads the store: what has happened since
     |                 does its one thing
     v
  its writes, its next event (state = check) and its 2, committed together
     |
     v
  event (ty, payload: state = check) --> processor for ty --> ...
```

## What a walk can do

Every feature is an emit and a read of the store. No processor runs another processor's step, and nothing is held in memory between events.

| Feature | How the walk does it |
|---|---|
| branch | The processor picks which next to emit. |
| wait | A next with a later run_at, for example a payment due in three days. |
| fan-out | One event emits many, for example an archive's 5,000 units. |
| gather | Each unit records itself. The one that finds all of them recorded records the check. |
| join | Two facts arrive in either order. Whichever finds the other already stored releases the order. |
| reply | Another flow answers by emitting an event at this flow's state, for example `paid`. |
| enter mid-walk | An event arrives at a state the walk is in, for example `cancel`. |
| schedule | The processor emits itself for the next run time, computed from now, so it never drifts and runs once after downtime. |
| error | A processor returns -1, and the dead letter queue retries it by the system's settings. An event that ends with an error is a 2 whose data is the error message, and it is done. |

## The rule for acting

The payload says where the walk is. The store says what has happened since. A state that acts on the world (ships, charges or sends) first reads the store with one query of its own. Without that read, a cancel that lands between `paid` and `ship` lets the order ship after its stock is released.

## Replays

Sending a flow's first event again changes nothing it stores: the tables' own keys decide whether a row is new. Anything that reaches outside rannoch keys its own effect, because a replayed walk sends its outside requests again.

See [processor.md](processor.md) for what a processor is, and [queue.md](queue.md) for how an event reaches it.
Requirements: FR-RANNOCH-119. Design: RESEARCH 01a248a0-425c (the flow walk).
