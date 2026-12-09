# Flow

A flow is a complete command structure, as a workflow is: every event type it takes, the step that runs for each, and where each of that step's outcomes goes next. Its document is wiring: each event type goes to one step, and each of that step's named outlets goes on by its next, one of three control structures: a `to`, a `branch` or a `wait`. Reading the wiring shows the whole flow, from the events that enter it to every way it ends.

Part of Westwind's order flow:

| On event type | Step | Outlet | Next |
|---|---|---|---|
| order placed | check_standing | checked | branch on `standing`: `good` to payment due, else to order refused |
| payment due | bill | billed | wait 3 days for payment made with the same `order`: a match to ship order, the timeout to stock released, a late match to refund due |
| ship order | pack | packed | to parcel sent, each of `parcels` |
| parcel sent | hand_over | handed | to delivery check, 2 days later |
| order refused | notify | | |

## Control structures

A step does its one thing and puts what it made on one of its outlets. Where that goes is the flow's: each outlet's next is one of these three.

- **to**: one event of the type it names.
  - `shape`: the event's data, field by field, from the outlet's data; by default the outlet's data as it is.
  - `delay`: the event comes due that much later, as its `run_at`.
  - `each`: a list field of the outlet's data. One event goes out per item, which its `shape` reads as `$item`.
- **branch**: on one field of the outlet's data. The first case whose `when` equals the field's value sends its `to`; when no case does, `else` sends its own.
- **wait**: for an event of the type it names with the same key, for a time it names. On the first match in time it sends its `next`; when the time runs out with no match, its `timeout`; on the first match after that, its `late`, when it has one. Each is sent at most once. The wait is itself an event, due when its time runs out. The event waited for runs its own step as it would without the wait, and `next` and `late` can read its data as `$got.<field>`.

A step that puts nothing out ends its part of the flow there.

These are the three forms of a next as built in rannoch-processor (`To`, `Branch` with its `Case`s, and `Wait`). A flow keeps them when the step becomes the processor (rannoch#263).

## In workflow terms

The names on the left are the workflow control-flow patterns (Russell, ter Hofstede, van der Aalst and Mulyar, 2006).

| Workflow | In a rannoch flow |
|---|---|
| The definition | The wiring |
| A task | The one step wired to an event type |
| Sequence | A `to` |
| Exclusive choice | A `branch`, or the step picks its outlet |
| Parallel split, multi-choice | The step puts out on several outlets |
| Multiple instances | A `to` with `each` |
| Timer | A `to` with a `delay` |
| Deferred choice, deadline | A `wait`: a match, its timeout, or a late match |
| Synchronization, n-out-of-m join | A gather step: each arrival records itself, and the one that finds the count it waits for puts out the next, once |
| Arbitrary cycles, recursion | A next to an earlier event type, or to the step's own |
| Milestone, cancel case | A guard step: it reads the store before it acts, and puts out nothing when the case has moved on |
| Critical section | A serial lane, whose events run one at a time ([inbox.md](inbox.md)) |
| Trigger | An event from outside the flow: the app, a webhook or another flow sends it |
| Implicit termination | A step that puts out nothing |
| Retry | A -1, which the dead letter queue retries |
| Fail | A step that finishes its event in error |
| A run and its state | The events of one run, and the payload each carries |
| The run's history | Its events in `_events`, each linked by its source to the one that caused it |

## The rules

1. An event type goes to one step.
2. Each of a step's named outlets goes on by its next: a `to`, a `branch` or a `wait`. The wiring is checked at load, and the load lists every error.
3. One event runs one step, and the step finishes its event: its writes, its next events and its 2 commit together ([event.md](event.md)).
4. The payload says where the flow is.
5. A delay is a `run_at`: a `to`'s `delay`, a step's `out_after`, and a `wait`'s time.
6. A -1 goes to the dead letter queue, which retries it by the system's settings. An event that ends with an error is a 2 whose data is the error message, and it is done.

Everything else a flow needs (gather, join, guard, latest per key, settle, schedule) an app builds as steps from these rules, a read of its store, and `run_at`. [processor-crates.md](processor-crates.md) shows each.

Proof: rannoch branch `toys/processor-root`, rounds 1 to 3, 5 and 6; round 6 proves outlets and `to` on the root. `branch`, `each`, `delay` and `wait` are built and tested in rannoch-processor today; as rannoch#263 says, a toy proves them on the root before its plan is written. Requirements: FR-RANNOCH-119.
