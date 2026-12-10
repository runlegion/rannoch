# Flow

A flow is a complete command structure, as a workflow is: every event type it takes, the step that runs for each, and where each of that step's outcomes goes next. Its document is wiring: each event type goes to one step, and each of that step's named outlets goes to an event type. Reading the wiring shows the whole flow, from the events that enter it to every way it ends.

| On event type | Step | Outlet | To event type |
|---|---|---|---|
| order placed | accept_order | accepted | payment due |
| | | refused | order refused |
| payment due | take_payment | paid | order paid |
| | | late | payment check, later |

## The rules

1. An event type goes to one step.
2. A step's named outlets go to event types. The wiring is checked at load, and the load lists every error.
3. One event runs one step, and the step finishes its event: its writes, its next events and its 2 commit together ([event.md](event.md)).
4. The payload says where the flow is.
5. A delay is a `run_at`.
6. A -1 goes to the dead letter queue, which retries it by the system's settings. An event that ends with an error is a 2 whose data is the error message, and it is done.

## Control structures

| Structure | From the rules |
|---|---|
| Sequence | An outlet goes to the next event type. |
| Branch | The step picks an outlet. |
| Loop | An outlet goes back to an earlier event type, or to the step's own. |
| Fan-out | The step puts out many events. |
| Join | Each arrival records itself in the store; the one that finds them all goes on. |
| Wait | A next with a `run_at`. |
| End | The step puts out nothing. |
| Error | A -1 to the dead letter queue, or a 2 with the error message. |

[processor-crates.md](processor-crates.md) shows the patterns an app builds from these, each with the toy that proved it.

Proof: rannoch branch `toys/processor-root`, rounds 1 to 3, 5 and 6. Requirements: FR-RANNOCH-119.
