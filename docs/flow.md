# Flow

A flow is a complete command structure, as a workflow is: every event type it takes, the step that runs for each, and where each of that step's outcomes goes next. Its document is wiring: each event type goes to one step, and each of that step's named outlets goes to an event type. Reading the wiring shows the whole flow, from the events that enter it to every way it ends.

| On event type | Step | Outlet | To event type |
|---|---|---|---|
| order placed | accept_order | accepted | payment due |
| | | refused | order refused |
| payment due | take_payment | paid | order paid |
| | | late | payment check, later |

## In workflow terms

| Workflow | In a rannoch flow |
|---|---|
| The definition | The wiring |
| A state and its task | An event type and the one step wired to it |
| A transition | An outlet, wired to an event type |
| A choice | The step picks the outlet |
| Parallel, map | A step puts out many events on an outlet |
| A join | A step that reads the store and goes on once everything it waits for has arrived |
| A wait, a timer | A next with a `run_at` |
| A run and its state | The events of one run, and the payload each carries |
| The run's history | Its events in `_events`, each linked by its source to the one that caused it |
| Retry | A -1, which the dead letter queue retries |
| Fail | A step that finishes its event in error |
| End | A step that finishes its event and puts out no next |

## The rules

1. An event type goes to one step.
2. A step's named outlets go to event types. The wiring is checked at load, and the load lists every error.
3. One event runs one step, and the step finishes its event: its writes, its next events and its 2 commit together ([event.md](event.md)).
4. The payload says where the flow is.
5. A delay is a `run_at`.
6. A -1 goes to the dead letter queue, which retries it by the system's settings. An event that ends with an error is a 2 whose data is the error message, and it is done.

Everything else a flow needs (branch, fan-out, gather, join, guard, latest per key, settle, deadline, schedule) an app builds as steps from these rules, a read of its store, and `run_at`. [processor-crates.md](processor-crates.md) shows each.

Proof: rannoch branch `toys/processor-root`, rounds 1 to 3, 5 and 6. Requirements: FR-RANNOCH-119.
