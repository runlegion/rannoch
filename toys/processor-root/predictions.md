# Processor-root toy: predictions, written before any code

The shape under test (Sean, 2026-12-05; rannoch reflection 01a24769):

- The queue matches an event's `ty` to the processor that implements the root `Processor` trait, and calls it. There is no runner, no step list inside one event, and no shared value map.
- The processor reads the flow state from the payload, does its one thing, and emits the next event with the updated payload. Waiting is an event with a later `run_at`.
- A failure returns `Err`, which is a -1. The system retries by its own settings.
- The root knows nothing of its implementations. It gives emit (sent with the event's 2) and store (the event's own transaction).
- Each processor keeps a `queries.rs` with the only SQL it runs, each query prepared once and run once per row.

Setup:
- Westwind stock: dornish-red 100, dragonglass 10.
- Order o1, by stark: 12 dornish-red at 40, and 3 dragonglass at 900.
- The clock is simulated, in milliseconds.
- Retry settings: 3 attempts, then a final -1.

| # | Prediction | Confidence |
|---|---|---|
| P1 | Happy path. 8 events, all ending 2, in this order: 100 place, check, reserve, bill; 131 payment request; 100 paid, ship; then 100 due at +3d. Rows: orders 1, order_details 2, reservations 2, payments 1, shipments 1, releases 0, refunds 0. On hand: dornish-red 88, dragonglass 7. | 0.85 |
| P2 | Unpaid. 6 events: place, check, reserve, bill, 131, and due at +3d. Rows: releases 2, payments 0, shipments 0. On hand back to 100 and 10. | 0.85 |
| P3 | Retry. reserve writes its rows, then fails on its first two attempts. That leaves 2 failure rows, then a 2 on the third attempt. Exactly 2 reservations, on hand 88 and 7, and the flow completes as in P1. | 0.8 |
| P3b | Out of retries. reserve fails on every attempt. Its event ends -1, with 0 reservations and no bill, and the flow stops there. | 0.85 |
| P4 | Late payment, at +4d. due at +3d releases both lines. paid at +4d writes 1 refund, 0 payments and 0 shipments. | 0.75 |
| P5 | Restart. The queue is dropped after bill and reopened over the same database file. The flow finishes with the same rows as P1. | 0.9 |
| P6 | One kessel-sized unit. A facefx-shaped event writes 44,730 rows (8,574 nodes, 35,210 facts, 946 values) with 3 prepared statements in its own transaction, in under 200 ms in a release build. At 89,460 rows it takes at most 2.3 times as long. | 0.7 |
| P7 | A unit that fails after inserting its rows leaves 0 rows. Its retry leaves exactly 44,730. | 0.85 |
| P8 | Bad standing: 2 events (place, check), and nothing reserved or billed. | 0.9 |
| P9 | `root.rs` has no `use crate::` line and fewer than 120 lines. | 0.75 |

## Results (release build, same day)

All ten predictions held. The full output is in results.txt.

| # | Held | Measured |
|---|---|---|
| P1 | yes | 8 events, all 2, in the predicted order. Rows as predicted. On hand 88 and 7. |
| P2 | yes | 6 events. Releases 2. On hand back to 100 and 10. |
| P3 | yes | 2 failures, rolled back, so the third attempt was the only write: 2 reservations, on hand 88 and 7. The flow completed, 3 s later from backoff. |
| P3b | yes | reserve ended -1 after 3 attempts, with 0 reservations and nothing after it. |
| P4 | yes | due at +3d released both lines. paid at +4d wrote 1 refund, 0 payments and 0 shipments. |
| P5 | yes | Dropped with paid and due still pending, reopened, and finished with P1's rows. |
| P6 | yes | 44,730 rows in one event: 45.8 ms. 89,460 rows: 74.2 ms, 1.62 times as long. |
| P7 | yes | 0 rows after the failure, 44,730 after the retry. |
| P8 | yes | 2 events (place, check). Nothing reserved. |
| P9 | yes | root.rs is 68 lines, with 0 `use crate::` lines. |
