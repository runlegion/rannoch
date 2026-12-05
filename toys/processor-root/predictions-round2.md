# Processor-root toy, round 2: twelve different flows. Predictions written before any code.

Same shape as round 1 (predictions.md). This round adds one common tool to the root: `Ctx::now()`, the queue's clock, so a processor can schedule from the time it runs.

Retry settings belong to the system, per event type (the queue's settings): 3 attempts and 1 s backoff by default. A flow never sets them.

The clock starts at 2027-01-01T00:00Z. One worker. Release build.

| # | Flow | Prediction | Confidence |
|---|---|---|---|
| F1 | westwind accept order | As round 1: P1 to P5 and P8 hold. | 0.95 |
| F2 | kessel unit, real decoder | ty 104 with the live unit 4ed202b8's content hash. kessel-proc's real read_facefx (called once as a black box) gives the tree and 8,574 nodes, 35,210 facts, 946 values and 24 labels. All are written in the event's transaction: 1 spice_unit row plus 44,754 rows, in under 300 ms, decode included. | 0.6 |
| F3 | kessel producer fan-out and completion | One archive event emits 5,000 unit events and records that it expects 5,000. Each unit writes its done row, and the unit that makes the count reach 5,000 emits the check. The check is emitted exactly once, after the last unit. 5,002 events in all, in under 2 s. | 0.8 |
| F4 | join, either order | payment_confirmed and stock_confirmed for one order. Each writes its fact and, if the other is already there, emits release_to_ship, guarded by an insert that only one run wins. Payment first: exactly 1 release. Stock first: exactly 1. Both at the same instant: exactly 1. | 0.85 |
| F5 | cancel in flight | bolton's order (pays at +4d) is cancelled at +1d: releases 2, due at +3d does nothing, paid at +4d refunds 1, shipments 0. stark's order (paid and shipped at +60 s) is cancelled at +1d: it is recorded as too late, with 0 releases and 1 shipment. | 0.75 |
| F6 | webhook down for 1 h | On the default settings, a delivery during the outage ends -1 after 3 attempts and is visible as a dead letter. With the system set for ty 400 to 8 attempts and 60 s doubling backoff, the same delivery succeeds on its 7th attempt (the 7th attempt is the first after the 1 h mark). | 0.8 |
| F7 | a pipe of four processors | 1,000 texts, each through parse, classify and index, each a different type and processor reading only its own event. 3,000 events and 1,000 index rows, all 2. | 0.9 |
| F8 | the same message delivered three times | 1 message row and 1 notify event. The second and third deliveries end 2 and change nothing. | 0.9 |
| F9 | graph walk through a cycle | A tree of fan-out 3 and depth 5 (364 nodes), plus a cycle edge back to the root. The walk visits every node exactly once (364 visited rows) and stops. Events are at least 364, because a node reached twice is a no-op the second time. | 0.8 |
| F10 | five-minute rate window | 1,000 hits spread over 20 minutes on one key: 4 window summaries, whose counts add up to 1,000. Each summary is emitted by the window's first hit, due at the window's end. | 0.8 |
| F11 | nightly at 02:00 UTC | 7 days of running give reports for days 1 to 7, each run at exactly 02:00:00.000 with no drift. Then the queue is down from day 8 to day 10 at 05:00. On return it runs once (1 catch-up report, dated day 10) and schedules day 11 at 02:00. Nights 8 and 9 have no report. | 0.7 |
| F12 | monthly renewal per customer | A joined 2027-01-31 and cancels 2027-04-15. B joined 2027-01-31 and changes to the 15th on 2027-03-05. A renews 02-28, 03-31 and nothing after. B renews 02-28, 03-15 and 04-15. B's stale 03-31 renewal does nothing. | 0.7 |
| R | replay | For F1, F3, F4, F7, F8 and F9, sending the root event again after the run leaves every table unchanged (the same hash over every table's rows). | 0.75 |
| P9 | root | root.rs, with `now()` added, still has 0 `use crate::` lines and fewer than 120 lines. | 0.85 |

## Results (release build, same day)

13 of the 14 predictions held. F3's time missed, as predicted, on the toy's first run. The output is in results-round2.txt, and the WAL rerun is in results-round2-wal.txt.

| # | Held | Measured |
|---|---|---|
| F1 | yes | As P1. |
| F2 | yes | kessel's real read_facefx on the live unit 4ed202b8: 1 unit row, plus 8,574 nodes, 35,210 facts, 946 values and 24 labels, all in one event, in 109 ms with the decode included. |
| F3 | count yes, time no | 5,002 events. The check was emitted exactly once, as the last event. Time 43.4 s, not under 2 s. The cause is the toy queue: one fsync'd commit per event, in rollback-journal mode with synchronous=FULL (about 8.7 ms a commit). With WAL and synchronous=NORMAL, which is what rannoch's store uses, the same run takes 1.7 s. |
| F4 | yes | Exactly 1 release per order: payment first, stock first, and both at the same instant. |
| F5 | yes | bolton: cancelled, releases 2, due does nothing, paid at +4d refunds 1, shipments 0. stark: too_late, with 0 releases and 1 shipment. |
| F6 | yes | Defaults: -1 after 3 attempts, visible as a dead letter. With 8 attempts and 60 s doubling (the system's setting for ty 400): delivered at 3,780 s, on the 7th attempt. |
| F7 | yes | 3,000 events: parse, classify and index 1,000 each, and 1,000 index rows. |
| F8 | yes | 1 message, 1 notify. Three deliveries, all 2. |
| F9 | yes | 364 visited, 365 events (the cycle back to the root is a no-op). It stopped. |
| F10 | yes | 4 summaries (248, 248, 248, 256) summing to 1,000. |
| F11 | yes | Days 1 to 7 at 02:00:00.000 exactly. Down for nights 8 and 9: one catch-up at day 10 05:00, then day 11 at 02:00. |
| F12 | yes | A: 02-28 and 03-31, then cancelled. B: 02-28, 03-15 and 04-15. B's stale 03-31 renewal ran and did nothing. |
| R | yes | F1, F3, F4, F7, F8 and F9: knowledge unchanged after sending each root again. |
| P9 | yes | root.rs is 74 lines, with 0 `use crate::` lines. |

Findings beyond the predictions:
- **Resending F1's root bills twice.** It emits a second payment request. The knowledge is unchanged, but a real payment side would have to key its charge on the order to charge only once. Anything that reaches outside rannoch needs its own key for running twice safely.
- **Retry policy per type works as system settings.** Neither the flow nor the processor names it (F6).
- **"All done" needs no held state.** F3 counts rows and guards the single send with one insert, and F4 does the same for its join.
