# Processor-root toy, round 8: `why` from the app's rows. Predictions written before any code.

Sean's wall (FR-RANNOCH-129, 2026-12-08): no app's step reads or writes `_events`. rannoch-graph's `why` walks an event's chain of sources through `_events`, and round 5's R2 showed a rebuilt `_events` leaves it nothing. Legion agreed (bullpen 01a25802): `why` walks the app's own tables, and `Event` carries its source. docs/flow-walk e0c802b states the form as proposed; this round tests it. The rest of round 8 (latest per key with its key, H5's block connection, K1) is added here before its code.

## The mechanism under test

The toy's `Event` gains `source: Option<i64>`, set by the queue to the id of the event whose step put it out, and none for an event sent from outside. Westwind's tables gain a `source` column beside `event`, and each step writes its own event's id and source. The new `why` is a toy function over one table the caller names: from the row whose key is `node` with the greatest `event`, it gives that row's `event` and `source`. It reads no `_events`. rannoch-graph's real `why` runs beside it on the same file, as round 5 ran it, for comparison.

## Predictions

| # | Prediction | Confidence |
|---|---|---|
| W1 | After the raise, the new `why` on `price` for the raised product gives the `price.set` event and the `price.raised` event: the same two ids the real `why` gives through `_events` on the same file. | 0.9 |
| W2 | Rebuild `_events` and replay every event, as round 5's R2: no table's count changes, the real `why` gives nothing, and the new `why` on `price` and on `product` gives the same ids as before the rebuild, since `ON CONFLICT DO NOTHING` keeps the first writer's `event` and `source`. | 0.85 |
| W3 | Delete every `_events` row whose status is 2, standing in for trim: the new `why` gives the same ids as before; the real `why` gives nothing. | 0.9 |
| W4 | The gap: `price.raised` writes no row, so no Westwind table holds a row whose `event` is its id. The chain from a price ends at `price.raised`, with its id and nothing more. | 0.95 |
| W5 | Rows written by events sent from outside (the seed load) have a NULL `source`, and the new `why` on a product loaded from the seed gives its event and no source. | 0.9 |

Rounds 5 to 7, rerun with `Event::source` added, give the same results as before.
