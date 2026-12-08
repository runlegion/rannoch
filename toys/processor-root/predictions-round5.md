# Processor-root toy, round 5: the patterns the docs teach, and Westwind as a graph. Predictions written before any code.

Round 5 proves the examples in docs/processor-crates.md and docs/ontology.md before they are locked. It runs on round 1's queue (src/queue.rs, simulated clock, one worker), with one addition: `_events` gains a `source` column, and an emitted event's source is the event that emitted it, as in rannoch's `_events`. Nothing else in the root or the queue changes.

Every pattern here is a processor's emit plus a read of the store in the event's transaction. No step uses anything but `run_at` and that read.

## Patterns

| # | Prediction | Confidence |
|---|---|---|
| L1 | Latest per key. 50 `sync.due` events for 5 keys, 10 per key with `v` 0 to 9, all sent before the queue runs. The processor reads `_events` for a newer `sync.due` on its key still at 0; if one exists it ends, writing nothing. 5 syncs write, each with `v` 9. 45 end with no write. All 50 end 2, none -1. | 0.9 |
| T1 | A timer that finds itself stale (huttspawn's settle). 12 `content.changed` events, one a minute from minute 0 to 11. Each records the change and emits `deploy.check` 10 minutes later. A check that finds a change recorded after its own ends; otherwise it deploys. Exactly 1 deploy, at minute 21. 11 checks end stale. | 0.9 |
| D1 | A deadline (fence's 12 h). Two dispatches at hour 0, each emitting `deadline.check` 12 h later. Dispatch A is delivered at hour 3; B never is. At hour 12, A's check finds the delivery and ends; B's writes `expired` and emits `dispatch.expired`. 1 expired row, for B only. | 0.9 |

## Westwind as a graph

A producer reads Westwind's eight relational tables (the seed of RESEARCH 01a1b37a, sha256 6d38971d...) and sends one `row` event per row. One processor, `ingest`, turns each row into node facts and links in that event's transaction. Every row the processor writes carries `at`, its valid time in ms, and `event`, the id of the event that wrote it. The key of a fact is the thing and its time, never the event, and a repeat writes nothing (`ON CONFLICT DO NOTHING`).

- Node kinds: customer, employee, shipper, supplier, category, product, ord (an order), and `price` as its own fact table, because a price changes and its history is rows.
- Links, each a table of `src`, `dst`, `at`, `weight`, `event`: placed (customer to order), took (employee to order), shipped_by (order to shipper), contains (order to product, with quantity, unit_price and discount), in_category (product to category), supplied_by (product to supplier), reports_to (employee to employee).
- After the load, two events change the world: `price.set` raises one product's price on 2025-09-01, and `supplier.set` moves another product to a new supplier on 2025-09-01, by writing a -1 row on the old link and a +1 row on the new one. Nothing is updated or deleted.

The questions are answered by rannoch-graph's own steps (`as_of`, `why`, `walk`), called through their `Action`s at rannoch main f734d87, over the toy's file.

| # | Prediction | Confidence |
|---|---|---|
| G1 | The load: 1,196 `row` events (8 + 8 + 20 + 40 + 9 + 3 + 320 + 788), all 2. Node rows: 40 customers, 9 employees, 3 shippers, 8 suppliers, 8 categories, 20 products, 20 prices, 320 orders. Link rows: 320 placed, 320 took, 320 shipped_by, 788 contains, 20 in_category, 20 supplied_by, 8 reports_to (every employee but the one who reports to no one). | 0.8 |
| G2 | Why an order line holds its price. For the raised product, `as_of` on `price` at an order date before 2025-09-01 gives the old price and after it the new one. `why` on `price` for that product gives the `price.set` event, then its source. | 0.85 |
| G3 | Who supplied what a customer bought, as of a date. A `walk` from a customer who bought the moved product, over placed, contains and supplied_by, 3 hops: as of 2025-08-31 it reaches the old supplier and not the new; as of 2025-09-02 the new and not the old. | 0.85 |
| G4 | The chain of command. A `walk` up reports_to from an employee two levels down reaches their manager at 1 hop and the proprietor at 2. | 0.9 |

## What a row carries (the open choice: the event's id, or only its time)

| # | Prediction | Confidence |
|---|---|---|
| R1 | Replay. All 1,196 `row` events are sent again and run. Every node and link table keeps its count, and `why` on a node gives the same first event as before: the id is a column, not part of the key, so a repeat writes nothing. | 0.9 |
| R2 | A rebuilt queue. `_events` is emptied and the 1,196 rows sent again. Every table keeps its count, and `why` on a node now gives nothing: the row names an event the new `_events` does not hold. This is the cost of carrying the id. | 0.85 |
| R3 | A fact table without an `event` column cannot be asked `why`: the step fails naming the missing column. This is the cost of carrying only the time. | 0.95 |

## Results (results-round5.txt)

| # | Held? | What happened |
|---|---|---|
| L1 | yes | 5 syncs written, each with `v` 9; 45 ended with no write; 50 at 2, none -1. |
| T1 | yes | 1 deploy, at minute 21; 11 of 12 checks ended stale. |
| D1 | yes | B expired at hour 12; A's check found the delivery and ended. |
| G1 | yes | 1,196 events, all 2. Every node and link count as predicted, reports_to 8. |
| G2 | yes | `as_of` gives 6 before 2025-09-01 and 12 after. `why` gives the `price.set` event (1199), then its source, the `price.raised` event (1197). 35 of the product's 52 lines hold the price as of their order: the 16 dated after the raise, and one more, carry another price, because Westwind's lines were generated before this toy invented the raise. |
| G3 | yes | As of 2025-08-31 the walk reaches the old supplier and not the new one; as of 2025-09-02 the new one and not the old. 24 nodes both times. |
| G4 | yes | Manager at hop 1, their manager at hop 2. |
| R1 | yes | Replaying all 1,196 rows changed no table's count; `why` on a product gave the same first event (17) before and after. |
| R2 | yes | With `_events` rebuilt, no table's count changed, and `why` gave nothing: the row names an event the new log does not hold. |
| R3 | no | `why` on a table with no `event` column did not fail: it gave an empty answer. So does `as_of` with a misspelt `time` column (a null row). `walk` with a misspelt column fails, naming it. `why` and `as_of` name their columns unqualified in double quotes, and SQLite reads a double-quoted name that is no column as a string. `walk` qualifies its columns, so SQLite cannot. A rannoch-graph defect: a misnamed option gives a silent wrong answer. |

Toy note: rannoch's event ids are v7 text; the toy's are integers, which rannoch-graph's `why` cannot read ("Invalid column type Integer"). `why` runs on a copy of the file whose ids are the same ids as zero-padded text (`why_on` in src/round5.rs). Rebuilding `_events` keeps ids above the old ones, as v7 ids would.
