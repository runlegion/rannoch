# Processor-root toy, round 3: workers, lanes, crashes, config and queries. Predictions written before any code.

Round 3 runs on real time and real threads, with no simulated clock.
- **Store:** WAL, synchronous=NORMAL, busy_timeout 5 s, one connection per worker.
- **Workers:** a worker claims an event with one `UPDATE ... RETURNING`, which marks it status 1 with a lease, and commits the claim. It then runs the processor in a deferred transaction, and commits the processor's writes, its emits and the 2 together. A lease that expires makes the event claimable again.
- **Contention:** a write conflict (SQLITE_BUSY or BUSY_SNAPSHOT) puts the event back without spending one of its attempts.
- **Lanes:** each lane has its own types and its own workers.
- **The root:** `Processor` gains `Send + Sync`. Nothing else in the root changes.

| # | Prediction | Confidence |
|---|---|---|
| W1 | Fan-out with 4 workers: one archive event with 5,000 units. The check is emitted exactly once, units_done is 5,000, and every event ends 2. Over 20 runs, the check is never emitted twice and never missed. | 0.85 |
| W2 | Join at the same instant with 4 workers: payment and stock for 500 orders, each pair sent together. Exactly 500 release events, one per order. | 0.85 |
| W3 | Speedup, CPU-bound: 400 units that each work 10 ms on the CPU before writing 100 rows. 4 workers finish at least 2.5 times faster than 1, because the work runs before the transaction takes the write lock. | 0.6 |
| W4 | Speedup, write-bound: 400 units that each write 10,000 rows with no CPU work. 4 workers are at most 1.3 times faster than 1 (SQLite has one writer). | 0.75 |
| W5 | Contention costs no attempts. In W1 to W4, conflicts are counted and retried, and no event ends -1 because of a conflict. | 0.7 |
| W6 | Invariant under races: 300 westwind orders, each with cancel and paid sent at the same instant, on 4 workers. No order ends both shipped and released. Each order ends either shipped and too_late, or released and refunded. | 0.75 |
| L1 | Lanes isolate: a webhook lane whose processor blocks 2 s per event (20 events, 1 worker), beside an orders lane (100 orders, 2 workers). Every order completes before the webhook lane is a quarter done. | 0.85 |
| C1 | Crash mid-event: a child process claims an event whose processor sleeps 3 s after writing its rows, and is killed with -9 after 1 s. With a 2 s lease, a fresh worker reclaims it after the lease. It runs once more, with exactly its rows: no duplicates, and none lost. | 0.8 |
| K1 | Typed config: each processor's options are a typed struct read from a JSON config of {ty, processor, lane, with}. A config with 4 injected errors (an unknown processor, a missing option, an option of the wrong type, a duplicate ty) fails at load, listing all 4, and no event runs. | 0.85 |
| K2 | Queries checked against the schema: every query in every processor's queries list prepares against the migrated schema at load (more than 40 queries). One injected bad query (a column that doesn't exist) fails the load, naming the processor, the query and SQLite's message. | 0.85 |
| P9 | root.rs is still under 120 lines, with 0 `use crate::` lines. | 0.8 |

## Results (release build, same day)

10 of the 11 predictions held, and W6 missed. The output is in results-round3.txt. W6 after the fix is in results-round3-w6-fixed.txt.

| # | Held | Measured |
|---|---|---|
| W1 | yes | Exactly 1 check in each of 20 runs. On the first run: 5,000 units done, every event 2, 3.3 s on 4 workers. |
| W2 | yes | 500 release events, at most 1 per order. |
| W3 | yes | CPU-bound: 4.21 s on 1 worker, 1.28 s on 4, a 3.28x speedup. |
| W4 | yes | Write-bound: 3.00 s on 1 worker, 2.71 s on 4, a 1.11x speedup. SQLite has one writer. |
| W5 | yes | Conflicts were counted and retried without spending attempts: 21 in W6, 29 in the W6 rerun. No event ended -1. |
| W6 | **no** | 150 orders ended both shipped and released, on 4 workers **and on 1 worker**. This is a hole in the flow, not a race. `paid` emits `ship` as its own event, so a cancel that lands between them releases the order, and `ship` then ships without looking. The fix is in the state that acts: `ship` reads the store for a release and refunds instead of shipping. After the fix: 0 both, 300 released and refunded, on 1 and on 4 workers. Round 2's F5 is unchanged. |
| L1 | yes | 100 orders shipped at 77 ms, when 0 of the 20 webhooks were done. The webhooks finished at 40.0 s. |
| C1 | yes | The child held the event (status 1) and was killed with -9 mid-event. It left 0 rows. The event was reclaimed after the 2 s lease and done in 4.0 s, with 100 rows, all distinct, and status 2. |
| K1 | yes | The good config loads. The bad config fails at load with all 4 errors: an unknown processor, a missing `url`, `at_hour` given as "two" for a u8, and ty 131 wired twice. |
| K2 | yes | All 40 queries prepare against the schema. An injected bad query fails as `pick_shipper.SHIPPED_BY: no such column: shipper`. |
| P9 | yes | root.rs is 74 lines, with 0 `use crate::` lines. The only change to the root this round was `Processor: Send + Sync`. |

Findings:
- **The payload says where the flow is. The store says what has happened since.** Any state that acts on the world (ships, charges, sends) reads the store for facts that may have landed after it was emitted. That read is one prepared query in the state's own queries. This is the same lesson as `due` in round 1, now found from the other side.
- **Write skew cannot happen.** A deferred transaction that read before another writer committed fails to upgrade (BUSY_SNAPSHOT) and is retried. Cancel and ship can't both pass their checks. Contention shows up as retries, not as wrong rows.
- **One worker versus four changes only the order of events, never the outcome.** On 4 workers, one order's cancel ran before its payment. `paid` then refunded and did not emit `ship`: 149 ship events against 150, with the same rows.
- **Parallel workers pay off for work done before the write, and not for writing.** Decode outside the transaction, and write inside it.
