# Processor-root toy, round 4: one writer, a batch of events per commit. Predictions written before any code.

One writer thread opens a transaction and works through the due events, oldest first. It wraps each event in its own SAVEPOINT. The events it emits go into the same transaction and run in the same batch when they are due. The writer commits after 1,000 events or when nothing more is due.

A failing event rolls back to its savepoint, then records its failure and backoff in the batch. A crash loses the uncommitted batch, and all of it runs again. There are no claims and no leases. To allow savepoints, the root's `Ctx` holds a `&Connection` in place of a `&Transaction`; nothing else in the root changes.

| # | Prediction | Confidence |
|---|---|---|
| B1 | The 5,000-unit fan-out (5,002 events) in WAL takes under 0.4 s, against 1.7 s with a commit per event on one thread and 3.3 s on the 4-worker pool. The check is sent exactly once. | 0.75 |
| B2 | The same fan-out in rollback-journal mode with synchronous=FULL takes under 1 s, against 43.4 s with a commit per event. | 0.7 |
| B3 | A batch with failures: 1,000 events, every tenth failing on its first attempt. Each failing event leaves 0 rows and its failure recorded. The other 900 commit in the same batch, and every event ends 2 once its retries are due. | 0.85 |
| B4 | Crash mid-batch: a child is killed with -9 after 2,000 of its 5,002 events have run, with the batch at 1,000 events. A fresh writer finishes the job. The check is sent exactly once, units_done is 5,000, and no rows are duplicated. | 0.8 |
| B5 | The write-bound W4 (400 units, 4,000,000 rows) on the batched writer is no faster than 1.15 times the W4 single worker's 3.00 s. The time goes to the rows, not the commits. | 0.7 |
| B6 | Batching changes no outcome. F1, F3, F4, F7, F8 and F9 give the same knowledge hash on the batched writer as on the round 2 queue. | 0.8 |
