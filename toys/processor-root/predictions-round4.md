# Processor-root toy, round 4: withdrawn

Sean, 2026-12-05: "stop adding, this really is complete. use it."

Round 4 would have added batching (savepoints, a batch size, a commit per batch) around the event. Nothing here was built.

The event already is the transaction: its writes, its emits and its 2 commit together, and a failure rolls all of it back. The design is root.rs plus that queue (src/queue.rs), as rounds 1 and 2 proved it.

Round 3's pool (src/pool.rs), with its claims, leases and tokens, is also outside the design. Its results stand as measurements only. The 3.3 s fan-out on 4 workers includes a separate claim commit per event, which the design does not have.
