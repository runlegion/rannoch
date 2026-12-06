# Inbox

The inbox takes every event into rannoch: the events an app sends, and the 2s, rows and nexts that processors put out. It stamps each event's id, and the broker puts each event in its lane by ty.

```
  app send ------------+
                       v
  processor's 2   --> inbox (stamps the id) --> lane by ty --> lane's batch
  + rows + nexts       |                                          |
                       +-- any run_at --> scheduled lane          v
                                                          append: one writer,
                                                          one transaction per batch,
                                                          each 2 with its rows in a
                                                          savepoint of its own
                                                                   |
                                                                   v
                                                         _events + the app's tables
```

## Rules

- Ids from one rannoch strictly increase.
- Lanes, with the tys they hold, come only from the settings file. A ty no lane lists goes to the default lane, which is serial. An event with a run_at goes to the scheduled lane.
- A lane's batch is written when it reaches the lane's memory limit or when its heartbeat expires. Within a lane, events reach `_events` in id order.
- The append is the one writer. It writes a batch of events in one transaction, each 2 with its rows in a savepoint of its own. A row its table refuses rolls back that 2 alone, which gets a -1, and the rest of the batch is written.
- A lane is never a property of a processor.

Requirements: FR-RANNOCH-132, FR-RANNOCH-124. Design: RESEARCH 01a248a0-425c (the flow walk).
