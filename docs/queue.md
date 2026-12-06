# Queue

The queue is a cursor that is always on. It reads each event as it is added to `_events` and hands it, by its ty, to the processor the app wires to that ty.

```
  _events (append-only) --> cursor (last id read) --> ty --> processor
                                                              |
                              Ok  <---------------------------+--> Err
                              |                                     |
                              v                                     v
                      2 + rows + nexts                retry: a new event, later run_at,
                                                      by the ty's settings
                                                                    |
                                                         retries spent: a -1 with its reason,
                                                         handed to the flow's processor
```

## Rules

- `_events` is append-only. The queue adds rows and never changes or deletes one.
- The cursor is the id of the last event read. Ids are UUIDv7, so the cursor is a time.
- A retry is a new event, each with a later run_at than the one before. The ty's settings decide the attempts and the backoff, and a flow never does.
- A spent failure is a -1 that carries its reason. It reaches the flow's processor as an event, with the payload it failed on, and is one more state of the walk ([flow.md](flow.md)).
- Every event's source is the event that added it, including each event the queue adds itself.

Requirements: FR-RANNOCH-129. Design: RESEARCH 01a248a0-425c (the flow walk).
