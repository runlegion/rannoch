# Queue

The queue is a cursor that is always on. It reads each event as it is added to `_events` and hands it, by its ty, to the processor the app wires to that ty.

```
  _events (append-only) --> cursor (last id read) --> ty --> processor
                                                              |
                                  2  <------------------------+------------> -1
                                  |                                            |
                                  v                                            v
                     done: writes, nexts and 2              the dead letter queue: a retry,
                     committed together                     a new event with a later run_at,
                                                            by the system's settings
                                                                               |
                                                                  ends with an error: a 2 whose
                                                                  data is the error message. Done.
```

## Rules

- `_events` is append-only. The queue adds rows and never changes or deletes one.
- The cursor is the id of the last event read. Ids are UUIDv7, so the cursor is a time.
- A -1 goes to the dead letter queue. A retry is a new event, each with a later run_at than the one before, by the system's settings. A flow never names a retry.
- An event that ends with an error is a 2 whose data is the error message, and it is done.
- Every event's source is the event that added it, including each event the queue adds itself.

Requirements: FR-RANNOCH-129. Design: RESEARCH 01a248a0-425c (the flow walk).
