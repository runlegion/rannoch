# Queue

The queue is a cursor that is always on. It reads each event as it is added to `_events` and hands it, by its ty, to the processor the app wires to that ty.

```
  _events --> cursor (last id read) --> ty --> processor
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

- `_events` is append-only: the queue adds an event as a row and changes it only to end it. It sets the event's status, 2 when it is done and -1 when it fails, and an event that ends in error is a 2 whose data is the error message. The one exception to append-only: a lane with trim on deletes its events once their rows are durable (FR-RANNOCH-132).
- The cursor is the id of the last event read. Ids are UUIDv7, so the cursor is a time.
- A -1 goes to the dead letter queue. A retry is a new event, each with a later run_at than the one before, by the system's settings. A flow never names a retry. rannoch as built (rannoch-events, `queries.rs`) retries in place instead, rewriting the event's `attempts` and `run_at`; rannoch#263 changes that.
- An event that ends with an error is a 2 whose data is the error message, and it is done.
- Every event's source is the event that added it, including each event the queue adds itself.

## What an app may read

Only rannoch writes `_events`. An app's step may read it, in its event's transaction, and an outside caller may read it to wait for an event's 2. What it may read is these columns and nothing else:

| Column | What it holds |
|---|---|
| `id` | the event's UUIDv7, so ids sort in time |
| `ty` | the event type |
| `data` | the payload, as JSON text |
| `run_at` | when the event is due, in ms |
| `status` | 0 waiting, 2 done, -1 failed |
| `source` | the id of the event that added it |

These columns and their meanings are part of rannoch's public API, under its semver: a change to them is a breaking change. Two patterns read them: latest per key ([processor-crates.md](processor-crates.md)) and waiting for an event's 2 ([reading.md](reading.md)).

Requirements: FR-RANNOCH-129. Design: RESEARCH 01a248a0-425c (the flow walk).
