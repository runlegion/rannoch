# Queue

The queue is a cursor that is always on. It reads each event as it is added to `_events` and hands it, by its type, to the step the app wires to that type. [event.md](event.md) draws an event's life.

## The wall

The queue and the system are rannoch's side. The store is the app's: every table in it is one the app's ontology crate designs and supplies. rannoch supplies no table on the store side, and no step reads or writes `_events`. A step sees its own event and the app's tables.

## Rules

- `_events` is append-only. A lane with trim on deletes its events once they are done (FR-RANNOCH-132).
- The cursor is the id of the last event read. Ids are UUIDv7, so the cursor is a time.
- A -1 must have a reason, and goes to the dead letter queue. A retry is a new event with a growing `run_at`, by the system's settings.
- An event that ends with an error is a 2 whose data is the error message, and it is done.
- Every event's source is the event that added it, including each event the queue adds itself.

Requirements: FR-RANNOCH-129.
