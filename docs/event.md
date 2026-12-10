# The event

An event is what arrives in rannoch: an id, a type, its data, and its source, the event that emitted it when one did. rannoch keeps every event in `_events` and runs the one step that takes its type, which finishes it.

```
  emitted by the app, or by a step
     |
     v
  inbox ............ stamps its id, a UUIDv7, and puts it in the lane for its
     |               type; one with a run_at goes to the scheduled lane
     v
  lane ............. writes it to _events with its 0, in a batch, in id order
     |
     v
  lane's cursor .... reads it when it is due, and sends its 1
     |
     v
  its step ......... reads the event and the store, does its one thing,
     |               and finishes the event:
     |
     +--> its 2 ...... done: its writes and its events commit with it
     |
     +--> its 2 ...... done in error: its data is the error message
     |
     +--> its -1 ..... failed, with the reason, and nothing it wrote is kept;
                       the dead letter queue retries it as a new event, its
                       source this one, with a growing run_at
```

An event's 0, 1, 2 and -1 are events too, each with the event as its source, and so is every event a step emits. So a step is a producer: finishing its event emits its 2, whether or not it emits anything else.

## The wall

The inbox, the lanes, `_events`, the cursors and the dead letter queue are rannoch's side. The store is the app's: every table in it is one the app's ontology crate designs and supplies, and rannoch supplies none. A step sees its own event and the store; no step reads or writes `_events`.

## Lanes

- Lanes, and the types each holds, come only from the settings file, never from a step. A type no lane lists goes to the default lane, which runs its events one at a time.
- A lane writes its batch when the batch reaches the lane's memory limit or its heartbeat expires.
- Ids from one rannoch strictly increase. A lane's cursor is the id of the last event it read, so it is a time.
- `_events` is append-only, except that a lane with trim on deletes its events once they are done.

Requirements: FR-RANNOCH-129, FR-RANNOCH-132.
