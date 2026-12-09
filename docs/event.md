# The event

What arrives in rannoch is an event, and the one step it is wired to finishes it.

```
  the app sends it, or a step puts it out as a next
     |
     v
  inbox ............ stamps its id, a UUIDv7
     |
     v
  broker ........... puts it in its lane by its ty; one with a run_at waits
     |               in the scheduled lane until then
     v
  _events .......... the event: id, ty, data, source; status 0
     |
     v
  lane's cursor .... reads it and sends its 1
     |
     v
  the step wired to its ty, one step of the app's flow
     sees its own event and the app's store, does its one thing,
     and finishes the event:
     |
     +--> done ............ its 2, with its writes and its nexts, committed together
     |
     +--> done in error ... its 2, whose data is the error message
     |
     +--> failed .......... its -1, with the reason; nothing it wrote is kept
                              |
                              v
                            the dead letter queue retries it: a new event whose
                            source is this one, with a later run_at, by the
                            system's settings
```

What it puts on an outlet goes on by that outlet's next in the flow: a `to`, a `branch` or a `wait` ([flow.md](flow.md)). The 1, the 2, the -1 and every next are events too: rows in `_events` whose source is this event. So a step is a producer: it finishes its event, whether or not it puts out a next. A step with nothing more to do finishes its event with its 2.

Everything above the step is rannoch's side of the wall ([queue.md](queue.md)). The step sees only its own event and the app's store.

Requirements: FR-RANNOCH-119, FR-RANNOCH-129, FR-RANNOCH-132.
