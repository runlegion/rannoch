# The event queue

Rannoch's queue takes the events an app sends, keeps every one, and hands each to the flow for its `ty`. This page follows one event through it.

![An event goes from the app's send, through the inbox and its lane's heap, to the append and `_events`; its lane's dispatcher reads it, a worker prepares and runs it, and every status, next event and retry goes back through send.](queue.svg)

## In: sent, then kept

An app sends an event with `Sender::send`. An event is an id, a `ty`, its data, and optionally a `source` and a `run_at`.

1. **The inbox stamps its id,** a UUIDv7 greater than every id it stamped before, and sets its status to 0. An event that names a source keeps the status it carries, which is how a status about another event is sent.
2. **It goes on a lane's heap,** in memory: the scheduled lane when it has a `run_at`, else the lane whose `tys` lists its `ty`, else the default lane. `send` returns here.
3. **The lane hands its whole heap to the append as one batch,** when its `heartbeat_ms` passes or its heap reaches `memory_limit_bytes`, whichever is first.
4. **The append writes the batch to `_events` in one transaction,** then signals the queue.

An event is on disk once its batch commits. A process that dies before then loses what was on the heaps. A batch that fails to commit goes back on its heap, ahead of what arrived since, and the lane tries again.

Rows in `_events` are only added. An event's progress is recorded as more events that name it as their source, each with a status:

| Status | Meaning | Sent by |
|---|---|---|
| 0 | added | the inbox |
| 1 | its run started | the queue |
| 2 | its flow ran; the data is the result | the flow |
| -1 | binned; the data is the reason | the flow, the queue, or the append for an event it cannot write |

## Out: read by its lane, then run

Each lane has its own dispatcher, with its own cursor: the id of the last event it read. Lanes do not wait on each other.

- **A dispatcher reads when the append signals.** It does not poll. It takes its lane's events at status 0, after its cursor, that no status event names as its source.
- **It holds what it has read,** up to the lane's `memory_limit_bytes`, and reads more once it holds half that or less.
- **A lane's workers share what it holds.** Each free worker takes a group of up to 256 held events and runs them one after another, in id order. With one worker, the default, a lane runs its events in id order. With several, order holds within a group and not across the lane.
- **The scheduled lane** takes events that have a `run_at`, whatever their `ty`. It runs one at a time, once its `run_at` has come, and only while no other lane holds an event it has not started.

## Running one event

1. **Prepare.** The queue walks the event's sources back to its root, counting the failed attempts behind it, and sends the event's 1. An event whose `ty` is not the app's, or has no flow, gets a -1 saying so.
2. **Run.** The queue calls the flow for the event's `ty` with the event, its root and a sender.
3. **It worked:** the flow sends the event's 2, with its result, and any events that follow, each naming this event as its source.
4. **It failed:** the flow sends the event's -1, with the reason, and returns the failure to the queue.

A run that panics gets a -1 from the queue and is not retried.

## Retry

When a run fails and its chain has attempts left, the queue sends a retry: a new event at status 0, its source the failed attempt, its data the failure's reason, and its `run_at` after a wait. The wait is `first_wait_ms`, doubled for each failed attempt already behind it. A chain gets `attempts` runs in all, 10 by default; after the last, nothing more is sent.

Two things follow from how a retry is made:

- **A retry runs on the scheduled lane,** because it has a `run_at`: one at a time, at the lowest priority, whichever lane the first event ran on.
- **A retry runs on the first event's data.** Its own data is the reason the last attempt failed, so the flow is given the chain's root to read from.

## After a crash

A dispatcher's cursor is not kept: at start it reads from the beginning, and the statuses in `_events` say what is left to do.

- An event with no status about it on disk is taken again, under its own id. Its run may therefore happen twice, which is why a step must be safe to run twice.
- An event whose 1 is on disk and whose 2 or -1 is not stays as it is. No cursor takes it again, and nothing resends it.

## Its settings

All in the app's settings file.

| Section | Key | Default | What it sets |
|---|---|---|---|
| `[lane.<name>]` | `tys` | none | the `ty`s whose events go to this lane |
| | `heartbeat_ms` | 20 | how often the lane hands over its heap |
| | `memory_limit_bytes` | 8 MB | the heap's size that forces a hand-over, and how much the dispatcher holds |
| | `workers` | 1 | how many groups the lane runs at once |
| `[queue]` | `attempts` | 10 | runs a chain may have |
| | `first_wait_ms` | set by the app | the first retry's wait |

`[lane.default]` and `[lane.scheduled]` set the two lanes that are always there.
