# The event queue

Rannoch's queue takes the events an app sends, keeps every one, and hands each to the processor for its `ty`. This page follows one event through it. [Flows, processors and the payload](flow.md) covers what a processor is and what follows a step.

![An event goes from the app's send, through the inbox and its lane's heap, to the append and `_events`; its lane reads it when a worker is free, prepares it and runs it, and every status, next event and retry goes back through send.](queue.svg)

## In: sent, then kept

An app sends an event with `Sender::send`. An event is an id, a `ty`, its data, and optionally a `source` and a `run_at`.

1. **The inbox stamps its id,** a UUIDv7 greater than every id it stamped before, and sets its status to 0. An event that names a source keeps the status it carries, which is how a status about another event is sent.
2. **It goes on a lane's heap,** in memory: the scheduled lane when it has a `run_at`, else the lane whose `tys` lists its `ty`, else the default lane. `send` returns here.
3. **The lane hands its whole heap to the append as one batch,** when its `heartbeat_ms` passes or its heap reaches `memory_limit_bytes`, whichever is first.
4. **The append writes the batch to `_events` in one transaction,** then signals the queue.

An event is on disk once its batch commits. A process that dies before then loses what was on the heaps. A batch that fails to commit goes back on its heap, ahead of what arrived since, and the lane tries again.

Rows in `_events` are only added. An event's progress is recorded as more events that name it as their source, each with a status:

| Status | Meaning |
|---|---|
| 0 | added, by the inbox |
| 1 | its run started; sent by the queue |
| 2 | its step ran; the data is the result when nothing follows the step |
| -1 | binned; the data is the reason |

## Out: read by its lane, then run

Each lane has its own cursor: the id of the last event it read. Lanes do not wait on each other.

- **A lane reads one event at a time.** When it has a worker free, it takes its next event at status 0 after its cursor. It passes over an event that already has a status about it, and holds no event it is not running. With nothing to read, it sleeps until the append signals; it does not poll.
- **With one worker, the default, a lane runs its events in id order,** each to its result before the next is read.
- **With several workers,** the lane still reads in id order and sends each event's 1 in that order. It hands the run to a free worker and waits only when every worker is busy. Runs start in id order and may finish in any. A lane for long work is a lane with more workers.
- **The scheduled lane** takes events that have a `run_at`, whatever their `ty`. It reads them in id order with a cursor, as every lane does, keeps each one's id and `run_at` in memory until its time comes, and then reads the event and runs it. Of those that are due, the earliest `run_at` runs first, and the lower id when two are equal.
- **Lanes do not wait on each other's runs.** Each lane's loop is a task of its own, and each run is on a thread of its own. The lanes share the queue's one connection to the store, and each holds it only for a read.

## Running one event

1. **Prepare.** The queue walks the event's sources back to its root, counting the failed attempts behind it, and sends the event's 1. An event whose `ty` has no processor then gets a -1 saying so, and is not retried. When rannoch refuses the 1, rannoch is shut down: the event is not run, and the lane stops.
2. **Run.** The queue runs the processor for the event's `ty` on the event's payload. The queue calls a step, not a flow.
3. **It worked:** the event's 2 is sent. When the flow names a step to follow, an event for it is sent too, its payload this step's result and its source this event. When nothing follows, the 2 carries the result.
4. **It failed:** the event's -1 is sent, with the reason, and nothing is sent on. A -1 stops the flow at this step; it cannot go on until the step has its 2.

A run that panics gets a -1 from the queue and is not retried.

## Retry

When a run fails and its chain has attempts left, the queue sends a retry: a new event at status 0, its source the failed attempt, its data the failure's reason, and its `run_at` after a wait. The wait is `first_wait_ms`, doubled for each failed attempt already behind it. A chain gets `attempts` runs in all, 10 by default.

A retry runs the failed step again, not the flow: first the step's down, to take back what the failed attempt left, then its up, both in the retry's one run. When it gets its 2, the flow goes on from there. After the last attempt the flow walks back: the downs run from that step back to the first. A down is not retried. See [When a step fails](flow.md#when-a-step-fails).

Two things follow from how a retry is made:

- **A retry runs on the scheduled lane,** because it has a `run_at`, whichever lane the first event ran on.
- **A retry runs on its first attempt's payload.** Its own data is the reason the last attempt failed, so the step is run again on the payload of its first attempt.

## After a crash

A lane's cursor is in the record: at start it is the event the lane's newest 1 is about. For a lane with one worker, finding where to go on costs the same however many events `_events` holds.

- **An event whose 1 did not reach disk** is after the cursor, and is read again in its turn, under its own id. Its run may therefore happen twice.
- **An event whose 1 is on disk and whose 2 or -1 is not** is run again. A lane with one worker has at most one, the event its newest 1 is about. A lane with more workers reads once through its 1s at start to find them, since a long run can be older than any number of newer 1s. That read grows with the lane's 1s. An event that is run again gets a second 1.
- **The scheduled lane** reads once through its events at start, for those with no 2 and no -1, and runs again any of them that has a 1.

## Queries

A query is not part of any of the above. The app asks and waits, and the query is answered at once: nothing touches the inbox, `_events` or the queue. A query's lane is marked `bypass = true` and takes only query processors, which is checked at load. See [Queries](flow.md#queries).

## Its settings

All in the app's settings file.

| Section | Key | Default | What it sets |
|---|---|---|---|
| `[lane.<name>]` | `tys` | none | the `ty`s whose events go to this lane |
| | `heartbeat_ms` | 20 | how often the lane hands over its heap |
| | `memory_limit_bytes` | 8 MB | the heap's size that forces a hand-over |
| | `workers` | 1 | how many of its events the lane runs at once |
| | `bypass` | false | the lane is for queries: its `ty`s are answered at once, outside the queue |
| `[queue]` | `attempts` | 10 | runs a chain may have |
| | `first_wait_ms` | set by the app | the first retry's wait |

`[lane.default]` and `[lane.scheduled]` set the two lanes that are always there.
