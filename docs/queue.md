# The event queue

Rannoch's queue takes the events an app sends, keeps every one, and hands each to the processor for its `ty`. This page follows one event through it. [Flows, processors and the payload](flow.md) covers what a processor is and what follows a step.

![An event goes from the app's send, through the inbox and its lane's heap, to the append and `_events`; its lane reads it when a worker is free, prepares it and runs it, and every status, next event and retry goes back through send.](queue.svg)

## In: sent, then kept

An app sends an event with `Sender::send`. An event is an id, a `ty`, its data, and optionally a `source` and a `run_at`.

1. **The inbox stamps its id,** a UUIDv7 greater than every id it stamped before, and sets its status to 0. An event that names a source keeps the status it carries, which is how a status about another event is sent.
2. **It goes on a lane's heap,** in memory: the scheduled lane when it has a `run_at`, else the lane whose `tys` lists its `ty`, else the default lane. `send` returns here.
3. **The lane hands its whole heap to the append as one batch,** when its `heartbeat_ms` passes or its heap reaches `memory_limit_bytes`, whichever is first.
4. **The append writes the batch to `_events` in one transaction,** then signals the queue.

An event is on disk once its batch commits. A process that dies before then loses what was on the heaps. A power loss or an operating-system crash can also take back a batch that committed: see [After a power loss](#after-a-power-loss). A batch that fails to commit goes back on its heap, ahead of what arrived since, and the lane tries again.

Rows in `_events` are only added. An event's progress is recorded as more events that name it as their source, each with a status:

| Status | Meaning |
|---|---|
| 0 | added, by the inbox |
| 1 | its run started; sent by the queue |
| 2 | its step ran; the data is the result when nothing follows the step |
| -1 | binned; the data is the reason |

## Out: read by its lane, then run

Each lane has its own cursor: the id of the last event it read, or, after a read that found nothing left to do, of the last event that read passed.

- **A lane reads as many events at a time as its `batch` says, one by default.** When it has a worker free and holds no event, it reads its next events after its cursor that have no 2 and no -1, and takes them in id order, sending each one's 1 as its run starts. The events it holds and has not run are in memory only, with no 1: a stop leaves them as they were, and they run at the next start. An app that sends a 2 or a -1 of its own about an event a lane holds does not stop that event's run. With nothing to read, it sleeps until the append signals; it does not poll.
- **With one worker, the default, a lane runs its events in id order,** each to its result before the next starts.
- **With several workers,** the lane still reads in id order and sends each event's 1 in that order. It hands the run to a free worker and waits only when every worker is busy. Runs start in id order and may finish in any. A lane for long work is a lane with more workers.
- **The scheduled lane** takes events that have a `run_at`, whatever their `ty`. It reads them in id order with a cursor, as every lane does, but all at once: it keeps each one's id and `run_at` in memory until its time comes, and then reads the event and runs it. Of those that are due, the earliest `run_at` runs first, and the lower id when two are equal.
- **Lanes do not wait on each other's runs.** Each lane's loop is a task of its own, and each run is on a thread of its own. The lanes share the queue's one connection to the store, and each holds it only for a read, or to write the -1 for an event whose `ty` is not the app's.

## Running one event

1. **Prepare.** An event whose `ty` is not the app's gets a -1 saying so, which the queue writes to `_events` itself. Otherwise the queue walks the event's sources back to its root, counting the failed attempts behind it, notes whether the event already has a 1, and sends the event's 1. An event whose `ty` has no processor then gets a -1 saying so, and is not retried. When rannoch refuses the 1, rannoch is shut down: the event is not run, and the lane stops.
2. **Run.** The queue runs the processor for the event's `ty` on the payload of the step's first attempt, which is the event's own payload unless the event is a retry. It runs the up, or, for a retry or an event that already had a 1, the down and then the up. Both are handed the id of the step's first attempt. A down's event runs the step's down alone. The queue calls a step, not a flow.
3. **It worked:** the event's 2 is sent. When the flow names a step to follow, an event for it is sent too, its payload this step's result and its source this event. When nothing follows, the 2 carries the result.
4. **It failed:** the event's -1 is sent, with the reason, and nothing is sent on. A -1 stops the flow at this step; it cannot go on until the step has its 2.

A run that panics gets a -1 from the queue, `the run panicked: ` and its message, and is not retried; its flow is taken back. [When a step fails](flow.md#when-a-step-fails) lists every failure that is not retried, and which steps each takes back.

## Retry

When a run fails and its chain has attempts left, the queue sends a retry: a new event at status 0, its source the failed attempt, its data the failure's reason, and its `run_at` after a wait. The wait is `first_wait_ms`, doubled for each failed attempt already behind it. A chain gets `attempts` runs in all, 10 by default.

A retry runs the failed step again, not the flow: first the step's down, to take back what the failed attempt left, then its up, both in the retry's one run. When it gets its 2, the flow goes on from there. After the last attempt the flow walks back: the downs run from that step back to the first. A down is not retried. See [When a step fails](flow.md#when-a-step-fails).

A retry and its failed attempt's -1 are written with their own lanes' batches, so when the failed attempt ran on another lane, either can reach disk first. A retry whose failed attempt has no -1 on disk yet is put back `first_wait_ms` later, so it always runs with its whole chain behind it.

Two things follow from how a retry is made:

- **A retry runs on the scheduled lane,** because it has a `run_at`, whichever lane the first event ran on.
- **A retry runs on its first attempt's payload.** Its own data is the reason the last attempt failed, so the step is run again on the payload of its first attempt.

## When your app starts, stops or crashes

This is the whole of what rannoch does, and what it leaves to the app.

### The one rule

**An event is left to do while it has no 2 and no -1.** Rannoch keeps nothing else about where the queue was. The record is the only state.

### What happens at start

1. **Each lane begins at the beginning.** Its cursor is in memory, so it is gone after any stop. The lane reads forward through its events in id order.
2. **It passes every finished event** and takes the first one that is left to do. This first read grows with the lane's finished events; a lane with `events_trim` keeps it small, for its events that got a 2 are deleted. Every read after it goes on from the cursor.
3. **Interrupted events run first, with no step to find them.** A lane other than the scheduled lane starts its events in id order, so every event that got a 1 is older than every event that never started. Reading from the beginning reaches them first. The scheduled lane reads all of its events left to do at once, and runs each when it is due.
4. **New events are taken from the moment rannoch opens.** Nothing is held back while the lane catches up: a new event lands after everything already in the record, and the lane reaches it last.

### What a 1 with no result means

An event with a 1 and no 2 or -1 was running when rannoch stopped: the process died, or the app shut rannoch down while the run was still going. Rannoch treats the two alike.

- **Its 1 stays in the record.** Nothing is flipped back or deleted: the run did start. When it runs again it gets a second 1, so an event with two 1s is the record of a run that was cut short.
- **It runs again, down first.** The run that was cut short may have done half its work, or all of it, so the queue runs the processor's down and then its up, as it does for a retry. A down's event that was cut short runs its down again, and nothing else.
- **An event whose 1 never reached disk** runs again too, and rannoch cannot tell it from one that never started, so its down does not run first.
- **An event whose retry is on disk is not run again.** Its run failed, and its -1 was lost with the process, whether its 1 reached disk or not. Its lane sends that -1, with the reason the retry carries, and the retry runs as it would have.

### After a power loss

A process that dies loses no commit. A power loss or an operating-system crash can take commits back. With `synchronous = "normal"`, the default of [the `[store]` section](../README.md#the-settings-file), a commit does not wait for the disk: the store syncs the WAL to the disk only at a checkpoint, which its checkpointer runs every `checkpoint_every_ms`, once a second by default. A checkpoint copies into the database only what every open read has already seen, and when that leaves it nothing to copy, it syncs nothing and still succeeds. So the commits at risk are those since the last checkpoint that reached the disk: normally about a second's worth with the default, and more while a long read is open. The store can come back as it was at some moment since then: every commit after that moment is gone whole, every commit before it stands, and the file is not corrupt. Rannoch starts from there as after a process that died at that moment, and what this page says of a crash holds of that moment. Two things reach further:

- **An event whose batch committed after that moment is gone,** as if it had been on a heap, and the app sends it again. Its run, and whatever the run wrote to the store, are gone with it.
- **Only the store goes back.** What a processor or the app did outside the store after that moment may stay done: a file not synced, the events log among them, can lose some of it in the same power loss. The step that did it can run again: under a new id, when its event was gone and the app sent it again.

An app that must keep every commit through a power loss sets `synchronous = "full"`, and each commit then waits for the disk.

### What this asks of your processors

- **Any run may happen twice.** A crash, or a shutdown that comes mid-run, runs a step again. A processor must leave the same knowledge behind whether it ran once or twice.
- **An up must be safe to run again with no down before it.** When the event's 1 reached disk, the down runs first and takes back whatever the cut-short run left: nothing, half, or all. When the 1 was lost with the process, the up runs again with no down before it, after a run that may have written everything. The step's id, the same on every run of the step's event, its retries and its downs, is how the up knows its own rows: it writes only what that step has not written yet. [What the ontology crate owns](app-crates.md#what-the-ontology-crate-owns) shows a `link` that does.
- **A step later in a flow may be handed the same payload twice, by two events.** A step's 2 and the event that follows it are written separately, each with its own lane's batch, so when the two are on different lanes, either can reach disk first. When the process dies after the follow is written and before the step's 2 is, the step has a 1 and no result: it runs again at the next start, down first, and sends its follow a second time. Every step after it then runs twice, and the second run is a new event with a new id, so no down runs between the two and the step's id does not tell them apart. A processor that adds, as `link` adds a weight, adds once for each event: the link is there either way, with a weight of 2 and not 1, and each step's down cancels its own weight and no other's. It must not skip its write because another step has written the same thing: if that other step is then taken back, the link goes, though this step still stands. An app that needs the exact sum puts an identity of its own in the payload, writes it on its rows, and, when it reads, counts an identity once while its rows' weights do not sum to zero.

### What this asks of your app

- **Shut down properly.** Drop any signal sender the app kept, call `rannoch.shutdown()`, then `queue.join()`, and wait for both. What was on the heaps is written, and no new run starts.
- **A shutdown does not wait for a run that is going.** Once `shutdown` is called, rannoch refuses every send, a finishing run's 2 among them. That run's event keeps its 1 and no result, and runs again at the next start, down first. To let runs finish first, the app closes the queue's signal itself: it gives the append a signal channel of its own and a task that passes each signal on to the queue; to stop, it ends that task, calls `queue.join()`, which waits for the runs and their results, and then `rannoch.shutdown()`.
- **Send again what a crash lost.** An event is on disk only once its lane's batch commits. One that was still on a heap when the process died never reached the record, so rannoch cannot know it existed. The app that sent it sends it again. After a power loss, one whose batch committed can be gone too: see [After a power loss](#after-a-power-loss).
- **A run can stop after a step.** When the process dies the other way round, after a step's 2 is written and before its follow is, the step keeps its 2 and nothing follows it: the record shows where the run stopped. Rannoch does not send the follow again. The app sends the run's first event again if it wants the run. That is a new event, so every step that had finished runs again on the same payload as a new step, with a new id, and a step that adds a weight adds it again: see [What this asks of your processors](#what-this-asks-of-your-processors). A take-back can stop the same way: each down's event is sent after the status before it, and one lost from a heap ends the take-back there for good.
- **Nothing else.** The app does not check the queue, clear it or repair it at start. Changing a lane's `workers` between runs needs no care either.

## Queries

A query is not part of any of the above. The app asks and waits, and the query is answered at once: nothing touches the inbox, `_events` or the queue. A query's lane is marked `bypass = true` and takes only query processors, which `Wired::read` checks at start. See [Reading your app's knowledge](reading.md).

## Its settings

All in the app's settings file.

| Section | Key | Default | What it sets |
|---|---|---|---|
| `[lane.<name>]` | `tys` | none | the `ty`s whose events go to this lane |
| | `heartbeat_ms` | 20 | how often the lane hands over its heap |
| | `memory_limit_bytes` | 8 MB | the heap's size that forces a hand-over |
| | `workers` | 1 | how many of its events the lane runs at once |
| | `batch` | 1 | how many of its events the lane picks up in one read. It helps a lane whose steps are short: steps that do nothing ran 1.2 to 1.3 times as many events a second from a batch of 8, and no more above 32; a step that writes a row gained 1.1 times at most with one worker, and nothing with four or once each commit waited for an fsync. It costs memory, each event held taking its payload and about 130 bytes (6.6 MB for 64 events of 100 KB), and time on the queue's one connection to the store, which every lane and every run's chain read waits for while a lane reads: about 2.5 ms for 64 events of 100 KB, 50 ms for 1024. The scheduled lane takes no batch: it already reads the id and `run_at` of every event that waits in one read |
| | `bypass` | false | the lane is for queries: its `ty`s are answered at once, outside the queue |
| | `events_log` | true | the lane's events are written to the events log, when the app has one |
| | `events_trim` | false | each event of the lane that gets a 2 is deleted, with its statuses, once the batch holding the 2 commits, when the app wraps its append in `Trimmed`. An event with a -1 stays, with its payload |
| `[queue]` | `attempts` | 10 | runs a chain may have |
| | `first_wait_ms` | set by the app | the first retry's wait |

`[lane.default]` and `[lane.scheduled]` set the two lanes that are always there.
