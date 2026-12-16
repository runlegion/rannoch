# Flows, processors and the payload

Rannoch is a simple queue and a simple graph, joined by flows. A flow is how an event becomes the graph: it says which processor runs after which. This page covers the flow document, the processors it wires together, and the data that passes between them. [The event queue](queue.md) covers how an event is kept and run.

![The app registers each processor with the base under a name and a number. The queue reaches a processor by an event's ty, and a flow document reaches the same processor by name. The document wires read to check, and check to accept when ok is true, else to reject.](flow.svg)

## A processor

A processor does one thing to data. It knows nothing of the flow it sits in.

- **It has an up and a down,** as a migration does. The up does the step's one thing. The down takes it back: it is given the payload the up was given, and takes back whatever of that payload is there, whether the up did nothing, did half, or was already taken back. The author must get the down right, and must make the up safe to run again with no down before it: see [What this asks of your processors](queue.md#what-this-asks-of-your-processors). Where the up sent data to the ontology, the down does too, and the ontology chooses how to take it back. Nothing is erased. Taking back a link needs care, because a link's weight is a sum: see [What the ontology crate owns](app-crates.md#what-the-ontology-crate-owns).
- **It is given its step's id** beside the payload, in the up and in the down: the id of the step's first attempt, the same on every retry and on the way back. An ontology uses it to tell what a step wrote.
- **It has an input struct and an output struct.** Before a step runs, the payload is read into the input struct with serde. Data that does not fit fails the event, with serde's reason as the reason, and is not retried.
- **It says whether it is a query.** There are no other kinds of processor. See "Queries" below.
- **It is built on `rannoch-processor`,** the base every processor shares: it implements the `Processor` trait. The processors themselves are `rannoch-processor-*` crates: rannoch's stock ones, and each app's own, written to suit its ontology. [Its processors](app-crates.md#its-processors) shows one.
- **It sends its data to the app's ontology.** To write, a processor uses rannoch-store and the app's ontology crate. It does not write rows of its own: it sends its data to the ontology, and the ontology chooses what to do with it. Rannoch takes no part in that choice.
- **It reads the graph by walking the registry's hoods,** with rannoch-graph's `Hoods::walk_from`, over the tables and columns the app names, and with rannoch-graph's utils, `as_of`, `edges`, `why` and `score`, on a connection it opens. It adds its own SQL in its crate's `queries.rs`, and formats the answer. See [What a query processor does](reading.md#what-a-query-processor-does).

## Registering a processor

The app registers each processor in the base's `Registry`, in Rust, so the list is fixed when the app is built. It gives two things: a name and a number. [Registering them](app-crates.md#registering-them) shows the call.

- **The number is the processor's `ty`.** It is written in every `_events` row for that processor and never changes.
- **The base keeps the one list** of name, number and processor, and refuses a name or a number given twice. It does not make up numbers.
- **The queue goes from an event's `ty` to its processor through that list.** A flow document reaches the same processor by its name.
- **A registered processor sits at one place in the wiring.** The same code used at two places is registered twice, under two names and two numbers.

A new `ty` appears only with a new processor, which is Rust and a build in any case.

## A flow document

A flow is a JSON document, never Rust. Each file in the app's flows folder holds one flow. The settings file names the folder: `[flow] dir`, `flows` by default. A path that is not absolute is taken from the folder the app runs in. rannoch-flow's `Wired::read` reads every file in it at start, so the app loads its settings before it calls `Wired::read`: see [Starting rannoch in an app](../README.md#starting-rannoch-in-an-app).

```json
{
  "name": "intake",
  "steps": [
    { "do": "read", "next": "check" },
    { "do": "check", "next": [
      { "if": { "ok": true }, "next": "accept" },
      { "next": "reject" }
    ] },
    { "do": "accept" },
    { "do": "reject" }
  ]
}
```

- **A flow has a `name` and its `steps`,** and nothing else.
- **A step names one processor,** in `do`, by its registered name. A flow document never names a `ty`: the number is permanent in `_events`, and a document is edited by hand.
- **What follows a step is `next` or an `if`.** A `next` that is a name is the processor that follows. A `next` that is a list holds `if` entries, each with its own `next`. A step with no `next` is the end.
- **An `if` tests one thing:** that a top-level field of the step's result equals a value, written `{ "if": { "ok": true }, "next": "accept" }`. The first entry that matches wins, and the last entry, with no `if`, is the else. There are no paths into nested fields and no operators. Anything harder, the processor works out and returns as a field.
- **The document says nothing about time.** `run_at` on an event is the only time, and the only way anything waits or is scheduled.
- **Flows are read at start.** A new or edited flow needs a restart and no build, because it only rewires processors that are already registered.
- **A processor that no flow names still runs its events.** Nothing follows it, so its 2 carries its result.

### What is refused at start

`Wired::read` refuses the flow files, with every reason, when:

- the folder or a file does not read, or a file is not a flow: not JSON, or with a field other than those above. The folder must exist, even with no flow in it;
- a `do` or a `next` names a processor that is not registered;
- a processor is named in two steps, in one file or in two;
- a `next` list is empty, an entry before the last has no `if`, the last entry has one, or an `if` tests more than one field;
- a flow with a `next` names a query processor, in a `do` or a `next`;
- a query lane, a lane with `bypass = true` in the settings, lists a `ty` whose processor is not a query.

Its error, `Refused`, holds one line for each reason, as `flow intake: no processor named chek`.

## How a run moves

A flow is a structure, not a program. Nothing runs a flow: the queue calls a step, which is a processor, and the flow says what follows.

1. **The app sends an event** whose `ty` is the first step's processor, as [the queue page](queue.md) describes.
2. **The queue runs that processor** on the event's payload.
3. **The flow says what follows.** When the step has a `next`, or an `if` that matches, an event is sent for the processor that follows, with this event as its source.
4. **That event is one more event in the queue,** on the lane that lists its `ty`. Lanes list `ty`s, so a lane can hold a single step apart from the rest of its flow.

A step's 2 and the event that follows it are two writes, not one. After a crash between them a step can run again and send its follow twice, or keep its 2 with nothing after it. [What this asks of your processors](queue.md#what-this-asks-of-your-processors) says what a processor writer must allow for.

## The payload

![One run of the intake flow as three events. Each step's result is the payload of the next event. The first two events' 2s say only that they ran; the last event's 2 carries its result. Below, an event whose payload does not fit its processor's input gets a -1 with serde's reason. Last, a step that has used all its attempts: the downs run back to the first step, each given the payload its up was given.](payload.svg)

- **The pipe.** A step's result is sent on as the payload of the event that follows.
- **The payload is bare data.** It carries what the next step needs: no step number, no history and no metrics.
- **A step with something after it** puts its result in the next event's payload. Its 2 says only that it ran.
- **The last step's 2 carries its result.** That is the end of the run.
- **The record is the replay.** Each event's payload is a step's input. The statuses and the UUIDv7 ids give the timing, and `source` gives the chain.

## When a step fails

A step fails when its payload does not fit its input struct, when its processor returns a failure, or when its run panics. Each way the event gets a -1 with the reason, and nothing is sent on.

A -1 stops the flow at that step, and nothing has to stop it: the event for the next step is never sent. The flow cannot go on until the step has its 2.

- **Before a retry, the step's down runs.** Down, then up again, is a clean second run, whatever the failed attempt left behind. The two are one run: the retry is the event, and its down has none of its own. Both run on the payload of the step's first attempt. This is what makes a retry safe to run. The author's part is the down. When the down fails, the event gets a -1 with the reason, the up is not run, and the attempt is spent as any failed attempt is.
- **A step cut short by a stop runs the same way.** An event that already has a 1 when its lane reads it was running when rannoch stopped, by a crash or by a shutdown that came mid-run. Its down runs, then its up. See [When your app starts, stops or crashes](queue.md#when-your-app-starts-stops-or-crashes).
- **Some failures are not retried.** Each gets a -1, and its flow is taken back:
  - a payload that does not fit, which would not fit a second time: the -1 holds serde's reason, and the steps before it are taken back, for the step's own up never ran;
  - an event whose `ty` is not the app's: the -1 says `ty <ty> is not the app's`, and the steps before it are taken back;
  - an event whose `ty` has no processor: the -1 says `no processor`, and the steps before it are taken back;
  - a run that panics: the -1 says `the run panicked: ` and its message, and the step itself is taken back;
  - a failed run whose retry's wait passes what a time can hold: after the run's own -1, a second says `its retry's wait overflows`, and the step itself is taken back.
- **When a step has ended for good, the flow walks back.** A step has ended for good when it has used all its attempts, or failed in a way that is not retried. The downs run from that step back to the first, in reverse order: the step's own down when its up ran, then the down of each step before it. Rannoch knows what to take back from the record alone: the chain of sources from the -1 to the first event holds every step that ran and the payload it ran on. Only the steps that ran are in that chain, so an `if` needs no thought on the way back.
- **On the way back, each down's run is an event like any other,** so the record still holds everything that happened. Its payload says it is a down, and holds the payload the up was given: `{ "down": { "text": "..." } }`. Its source is the step's event, and its down is handed the id of the step's first attempt.
- **A down that fails is not retried.** It runs once, and its event gets a -1 with the reason. Nothing recovers from it; it is logged as an error. The downs of the steps before it still run.
- **A take-back stops at an event the record no longer holds.** On a lane with `events_trim = true`, a step's event that got a 2 is deleted with its statuses, so the downs stop there.

[Retry](queue.md#retry) covers the attempts and the waits.

## Queries

A query is how an app reads: the app asks and waits, and a query processor answers at once, outside the queue. [Reading your app's knowledge](reading.md) covers queries. For flows, two things follow:

- **A query needs no flow file.** It runs only its processor's up, and nothing follows it.
- **A query's flow has no `next` and no `if`.** A query processor named in a flow file that has a `next` is refused at start.
