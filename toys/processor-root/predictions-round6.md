# Processor-root toy, round 6: the wiring, with named outlets. Predictions written before any code.

docs/flow.md says a flow's document is wiring: each event type goes to one step, and each of the step's named outlets goes to an event type, checked at load. Rounds 1 to 5 emitted by event type. Round 6 proves the wiring.

Two additions, and nothing else changes:
- **The root:** a processor declares its outlets (`Processor::outlets`, none by default), and `Ctx` gains `out(outlet, data)` and `out_after(outlet, data, ms)` beside `emit`.
- **The queue:** when it has a wiring, it sends each event a step puts on an outlet to the event type the wiring maps that outlet to, in the same transaction as before. An outlet the wiring does not map fails the event.

The wiring is a JSON list of `{"on": ty, "step": name, "out": {outlet: ty}}`.

| # | Prediction | Confidence |
|---|---|---|
| O1 | A wired flow: `order.placed` (100) to `accept`, whose outlets `accepted` and `refused` go to 101 and 102; 101 to `take_payment`, whose `paid` goes to 103; 102 to `notify`; 103 to `ship`. Two orders, one in good standing and one not. The good order runs 100, 101, 103 (3 events); the other runs 100, 102 (2 events). All 5 end 2. 1 shipment and 1 notice are written. | 0.9 |
| O2 | A wiring with five mistakes is refused at load, listing all five: `accept`'s outlet `refused` is not wired; an outlet `lost` is wired that `accept` does not declare; ty 101 is wired twice; `paid` goes to ty 199, which no entry takes; and step `shipp` does not exist. Nothing runs. | 0.85 |
| O3 | A step that puts an event on an outlet it did not declare fails: its event ends -1 after the system's 3 attempts, with nothing it wrote kept and no event emitted. | 0.85 |

## Results (results-round6.txt)

| # | Held? | What happened |
|---|---|---|
| O1 | yes | The good order ran 100, 101, 103; the other 100, 102. All 5 ended 2; 1 shipment, 1 notice. |
| O2 | yes | Refused at load with all five errors listed: `refused` not wired; `lost` wired but not declared; `paid` to ty 199, which no step takes; ty 101 wired twice; no step named `shipp`. |
| O3 | yes | The event ended -1 after 3 attempts, each failing "outlet sideways is not wired"; no row kept, no event emitted. |

Rounds 1, 2 and 5 rerun on the changed root and queue give the same results; root.rs is now 95 lines, still under P9's 120, with no `use crate::` line.
