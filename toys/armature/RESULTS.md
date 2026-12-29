# Armature, round 1: results (2026-12-29, rzr, dev profile at opt-level 1)

17 tests pass. Ten faults were then put into `kept.rs` on purpose, one at a time, and the tests caught all ten. Five of them were caught only by the random histories.

| | Came out |
|---|---|
| A1 | Held. Eavesdrop's three questions, "everything under this post", and legion's first run as written, with quotes round names of more than one word |
| A2 | Held. All six answers of eavesdrop's table, and `as of` with `known` on one line |
| A3 | Held. No error shows how anything is kept; what the store itself says goes to stderr |
| A4 | Held |
| A5 | Held after a fix: 6,000 questions over 500 histories, 0 wrong, the same whichever machine was joined first. 1,267 of them found something. It caught a real fault that the written tests had missed: a yes-or-no question with `+` failed. A second failure was the test's own |
| A6 | Held, 1,347 trails checked |
| A7 | Held after a fix. 100 answers among 100,000: 0.9 ms. Going on through 1,000: 38 ms, and 822 ms before |
| A8 | Held. The slowest was two lines with `+` and 1,000 answers: 97 ms |

**The arrows changed once, and not because of A5.** Legion could not write "what has nobody answered?", and eavesdrop had bent the same question. Two apps stuck in one place, so `nothing` is in: `?x <-parentItem- nothing`. It means that nobody has said so, not that it is not so.

**Settled by building it**
- `known June` by itself is also as of June: what we thought then, about then.
- A day holds all of itself: `as of 2026-06-01` takes in that whole day.
- Stopping ends every telling of that arrow from before it, whoever told it. Being wrong names one telling.
- A telling with no since counts as so now. `as of` leaves it out and says how many it left out. With two lines that number is the most it could be.
- `from T7` finds what rests on T7 even after T7 was wrong. If T7 was undone it opens as undone.

**Left out**
- "What is new since I was last here?" Only legion needs it so far. Each telling comes back with when it was learned, so it can be picked out by hand.
- A span of dates, counting, and following `from` all the way in one question.
- Checking that a word listed as schema.org's really is one.

**Not tried**
- On rannoch: no events, flows, migrations or downs. `undo(step)` is called by hand.
- On disk, or with others writing at the same time.
- Something that starts and stops within one day, both given as days: the stop is not seen. Give moments instead.
- By anybody but its author.
