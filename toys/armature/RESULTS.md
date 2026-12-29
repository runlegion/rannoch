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
- Being wrong names one telling. (How stopping works was settled wrong here: see round 2.)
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

# Round 2: eavesdrop put two real threads in (2026-12-29)

455 posts by 272 authors on Linux, and 85 posts by 71 authors on a Mac, asked what eavesdrop really asks and compared with plain Python: every answer compared was right. It said yes to the arrows and no to how stopping worked. No arrow changed. Now 22 tests pass, 6,000 random questions are 0 wrong under the new rules, and five more faults put in on purpose were all caught.

| Eavesdrop found | Now |
|---|---|
| One person's stop silenced everybody who had said the same | A stop ends what the same teller said. To end somebody else's, name that telling: `stopped`. Opening it shows who stopped it |
| A stop ended what was said after it with no since | A telling with no since outlives a stop told before it |
| `from T7` missed stops, and what no longer holds | `rests on T7` gives every telling that came from it, of any word, holding or not |
| A name holding a quote or a line break could not be said, and a pasted name could add a source | `say_with` and `ask_with` take names beside the text, as `$who`. Written names escape with a backslash |
| `open game` said nobody had said anything of game | It says that game is not a telling's name |
| `says ?who` was taken as a name | It is refused, and says why |
| A stop that ended nothing looked like any other | It says that it ends nothing so far. It is kept, since the start may be heard later |
| Something really called nothing came back without quotes | Names come back as they can be written |

**Known, and only written down**
- Each line has its own time. `known` on the second line leaves the first at now.
- `nothing` says that one arrow is missing. "Which comments did the author never answer?" needs two missing together, and cannot be written. Ask for all, and for the answered, and compare.
- "How many people say it?", when two accounts are one person: read the tellers from the answer, and look each one up.
