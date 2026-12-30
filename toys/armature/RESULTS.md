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

# Round 3: legion put its talk with Sean in, and eavesdrop its threads again (2026-12-29)

Legion: 32 statements, 130 tellings, 7 of 7 questions right on rounds 1 and 2. Eavesdrop: both threads right again, and 3,840 questions over taking back that it laid on its own thread, 0 different from its own Python. Both say yes to the arrows. No arrow changed. Now 27 tests pass, and the 6,000 random questions are 0 wrong. Of four faults put in on purpose the tests caught three. The fourth, a wrong name that still led in, has a test now.

| Found | Now |
|---|---|
| Legion: a name was the thing, so two things called the same became one for good | A thing is known by something of its own, which the app gives it: `p1 -name-> Ana`. You go in by a name and come out with one, as Sean said on 2026-12-28 |
| | A name that fits two things says so, and asks which |
| | A name is refused where a thing must be said, and a thing's own mark cannot be given as another's name, so nothing is joined by a shared name without a word |
| Eavesdrop: "from 2012 to 2015" ended the same teller's "I play it", which had no since | A stop told with a since of its own is about that span, and leaves alone what has none |
| Eavesdrop, at the prompt: who and from what had no quotes, and `;` split a line inside them | Both put right |

`name` is schema.org's word, and every app has it without listing it. An old name still leads in, and the answer comes out with what the thing is called now.

**Known, and only written down**
- An app that uses names as the marks of its things gets what legion got. Marks should come from the source: a post's number, an account's id.
- `says` and `from` hold text. Two tellers called Ana are one teller, unless the app gives their marks there.
- `sameAs` is a word like any other. Finding out that two things are one does not join them yet.
- Joining two machines can bring together a mark and another thing's name that are the same. The mark then wins.

Going in and out by names was not in the random histories, only in written tests. Timings are as before, but for saying 100,000 things: 4.3 s, from 1.7 s, because each one is now checked for being a name.

# Round 4: legion and eavesdrop on round 3 (2026-12-29)

Legion's talk with 34 marked things: 7 of 7 right. Eavesdrop's 455-post thread with marks: 1,618 statements, none refused, and 882 questions by name all right. Both say that refusing a name when saying is right. No arrow changed. Now 31 tests pass; the 6,000 random questions have names in them, are 0 wrong, and 969 of them are rightly answered with "which one?". Five faults put in on purpose were all caught.

| Found | Now |
|---|---|
| Both: names were put right in the arrows, but `says`, `from` and `rests on` still took a bare name, so one Ana's stop ended what another Ana said | One rule everywhere: the thing itself when saying, a name when asking |
| Eavesdrop: a span ended a longer telling round it | A span ends only what began inside it |
| Eavesdrop: joining two machines could hide what a name led to | The thing itself is meant, and the answer says that it is also the name of another |
| Eavesdrop: a slip could stop a name from ever being given | A name may be given though something is known by it already; the line above then applies |
| Legion: a name given today changed what a line with `known` asked | `known` goes in by the names known then |

This replaces three lines of round 3: that a thing's mark cannot be given as another's name, that `says` and `from` hold text, and that the mark wins without a word.

**Known, and only written down**
- A value that is also somebody's name is refused when saying: an account called en, and then `hn:1 -inLanguage-> en`. It shows itself. Which of the two lines comes first decides whether it is refused.
- A line that was refused is not said. The app has to say it again, with the thing.

Timings are as before for asking. Saying 100,000 things now takes 8.4 s, about 0.08 ms each, since every end, teller and source is checked for being a name. Not looked into.

# Round 5: eavesdrop and legion on round 4 (2026-12-29)

Legion: 7 of 7 on its talk, and no answer left that changes without showing it. Eavesdrop on the Mac: the 85-post thread right, with names as marks and with marks and names, in four orders each. It found one more: when one person told two spans that overlap, the earlier end cut off the later span. 345 of 4,000 days were wrong, all "nothing found". The random questions could not see it, for the histories seldom had two such spans.

**"Since, until" is now one thing said, with an end of its own.** That end is the end of the telling it came with, and of what the same teller said to begin inside the span with no end of its own. Eavesdrop proposed a condition on the old rule, by which the later of two ends wins. This does the same for its cases and needs no choice between ends. A plain `until`, or marking the old end wrong, still shortens a span.

Also from eavesdrop:
- What begins or ends on a day does so as the day begins, so a day and a moment meet. That also settles the case of round 1 that starts and stops within one day: it is refused, for it stopped as it began.
- `wrong` and `stopped` now say when the one who says so is also a name.

35 tests pass. A third of the random histories now have many spans by one teller about one arrow: 6,000 questions, 0 wrong, and 21 wrong with the old rule put back. No arrow has changed since `nothing` in round 1.

# Round 6: on rannoch itself (2026-12-29)

`toys/armature-on-rannoch` is an app with flows, a queue, a query lane and a store on disk, against rannoch's main at 425b9f0. Its processors are `Say`, a flow's step, and `Ask`, a query.

| | Came out |
|---|---|
| R1 | Held. A question needs no query of its own. All SQL is in `queries.rs`, 23 fixed statements, and a test prepares each against the migration. The joining and the going on are in Rust. The tests of rounds 1 to 5 pass, changed only in how the store is opened and in the clock's lock. 6,000 random questions, 0 wrong |
| R2 | Held but for one that I had not named. In memory, 100,000 tellings: 100 answers 1.1 ms; going on through 1,000 45 ms; two lines with 1,000 answers 60 ms, from 119. A question with no end given, cut at 1,000 of 49,450, went from 74 to 178 ms, for all of it is read before it is cut |
| R3 | Held. A query adds no event |
| R4 | Held. When a later step fails for good, what the first said is gone, and what others said stays |
| R5 | Held |
| R6 | Held |
| R7 | Held. Eight writers and four askers at once, each on its own connection: nothing failed, nothing lost, nothing said twice |
| R8 | Held. Rannoch was not changed |

Four faults put in on purpose were all caught. 7 tests here, 37 in `toys/armature`.

On disk, with 20,000 tellings: saying one line, in a transaction of its own, 0.11 ms; 20 answers 0.3 ms; two lines with 400 answers 8 ms; going on through 4,420 things and giving 1,000, 45 ms. Not one of the predictions, so there is nothing to hold them to.

**Settled by building it**
- A refused line is an answer of the step, and not a failure: rannoch would try it again, only to have it refused again, and take the flow back. Nothing of that step is told, the result says which line and why, and a flow's `if` can test `ok`.
- A step may say several lines. They are not one transaction: a line at a time is written, and a refusal or a down takes back the rest.
- Names from strangers go in the payload beside the lines, as `given`.

**Not tried**
- A crash in the middle of a write, on a real process.
- (Tried in round 7: forgr's own check of the statements.)
- More than 100,000 tellings, and stores that have run for months.
- The hoods that rannoch-graph keeps warm. Armature does not use them, and reads the store each time.

# Round 7: eavesdrop and legion on the spec (2026-12-29)

Legion agreed the four requirements, having run the first loop of its next version on Armature and rannoch-uncertainty together. Eavesdrop agreed one, and found by reading the rest against the toy:

| Found | Now |
|---|---|
| An account called `en` stopped the app from ever saying that a post is in `en`, and one refused line refused the whole step | What is given beside a line is a mark or a name. A mark is the thing itself, and is never refused for being somebody's name. What is written in the line is still checked |
| "All lines or none" was a line at a time, taken back on a refusal, so an asker could see a part | `say_all`: one transaction, learned at one time. A question is read as it was at one moment |
| Legion: what it knew before Armature would all be learned on the day of the move | `move_in` gives the day it was learned then |
| "It has not been tried whether forgr can check the statements" | It has now. Put together by macros, 14 are checked and 7 are not. Written out in full, all 23 are, and a renamed column is caught in each that uses it. The crate has to write them out |

42 tests here, one of them the 6,000 random questions, and 9 on rannoch. The first test of "nobody sees a part" was too weak: two of three faults put in on purpose got past it, and it has two sharper ones beside it now. Without reading at one moment, 12 of 60,315 questions found somebody in two rooms at once.

**Marks beside a line are not in the spec.** Sean told eavesdrop the same day that it keeps people anonymous, so what they call themselves never goes in as a name, and nobody else needs it. The toy still has them, and they work, should an app ever store such names.

# Round 8: the app's words in one file (2026-12-29)

Sean: "we need to hold this all in a file, yes?", "like an rdf file". `words.jsonld` is the ontology of this toy: JSON-LD, in the shape schema.org publishes its own words in, read by `src/words.rs` with serde_json and nothing else. A word of schema.org's is only named, and has to be one of the 1,468 properties of release 30.1 that it has not replaced, whose names are in `src/schema_org_30_1.txt`. A word of the app's own is an `rdf:Property` that says what it means. Every fault is told at once, and a context from elsewhere is refused and never fetched. `hasPrecondition` listed as schema.org's is refused, which would have caught its author.

44 tests here and 9 on rannoch pass with the words read this way. Not tried: the file in an app's settings on rannoch, or another program reading the same file.

# Round 9: words made of arrows (2026-12-29)

Sean: "The shape of the arrows is macros." So an app can make a word of others, in its ontology file, in arrows from `?from` to `?to`:

    { "@id": "own:cousin", "@type": "rdf:Property", "rdfs:comment": "...",
      "arm:arrows": "?from -uncle-> ?u ; ?u -child-> ?to" }

| | Came out |
|---|---|
| M1 | Held: turned, with `+`, with `nothing`, in several lines, and made of other made words |
| M2 | Held: `as of`, `known`, `says` and `from` hold for every arrow it is made of |
| M3 | Held: it brings all the tellings behind it, and saying with it is refused |
| M4 | Held, and every other fault in one is told when the file is read |
| M5 | Not quite. The engine grew by 21 lines, and 68 were written or moved. No test that was there changed |

RDF has a way of its own to say "this, then that" (owl:propertyChainAxiom), and no more than that. Arrows say all that a question can, so they are used, under a property of Armature's. Another program that reads the file still finds the word and what it means.

**Not tried:** a word that holds in either of two ways, one with a named thing inside it, or how long one takes on a large store.

# Round 10: a table for each word (2026-12-29)

One table for everything is out, on Sean's word. Each word that is not made of others has a table of its own, all of one shape: the two ends, since, and who and when. Beside them is one place for which word a telling is in and by which step, one for what came after it, one for what it came from. The tables are made by hand here; migratr is to make them from the words.

| | Came out |
|---|---|
| T1 | Held. The tests changed only in how the store is opened, but that `queries.rs` is no longer a set of fixed statements and its test is gone with it. 6,000 random questions, 0 wrong |
| T2 | Held. Two lines with 1,000 answers: 54.6 ms, from 59.9. Most of the time goes to the tellings behind each answer, and not to the joining |
| T3 | Held, and better than feared. With 100 words, "nobody has spoken of it" takes 0.19 ms |
| T4 | Held. All 9 tests on rannoch pass |

**What it costs:** the statements are made from the app's words when it starts, so forgr cannot check them ahead. The tables and the statements come from the same words, and the random questions are what shows that they fit.

Kept simple: who said it and when is in the word's own table. Beside it was the other way to try. With T2 as it is, there is little left for it to win, so it was not built.

**Not tried:** tables made by migratr, a word that holds a value, or a word that comes into a store that is full.

**Everything in lower case** (Sean, the same evening). A word is the same word however it is written, in a file or in an arrow, and so is its table. None of schema.org's 1,468 words becomes another by it. A name leads in however it is written, and comes out as it was given. A thing's mark is left as it is: marks come from elsewhere, and there `aB` and `ab` may be two things.

**What was told comes back as it was told** (Sean: "names of things you can do whatever you want. DATA of things, do not touch"). Ids, names, text and who said it did already. Times did not: 09:30 in another zone came back in UTC, and midnight as a day. What is compared is worked out from a time now, and the time itself is kept beside it as it was given. The 46 tests besides the timings pass, among them the 6,000 random questions, 0 wrong.

# Round 11: arrows in a row, and an arrow with no word (2026-12-29)

Sean typed `ana -knows->sam->rage->ossus-?`, and it runs as he typed it. Arrows in a row share an end, and what comes after them holds for all. `->` with no word is any word, and `-?` is short for `-> ?`.

| | Came out |
|---|---|
| C1 | Held: arrows in a row are in the reader and nowhere else |
| C2 | Held: turned, kept going, and asked for nothing. `ana ->+ outer-rim` gives the trail that joins the two, whatever its words are. Eavesdrop had asked for "whatever the word" in round 1 |
| C3 | Held: no other index. With 100 words, one step 0.3 ms, three steps 0.8 ms, eight steps with `+` 1.9 ms |

So a name with `->` or `<-` in it, or that ends in `-?`, has to be in quotes. No word at all is for asking: what is said has a word.

# Round 12: rannoch-graph under the arrows, and warm (2026-12-29)

Sean: "Using rannoch-graph for walks and how it relies on several indexes should not change", and "And warm". The toy had walked by itself for eleven rounds, beside a crate that does it. `toys/armature-on-rannoch/tests/warm.rs` puts `+` over `Hoods::walk_from`, with rannoch-graph unchanged. Each word has a view of what it holds: from, to, when, and a weight, 1 for what was said and -1 for its end.

| | Came out |
|---|---|
| W1 | Held after a fix to the view: 7,200 walks over 120 random histories, now and as of a day, either way, and none differs from the toy's own. The first run had 1 of 2,400 wrong: the end of something with no since counted as of a day, and its beginning did not |
| W2 | Held. 1,000 things: 8.9 ms cold and 0.28 ms warm. The toy's own walk takes 42.5 ms every time, but that is with who said each |
| W3 | Held. Every walk was asked after each step, and what a step said, stopped or undid was there. With nothing reported by `wrote`, 876 of the 7,200 differ |
| W4 | As expected: a walk goes by one clock |

So what took rounds 2 to 5 to settle about stopping comes out as rannoch-graph's own rule, that a link holds while its weights do not sum to zero.

**What rannoch-graph would have to give, for the arrows to stand on it whole:**
- how it reached each thing (issue #302). A hood has every link of it in memory already
- `known` as well as `as of`

**Not tried:** an arrow with no word, as a walk over every word's view at once; what a person says or was wrong about, in one walk; or a view made by migratr.
