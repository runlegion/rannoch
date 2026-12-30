# Armature, round 1: predictions, written before the code (2026-12-29)

- A1. Eavesdrop's three questions run as eavesdrop wrote them, but that names of more than one word need quotes. 0.85
- A2. "It stopped", "we were wrong" and "the step was undone" give the six answers of eavesdrop's table. 0.9
- A3. A word that is not listed, a thing never heard of, and nothing found are three different answers, and no error shows SQL. 0.95
- A4. `+` ends when things go in a circle. 0.95
- A5. Over 500 random histories on two machines, joined in either order, every answer is the one that plain Rust gives by reading each telling. It will fail at first. 0.6 that it passes in the end with no change to the arrows
- A6. Every answer brings the tellings behind it, for `+` too, as a trail that really joins one end to the other. 0.8
- A7. Among 100,000 tellings, a question with 100 answers takes under 5 ms, and one that keeps going through 1,000 things under 50 ms. 0.6
- A8. Two lines that share a name are where it gets slow, if anywhere. 0.6

# Round 6: on rannoch itself. Predictions, written before the code (2026-12-29)

- R1. A question needs no query of its own: a fixed set of statements, all in `queries.rs`, answers every one, with the joining and the going on done in Rust. All 35 tests pass unchanged. 0.8
- R2. It is no slower: 100 answers under 2 ms, going on through 1,000 under 50 ms, two lines with 1,000 answers under 100 ms, from 119. 0.6
- R3. A flow's step says something, and a query on a bypass lane is answered with it, and adds no event. 0.9
- R4. When a later step fails for good, what the first step said is gone, as if never said. 0.85
- R5. A step that fails once and runs again has said it once. 0.9
- R6. On disk, after a restart, every answer is the same. 0.95
- R7. Eight writers at once, each on a connection of its own, with others asking all the while: nothing fails, and nothing is lost or said twice. 0.7
- R8. Rannoch itself needs no change. 0.8

# Round 9: a word made of arrows (written before the code, 2026-12-29)

Sean: an arrow is a macro. So an app may make a word out of others, in its file, in arrows: `grandparent` is `?from -parent-> ?x ; ?x -parent-> ?to`.

- M1. A made word can be asked with as any other: turned, with `+`, with `nothing`, in several lines, and inside another made word. 0.85
- M2. `as of`, `known`, `says` and `from` after it hold for every arrow it is made of. 0.85
- M3. It brings the tellings behind it, and is never told itself: saying with it is refused. 0.9
- M4. One that is made of itself is refused when the file is read. 0.95
- M5. The engine changes by fewer than 60 lines, and no test that was there changes. 0.6

# Round 10: a table for each word (written before the code, 2026-12-29)

One table for everything is out (Sean). Each word that is not made of others has a table, made by hand here and by migratr later. What every telling has, whatever its word, is in one place beside them: which word it was said in, by which step and by whom.

- T1. Every test that was there passes with nothing changed but how the store is opened, and the 6,000 random questions are 0 wrong. 0.85
- T2. Two lines with `+` and 1,000 answers are faster than round 9's, by less than smugglr's three times, since most of the time goes to the tellings behind each answer. 0.6
- T3. "Has anybody spoken of this?" is asked of every table. With 100 words it takes under 1 ms. 0.6
- T4. On rannoch nothing changes. 0.9

# Round 11: arrows in a row, and an arrow with no word (written before the code, 2026-12-29)

Sean typed `ana -knows->sam->rage->ossus-?`. Read as: arrows in a row are lines that share an end, and `->` with no word is any word at all. `-?` at the end is `-> ?`.

- C1. Arrows in a row need nothing but the reader. 0.9
- C2. An arrow with no word can be turned, kept going and asked for nothing, as any other. `ana ->+ ossus` then says how the two are connected. 0.8
- C3. It needs no other index: each step starts at something known. With 100 words a step takes under 2 ms. 0.6

# Round 12: rannoch-graph under the arrows, and warm (written before the code, 2026-12-29)

Sean: rannoch-graph walks, by its own indexes, and that does not change. "And warm." Each word gets a view of what it holds: from, to, when, and a weight, 1 for what was said and -1 for its end.

- W1. `+` is `Hoods::walk_from` over that view, with rannoch-graph unchanged, and reaches the same things as the toy's own walk, now and as of any day, on random histories. 0.7
- W2. Warm, 1,000 things take under 1 ms, where the toy takes 41 every time. 0.85
- W3. After a step says something, stops something or is undone, the next warm walk has it, by `wrote`. 0.75
- W4. `known` cannot be asked of it. 0.95
