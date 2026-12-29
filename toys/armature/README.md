# Armature, a toy

The arrows, and what answers them. An app lists its words (schema.org's, or its own with a meaning), says things with them, and asks with them. Design talk: legion post 01a2c3e1-ddab-77d1-94c6-3d9df459664f and the answers to it.

    cargo run                      type at it; `help` lists what it reads
    cargo run -- some-file         the same, keeping what is said
    cargo run < demo.txt           a short session
    cargo test -- --nocapture      everything, with the timings

- `src/read.rs` reads the arrows, and knows nothing of how anything is kept.
- `src/kept.rs` is the only file that does, and `src/queries.rs` has every statement it asks the store.
- `../armature-on-rannoch` is an app on rannoch that says and asks with it.
- `PREDICTIONS.md` was written before the code. `RESULTS.md` says what came of it, round by round.

## Things and names

What stands at the ends of an arrow is a thing, by a mark of its own that the app gives it, such as a post's number. What it is called is said with `name`:

    say p1 -name-> Ana  says Ben
    say p1 -location-> garden  says p1
    Ana -location-> ?

You ask by the name and are answered with one. When a name fits two things, it asks which. When you say something, say the thing. The same goes for who says so and where it came from.
