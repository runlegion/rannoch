//! A prompt to try the arrows at: `cargo run`, or `cargo run -- a-file` to keep what is said.
use armature::{Armature, Opened, Refused, Telling, Word};
use std::io::{BufRead, IsTerminal, Write};
use uuid::Uuid;

const WORDS: &[Word] = &[Word::Schema("knows"), Word::Schema("author"), Word::Schema("about"), Word::Schema("parentItem"), Word::Schema("isPartOf"), Word::Schema("containedInPlace"), Word::Schema("location"), Word::Own("because", "the reason somebody gave for it")];
const HELP: &str = "  say Ana -knows-> Ben  since 2026-06-01  says Ana  from \"a letter\"
  say Ana -knows-> Ben  until 2026-07-01  says Ana      it stopped
  Ana -knows-> ?                                        ask
  Ana <-knows- ?                                        the other way
  Ana -knows->+ ?who                                    keep going
  Ana -knows-> ?  as of 2026-06-15  known 2026-06-20  says Ana  from \"a letter\"
  ?x -author-> Ana ; ?x -about-> tea                    both must hold
  ?x -author-> Ana ; ?x <-parentItem- nothing           what has no answer
  open <name>                                           what a telling said, and from what
  wrong <name> <who says so>                            we were wrong about that one
  words, help";

fn told(t: &Telling) -> String {
    let more = [t.since.as_ref().map(|s| format!("since {s}")), t.until.as_ref().map(|s| format!("until {s}")), Some(format!("says {}", t.says)), (!t.from.is_empty()).then(|| format!("from {}", t.from.join(", "))), Some(format!("learned {}", &t.learned[..16]))];
    format!("{}  {}  [{}]", t.said, more.into_iter().flatten().collect::<Vec<_>>().join("  "), t.name)
}
fn run(a: &Armature, line: &str) -> Result<(), Refused> {
    let (first, rest) = line.split_once(' ').unwrap_or((line, ""));
    match first {
        "help" => println!("{HELP}"),
        "words" => for w in WORDS { match w { Word::Schema(n) => println!("  {n}  schema.org's"), Word::Own(n, m) => println!("  {n}  our own: {m}") } },
        "say" => for n in a.say(Uuid::now_v7(), rest)? { println!("  told  [{n}]"); },
        "wrong" => { let (name, who) = rest.trim().split_once(' ').ok_or_else(|| Refused::NotUnderstood("wrong needs a telling's name, and who says so".into()))?; println!("  told  [{}]", a.wrong(Uuid::now_v7(), name, who.trim(), &[])?); }
        "open" => match a.open(rest.trim())? { Opened::Stands(t) => println!("  {}", told(&t)), Opened::Undone => println!("  undone"), Opened::Wrong(t, why) => { println!("  {}", told(&t)); for w in why { println!("    we were wrong: {}", told(&w)); } } },
        _ => {
            let r = a.ask(&line.replace(';', "\n"))?;
            if r.found.is_empty() { println!("  nothing found"); }
            for f in &r.found {
                let names: Vec<String> = f.names.iter().map(|(k, v)| format!("{k} = {v}")).collect(); println!("  {}", if names.is_empty() { "yes".to_owned() } else { names.join(", ") });
                for t in f.behind.iter().flatten() { println!("      {}", told(t)); }
            }
            if r.cut { println!("  and more"); } if r.undated > 0 { println!("  {} left out: nobody said since when", r.undated); }
        }
    }
    Ok(())
}
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let conn = std::env::args().nth(1).map_or_else(rusqlite::Connection::open_in_memory, rusqlite::Connection::open)?; let a = Armature::new(conn, WORDS)?;
    let typed = std::io::stdin().is_terminal(); if typed { println!("{HELP}"); }
    loop {
        if typed { print!("> "); std::io::stdout().flush()?; }
        let mut line = String::new(); if std::io::stdin().lock().read_line(&mut line)? == 0 { return Ok(()); }
        let line = line.trim(); if line.is_empty() { continue; } if !typed { println!("> {line}"); }
        if let Err(e) = run(&a, line) { println!("  {e}"); }
    }
}
