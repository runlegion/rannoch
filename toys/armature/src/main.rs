//! A prompt to try the arrows at: `cargo run`, or `cargo run -- a-file` to keep what is said.
use armature::{Also, Armature, Opened, Refused, Telling, Word, written};
use std::io::{BufRead, IsTerminal, Write};
use uuid::Uuid;

const WORDS: &[Word] = &[Word::Schema("knows"), Word::Schema("author"), Word::Schema("about"), Word::Schema("parentItem"), Word::Schema("isPartOf"), Word::Schema("containedInPlace"), Word::Schema("location"), Word::Own("because", "the reason somebody gave for it")];
const HELP: &str = "  say Ana -knows-> Ben  since 2026-06-01  says Ana  from \"a letter\"
  say Ana -knows-> Ben  until 2026-07-01  says Ana      it stopped: ends what Ana said
  Ana -knows-> ?                                        ask
  Ana <-knows- ?                                        the other way
  Ana -knows->+ ?who                                    keep going
  Ana -knows-> ?  as of 2026-06-15  known 2026-06-20  says Ana  from \"a letter\"
  ?x -author-> Ana ; ?x -about-> tea                    both must hold
  ?x -author-> Ana ; ?x <-parentItem- nothing           what has no answer
  open <name>                                           what a telling said, and from what
  rests on <name>                                       all that came from it
  stopped <name> 2026-07-01 <who says so>               that one telling stopped, whoever told it
  wrong <name> <who says so>                            we were wrong about that one
  say t1 -name-> Ana  says Ben                          what a thing is called; then ask by the name
  words, help";

fn told(t: &Telling) -> String {
    let more = [t.since.as_ref().map(|s| format!("since {s}")), t.until.as_ref().map(|s| format!("until {s}")), Some(format!("says {}", written(&t.says))), (!t.from.is_empty()).then(|| t.from.iter().map(|f| format!("from {}", written(f))).collect::<Vec<_>>().join("  ")), Some(format!("learned {}", &t.learned[..16]))];
    format!("{}  {}  [{}]", t.said, more.into_iter().flatten().collect::<Vec<_>>().join("  "), t.name)
}
fn more(also: &[Also]) { for a in also { println!("  {} is a thing here, and also the name of {}", written(&a.written), a.names.join(", ")); } }
/// `;` between lines, but not inside quotes.
fn lines(s: &str) -> String { let (mut quoted, mut escaped) = (false, false); s.chars().map(|c| { let was = escaped; escaped = c == '\\' && !was; if c == '"' && !was { quoted = !quoted; } if c == ';' && !quoted { '\n' } else { c } }).collect() }
fn run(a: &Armature, line: &str) -> Result<(), Refused> {
    let (first, rest) = line.split_once(' ').unwrap_or((line, ""));
    match first {
        "help" => println!("{HELP}"),
        "words" => for w in WORDS { match w { Word::Schema(n) => println!("  {n}  schema.org's"), Word::Own(n, m) => println!("  {n}  our own: {m}") } },
        "say" => { let s = a.say(Uuid::now_v7(), rest)?; println!("  told  [{}]{}", s.names.join("] ["), match s.ended { Some(0) => "  but it ends nothing that was said so far", _ => "" }); more(&s.also); }
        "wrong" => { let (name, who) = rest.trim().split_once(' ').ok_or_else(|| Refused::NotUnderstood("wrong needs a telling's name, and who says so".into()))?; let s = a.wrong(Uuid::now_v7(), name, who.trim(), &[])?; println!("  told  [{}]", s.names[0]); more(&s.also); }
        "open" => match a.open(rest.trim())? { Opened::Undone => println!("  undone"), Opened::Told { telling, wrong, stopped } => { println!("  {}", told(&telling)); for (what, ts) in [("we were wrong", wrong), ("it stopped", stopped)] { for t in ts { println!("    {what}: {}", told(&t)); } } } },
        "rests" => { let r = a.rests_on(rest.trim().trim_start_matches("on "))?; if r.came.is_empty() { println!("  nothing found"); } for t in &r.came { println!("  {}", told(t)); } more(&r.also); }
        "stopped" => { let p: Vec<&str> = rest.split_whitespace().collect(); let [name, until, who] = p[..] else { return Err(Refused::NotUnderstood("stopped needs a telling's name, a day, and who says so".into())) }; let s = a.stopped(Uuid::now_v7(), name, until, who, &[])?; println!("  told  [{}]", s.names[0]); more(&s.also); }
        _ => {
            let r = a.ask(&lines(line))?;
            if r.found.is_empty() { println!("  nothing found"); }
            for f in &r.found {
                let names: Vec<String> = f.names.iter().map(|(k, v)| format!("{k} = {}{}", written(v), r.called.get(v).map(|n| format!(" ({})", n.join(", "))).unwrap_or_default())).collect(); println!("  {}", if names.is_empty() { "yes".to_owned() } else { names.join(", ") });
                for t in f.behind.iter().flatten() { println!("      {}", told(t)); }
            }
            more(&r.also);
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
