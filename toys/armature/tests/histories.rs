//! A5 and A6: every answer is the one that reading each telling by hand gives. Nothing here shares code with the crate.
use armature::{Armature, Refused, Word};
use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, Mutex}};
use uuid::Uuid;

#[derive(Clone, Debug)] enum What { Said { a: usize, w: usize, b: usize, since: Option<u32> }, Stopped { a: usize, w: usize, b: usize, at: u32, span: Option<u32>, own: Option<String> }, Wrong(String), Ended { of: String, at: u32 } }
#[derive(Clone, Debug)] struct Told { order: usize, name: String, step: Uuid, what: What, learned: u32, who: usize, from: Vec<String>, undone: bool }
const T: [&str; 4] = ["a", "b", "c", "d"]; const W: [&str; 2] = ["knows", "about"]; const WHO: [&str; 3] = ["Ana", "Ben", "Cy"];
fn day(d: u32) -> String { format!("2026-06-{d:02}") }

fn stands(all: &[Told], t: &Told, known: u32) -> bool { !t.undone && t.learned <= known && !all.iter().any(|m| matches!(&m.what, What::Wrong(n) if *n == t.name) && !m.undone && m.learned <= known) }
#[derive(Clone, Debug)] struct Q { l: Option<usize>, w: usize, r: Option<usize>, names: (String, String), plus: bool, back: bool, as_of: Option<u32>, known: Option<u32>, says: Option<usize>, from: Option<String> }
/// The pairs that hold, each with the tellings behind it.
fn hold(all: &[Told], q: &Q, now: u32, undated: bool) -> BTreeMap<(usize, usize), BTreeSet<String>> {
    let known = q.known.unwrap_or(now); let at = q.as_of.unwrap_or(known); let mut out: BTreeMap<_, BTreeSet<_>> = BTreeMap::new();
    for t in all {
        let What::Said { a, w, b, since } = &t.what else { continue };
        if *w != q.w || !stands(all, t, known) || q.says.is_some_and(|s| s != t.who) || q.from.as_ref().is_some_and(|f| !t.from.contains(f)) { continue; }
        match since { None if undated => {} None if q.as_of.is_some() => continue, None => {} Some(_) if undated => continue, Some(s) if *s > at => continue, Some(_) => {} }
        let ended = all.iter().any(|u| match &u.what {
            What::Stopped { own: Some(o), at: e, .. } if *o == t.name => *e <= at,
            What::Stopped { a: x, w: y, b: z, at: e, span, .. } => (x, y, z) == (a, w, b) && u.who == t.who && *e <= at && match (since, span) { (Some(s), Some(from)) => *e > *s && s >= from && !all.iter().any(|v| matches!(&v.what, What::Stopped { own: Some(o), .. } if *o == t.name) && stands(all, v, known)), (Some(s), None) => *e > *s, (None, Some(_)) => false, (None, None) => u.order > t.order },
            What::Ended { of, at: e } => *of == t.name && *e <= at && since.is_none_or(|s| *e > s),
            _ => false,
        } && stands(all, u, known));
        if !ended { out.entry((*a, *b)).or_default().insert(t.name.clone()); }
    }
    out
}
fn go(p: &BTreeSet<(usize, usize)>) -> BTreeSet<(usize, usize)> { let mut c = p.clone(); loop { let more: Vec<_> = c.iter().flat_map(|(a, b)| p.iter().filter(move |(x, _)| x == b).map(move |(_, y)| (*a, *y))).filter(|x| !c.contains(x)).collect(); if more.is_empty() { return c; } c.extend(more); } }

#[test] fn a5_as_reading_every_telling_by_hand() {
    let mut x = 20_261_229u64; let mut roll = move |n: usize| { x ^= x << 13; x ^= x >> 7; x ^= x << 17; ((x >> 20) % n as u64) as usize };
    let (mut asked, mut full, mut refused, mut wrong, mut trails, mut undated, mut nothings, mut which) = (0, 0, 0, vec![], 0, 0, 0, 0);
    for h in 0..500 {
        let clock = Arc::new(Mutex::new(1u32));
        // Every third history says much of little: one arrow, two tellers, and mostly spans. It is asked about that arrow.
        let narrow = h % 3 == 0;
        let make = || { let c = clock.clone(); { let w = &[Word::Schema("knows".into()), Word::Schema("about".into())]; Armature::new(armature::alone(None, w).unwrap(), w) }.with_clock(move || format!("{}T12:00:00.000Z", day(*c.lock().unwrap()))) };
        let m = [make(), make()]; let mut all: Vec<Told> = vec![]; let mut steps: Vec<(Uuid, usize)> = vec![];
        // Some things have names, and some names are shared.
        let mut names: Vec<Vec<&str>> = vec![vec![]; 4]; for (i, has) in names.iter_mut().enumerate() { for n in ["N", "M", "O"] { if roll(4) == 0 { m[roll(2)].say(Uuid::now_v7(), &format!("{} -name-> {n}  says z", T[i])).unwrap(); has.push(n); } } }
        for _ in 0..14 {
            if roll(3) == 0 { let mut c = clock.lock().unwrap(); *c = (*c + 1 + roll(4) as u32).min(28); }
            let now = *clock.lock().unwrap(); let mc = roll(2); let step = Uuid::now_v7(); let who = roll(3);
            let from: Vec<String> = match roll(4) { 0 => vec!["post".into()], 1 if !all.is_empty() => vec![all[roll(all.len())].name.clone()], _ => vec![] };
            let from_text: String = from.iter().map(|f| format!("  from {f}")).collect(); let (a, w, b) = (roll(4), roll(2), roll(4));
            let mine: Vec<usize> = (0..all.len()).filter(|i| steps.iter().any(|s| s.0 == all[*i].step && s.1 == mc) && !matches!(all[*i].what, What::Wrong(_) | What::Ended { .. })).collect();
            let (a, w, b, who) = if narrow { (0, 0, 1, who % 2) } else { (a, w, b, who) };
            match if narrow && roll(2) == 0 { 7 } else { roll(12) } {
                0..=6 => { let since = (roll(4) > 0).then(|| 1 + roll(28) as u32); let s = since.map(|d| format!("  since {}", day(d))).unwrap_or_default();
                    let n = m[mc].say(step, &format!("{} -{}-> {}{s}  says {}{from_text}", T[a], W[w], T[b], WHO[who])).unwrap().names.remove(0);
                    all.push(Told { order: all.len(), name: n, step, what: What::Said { a, w, b, since }, learned: now, who, from, undone: false }); steps.push((step, mc)); }
                7 | 8 => { let (a, w, b, who) = if all.is_empty() { (a, w, b, who) } else { let i = roll(all.len()); match &all[i].what { What::Said { a, w, b, .. } => (*a, *w, *b, if roll(3) > 0 { all[i].who } else { who }), _ => (a, w, b, who) } }; let at = 2 + roll(27) as u32; let since = (roll(2) == 0).then(|| 1 + roll(at as usize - 1) as u32);
                    let mut ns = m[mc].say(step, &format!("{} -{}-> {}{}  until {}  says {}{from_text}", T[a], W[w], T[b], since.map(|d| format!("  since {}", day(d))).unwrap_or_default(), day(at), WHO[who])).unwrap().names; let n = ns.pop().unwrap(); let own = ns.first().cloned();
                    if since.is_some() { all.push(Told { order: all.len(), name: ns.remove(0), step, what: What::Said { a, w, b, since }, learned: now, who, from: from.clone(), undone: false }); }
                    all.push(Told { order: all.len(), name: n, step, what: What::Stopped { a, w, b, at, span: since, own }, learned: now, who, from, undone: false }); steps.push((step, mc)); }
                9 if !mine.is_empty() => { let i = mine[roll(mine.len())]; let at = 1 + roll(28) as u32; if let What::Said { since, .. } = &all[i].what && since.is_none_or(|s| at > s) { let of = all[i].name.clone();
                    let n = m[mc].stopped(step, &of, &day(at), WHO[who], &from.iter().map(String::as_str).collect::<Vec<_>>()).unwrap().names.remove(0);
                    all.push(Told { order: all.len(), name: n, step, what: What::Ended { of, at }, learned: now, who, from, undone: false }); steps.push((step, mc)); } }
                10 if !mine.is_empty() => { let of = all[mine[roll(mine.len())]].name.clone(); let n = m[mc].wrong(step, &of, WHO[who], &from.iter().map(String::as_str).collect::<Vec<_>>()).unwrap().names.remove(0);
                    all.push(Told { order: all.len(), name: n, step, what: What::Wrong(of), learned: now, who, from, undone: false }); steps.push((step, mc)); }
                _ if !steps.is_empty() => { let (s, mc) = steps[roll(steps.len())]; m[mc].undo(s).unwrap(); for t in all.iter_mut().filter(|t| t.step == s) { t.undone = true; } }
                _ => {}
            }
        }
        // Joined in both orders, and once more for nothing.
        let (one, two) = (make(), make()); one.bring(&m[0]).unwrap(); one.bring(&m[1]).unwrap(); one.bring(&m[0]).unwrap(); two.bring(&m[1]).unwrap(); two.bring(&m[0]).unwrap();
        let now = 28; *clock.lock().unwrap() = now;
        for _ in 0..12 {
            let n = 1 + roll(2); let mut anon = 0;
            let qs: Vec<Q> = (0..n).map(|_| { let mut end = |side: usize| match roll(5) { 0 | 1 => { let i = if narrow { side } else { roll(4) }; (Some(i), T[i].to_owned()) } 2 => { anon += 1; (None, format!("{anon}")) } _ => { (None, ["x", "y"][roll(2)].to_owned()) } }; let (l, ln) = end(0); let (r, rn) = end(1); let back = roll(3) == 0;
                let froms: Vec<String> = all.iter().filter(|t| !t.undone).flat_map(|t| t.from.clone()).collect();
                Q { l, w: if narrow { 0 } else { roll(2) }, r, names: (ln, rn), plus: roll(3) == 0, back, as_of: (roll(3) == 0).then(|| 1 + roll(28) as u32), known: (roll(3) == 0).then(|| 1 + roll(28) as u32), says: (roll(5) == 0).then(|| roll(3)), from: if roll(6) == 0 && !froms.is_empty() { Some(froms[roll(froms.len())].clone()) } else { None } } }).collect();
            // As written, an unknown without a name is numbered in the order it is read.
            let mut seen = 0; let mut shared = false; let mut qs = qs; let mut text = String::new();
            for q in &mut qs {
                let mut w = |i: Option<usize>, name: &mut String| if let Some(i) = i { if roll(2) == 0 && !names[i].is_empty() { let n = names[i][roll(names[i].len())]; shared |= names.iter().filter(|h| h.contains(&n)).count() > 1; n.to_owned() } else { T[i].to_owned() } } else if name.parse::<u32>().is_ok() { seen += 1; *name = seen.to_string(); "?".to_owned() } else { format!("?{name}") };
                let (l, r); if q.back { r = w(q.r, &mut q.names.1); l = w(q.l, &mut q.names.0); } else { l = w(q.l, &mut q.names.0); r = w(q.r, &mut q.names.1); }
                let p = if q.plus { "+" } else { "" };
                text += &if q.back { format!("{r} <-{}-{p} {l}", W[q.w]) } else { format!("{l} -{}->{p} {r}", W[q.w]) };
                if let Some(d) = q.as_of { text += &format!("  as of {}", day(d)); } if let Some(d) = q.known { text += &format!("  known {}", day(d)); }
                if let Some(s) = q.says { text += &format!("  says {}", WHO[s]); } if let Some(f) = &q.from { text += &format!("  from {f}"); }
                text.push('\n');
            }
            // At times, one of the named unknowns must have no arrow of some word.
            let named: Vec<String> = qs.iter().flat_map(|q| [(q.l, &q.names.0), (q.r, &q.names.1)]).filter(|(i, n)| i.is_none() && n.parse::<u32>().is_err()).map(|(_, n)| n.clone()).collect();
            let none = (roll(3) == 0 && !named.is_empty()).then(|| (named[roll(named.len())].clone(), roll(2), roll(2) == 0, (roll(3) == 0).then(|| 1 + roll(28) as u32)));
            if let Some((n, w, ahead, as_of)) = &none { text += &if *ahead { format!("?{n} -{}-> nothing", W[*w]) } else { format!("?{n} <-{}- nothing", W[*w]) }; if let Some(d) = as_of { text += &format!("  as of {}", day(*d)); } text.push('\n'); }
            asked += 1;
            if let Some(f) = qs.iter().find_map(|q| q.from.clone()) { let got: BTreeSet<String> = one.rests_on(&f).unwrap().came.into_iter().map(|t| t.name).collect(); let want: BTreeSet<String> = all.iter().filter(|t| !t.undone && t.from.contains(&f)).map(|t| t.name.clone()).collect(); if got != want { wrong.push(format!("{h}: rests on {f}")); } }
            let heard = |i: usize| !names[i].is_empty() || all.iter().any(|t| !t.undone && matches!(&t.what, What::Said { a, b, .. } | What::Stopped { a, b, .. } if *a == i || *b == i));
            let missing = qs.iter().any(|q| [q.l, q.r].into_iter().flatten().any(|i| !heard(i)) || q.says.is_some_and(|s| !all.iter().any(|t| !t.undone && t.who == s)));
            let (got, other) = (one.ask(&text), two.ask(&text));
            if got != other { wrong.push(format!("{h}: the two orders differ: {text}")); continue; }
            if shared { which += 1; if !matches!(got, Err(Refused::WhichOne(..) | Refused::NoSuchThing(_))) { wrong.push(format!("{h}: {text}: expected which one, got {got:?}")); } continue; }
            if missing { refused += 1; if !matches!(got, Err(Refused::NoSuchThing(_))) { wrong.push(format!("{h}: {text}: expected no such thing, got {got:?}")); } continue; }
            let got = match got { Ok(a) => a, Err(e) => { wrong.push(format!("{h}: {text}: {e}")); continue } };
            let held: Vec<_> = qs.iter().map(|q| hold(&all, q, now, false)).collect(); let near: Vec<BTreeSet<_>> = held.iter().map(|p| p.keys().copied().collect()).collect();
            let far: Vec<_> = qs.iter().zip(&near).map(|(q, p)| if q.plus { go(p) } else { p.clone() }).collect();
            let mut want: Vec<(BTreeMap<String, usize>, Vec<(usize, usize)>)> = vec![(BTreeMap::new(), vec![])];
            for (q, p) in qs.iter().zip(&far) { want = want.iter().flat_map(|(n, ps)| p.iter().filter_map(move |(a, b)| { let mut n = n.clone(); for (fixed, name, v) in [(q.l, &q.names.0, *a), (q.r, &q.names.1, *b)] { match fixed { Some(i) if i != v => return None, Some(_) => {} None => { if *n.entry(name.clone()).or_insert(v) != v { return None; } } } } let mut ps = ps.clone(); ps.push((*a, *b)); Some((n, ps)) })).collect(); }
            let bare = |w: usize, as_of| Q { l: None, w, r: None, names: Default::default(), plus: false, back: false, as_of, known: None, says: None, from: None };
            if let Some((n, w, ahead, as_of)) = &none { let p = hold(&all, &bare(*w, *as_of), now, false); let before = want.len(); want.retain(|(names, _)| !p.keys().any(|(a, b)| names[n] == if *ahead { *a } else { *b })); nothings += usize::from(want.len() < before && !want.is_empty()); }
            let want: BTreeMap<BTreeMap<String, usize>, Vec<(usize, usize)>> = want.into_iter().collect(); if !want.is_empty() { full += 1; }
            let gotten: BTreeMap<BTreeMap<String, usize>, _> = got.found.iter().map(|f| (f.names.iter().map(|(k, v)| (k.trim_start_matches('?').to_owned(), T.iter().position(|t| t == v).unwrap())).collect(), &f.behind)).collect();
            if got.found.len() != want.len() || gotten.keys().ne(want.keys()) { wrong.push(format!("{h}: {text} got {:?} want {:?}", gotten.keys(), want.keys())); continue; }
            for (k, ps) in &want { for (i, (a, b)) in ps.iter().enumerate() {
                let behind = &gotten[k][i]; let ends = |n: &str| all.iter().find(|t| t.name == n).and_then(|t| match &t.what { What::Said { a, b, .. } => Some((*a, *b)), _ => None }).unwrap();
                let ok = if qs[i].plus { trails += 1; let mut at = *a; behind.iter().all(|t| { let (f, to) = ends(&t.name); let good = f == at && held[i][&(f, to)].contains(&t.name); at = to; good }) && at == *b && !behind.is_empty() }
                    else { behind.iter().map(|t| t.name.clone()).collect::<BTreeSet<_>>() == held[i][&(*a, *b)] };
                if !ok { wrong.push(format!("{h}: {text} behind {k:?} line {i}: {behind:?}")); }
            } }
            let left: usize = qs.iter().enumerate().filter(|(_, q)| q.as_of.is_some()).map(|(i, q)| hold(&all, q, now, true).iter().filter(|((a, b), _)| {
                let fixed = |f: Option<usize>, v: usize| f.is_none_or(|f| f == v);
                if !q.plus { fixed(q.l, *a) && fixed(q.r, *b) } else if let Some(l) = q.l { *a == l || far[i].contains(&(l, *a)) } else if let Some(r) = q.r { *b == r || far[i].contains(&(*b, r)) } else { true }
            }).map(|(_, n)| n.len()).sum::<usize>()).sum();
            let left = left + none.as_ref().filter(|n| n.3.is_some()).map_or(0, |n| hold(&all, &bare(n.1, n.3), now, true).values().map(BTreeSet::len).sum());
            undated += left; if left != got.undated { wrong.push(format!("{h}: {text} undated {} want {left}", got.undated)); }
        }
    }
    println!("{asked} asked, {full} with something found, {refused} no such thing, {which} which one, {trails} trails, {undated} undated, {nothings} where nothing chose, {} wrong", wrong.len());
    for w in wrong.iter().take(6) { println!("{w}"); }
    assert!(wrong.is_empty() && full > 1000 && trails > 500);
}
