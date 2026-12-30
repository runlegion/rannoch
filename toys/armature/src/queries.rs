//! This crate's SQL. What is asked of one word's table is written once here, for any word, and made for each when the app starts.
//! Migratr will make the tables from the app's words; here they are made by hand, by `tables`.

fn undone(x: &str) -> String { format!("NOT EXISTS(SELECT 1 FROM _armature_undone d WHERE d.telling={x})") }
/// The telling `x` counts, as far as was known by ?1: it was not undone, and nobody said it was wrong.
fn stands(x: &str) -> String { format!("{x}.learned<=?1 AND {} AND NOT EXISTS(SELECT 1 FROM _armature_after m WHERE m.about={x}.name AND m.kind='wrong' AND m.learned<=?1 AND {})", undone(&format!("{x}.name")), undone("m.name")) }
/// `u` is a stop that ends `t`, told by the one who told `t`. A stop told by itself ends what began before it. "Since, until" is one
/// thing said, with an end of its own: that end is the end of the telling it came with, and of what began inside the span and has no
/// end of its own. `v` says when a telling `v` counts.
fn own(w: &str, v: &str) -> String { format!("u.a=t.a AND u.b=t.b AND u.says=t.says AND ((u.span IS NULL AND (t.at IS NOT NULL OR (u.learned,u.name)>(t.learned,t.name))) OR (t.at>=u.span AND NOT EXISTS(SELECT 1 FROM {w} v WHERE v.about=t.name AND {v})))") }

/// The table of a word.
pub(crate) fn table(word: &str) -> String { format!("\"_word_{}\"", word.replace('"', "")) }

/// What is asked of one word's table.
pub(crate) struct Of { pub ahead: String, pub back: String, pub every: String, pub same: String, pub tell: String, pub telling: String, pub ends_of: String, pub stops: String, pub ends: String, pub copied: String, pub copy: String }
impl Of {
    pub(crate) fn new(word: &str) -> Self {
        let w = &table(word); let ended = format!("u.at<=?2 AND (t.at IS NULL OR u.at>t.at) AND {}", stands("u"));
        // ?3 is 0 to take in what has no since, 1 to leave it out, and 2 for that alone. ?4 is who must say so, or null. ?5 is a list of what each must come from.
        let holding = |end: &str| format!("SELECT t.a, t.b, t.name FROM {w} t WHERE t.kind='said'{end} AND CASE ?3 WHEN 0 THEN t.at IS NULL OR t.at<=?2 WHEN 1 THEN t.at IS NOT NULL AND t.at<=?2 ELSE t.at IS NULL END AND {} \
            AND NOT EXISTS(SELECT 1 FROM {w} u WHERE u.kind='stopped' AND {} AND {ended}) AND NOT EXISTS(SELECT 1 FROM {w} u WHERE u.about=t.name AND {ended}) AND NOT EXISTS(SELECT 1 FROM _armature_after u WHERE u.about=t.name AND u.kind='stopped' AND {ended}) \
            AND (?4 IS NULL OR t.says=?4) AND NOT EXISTS(SELECT 1 FROM json_each(?5) f WHERE NOT EXISTS(SELECT 1 FROM _armature_source s WHERE s.telling=t.name AND s.name=f.value))", stands("t"), own(w, &stands("v")));
        let own = own(w, &undone("v.name")); let all = "name,kind,a,b,at,learned,says,about,span,gave";
        Self {
            ahead: holding(" AND t.a=?6"), back: holding(" AND t.b=?6"), every: holding(""),
            // What the step ?1 has told already that is the same.
            same: format!("SELECT t.name FROM _armature_said s JOIN {w} t ON t.name=s.name WHERE s.step=?1 AND s.word=?2 AND t.kind=?3 AND t.a=?4 AND t.b=?5 AND t.at IS ?6 AND t.says=?7 AND t.about IS ?8 AND t.span IS ?9 AND {}", undone("t.name")),
            tell: format!("INSERT INTO {w} ({all}) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)"), telling: format!("SELECT kind,a,b,gave,learned,says FROM {w} WHERE name=?1"),
            ends_of: format!("SELECT u.name FROM {w} u WHERE u.about=?1 AND {} ORDER BY u.name", undone("u.name")),
            stops: format!("SELECT u.name FROM {w} t JOIN {w} u ON {own} WHERE t.name=?1 AND u.about IS NOT t.name AND t.kind='said' AND u.kind='stopped' AND (t.at IS NULL OR u.at>t.at) AND {} ORDER BY u.name", undone("u.name")),
            ends: format!("SELECT count(*) FROM {w} u JOIN {w} t ON ({own}) OR u.about=t.name WHERE u.name=?1 AND t.kind='said' AND (t.at IS NULL OR u.at>t.at) AND {}", undone("t.name")),
            copied: format!("SELECT {all} FROM {w}"), copy: format!("INSERT INTO {w} ({all}) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10) ON CONFLICT DO NOTHING"),
        }
    }
}
/// The tables of these words, and what is beside them.
pub fn tables(words: &[&str]) -> String {
    let mut s = String::from("CREATE TABLE IF NOT EXISTS _armature_said(name TEXT PRIMARY KEY NOT NULL, word TEXT, step TEXT NOT NULL, says TEXT NOT NULL) WITHOUT ROWID; CREATE INDEX IF NOT EXISTS _armature_said_step ON _armature_said(step); CREATE INDEX IF NOT EXISTS _armature_said_says ON _armature_said(says);
CREATE TABLE IF NOT EXISTS _armature_after(name TEXT PRIMARY KEY NOT NULL, kind TEXT NOT NULL, at TEXT, learned TEXT NOT NULL, says TEXT NOT NULL, about TEXT NOT NULL, gave TEXT) WITHOUT ROWID; CREATE INDEX IF NOT EXISTS _armature_after_about ON _armature_after(about, kind);
CREATE TABLE IF NOT EXISTS _armature_source(telling TEXT NOT NULL, name TEXT NOT NULL, PRIMARY KEY(telling, name)) WITHOUT ROWID; CREATE INDEX IF NOT EXISTS _armature_source_name ON _armature_source(name);
CREATE TABLE IF NOT EXISTS _armature_undone(telling TEXT PRIMARY KEY NOT NULL) WITHOUT ROWID;\n");
    for word in words { let w = table(word); let i = |n: &str| format!("\"_word_{}_{n}\"", word.replace('"', ""));
        s += &format!("CREATE TABLE IF NOT EXISTS {w}(name TEXT PRIMARY KEY NOT NULL, kind TEXT NOT NULL, a TEXT NOT NULL, b TEXT NOT NULL, at TEXT, learned TEXT NOT NULL, says TEXT NOT NULL, about TEXT, span TEXT, gave TEXT) WITHOUT ROWID; CREATE INDEX IF NOT EXISTS {} ON {w}(a,kind,b); CREATE INDEX IF NOT EXISTS {} ON {w}(b,kind,a); CREATE INDEX IF NOT EXISTS {} ON {w}(about) WHERE about IS NOT NULL;\n", i("ahead"), i("back"), i("about")); }
    if words.contains(&"name") { s += &format!("CREATE INDEX IF NOT EXISTS _armature_called ON {}(b COLLATE NOCASE);\n", table("name")); }
    s
}
/// Whether anybody has spoken of ?1, in any of these words: at an end of an arrow, and with `whole` also as who said something, where
/// it came from, or a telling. What `name` points to is text, and counts only without `whole`.
pub(crate) fn spoken(words: &[&str], whole: bool) -> String {
    let mut s: Vec<String> = vec![]; if whole { s.push("SELECT 1 FROM _armature_said WHERE name=?1".into()); s.push(format!("SELECT 1 FROM _armature_said t WHERE t.says=?1 AND {}", undone("t.name"))); s.push(format!("SELECT 1 FROM _armature_source s WHERE s.name=?1 AND {}", undone("s.telling"))); }
    for w in words { let t = table(w); for end in ["a", "b"] { if !(whole && *w == "name" && end == "b") { s.push(format!("SELECT 1 FROM {t} t WHERE t.{end}=?1 AND {}", undone("t.name"))); } } }
    s.join(" UNION ALL ")
}
/// The things called ?2, as known by ?1, whether or not they still are. Capitals do not count on the way in.
pub(crate) fn called() -> String { format!("SELECT DISTINCT t.a FROM {} t WHERE t.b=?2 COLLATE NOCASE AND t.kind='said' AND {} ORDER BY t.a", table("name"), stands("t")) }
pub(crate) fn about() -> String { format!("SELECT m.name FROM _armature_after m WHERE m.about=?1 AND m.kind=?2 AND {} ORDER BY m.name", undone("m.name")) }
pub(crate) fn rests() -> String { format!("SELECT s.telling FROM _armature_source s WHERE s.name=?1 AND {} ORDER BY s.telling", undone("s.telling")) }
pub(crate) fn same_after() -> String { format!("SELECT m.name FROM _armature_said s JOIN _armature_after m ON m.name=s.name WHERE s.step=?1 AND m.kind=?2 AND m.at IS ?3 AND m.says=?4 AND m.about=?5 AND {}", undone("m.name")) }
pub(crate) const SAID: &str = "INSERT INTO _armature_said (name,word,step,says) VALUES (?1,?2,?3,?4)";
pub(crate) const AFTER: &str = "INSERT INTO _armature_after (name,kind,at,learned,says,about,gave) VALUES (?1,?2,?3,?4,?5,?6,?7)";
pub(crate) const SOURCE: &str = "INSERT INTO _armature_source (telling,name) VALUES (?1,?2)";
pub(crate) const UNDO: &str = "INSERT INTO _armature_undone (telling) SELECT name FROM _armature_said WHERE step=?1 ON CONFLICT DO NOTHING";
pub(crate) const WHERE: &str = "SELECT word, EXISTS(SELECT 1 FROM _armature_undone WHERE telling=?1) FROM _armature_said WHERE name=?1";
pub(crate) const AFTERWARDS: &str = "SELECT kind,gave,learned,says,about FROM _armature_after WHERE name=?1";
pub(crate) const SOURCES: &str = "SELECT name FROM _armature_source WHERE telling=?1 ORDER BY name";
pub(crate) const COPIED: [(&str, &str); 4] = [("SELECT name,word,step,says FROM _armature_said", "INSERT INTO _armature_said (name,word,step,says) VALUES (?1,?2,?3,?4) ON CONFLICT DO NOTHING"), ("SELECT name,kind,at,learned,says,about,gave FROM _armature_after", "INSERT INTO _armature_after (name,kind,at,learned,says,about,gave) VALUES (?1,?2,?3,?4,?5,?6,?7) ON CONFLICT DO NOTHING"), ("SELECT telling,name FROM _armature_source", "INSERT INTO _armature_source (telling,name) VALUES (?1,?2) ON CONFLICT DO NOTHING"), ("SELECT telling FROM _armature_undone", "INSERT INTO _armature_undone (telling) VALUES (?1) ON CONFLICT DO NOTHING")];
