//! This crate's SQL: every statement there is. None is made up for a question.

macro_rules! undone { ($x:expr) => { concat!("NOT EXISTS(SELECT 1 FROM _armature_undone d WHERE d.telling=", $x, ")") }; }
/// The telling `x` counts, as far as was known by ?2: it was not undone, and nobody said it was wrong.
macro_rules! stands { ($x:literal) => { concat!($x, ".learned<=?2 AND ", undone!(concat!($x, ".name")), " AND NOT EXISTS(SELECT 1 FROM _armature_telling m WHERE m.about=", $x, ".name AND m.kind='wrong' AND m.learned<=?2 AND ", undone!("m.name"), ")") }; }
/// `u` is a stop that ends `t`, told by the one who told `t`. A stop told by itself ends what was said before it. "Since, until" is
/// one thing said, with an end of its own: that end is the end of the telling it came with, and of what began inside the span and
/// has no end of its own. `$v` says when a telling `v` counts.
macro_rules! own { ($v:expr) => { concat!("u.word=t.word AND u.a=t.a AND u.b=t.b AND u.says=t.says AND ((u.span IS NULL AND (t.at IS NOT NULL OR (u.learned,u.name)>(t.learned,t.name))) OR (t.at>=u.span AND NOT EXISTS(SELECT 1 FROM _armature_telling v WHERE v.about=t.name AND v.span IS NOT NULL AND ", $v, ")))") }; }
macro_rules! ended { () => { concat!("u.kind='stopped' AND u.at<=?3 AND (t.at IS NULL OR u.at>t.at) AND ", stands!("u")) }; }
/// The arrows of the word ?1 that hold at ?3, as known by ?2. ?4 is 0 to take in what has no since, 1 to leave it out, and 2 for
/// that alone. ?5 is who must say so, or null. ?6 is a list of what each must come from.
macro_rules! holding { ($end:literal) => { concat!(
    "SELECT t.a, t.b, t.name FROM _armature_telling t WHERE t.word=?1 AND t.kind='said'", $end,
    " AND CASE ?4 WHEN 0 THEN t.at IS NULL OR t.at<=?3 WHEN 1 THEN t.at IS NOT NULL AND t.at<=?3 ELSE t.at IS NULL END AND ", stands!("t"),
    " AND NOT EXISTS(SELECT 1 FROM _armature_telling u WHERE ", own!(stands!("v")), " AND ", ended!(), ")",
    " AND NOT EXISTS(SELECT 1 FROM _armature_telling u WHERE u.about=t.name AND ", ended!(), ")",
    " AND (?5 IS NULL OR t.says=?5)",
    " AND NOT EXISTS(SELECT 1 FROM json_each(?6) f WHERE NOT EXISTS(SELECT 1 FROM _armature_source s WHERE s.telling=t.name AND s.name=f.value))") }; }

/// From ?7.
pub(crate) const AHEAD: &str = holding!(" AND t.a=?7");
/// To ?7.
pub(crate) const BACK: &str = holding!(" AND t.b=?7");
/// All of them.
pub(crate) const EVERY: &str = holding!("");

/// The things called ?1, as known by ?2, whether or not they still are.
pub(crate) const CALLED: &str = concat!("SELECT DISTINCT t.a FROM _armature_telling t WHERE t.word='name' AND t.b=?1 AND t.kind='said' AND ", stands!("t"), " ORDER BY t.a");
/// Whether ?1 is a thing itself: at an end of an arrow, or who said something, or where it came from, or a telling.
pub(crate) const ITSELF: &str = concat!("SELECT 1 FROM _armature_telling WHERE name=?1",
    " UNION ALL SELECT 1 FROM _armature_telling t WHERE t.a=?1 AND ", undone!("t.name"),
    " UNION ALL SELECT 1 FROM _armature_telling t WHERE t.b=?1 AND t.word<>'name' AND ", undone!("t.name"),
    " UNION ALL SELECT 1 FROM _armature_telling t WHERE t.says=?1 AND ", undone!("t.name"),
    " UNION ALL SELECT 1 FROM _armature_source s WHERE s.name=?1 AND ", undone!("s.telling"));
/// Whether anybody has said anything of ?1.
pub(crate) const HEARD: &str = concat!("SELECT 1 FROM _armature_telling t WHERE (t.a=?1 OR t.b=?1) AND ", undone!("t.name"));

pub(crate) const TELL: &str = "INSERT INTO _armature_telling (name,step,kind,a,word,b,at,learned,says,about,span) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)";
pub(crate) const SOURCE: &str = "INSERT INTO _armature_source (telling,name) VALUES (?1,?2)";
/// What the step ?1 has told already that is the same.
pub(crate) const SAME: &str = concat!("SELECT t.name FROM _armature_telling t WHERE t.step=?1 AND t.kind=?2 AND t.a IS ?3 AND t.word IS ?4 AND t.b IS ?5 AND t.at IS ?6 AND t.says=?7 AND t.about IS ?8 AND t.span IS ?9 AND ", undone!("t.name"));
pub(crate) const UNDO: &str = "INSERT INTO _armature_undone (telling) SELECT name FROM _armature_telling WHERE step=?1 ON CONFLICT DO NOTHING";

pub(crate) const KIND: &str = "SELECT kind, at FROM _armature_telling WHERE name=?1";
pub(crate) const TELLING: &str = "SELECT kind,a,word,b,at,learned,says,about,EXISTS(SELECT 1 FROM _armature_undone WHERE telling=?1) FROM _armature_telling WHERE name=?1";
pub(crate) const SOURCES: &str = "SELECT name FROM _armature_source WHERE telling=?1 ORDER BY name";
/// The tellings of the kind ?2 that name the telling ?1.
pub(crate) const ABOUT: &str = concat!("SELECT t.name FROM _armature_telling t WHERE t.about=?1 AND t.kind=?2 AND ", undone!("t.name"), " ORDER BY t.name");
/// The stops that end the telling ?1 without naming it.
pub(crate) const STOPS: &str = concat!("SELECT u.name FROM _armature_telling t JOIN _armature_telling u ON ", own!(undone!("v.name")), " WHERE t.name=?1 AND u.about IS NOT t.name AND t.kind='said' AND u.kind='stopped' AND (t.at IS NULL OR u.at>t.at) AND ", undone!("u.name"), " ORDER BY u.name");
/// How many tellings the stop ?1 is the one to end.
pub(crate) const ENDS: &str = concat!("SELECT count(*) FROM _armature_telling u JOIN _armature_telling t ON (", own!(undone!("v.name")), ") OR u.about=t.name WHERE u.name=?1 AND t.kind='said' AND (t.at IS NULL OR u.at>t.at) AND ", undone!("t.name"));
/// What came from ?1.
pub(crate) const RESTS: &str = concat!("SELECT s.telling FROM _armature_source s WHERE s.name=?1 AND ", undone!("s.telling"), " ORDER BY s.telling");

/// What an app that joins machines copies from one to the other, each only where it is missing.
pub(crate) const COPIED: [&str; 3] = ["SELECT name,step,kind,a,word,b,at,learned,says,about,span FROM _armature_telling", "SELECT telling,name FROM _armature_source", "SELECT telling FROM _armature_undone"];
pub(crate) const COPY: [&str; 3] = ["INSERT INTO _armature_telling (name,step,kind,a,word,b,at,learned,says,about,span) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11) ON CONFLICT DO NOTHING", "INSERT INTO _armature_source (telling,name) VALUES (?1,?2) ON CONFLICT DO NOTHING", "INSERT INTO _armature_undone (telling) VALUES (?1) ON CONFLICT DO NOTHING"];

/// Every statement, for the test that prepares each against the migration.
pub fn all() -> Vec<&'static str> { let mut v = vec![AHEAD, BACK, EVERY, CALLED, ITSELF, HEARD, TELL, SOURCE, SAME, UNDO, KIND, TELLING, SOURCES, ABOUT, STOPS, ENDS, RESTS]; v.extend(COPIED); v.extend(COPY); v }
