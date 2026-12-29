//! R1: there is no other SQL, and each statement fits what the migration makes.
#[test] fn every_statement_fits_the_store() { let conn = armature::alone(None).unwrap(); for q in armature::queries::all() { conn.prepare(q).unwrap_or_else(|e| panic!("{e}: {q}")); } }
#[test] fn no_sql_anywhere_else() {
    for (f, text) in [("kept", include_str!("../src/kept.rs")), ("read", include_str!("../src/read.rs")), ("lib", include_str!("../src/lib.rs")), ("main", include_str!("../src/main.rs"))] { for w in ["SELECT ", "INSERT ", "WHERE ", "_armature_"] { assert!(!text.contains(w), "{f}: {w}"); } }
}
