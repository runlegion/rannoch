//! Copies every crate's migrations into core's committed `migrations/` and
//! writes `schema.json` there, each file only when its bytes differ, so the
//! directory and `schema.json` are never out of date. It also writes
//! `testing/schema.json`, the schema forgr tests against, which has the
//! optional crates' tables too: forgr takes one schema for a workspace, and an
//! app has an optional crate's tables only when it adds the crate. Each crate's
//! `migrations/` is read by its workspace path: those crates depend on core,
//! so core cannot build-depend on them.

use std::error::Error;
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};

/// The migrations directory of every crate whose tables every app has, from core's own.
const CRATES: &[&str] = &["../rannoch-events/migrations"];

/// The migrations directory of every optional crate with tables, from core's own: in the schema
/// for tests, and in no app that does not add the crate.
const OPTIONAL: &[&str] = &["../rannoch-uncertainty/migrations"];

fn main() -> Result<(), Box<dyn Error>> {
    let manifest = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?);
    let here = manifest.join("migrations");
    fs::create_dir_all(&here)?;
    let mut wanted = Vec::new();
    for crate_dir in CRATES {
        let dir = manifest.join(crate_dir);
        println!("cargo:rerun-if-changed={}", dir.display());
        for entry in fs::read_dir(&dir)? {
            let from = entry?.path();
            if is_json(&from) {
                let name = from
                    .file_name()
                    .ok_or("a migration file has no name")?
                    .to_owned();
                write_if_changed(&here.join(&name), &fs::read(&from)?)?;
                wanted.push(name);
            }
        }
    }
    let schema = OsString::from("schema.json");
    for entry in fs::read_dir(&here)? {
        let path = entry?.path();
        if is_json(&path)
            && path
                .file_name()
                .is_some_and(|n| n != schema && !wanted.iter().any(|w| w == n))
        {
            fs::remove_file(path)?;
        }
    }
    let out = PathBuf::from(std::env::var("OUT_DIR")?);
    write_if_changed(&here.join(&schema), &schema_of(&here, &out.join("schema"))?)?;

    let all = out.join("all");
    if all.exists() {
        fs::remove_dir_all(&all)?;
    }
    fs::create_dir_all(&all)?;
    let mut dirs = vec![here];
    // A vendored copy has only the crates its app uses, and no use for a schema for tests.
    if OPTIONAL.iter().any(|dir| !manifest.join(dir).exists()) {
        return Ok(());
    }
    for crate_dir in OPTIONAL {
        let dir = manifest.join(crate_dir);
        println!("cargo:rerun-if-changed={}", dir.display());
        dirs.push(dir);
    }
    for dir in dirs {
        for entry in fs::read_dir(dir)? {
            let from = entry?.path();
            if let Some(name) = from
                .file_name()
                .filter(|n| is_json(&from) && **n != *schema)
            {
                fs::copy(&from, all.join(name))?;
            }
        }
    }
    let testing = manifest.join("testing");
    fs::create_dir_all(&testing)?;
    write_if_changed(
        &testing.join(&schema),
        &schema_of(&all, &out.join("testing"))?,
    )
}

/// The `schema.json` of the migrations in `dir`, applied in memory and written in `scratch`.
fn schema_of(dir: &Path, scratch: &Path) -> Result<Vec<u8>, Box<dyn Error>> {
    let migrations = migratr::load_dir(dir)?;
    let mut exec = migratr::RusqliteExecutor::new(rusqlite::Connection::open_in_memory()?);
    migratr::up(&mut exec, &migrations, None)?;
    fs::create_dir_all(scratch)?;
    migratr::write_schema(&mut exec, scratch)?;
    Ok(fs::read(scratch.join("schema.json"))?)
}

fn is_json(path: &Path) -> bool {
    path.extension().is_some_and(|x| x == "json")
}

/// Writes `body` to `to` only when the file's bytes differ, so an unchanged
/// build leaves the committed files untouched.
fn write_if_changed(to: &Path, body: &[u8]) -> Result<(), Box<dyn Error>> {
    if fs::read(to).ok().as_deref() != Some(body) {
        fs::write(to, body)?;
    }
    Ok(())
}
