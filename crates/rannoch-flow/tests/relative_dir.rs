//! FR-RANNOCH-145 api "a flow file", where: "a path that is not absolute is taken from the folder
//! the app runs in". The settings name `[flow] dir` as `rel`, a path that is not absolute, and
//! the app runs in a folder holding `rel` with the flow file in it. The folder the app runs in is
//! the process's, so this binary holds this one test.

mod common;

use std::sync::Arc;
use std::{env, fs};

use common::{
    ACCEPT, App, READ, Result, Script, Ty, db, events, has, registry, sent_from, settle, show,
};
use rannoch_flow::{Refused, Wired};
use serde_json::{Value, json};

#[tokio::test(start_paused = true)]
async fn a_flow_dir_that_is_not_absolute_is_taken_from_the_folder_the_app_runs_in() -> Result<()> {
    // Given settings whose [flow] dir is rel, and a folder holding rel with a flow file
    let home = common::home();
    drop(fs::remove_dir_all(&home));
    let runs_in = home.join("runs-in");
    fs::create_dir_all(runs_in.join("rel"))?;
    let flow =
        r#"{ "name": "rel", "steps": [ { "do": "read", "next": "accept" }, { "do": "accept" } ] }"#;
    fs::write(runs_in.join("rel/rel.json"), flow)?;
    let settings = home.join("app.toml");
    fs::write(&settings, "[flow]\ndir = 'rel'\n")?;
    rannoch_settings::load(&settings)?;
    let script = Arc::new(Script::default());

    // When the app runs in a folder with no rel, its start does not find the flows
    let here = env::current_dir()?;
    println!("runs in {}", here.display());
    let refused = Wired::<Ty, Value>::read(registry(&script)?).map(|_| ());
    println!("refused: {refused:?}");
    assert!(
        matches!(&refused, Err(Refused(reasons)) if reasons.len() == 1 && reasons[0].starts_with("rel: "))
    );

    // When the app runs in the folder holding rel
    env::set_current_dir(&runs_in)?;
    println!("runs in {}", runs_in.display());
    let db = db("relative")?;
    let app = App::start(&db, registry(&script)?)?;
    app.send(READ, json!({ "text": "hello" }))?;
    let rows = settle(&db, |rows| has(rows, ACCEPT, 2)).await?;
    app.stop().await?;
    show(&rows);

    // Then its run follows the flow file in rel
    let read = events(&rows)[0];
    let after: Vec<u16> = sent_from(&rows, read.id).iter().map(|e| e.ty).collect();
    assert_eq!(after, [ACCEPT]);
    Ok(())
}
