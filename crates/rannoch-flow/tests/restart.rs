//! An app adds and edits flow documents, and a restart reads them: nothing is compiled. And a
//! directory with something wrong in it is refused at the start, naming each document.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use rannoch_core::{Event, Status, clock};
use rannoch_flow::{Flows, Processors};
use rannoch_processor::{Data, Processor, state};
use serde_json::json;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// Marks the data with what was done.
struct Mark(&'static str);

impl Processor for Mark {
    fn run(&self, _: &Data) -> std::result::Result<Data, String> {
        Ok([(self.0.to_owned(), json!(true))].into_iter().collect())
    }
}

fn processors() -> Processors {
    let mut processors = Processors::new();
    processors.insert("greet".to_owned(), Arc::new(Mark("greeted")));
    processors.insert("file".to_owned(), Arc::new(Mark("filed")));
    processors
}

/// An empty directory of this test's own.
fn dir(name: &str) -> Result<PathBuf> {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    if dir.exists() {
        std::fs::remove_dir_all(&dir)?;
    }
    std::fs::create_dir_all(&dir)?;
    Ok(dir)
}

fn signup() -> Event<u16, String> {
    Event {
        id: clock::new_id(),
        source: None,
        ty: 5,
        data: json!({"data": {"who": "ada"}}).to_string(),
        run_at: None,
        status: Status::Added,
    }
}

#[tokio::test(start_paused = true)]
async fn an_edited_flow_and_an_added_flow_are_read_at_the_next_start() -> Result<()> {
    let dir = dir("restart")?;
    std::fs::write(
        dir.join("signup.json"),
        r#"{"name": "signup", "ty": 5, "steps": [{"do": "greet"}]}"#,
    )?;
    let flows: Flows<u16> = Flows::read(&dir, &processors())?;
    assert!(
        flows
            .run(&signup())
            .map_err(|failure| failure.reason)?
            .is_empty()
    );

    // The app builder edits the flow to send on to a new one, adds that one, and restarts.
    std::fs::write(
        dir.join("signup.json"),
        r#"{"name": "signup", "ty": 5, "steps": [{"do": "greet", "next": {"ty": 6}}]}"#,
    )?;
    std::fs::write(
        dir.join("file.json"),
        r#"{"name": "file", "ty": 6, "steps": [{"do": "file"}]}"#,
    )?;
    let flows: Flows<u16> = Flows::read(&dir, &processors())?;

    let sent = flows.run(&signup()).map_err(|failure| failure.reason)?;
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].ty, 6);
    assert_eq!(
        state(&sent[0].data)?.data.get("greeted"),
        Some(&json!(true))
    );
    assert!(
        flows
            .run(&sent[0])
            .map_err(|failure| failure.reason)?
            .is_empty()
    );
    Ok(())
}

#[test]
fn a_directory_with_something_wrong_is_refused_naming_each_document() -> Result<()> {
    let dir = dir("wrong")?;
    std::fs::write(
        dir.join("a.json"),
        r#"{"name": "a", "ty": 5, "steps": [{"do": "nope"}]}"#,
    )?;
    std::fs::write(dir.join("b.json"), r#"{"name": "b", "ty": 5, "steps": []}"#)?;
    std::fs::write(dir.join("c.json"), r#"{"name": "c", "steps": []}"#)?;
    std::fs::write(dir.join("notes.txt"), "not a flow")?;

    let wrong = Flows::<u16>::read(&dir, &processors())
        .err()
        .ok_or("the directory was read")?;
    let lines: Vec<&str> = wrong.lines().collect();
    assert_eq!(lines.len(), 3, "{wrong}");
    assert!(
        lines[0].ends_with("a.json: no processor is named nope"),
        "{wrong}"
    );
    assert!(lines[1].ends_with("b.json: another document is for ty 5: one type, one flow"));
    assert!(lines[2].contains("c.json: missing field `ty`"), "{wrong}");
    Ok(())
}
