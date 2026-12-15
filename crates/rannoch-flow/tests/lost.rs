//! FR-RANNOCH-145 errors, "the event that follows a step is lost on a heap": it is lost as any
//! event on a heap is when the process dies before its batch commits, and the step keeps its 2,
//! nothing follows it, and the record shows where the run stopped.
//!
//! The settings put read's `ty` in lane `a` and leave check's in the default lane, so read's 2
//! and the check event that follows it are handed over in batches of their own. The test re-runs
//! this binary as a child process that runs the app with an append that dies, the whole process
//! at once, when it is handed the batch holding the check event after the batch holding read's 2
//! has committed; until then it refuses that batch, which the lane puts back on its heap. The
//! parent then reads the record, restarts the app over the same store and flow file, and reads it
//! again.

mod common;

use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use std::{env, process};

use common::{
    App, CHECK, PIPE, READ, Result, Script, Ty, db, events, flows, registry, rows, sent_from,
    settings, show, statuses,
};
use rannoch_core::{Append, Error, Event, Status, clock};
use rannoch_events::Events;
use serde_json::{Value, json};

/// Set in the child process, which runs the app until it dies.
const CHILD: &str = "RANNOCH_FLOW_LOST_CHILD";

/// Said in the child just before it dies.
const DIES: &str = "the batch holding the check event is handed over: the process dies";

/// The events crate's append, which kills the process when it is handed the batch holding the
/// check event after the batch holding read's 2 has committed.
#[derive(Debug)]
struct Dies {
    events: Events,
    two: AtomicBool,
}

impl Append<Ty, Value> for Dies {
    fn append(
        &self,
        batch: &[Event<Ty, Value>],
    ) -> std::result::Result<Vec<Event<Ty, Value>>, Error> {
        let follows = |e: &Event<Ty, Value>| e.ty == Ty(CHECK) && e.status == Status::Added;
        if batch.iter().any(follows) {
            if self.two.load(Ordering::SeqCst) {
                println!("{DIES}");
                process::abort();
            }
            return Err(Error::Store);
        }
        let sent = self.events.append(batch)?;
        let two = |e: &Event<Ty, Value>| e.ty == Ty(READ) && e.status == Status::Processed;
        if batch.iter().any(two) {
            self.two.store(true, Ordering::SeqCst);
        }
        Ok(sent)
    }
}

/// The child: the app over the parent's store and settings, with the append that dies, sent one
/// read event; it dies, or fails after 30 s of the frozen clock.
async fn child() -> Result<()> {
    rannoch_settings::load(&PathBuf::from(env::var("SETTINGS")?))?;
    let db = PathBuf::from(env::var("DB")?);
    let dies = |events| -> Arc<dyn Append<Ty, Value>> {
        Arc::new(Dies {
            events,
            two: AtomicBool::new(false),
        })
    };
    let app = App::start_with(&db, registry(&Arc::new(Script::default()))?, dies)?;
    app.send(READ, json!({ "text": "hello" }))?;
    let start = clock::elapsed();
    while start.elapsed() < Duration::from_secs(30) {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Err("the child did not die".into())
}

#[tokio::test(start_paused = true)]
async fn the_event_that_follows_a_step_is_lost_with_its_batch_and_the_step_keeps_its_2()
-> Result<()> {
    if env::var(CHILD).is_ok() {
        return child().await;
    }
    // Given a flow read, check, accept, with read's ty in lane a and check's in the default lane
    let settings = settings("[lane.a]\ntys = [10]\n")?;
    flows(&[("pipe.json", PIPE)])?;
    let db = db("lost")?;

    // When the process dies after read's 2 commits and before the batch holding the check event
    // that follows it does
    let test = "the_event_that_follows_a_step_is_lost_with_its_batch_and_the_step_keeps_its_2";
    let output = Command::new(env::current_exe()?)
        .args([test, "--exact", "--nocapture"])
        .env(CHILD, "1")
        .env("SETTINGS", &settings)
        .env("DB", &db)
        .output()?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    println!("the child: {}; it said:\n{stdout}", output.status);
    assert!(!output.status.success());
    assert!(stdout.contains(DIES), "{stdout}");

    // Then the step keeps its 2, which carries nothing, and nothing follows it
    let died = rows(&db)?;
    println!("the record after the process died:");
    show(&died);
    let read = events(&died)[0];
    assert_eq!(read.ty, READ);
    assert_eq!(events(&died).len(), 1);
    assert_eq!(
        statuses(&died, read.id),
        [(1, json!("taken")), (2, Value::Null)]
    );
    assert_eq!(sent_from(&died, read.id), [] as [&common::Record; 0]);

    // And after the app restarts over the same store, nothing follows it still: the record shows
    // the run stopped after read
    let app = App::start(&db, registry(&Arc::new(Script::default()))?)?;
    tokio::time::sleep(Duration::from_secs(5)).await;
    app.stop().await?;
    let restarted = rows(&db)?;
    println!("the record after the restart:");
    show(&restarted);
    assert_eq!(restarted, died);
    Ok(())
}
