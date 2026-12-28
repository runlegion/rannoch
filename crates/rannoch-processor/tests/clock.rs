//! The two scenarios of `tests/features/clock.feature`, one test each: they read this crate's
//! code and tests.

use std::fs;
use std::path::{Path, PathBuf};

/// Every `.rs` file of rannoch-processor's code and tests, with its path.
fn sources() -> std::io::Result<Vec<(PathBuf, String)>> {
    let crate_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let (mut files, mut dirs) = (
        Vec::new(),
        vec![crate_dir.join("src"), crate_dir.join("tests")],
    );
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(dir)? {
            let path = entry?.path();
            if path.is_dir() {
                dirs.push(path);
            } else if path.extension().is_some_and(|e| e == "rs") {
                let text = fs::read_to_string(&path)?;
                files.push((path, text));
            }
        }
    }
    Ok(files)
}

#[tokio::test(start_paused = true)]
async fn rannoch_processor_calls_no_real_time_function() {
    // Given rannoch-processor's code and tests
    let files = sources().unwrap();
    assert!(files.len() >= 2, "{files:?}");

    // When they are read for a call to any real-time function; the opening paren is added here,
    // so this list is not itself a call
    let names = [
        "thread::sleep",
        "thread::spawn",
        "recv_timeout",
        "Instant::now",
        "SystemTime::now",
        "Timestamp::now",
        "ZonedDateTime::now",
        "now_v7",
    ];
    let calls: Vec<String> = names.iter().map(|name| format!("{name}(")).collect();

    // Then none is found
    for (path, text) in &files {
        for call in &calls {
            assert!(
                !text.contains(call.as_str()),
                "{} calls {call}",
                path.display()
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn every_rannoch_processor_test_runs_with_the_clock_frozen() {
    // Given rannoch-processor's tests
    let files = sources().unwrap();

    // When they are read for how each one runs
    let mut runs = 0;
    for (path, text) in &files {
        for line in text.lines().map(str::trim) {
            // Then none runs as a plain test, and each tokio test or main freezes the clock
            assert_ne!(line, "#[test]", "{} has a plain test", path.display());
            let tokio_run = line.starts_with("#[tokio::test") || line.starts_with("#[tokio::main");
            if tokio_run {
                assert!(
                    line.ends_with("start_paused = true)]"),
                    "{}: {line}",
                    path.display()
                );
                runs += 1;
            }
        }
    }
    // 5 in lib.rs and 2 here
    assert_eq!(runs, 7);
}
