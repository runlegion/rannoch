//! A kind for the units: pushing a door.
#![allow(dead_code, reason = "each test binary uses its own part")]

use std::time::Duration;

use rannoch_uncertainty::{Kind, Right, Worked};

/// The numbers of the kind's guess, predict, witness and ask.
pub(crate) const TYS: [u16; 4] = [1, 2, 3, 4];

#[derive(Debug)]
pub(crate) struct Door;

impl Kind for Door {
    const NAME: &'static str = "door";
    const DUE: Duration = Duration::from_secs(3600);
    const SETTLES: &'static str = "whether it opened";
    const LOOKS: &'static str = "whoever stands there";
    type Case = String;
    type Says = bool;
    type Happened = bool;

    fn act(_: &String) -> String {
        "push".to_owned()
    }
    fn alike(door: &String) -> Vec<(&'static str, String)> {
        vec![("door", door.clone())]
    }
    fn worked(_: &String, opened: &bool) -> Worked {
        if *opened { Worked::Yes } else { Worked::No }
    }
    fn right(says: &bool, opened: &bool) -> Right {
        if says == opened {
            Right::Yes
        } else {
            Right::No
        }
    }
    fn known_bad() -> (String, bool, bool) {
        ("a wall".to_owned(), true, false)
    }
}
