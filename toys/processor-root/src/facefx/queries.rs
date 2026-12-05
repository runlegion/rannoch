//! The only SQL the facefx unit processor runs.

pub const INSERT_NODE: &str = "INSERT INTO spice_node (unit, id, kind, label) VALUES (?1, ?2, ?3, ?4) ON CONFLICT DO NOTHING";
pub const INSERT_FACT: &str = "INSERT INTO spice_fact (unit, node, key, value) VALUES (?1, ?2, ?3, ?4) ON CONFLICT DO NOTHING";
pub const INSERT_VALUE: &str = "INSERT INTO spice_value (unit, id, tag, v) VALUES (?1, ?2, ?3, ?4) ON CONFLICT DO NOTHING";

pub const QUERIES: &[(&str, &str)] = &[
    ("INSERT_NODE", INSERT_NODE),
    ("INSERT_FACT", INSERT_FACT),
    ("INSERT_VALUE", INSERT_VALUE),
];
