//! Rules as a file: to keep them, to move them to another cluster, or to put into Git what was tried live.

use crate::owned::Key;
use crate::policy::{Change, Rules};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

const FORMAT: u32 = 1;

#[derive(Serialize, Deserialize)]
pub struct File {
    format: u32,
    server_groups: BTreeMap<String, Group>,
}
#[derive(Serialize, Deserialize)]
pub struct Group {
    pub rules: Rules,
}

pub fn file(groups: Map<String, Value>) -> Value {
    json!({ "format": FORMAT, "version": crate::version::VERSION, "server_groups": groups })
}

impl File {
    /// What is in it for these groups. Every group of the file must be there. One without a counterpart is taken for the
    /// only other one: so rules can go to a group with another name.
    pub fn groups(self, here: Vec<String>) -> Result<Vec<(String, Group)>> {
        ensure!(self.format == FORMAT, "this file has format {}, and this version reads {FORMAT}", self.format);
        if let ([to], 1) = (&here[..], self.server_groups.len()) {
            return Ok(self.server_groups.into_values().map(|g| (to.clone(), g)).collect());
        }
        for name in self.server_groups.keys() {
            ensure!(here.contains(name), "there is no server group {name:?} here, only: {}", here.join(", "));
        }
        Ok(self.server_groups.into_iter().collect())
    }
}

/// What makes the rules in `new` count here. Others stay.
pub fn changes(r: &Rules, new: &Rules) -> Vec<Change> {
    let mut out = vec![];
    for c in new.clone().changes() {
        // Without an owner there, it has none here either.
        if let Some(path) = Key::of(&c).map(|k| k.path()) {
            for c in [
                (r.owners.contains_key(&path) && !new.owners.contains_key(&path))
                    .then(|| Change::Owner(path.clone(), None)),
                (r.emergency.contains_key(&path) && !new.emergency.contains_key(&path))
                    .then_some(Change::Stop(path, None)),
            ] {
                out.extend(c);
            }
        }
        let (mut one, mut none) = (r.clone(), Default::default());
        c.apply(&mut one, &mut none, 0);
        if one != *r {
            out.push(c);
        }
    }
    out
}
