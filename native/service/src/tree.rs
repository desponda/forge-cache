//! Resolve the bounded graph inside an REAPI Tree. DirectoryNodes refer
//! to records within the Tree. A client requesting both representations
//! also needs the exact embedded Directory records available in CAS.
use crate::{ITEMS, action_record::Edge, api::Directory, parse, tree_budget};
use prost::Message as _;
use sha2::{Digest as _, Sha256};
use std::collections::{HashMap, HashSet};
use tonic::Status;

#[cfg(test)]
#[path = "tree_semantics_tests.rs"]
mod tests;

pub(crate) struct TreeFiles {
    pub(crate) root: Edge,
    pub(crate) files: HashSet<Edge>,
    pub(crate) directories: Vec<Edge>,
    pub(crate) entries: usize,
}

#[derive(Default)]
struct Node {
    incoming: usize,
    children: Vec<usize>,
    entries: usize,
    paths: usize,
}

fn invalid() -> Status {
    Status::invalid_argument("inconsistent directory graph")
}

fn too_large() -> Status {
    Status::resource_exhausted("expanded directory tree exceeds entry limit")
}

pub(crate) fn parse_tree(wire: &[u8], topologically_sorted: bool) -> Result<TreeFiles, Status> {
    let raw = tree_budget::check(wire)?;
    let mut records: Vec<&[u8]> = Vec::with_capacity(raw.len());
    let mut positions: HashMap<Edge, usize> = HashMap::with_capacity(raw.len());
    let digest = |b: &[u8]| (Sha256::digest(b).into(), b.len() as u64);
    let root = digest(raw[0]);
    positions.insert(root, 0);
    records.push(raw[0]);
    for record in raw.into_iter().skip(1) {
        let key = digest(record);
        if let Some(&previous) = positions.get(&key) {
            // Unordered Trees may repeat an identical child record.
            if topologically_sorted || records[previous] != record || previous == 0 {
                return Err(invalid());
            }
        } else {
            positions.insert(key, records.len());
            records.push(record);
        }
    }
    let mut files = HashSet::new();
    let mut graph: Vec<Node> = (0..records.len()).map(|_| Node::default()).collect();
    for (index, bytes) in records.into_iter().enumerate() {
        let dir = Directory::decode(bytes).map_err(|_| invalid())?;
        graph[index].entries = dir.files.len() + dir.directories.len();
        for file in dir.files {
            files.insert(parse(file.digest.as_ref().ok_or_else(invalid)?)?);
        }
        for child in dir.directories {
            let key = parse(child.digest.as_ref().ok_or_else(invalid)?)?;
            let &next = positions.get(&key).ok_or_else(invalid)?;
            if next == 0 || (topologically_sorted && next <= index) {
                return Err(invalid());
            }
            graph[next].incoming += 1;
            graph[index].children.push(next);
        }
    }

    let entries = expanded_size(&mut graph)?;
    Ok(TreeFiles {
        root,
        files,
        directories: positions.into_keys().collect(),
        entries,
    })
}

// Kahn's algorithm starting only at the root. Count the paths into a
// shared subtree before charging it. Never recurse or expand a DAG in RAM.
fn expanded_size(graph: &mut [Node]) -> Result<usize, Status> {
    let mut ready = vec![0];
    graph[0].paths = 1;
    let mut visited = 0;
    let mut entries = 0usize;
    while let Some(index) = ready.pop() {
        visited += 1;
        let paths = graph[index].paths;
        let count = paths
            .checked_mul(graph[index].entries)
            .ok_or_else(too_large)?;
        entries = entries
            .checked_add(count)
            .filter(|&n| n <= ITEMS)
            .ok_or_else(too_large)?;
        for child in std::mem::take(&mut graph[index].children) {
            let node = &mut graph[child];
            node.paths = node.paths.checked_add(paths).ok_or_else(too_large)?;
            node.incoming -= 1;
            if node.incoming == 0 {
                ready.push(child);
            }
        }
    }
    if visited != graph.len() {
        return Err(invalid());
    }
    Ok(entries)
}
