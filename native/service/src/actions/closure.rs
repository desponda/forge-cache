//! An action is visible only with its entire transitive CAS closure. Resolve
//! embedded directories once per distinct Tree, including logs and files at
//! the top level. The caller owns the storage or routing guard throughout.
use super::{ActionResult, OutputProfile, direct_dependencies, missing, validate_result};
use crate::{
    ITEMS,
    action_record::{self, Edge},
    parse, tree,
};
use prost::Message as _;
use std::collections::{BTreeMap, HashSet};
use tonic::Status;

const MAX_TREE_BYTES: u64 = 1 << 20;
const MAX_DESCRIPTORS: usize = 32;

#[derive(Debug, Default)]
struct Descriptor {
    occurrences: usize,
    ordered: bool,
    expanded: bool,
    root: Option<Edge>,
}

#[derive(Debug)]
pub(crate) struct Closure {
    trees: BTreeMap<Edge, Descriptor>,
    edges: HashSet<Edge>,
    bytes_left: u64,
    entries_left: usize,
    profile: OutputProfile,
}

fn oversized() -> Status {
    Status::resource_exhausted("directory result exceeds closure limits")
}

fn inconsistent() -> Status {
    Status::data_loss("invalid stored action closure")
}

impl Closure {
    pub(crate) fn new(result: &ActionResult) -> Result<Self, Status> {
        Self::with_profile(result, OutputProfile::Standard)
    }

    pub(crate) fn with_profile(
        result: &ActionResult,
        profile: OutputProfile,
    ) -> Result<Self, Status> {
        let (edges, bytes_left) = direct_dependencies(result, profile)?;
        let mut plan = Self {
            trees: BTreeMap::new(),
            bytes_left,
            edges,
            entries_left: ITEMS,
            profile,
        };
        let mut remaining = MAX_TREE_BYTES;
        for output in &result.output_directories {
            let edge = parse(output.tree_digest.as_ref().ok_or_else(missing)?)?;
            let item = plan.trees.entry(edge).or_default();
            if item.occurrences == 0 {
                remaining = remaining.checked_sub(edge.1).ok_or_else(oversized)?;
            }
            item.ordered |= output.is_topologically_sorted;
            item.occurrences += 1;
            if let Some(root) = &output.root_directory_digest {
                let root = parse(root)?;
                if item.root.replace(root).is_some_and(|old| old != root) {
                    return Err(Status::invalid_argument("inconsistent Tree roots"));
                }
            }
            if plan.trees.len() > MAX_DESCRIPTORS {
                return Err(oversized());
            }
            plan.add(edge)?;
        }
        Ok(plan)
    }

    fn add(&mut self, edge: Edge) -> Result<(), Status> {
        if self.edges.insert(edge) {
            self.bytes_left = self.bytes_left.checked_sub(edge.1).ok_or_else(oversized)?;
            if self.edges.len() > action_record::MAX_EDGES {
                return Err(oversized());
            }
        }
        Ok(())
    }

    pub(crate) fn descriptors(&self) -> Vec<Edge> {
        self.trees.keys().copied().collect()
    }

    // The caller fetched and authenticated these exact bytes from the
    // current placement. Repeated outputs still count each expanded path.
    pub(crate) fn expand(&mut self, edge: Edge, bytes: &[u8]) -> Result<(), Status> {
        let descriptor = self.trees.get_mut(&edge).ok_or_else(inconsistent)?;
        if descriptor.expanded {
            return Err(inconsistent());
        }
        let parsed = tree::parse_tree(bytes, descriptor.ordered)?;
        if descriptor.root.is_some_and(|root| root != parsed.root) {
            return Err(Status::invalid_argument("Tree root digest mismatch"));
        }
        let count = parsed
            .entries
            .checked_mul(descriptor.occurrences)
            .ok_or_else(oversized)?;
        self.entries_left = self.entries_left.checked_sub(count).ok_or_else(oversized)?;
        let separate = descriptor.root.is_some();
        for file in parsed.files {
            if file.1 > self.profile.file_limit() {
                return Err(oversized());
            }
            self.add(file)?;
        }
        if separate {
            // Both fields promise the Tree and a separately walkable
            // Directory hierarchy. Hash the exact accepted Directory
            // records embedded in the Tree, without re-encoding them.
            for record in parsed.directories {
                self.add(record)?;
            }
        }
        self.trees.get_mut(&edge).ok_or_else(inconsistent)?.expanded = true;
        Ok(())
    }

    pub(crate) fn is_descriptor(&self, edge: Edge) -> bool {
        self.trees.contains_key(&edge)
    }

    pub(crate) fn payloads(&self) -> impl Iterator<Item = Edge> + '_ {
        self.edges
            .iter()
            .copied()
            .filter(|item| !self.trees.contains_key(item))
    }

    fn require_expanded(&self) -> Result<(), Status> {
        if self.trees.values().all(|item| item.expanded) {
            Ok(())
        } else {
            Err(inconsistent())
        }
    }

    pub(crate) fn encode(&self, result: &ActionResult) -> Result<Vec<u8>, Status> {
        self.require_expanded()?;
        let bytes = result.encode_to_vec();
        if self.trees.is_empty() {
            return Ok(bytes);
        }
        action_record::encode_tree(&bytes, &self.edges.iter().copied().collect::<Vec<_>>())
            .map_err(|_| oversized())
    }

    // Check the stored graph before fetching any Tree. A missing Tree still
    // requires a well-formed, bounded dependency list covering direct outputs.
    pub(crate) fn validate_recorded(&self, edges: &[Edge]) -> Result<(), Status> {
        if !self
            .edges
            .iter()
            .all(|edge| edges.binary_search(edge).is_ok())
        {
            return Err(inconsistent());
        }
        edges
            .iter()
            .try_fold(self.profile.logical_limit(), |left, &(_, size)| {
                left.checked_sub(size)
                    .filter(|_| size <= self.profile.file_limit())
            })
            .ok_or_else(inconsistent)?;
        Ok(())
    }

    pub(crate) fn check(&self, expected: Option<&[Edge]>) -> Result<(), Status> {
        self.require_expanded()?;
        match expected {
            None if self.trees.is_empty() => Ok(()),
            Some(items)
                if !self.trees.is_empty()
                    && items.len() == self.edges.len()
                    && items.iter().all(|item| self.edges.contains(item)) =>
            {
                Ok(())
            }
            _ => Err(inconsistent()),
        }
    }
}

pub(crate) struct Stored {
    pub(crate) result: ActionResult,
    pub(crate) edges: Option<Vec<Edge>>,
}

impl Stored {
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, Status> {
        let (encoded, stored) = action_record::split(bytes).map_err(|_| inconsistent())?;
        Self::decode_parts(encoded, stored)
    }

    pub(super) fn decode_parts(
        encoded: &[u8],
        stored: Option<action_record::Edges<'_>>,
    ) -> Result<Self, Status> {
        crate::codec::preflight::<ActionResult>(encoded).map_err(|_| inconsistent())?;
        let result = ActionResult::decode(encoded).map_err(|_| inconsistent())?;
        validate_result(&result).map_err(|_| inconsistent())?;
        if result.output_directories.is_empty() != stored.is_none() {
            return Err(inconsistent());
        }
        Ok(Self {
            result,
            edges: stored.map(Iterator::collect),
        })
    }

    // The store or catalog checked the complete action checksum. Recovery
    // and eviction use the transactionally bound edges, without unpinned
    // owner I/O or an additional side index. Reads resolve the graph again.
    pub(super) fn into_dependencies(self, profile: OutputProfile) -> Result<Vec<Edge>, Status> {
        let Some(edges) = self.edges else {
            let (dependencies, _) = direct_dependencies(&self.result, profile)?;
            return Ok(dependencies.into_iter().collect());
        };
        let plan = Closure::with_profile(&self.result, profile)?;
        plan.validate_recorded(&edges)?;
        Ok(edges)
    }
}
