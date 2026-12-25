//! Validate the output namespace before resolving Tree-backed action results.

use crate::{ITEMS, api::ActionResult};
use forge_service::store::ACTION_LIMIT;
use tonic::Status;

#[allow(deprecated)] // Refuse both legacy symlink fields as well as output_symlinks.
pub(crate) fn validate(result: &ActionResult) -> Result<(), Status> {
    let files = &result.output_files;
    let directories = &result.output_directories;
    if directories.is_empty() {
        return Ok(());
    }
    if !result.output_symlinks.is_empty()
        || !result.output_file_symlinks.is_empty()
        || !result.output_directory_symlinks.is_empty()
    {
        return Err(Status::unimplemented(
            "output symlinks are unsupported for Tree actions",
        ));
    }

    let count = files
        .len()
        .checked_add(directories.len())
        .filter(|&count| count <= ITEMS)
        .ok_or_else(|| Status::resource_exhausted("too many Tree action outputs"))?;
    if directories
        .iter()
        .any(|directory| directory.tree_digest.is_none())
    {
        return Err(Status::unimplemented(
            "output directories require a Tree digest",
        ));
    }
    if files.is_empty() && directories.len() == 1 && directories[0].path.is_empty() {
        return Ok(());
    }

    let mut remaining = ACTION_LIMIT;
    let mut paths = Vec::with_capacity(count);
    for path in files
        .iter()
        .map(|file| file.path.as_str())
        .chain(directories.iter().map(|directory| directory.path.as_str()))
    {
        remaining = remaining.checked_sub(path.len()).ok_or_else(|| {
            Status::resource_exhausted("Tree action output paths exceed the action limit")
        })?;
        if path.as_bytes().contains(&0)
            || path.split('/').any(|part| matches!(part, "" | "." | ".."))
        {
            return Err(Status::invalid_argument("invalid Tree action output path"));
        }
        paths.push(path);
    }

    // Order separators below all legal component bytes. Descendants then
    // immediately follow their ancestor, even with names like a, a-b, a/x.
    // Compare paths lazily and sort only borrowed references.
    let order = |byte| if byte == b'/' { 0 } else { byte };
    paths.sort_unstable_by(|left, right| left.bytes().map(order).cmp(right.bytes().map(order)));
    for pair in paths.windows(2) {
        let (ancestor, next) = (pair[0], pair[1]);
        if next == ancestor
            || next
                .strip_prefix(ancestor)
                .is_some_and(|suffix| suffix.starts_with('/'))
        {
            return Err(Status::invalid_argument(
                "overlapping Tree action output paths",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{Digest, OutputDirectory, OutputFile, OutputSymlink};
    use tonic::Code;

    fn digest() -> Digest {
        Digest {
            hash: "a".repeat(64),
            size_bytes: 10,
        }
    }

    fn result(files: &[&str], directories: &[&str]) -> ActionResult {
        ActionResult {
            output_files: files
                .iter()
                .map(|&path| OutputFile {
                    path: path.to_owned(),
                    digest: Some(digest()),
                    ..Default::default()
                })
                .collect(),
            output_directories: directories
                .iter()
                .map(|&path| OutputDirectory {
                    path: path.to_owned(),
                    tree_digest: Some(digest()),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }

    fn rejected(action: &ActionResult, code: Code) {
        assert_eq!(validate(action).unwrap_err().code(), code);
    }

    #[test]
    fn accepts_unsorted_disjoint_outputs_and_optional_tree_metadata() {
        let mut action = result(
            &["out/z.o", "out/é.txt", "a-b", "out/tree-extra/x"],
            &["out/treehouse", "out/tree", "a/b"],
        );
        validate(&action).unwrap();
        action.output_directories[1].root_directory_digest = Some(digest());
        action.output_directories[2].is_topologically_sorted = true;
        validate(&action).unwrap();
    }

    #[test]
    fn rejects_exact_and_nested_collisions_across_output_kinds() {
        for (files, directories) in [
            (&["a", "a"][..], &["tree"][..]),
            (&[][..], &["a", "a"][..]),
            (&["a"][..], &["a"][..]),
            (&["a/x", "a-b", "a"][..], &["tree"][..]),
            (&[][..], &["a/x/y", "a-b", "a"][..]),
            (&["a-b", "a"][..], &["a/x"][..]),
            (&["a/x", "a-b"][..], &["a"][..]),
            (&["out/é/sub"][..], &["out/é"][..]),
        ] {
            rejected(&result(files, directories), Code::InvalidArgument);
        }
    }

    #[test]
    fn rejects_nonrelative_and_empty_or_dot_components_for_each_kind() {
        for path in [
            "/absolute",
            "a//b",
            "a/",
            ".",
            "..",
            "./a",
            "a/./b",
            "a/../b",
            "nul\0name",
        ] {
            rejected(&result(&[path], &["independent"]), Code::InvalidArgument);
            rejected(&result(&[], &[path]), Code::InvalidArgument);
        }
    }

    #[test]
    fn accepts_an_empty_directory_path_only_as_the_entire_output_namespace() {
        validate(&result(&[], &[""])).unwrap();
        rejected(&result(&["file"], &[""]), Code::InvalidArgument);
        rejected(&result(&[], &["", "subdir"]), Code::InvalidArgument);
        rejected(&result(&[], &["", ""]), Code::InvalidArgument);
        rejected(&result(&[""], &["subdir"]), Code::InvalidArgument);
    }

    #[test]
    fn rejects_missing_tree_digest_even_with_a_root_digest() {
        let mut action = result(&[], &["tree"]);
        action.output_directories[0].tree_digest = None;
        rejected(&action, Code::Unimplemented);
        action.output_directories[0].root_directory_digest = Some(digest());
        action.output_directories[0].is_topologically_sorted = true;
        rejected(&action, Code::Unimplemented);
        action.output_directories[0].tree_digest = Some(digest());
        validate(&action).unwrap();
    }

    #[test]
    #[allow(deprecated)]
    fn rejects_legacy_and_current_symlink_outputs() {
        let symlink = OutputSymlink {
            path: "disjoint".into(),
            target: "target".into(),
            ..Default::default()
        };
        for field in 0..3 {
            let mut action = result(&[], &["tree"]);
            match field {
                0 => action.output_symlinks.push(symlink.clone()),
                1 => action.output_file_symlinks.push(symlink.clone()),
                _ => action.output_directory_symlinks.push(symlink.clone()),
            }
            rejected(&action, Code::Unimplemented);
        }
    }

    #[test]
    fn no_directory_outputs_leaves_legacy_path_handling_out_of_scope() {
        validate(&result(&["../file", "a", "a", "a/sub"], &[])).unwrap();
    }

    #[test]
    fn bounds_total_output_count_and_path_bytes() {
        let mut action = result(&[], &["tree"]);
        action.output_files = (0..ITEMS - 1)
            .map(|i| OutputFile {
                path: format!("out/{i}"),
                ..Default::default()
            })
            .collect();
        validate(&action).unwrap();
        action.output_files.push(OutputFile {
            path: "one-more".into(),
            ..Default::default()
        });
        rejected(&action, Code::ResourceExhausted);

        let large_path = "a".repeat(ACTION_LIMIT);
        rejected(&result(&[&large_path], &["tree"]), Code::ResourceExhausted);
    }
}
