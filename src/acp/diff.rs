use std::path::PathBuf;

use agent_client_protocol::v1::schema::{Diff, ToolCallContent};
use tracing::warn;

use crate::dto::ToolMetadata;

#[cfg(test)]
pub fn diff_blocks(meta: &ToolMetadata) -> Vec<ToolCallContent> {
    diff_blocks_at(meta, None)
}

fn warn_parse(
    result: Result<Option<Diff>, String>,
    file: &str,
    no_hunks: &str,
    failed: &str,
) -> Option<Diff> {
    match result {
        Ok(Some(d)) => Some(d),
        Ok(None) => {
            warn!(file = %file, "{no_hunks}");
            None
        }
        Err(e) => {
            warn!(file = %file, error = %e, "{failed}");
            None
        }
    }
}

pub fn diff_blocks_at(meta: &ToolMetadata, cwd: Option<&str>) -> Vec<ToolCallContent> {
    let single = meta
        .filediff
        .as_ref()
        .and_then(|fd| match (&fd.file, &fd.patch) {
            (Some(file), Some(patch)) => Some((file.as_str(), patch.as_str())),
            _ => {
                warn!("filediff entry is missing `file`/`patch` — falling through to files[]/diff");
                None
            }
        });

    let diffs = if let Some((file, patch)) = single {
        parse_patch(patch, Some(file))
    } else if let Some(files) = &meta.files
        && !files.is_empty()
    {
        return diff_blocks_from_files(files, cwd);
    } else if let Some(diff) = &meta.diff {
        parse_patch(diff, None)
    } else {
        return Vec::new();
    };

    diffs.into_iter().map(ToolCallContent::Diff).collect()
}

fn diff_blocks_from_files(
    files: &[crate::dto::FileEntry],
    cwd: Option<&str>,
) -> Vec<ToolCallContent> {
    let mut out = Vec::new();
    for entry in files {
        let Some(path) = entry.path() else {
            warn!("files[] entry carries neither `filePath` (aft) nor `file` (core) — skipping");
            continue;
        };
        let Some(patch) = entry.patch.as_deref() else {
            warn!(file = %path, "files[] entry has no `patch` — skipping");
            continue;
        };
        let resolved = resolve_entry_path(path, cwd);
        if let Some(mut d) = warn_parse(
            parse_section(&resolved, patch.lines()),
            &resolved,
            "files[] entry has no hunks — skipping",
            "files[] entry parse failed — skipping",
        ) {
            match entry.kind() {
                Some("add" | "added") => d.old_text = None,
                Some("delete" | "deleted") => d.new_text = String::new(),
                _ => {}
            }
            out.push(ToolCallContent::Diff(d));
        }
    }
    out
}

fn resolve_entry_path(path: &str, cwd: Option<&str>) -> String {
    let path = PathBuf::from(path);
    match cwd {
        Some(dir) if path.is_relative() => {
            PathBuf::from(dir).join(path).to_string_lossy().into_owned()
        }
        _ => path.to_string_lossy().into_owned(),
    }
}

fn parse_patch(patch: &str, fallback_path: Option<&str>) -> Vec<Diff> {
    let lines: Vec<&str> = patch.lines().collect();

    let parse = |path: Option<&str>, body: &[&str]| {
        let Some(file) = path.filter(|p| !p.is_empty()) else {
            warn!("diff section without a file path — skipping section");
            return None;
        };
        warn_parse(
            parse_section(file, body.iter().copied()),
            file,
            "diff section has no hunks — skipping",
            "diff hunk parse failed — skipping section",
        )
    };

    let is_separator =
        |line: &str| line.starts_with("Index: ") || line.starts_with("diff --git ");
    let Some(start) = lines.iter().position(|line| is_separator(line)) else {
        let path = fallback_path.or_else(|| derive_path_from_headers(&lines));
        return parse(path, &lines).into_iter().collect();
    };
    lines[start..]
        .chunk_by(|_, next| !is_separator(next))
        .filter_map(|section| {
            let path = section[0]
                .strip_prefix("Index: ")
                .map(str::trim)
                .or_else(|| derive_path_from_headers(section));
            parse(path, &section[1..])
        })
        .collect()
}

fn derive_path_from_headers<'a>(body: &[&'a str]) -> Option<&'a str> {
    let header = |prefix: &str| body.iter().find_map(|line| line.strip_prefix(prefix));
    // A deleted file has no new-side path, so `+++ /dev/null` must fall through to `---`.
    let path = header("+++ ")
        .filter(|p| p.trim() != "/dev/null")
        .or_else(|| header("--- "))?
        .trim();
    Some(
        path.strip_prefix("a/")
            .or_else(|| path.strip_prefix("b/"))
            .unwrap_or(path),
    )
}

#[derive(Default)]
struct Side<'a> {
    lines: Vec<&'a str>,
    no_newline: bool,
}

impl<'a> Side<'a> {
    fn push(&mut self, line: &'a str) {
        self.lines.push(line);
        self.no_newline = false;
    }

    fn text(self) -> String {
        let mut text = self.lines.join("\n");
        if !self.lines.is_empty() && !self.no_newline {
            text.push('\n');
        }
        text
    }
}

fn parse_section<'a>(
    file: &str,
    body: impl Iterator<Item = &'a str>,
) -> Result<Option<Diff>, String> {
    let mut old = Side::default();
    let mut new = Side::default();
    let mut in_hunk = false;
    let mut previous = None;
    for line in body {
        if let Some(header) = line.strip_prefix("@@") {
            if !header.trim_start().starts_with('-') {
                return Err(format!("malformed hunk header: {line:?}"));
            }
            in_hunk = true;
            previous = None;
            continue;
        }
        if !in_hunk {
            continue;
        }
        match line.as_bytes().first().copied() {
            Some(prefix @ (b' ' | b'-' | b'+')) => {
                if prefix != b'+' {
                    old.push(&line[1..]);
                }
                if prefix != b'-' {
                    new.push(&line[1..]);
                }
                previous = Some(prefix);
            }
            Some(b'\\') => {
                if matches!(previous, Some(b' ' | b'-')) {
                    old.no_newline = true;
                }
                if matches!(previous, Some(b' ' | b'+')) {
                    new.no_newline = true;
                }
            }
            _ => {}
        }
    }

    if old.lines.is_empty() && new.lines.is_empty() {
        return Ok(None);
    }

    let new_file = !new.lines.is_empty() && old.lines.iter().all(|line| line.is_empty());
    Ok(Some(
        Diff::new(file, new.text()).old_text((!new_file).then(|| old.text())),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dto::ToolMetadata;

    const FIXTURE_PATCH: &str = "Index: /tmp/opencode/hello-acp-test.txt\n\
===================================================================\n\
--- /tmp/opencode/hello-acp-test.txt\n\
+++ /tmp/opencode/hello-acp-test.txt\n\
@@ -1,1 +1,1 @@\n\
+bridge test line\n\
-\n";

    fn single_diff(patch: &str) -> Diff {
        let mut blocks = diff_blocks(&meta_with(patch));
        assert_eq!(blocks.len(), 1);
        let ToolCallContent::Diff(diff) = blocks.pop().unwrap() else {
            panic!("Diff expected");
        };
        diff
    }

    #[test]
    fn fallback_diff_field_without_filediff() {
        assert_eq!(single_diff(FIXTURE_PATCH).new_text, "bridge test line\n");
    }

    #[test]
    fn modification_rebuilds_old_and_new() {
        // NOTE: keep every context line space-prefixed — Rust string
        // continuations (backslash-newline) strip leading whitespace.
        let patch = concat!(
            "Index: /repo/src/main.rs\n",
            "===\n",
            "--- /repo/src/main.rs\n",
            "+++ /repo/src/main.rs\n",
            "@@ -1,4 +1,4 @@\n",
            " use std::io;\n",
            "-fn main() {\n",
            "+fn main() -> io::Result<()> {\n",
            "    println!(\"hi\");\n",
            " }\n",
        );
        let d = single_diff(patch);
        assert_eq!(d.path.to_string_lossy(), "/repo/src/main.rs");
        assert_eq!(
            d.old_text.as_deref(),
            Some("use std::io;\nfn main() {\n   println!(\"hi\");\n}\n")
        );
        assert_eq!(
            d.new_text,
            "use std::io;\nfn main() -> io::Result<()> {\n   println!(\"hi\");\n}\n"
        );
    }

    #[test]
    fn deletion_yields_empty_new_text() {
        let patch = "Index: /repo/old.rs\n\
===\n\
--- /repo/old.rs\n\
+++ /dev/null\n\
@@ -1,3 +0,0 @@\n\
-line one\n\
-line two\n\
-line three\n";
        let d = single_diff(patch);
        assert_eq!(
            d.old_text.as_deref(),
            Some("line one\nline two\nline three\n")
        );
        assert_eq!(d.new_text, "");
    }

    #[test]
    fn eof_append_without_marker_keeps_both_trailing_newlines() {
        let patch = concat!(
            "Index: /repo/data.json\n",
            "===\n",
            "--- /repo/data.json\n",
            "+++ /repo/data.json\n",
            "@@ -1,3 +1,4 @@\n",
            " {\n",
            "   \"a\": 1\n",
            "-}\n",
            "+}\n",
            "+  \"venus\": {}\n",
        );
        let d = single_diff(patch);
        assert_eq!(d.old_text.as_deref(), Some("{\n  \"a\": 1\n}\n"));
        assert_eq!(d.new_text, "{\n  \"a\": 1\n}\n  \"venus\": {}\n");
    }

    #[test]
    fn mid_file_insert_with_trailing_context_keeps_newlines() {
        let patch = concat!(
            "Index: /repo/main.rs\n",
            "===\n",
            "@@ -1,3 +1,4 @@\n",
            " fn f() {\n",
            "+    let x = 1;\n",
            "     println!(\"{x}\");\n",
            " }\n",
        );
        let d = single_diff(patch);
        assert_eq!(
            d.old_text.as_deref(),
            Some("fn f() {\n    println!(\"{x}\");\n}\n")
        );
        assert_eq!(
            d.new_text,
            "fn f() {\n    let x = 1;\n    println!(\"{x}\");\n}\n"
        );
    }

    #[test]
    fn old_side_marker_drops_only_old_trailing_newline() {
        let patch = concat!(
            "Index: /repo/x.txt\n",
            "===\n",
            "@@ -1 +1,2 @@\n",
            "-last\n",
            "\\ No newline at end of file\n",
            "+last\n",
            "+appended\n",
        );
        let d = single_diff(patch);
        assert_eq!(d.old_text.as_deref(), Some("last"));
        assert_eq!(d.new_text, "last\nappended\n");
    }

    #[test]
    fn context_marker_drops_both_trailing_newlines() {
        let patch = concat!(
            "Index: /repo/x.txt\n",
            "===\n",
            "@@ -1,2 +1,2 @@\n",
            " one\n",
            " two\n",
            "\\ No newline at end of file\n",
        );
        let d = single_diff(patch);
        assert_eq!(d.old_text.as_deref(), Some("one\ntwo"));
        assert_eq!(d.new_text, "one\ntwo");
    }

    #[test]
    fn mid_hunk_marker_is_stale_after_later_lines() {
        let patch = concat!(
            "Index: /repo/x.txt\n",
            "===\n",
            "@@ -1,4 +1,4 @@\n",
            "-a\n",
            "\\ No newline at end of file\n",
            "+b\n",
            "-c\n",
        );
        let d = single_diff(patch);
        assert_eq!(d.old_text.as_deref(), Some("a\nc\n"));
        assert_eq!(d.new_text, "b\n");
    }

    #[test]
    fn jsdiff_eof_append_without_final_newlines() {
        let patch = concat!(
            "Index: /repo/data.json\n",
            "===================================================================\n",
            "--- /repo/data.json\n",
            "+++ /repo/data.json\n",
            "@@ -1,3 +1,4 @@\n",
            " {\n",
            "   \"a\": 1\n",
            "-}\n",
            "\\ No newline at end of file\n",
            "+}\n",
            "+  \"venus\": {}\n",
            "\\ No newline at end of file\n",
        );
        let d = single_diff(patch);
        assert_eq!(d.old_text.as_deref(), Some("{\n  \"a\": 1\n}"));
        assert_eq!(d.new_text, "{\n  \"a\": 1\n}\n  \"venus\": {}");
    }

    #[test]
    fn multi_file_sections_produce_multiple_blocks() {
        let patch = format!(
            "{FIXTURE_PATCH}Index: /repo/util.rs\n\
===\n\
--- /repo/util.rs\n\
+++ /repo/util.rs\n\
@@ -1,1 +1,2 @@\n\
-old util\n\
+new util\n\
+extra\n"
        );
        let meta = ToolMetadata {
            diff: Some(patch),
            ..Default::default()
        };
        let blocks = diff_blocks(&meta);
        assert_eq!(blocks.len(), 2, "one block per Index: section");
        let ToolCallContent::Diff(d0) = &blocks[0] else {
            panic!()
        };
        assert_eq!(
            d0.path.to_string_lossy(),
            "/tmp/opencode/hello-acp-test.txt"
        );
        let ToolCallContent::Diff(d1) = &blocks[1] else {
            panic!()
        };
        assert_eq!(d1.path.to_string_lossy(), "/repo/util.rs");
        assert_eq!(d1.old_text.as_deref(), Some("old util\n"));
        assert_eq!(d1.new_text, "new util\nextra\n");
    }

    #[test]
    fn git_style_sections_split_on_diff_git_lines() {
        let patch = concat!(
            "diff --git a/a.txt b/a.txt\n",
            "--- a/a.txt\n",
            "+++ b/a.txt\n",
            "@@ -1 +1 @@\n",
            "-old\n",
            "+new\n",
            "diff --git a/b.txt b/b.txt\n",
            "--- a/b.txt\n",
            "+++ b/b.txt\n",
            "@@ -1 +1 @@\n",
            "-before\n",
            "+after\n",
        );
        let meta = ToolMetadata {
            diff: Some(patch.to_string()),
            ..Default::default()
        };
        let blocks = diff_blocks(&meta);
        assert_eq!(blocks.len(), 2, "one block per diff --git section");
        let ToolCallContent::Diff(d0) = &blocks[0] else {
            panic!()
        };
        assert_eq!(d0.path.to_string_lossy(), "a.txt");
        assert_eq!(d0.old_text.as_deref(), Some("old\n"));
        assert_eq!(d0.new_text, "new\n");
        let ToolCallContent::Diff(d1) = &blocks[1] else {
            panic!()
        };
        assert_eq!(d1.path.to_string_lossy(), "b.txt");
        assert_eq!(d1.old_text.as_deref(), Some("before\n"));
        assert_eq!(d1.new_text, "after\n");
    }

    #[test]
    fn git_style_new_file_derives_path_from_b_side_header() {
        let patch = concat!(
            "diff --git a/new.txt b/new.txt\n",
            "new file mode 100644\n",
            "--- /dev/null\n",
            "+++ b/new.txt\n",
            "@@ -0,0 +1 @@\n",
            "+created\n",
        );
        let d = single_diff(patch);
        assert_eq!(d.path.to_string_lossy(), "new.txt");
        assert_eq!(d.old_text, None, "new file drops the old side");
        assert_eq!(d.new_text, "created\n");
    }

    #[test]
    fn git_style_deletion_derives_path_from_a_side_header() {
        let patch = concat!(
            "diff --git a/gone.txt b/gone.txt\n",
            "deleted file mode 100644\n",
            "--- a/gone.txt\n",
            "+++ /dev/null\n",
            "@@ -1 +0,0 @@\n",
            "-bye\n",
        );
        let d = single_diff(patch);
        assert_eq!(d.path.to_string_lossy(), "gone.txt");
        assert_eq!(d.old_text.as_deref(), Some("bye\n"));
        assert_eq!(d.new_text, "");
    }

    #[test]
    fn diff_git_line_prefixed_in_hunk_body_does_not_split() {
        let patch = concat!(
            "diff --git a/p.patch b/p.patch\n",
            "--- a/p.patch\n",
            "+++ b/p.patch\n",
            "@@ -1 +1,2 @@\n",
            "-x\n",
            "+diff --git a/c.txt b/c.txt\n",
            "+y\n",
        );
        let d = single_diff(patch);
        assert_eq!(d.path.to_string_lossy(), "p.patch");
        assert_eq!(d.old_text.as_deref(), Some("x\n"));
        assert_eq!(d.new_text, "diff --git a/c.txt b/c.txt\ny\n");
    }

    #[test]
    fn git_style_path_derivation_without_index_header() {
        let patch = "--- a/src/lib.rs\n+++ b/src/lib.rs\n@@ -1 +1 @@\n-old\n+new\n";
        let d = single_diff(patch);
        assert_eq!(d.path.to_string_lossy(), "src/lib.rs");
    }

    #[test]
    fn bad_patch_never_breaks_the_call() {
        let meta = meta_with("this is not a diff at all\nno hunks here\n");
        let blocks = diff_blocks(&meta);
        assert!(
            blocks.is_empty(),
            "bad patch must yield no blocks, not an error"
        );
    }

    #[test]
    fn garbage_hunk_header_is_skipped() {
        let meta = meta_with("Index: /x\n===\n@@ this is not a hunk @@\nsome body\n");
        let blocks = diff_blocks(&meta);
        assert!(blocks.is_empty());
    }

    #[test]
    fn empty_metadata_yields_nothing() {
        let meta = ToolMetadata {
            diff: None,
            ..Default::default()
        };
        assert!(diff_blocks(&meta).is_empty());
    }

    fn meta_with(diff: &str) -> ToolMetadata {
        ToolMetadata {
            diff: Some(diff.to_string()),
            ..Default::default()
        }
    }

    use crate::dto::FileEntry;

    fn fixture_entry() -> FileEntry {
        FileEntry {
            file_path: Some("/tmp/opencode/aft-probe/added.txt".into()),
            file: None,
            relative_path: Some(".aft-probe/added.txt".into()),
            r#type: Some("add".into()),
            status: None,
            patch: Some(
                "Index: /tmp/opencode/aft-probe/added.txt\n\
				   ===================================================================\n\
				   --- /tmp/opencode/aft-probe/added.txt\n\
				   +++ /tmp/opencode/aft-probe/added.txt\n\
				   @@ -0,0 +1 @@\n\
				   +patched ok\n"
                    .lines()
                    .map(|l| l.trim_start())
                    .collect::<Vec<_>>()
                    .join("\n"),
            ),
            additions: Some(1),
            deletions: Some(0),
            move_path: None,
        }
    }

    #[test]
    fn files_entry_maps_with_authoritative_filepath() {
        let meta = ToolMetadata {
            diff: Some("Index: /should/never/be/used.txt\n".to_string()),
            filediff: None,
            files: Some(vec![fixture_entry()]),
            title: None,
            ..Default::default()
        };
        let blocks = diff_blocks(&meta);
        assert_eq!(blocks.len(), 1);
        let ToolCallContent::Diff(d) = &blocks[0] else {
            panic!("expected a Diff block");
        };
        assert_eq!(d.path, PathBuf::from("/tmp/opencode/aft-probe/added.txt"));
        assert!(d.old_text.is_none(), "type=add drops the old side");
        assert_eq!(d.new_text, "patched ok\n");
    }

    #[test]
    fn files_win_over_the_combined_diff_string() {
        let meta = ToolMetadata {
            diff: Some(
                "Index: /fake/B.txt\n\
				 ===================================================================\n\
				 --- /fake/B.txt\n\
				 +++ /fake/B.txt\n\
				 @@ -1 +1 @@\n\
				 -from-string\n\
				 +from-string\n"
                    .to_string(),
            ),
            filediff: None,
            files: Some(vec![fixture_entry()]),
            title: None,
            ..Default::default()
        };
        let blocks = diff_blocks(&meta);
        assert_eq!(
            blocks.len(),
            1,
            "files[] only — the diff string is not parsed"
        );
        let ToolCallContent::Diff(d) = &blocks[0] else {
            panic!("expected a Diff block");
        };
        assert_eq!(d.path, PathBuf::from("/tmp/opencode/aft-probe/added.txt"));
        assert_eq!(d.new_text, "patched ok\n");
    }

    #[test]
    fn files_present_never_touches_the_fallback() {
        let meta = ToolMetadata {
            diff: Some(
                "Index: /ok/from-string.txt\n\
				 @@ -1 +1 @@\n\
				 +would-have-parsed\n"
                    .to_string(),
            ),
            filediff: None,
            files: Some(vec![FileEntry {
                patch: Some("Index: /bad.txt\nnot a diff at all\n@@nope\n".into()),
                ..fixture_entry()
            }]),
            title: None,
            ..Default::default()
        };
        let blocks = diff_blocks(&meta);
        assert!(
            blocks.is_empty(),
            "malformed entry skipped, no fallback to the string"
        );
    }

    #[test]
    fn malformed_entry_skips_only_itself() {
        let good = fixture_entry();
        let bad = FileEntry {
            file_path: Some("/tmp/bad.txt".into()),
            patch: Some("Index: /tmp/bad.txt\nno hunks here\n".into()),
            ..fixture_entry()
        };
        let meta = ToolMetadata {
            diff: None,
            filediff: None,
            files: Some(vec![bad, good]),
            title: None,
            ..Default::default()
        };
        let blocks = diff_blocks(&meta);
        assert_eq!(blocks.len(), 1, "only the malformed entry is skipped");
        let ToolCallContent::Diff(d) = &blocks[0] else {
            panic!("expected a Diff block");
        };
        assert_eq!(d.path, PathBuf::from("/tmp/opencode/aft-probe/added.txt"));
    }

    #[test]
    fn core_dialect_entry_decodes_and_resolves_against_cwd() {
        let meta: ToolMetadata = serde_json::from_value(serde_json::json!({
            "files": [{
                "file": "src/added.txt",
                "patch": "Index: /proj/src/added.txt\n===\n--- /proj/src/added.txt\n+++ /proj/src/added.txt\n@@ -0,0 +1 @@\n+core ok\n",
                "additions": 1,
                "deletions": 0,
                "status": "added",
            }],
        }))
        .expect("core-dialect metadata must decode");

        let blocks = diff_blocks_at(&meta, Some("/proj"));
        assert_eq!(blocks.len(), 1);
        let ToolCallContent::Diff(d) = &blocks[0] else {
            panic!("expected a Diff block");
        };
        assert_eq!(d.path, PathBuf::from("/proj/src/added.txt"));
        assert!(d.old_text.is_none(), "status=added drops the old side");
        assert_eq!(d.new_text, "core ok\n");

        let blocks = diff_blocks(&meta);
        let ToolCallContent::Diff(d) = &blocks[0] else {
            panic!("expected a Diff block");
        };
        assert_eq!(d.path, PathBuf::from("src/added.txt"));

        let meta: ToolMetadata = serde_json::from_value(serde_json::json!({
            "files": [{
                "file": "/proj/gone.txt",
                "patch": "Index: /proj/gone.txt\n===\n--- /proj/gone.txt\n+++ /proj/gone.txt\n@@ -1 +0,0 @@\n-bye\n",
                "status": "deleted",
            }],
        }))
        .expect("core-dialect delete entry must decode");
        let blocks = diff_blocks(&meta);
        let ToolCallContent::Diff(d) = &blocks[0] else {
            panic!("expected a Diff block");
        };
        assert_eq!(d.new_text, "", "status=deleted empties the new side");
    }

    #[test]
    fn unreadable_entries_are_skipped_not_fatal() {
        let meta: ToolMetadata = serde_json::from_value(serde_json::json!({
            "files": [
                {},
                { "file": "/proj/no-patch.txt" },
                { "filePath": "/proj/ok.txt", "type": "add",
                  "patch": "Index: /proj/ok.txt\n===\n@@ -0,0 +1 @@\n+fine\n" },
            ],
        }))
        .expect("unreadable entries must not fail the decode");
        let blocks = diff_blocks(&meta);
        assert_eq!(blocks.len(), 1, "only the readable entry maps");
        let ToolCallContent::Diff(d) = &blocks[0] else {
            panic!("expected a Diff block");
        };
        assert_eq!(d.path, PathBuf::from("/proj/ok.txt"));
    }

    #[test]
    fn incomplete_filediff_falls_through_to_the_newer_levels() {
        let meta: ToolMetadata = serde_json::from_value(serde_json::json!({
            "filediff": { "file": "/proj/only-file.txt" },
            "files": [{
                "filePath": "/proj/from-files.txt",
                "type": "add",
                "patch": "Index: /proj/from-files.txt\n===\n@@ -0,0 +1 @@\n+level two\n",
            }],
        }))
        .expect("incomplete filediff must not fail the decode");
        let blocks = diff_blocks(&meta);
        assert_eq!(blocks.len(), 1);
        let ToolCallContent::Diff(d) = &blocks[0] else {
            panic!("expected a Diff block");
        };
        assert_eq!(d.path, PathBuf::from("/proj/from-files.txt"));
    }
}
