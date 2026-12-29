//! Source-level guards for architecture rules that the types do not enforce.
//!
//! Each rule comes from a document. A rule that fails names its document, so
//! that a change either follows the rule or changes the document with it.

pub mod integration_support;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use integration_support::rust_sources::{self, RustSource};

/// The production sources below `roots`, relative to the workspace.
fn production_sources(roots: &[&str]) -> Vec<RustSource> {
    let workspace = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let roots: Vec<_> = roots.iter().map(|root| workspace.join(root)).collect();
    rust_sources::collect(&workspace, &roots)
        .into_iter()
        .filter(|source| !source.is_test_code())
        .collect()
}

/// The production lines of `source` that are not comments.
fn code_lines(source: &RustSource) -> Vec<(usize, &str)> {
    source
        .production_lines()
        .into_iter()
        .filter(|(_, line)| !line.trim_start().starts_with("//"))
        .collect()
}

/// Reports whether `line` contains `word` with no identifier character on
/// either side.
fn contains_word(line: &str, word: &str) -> bool {
    let is_ident = |c: char| c.is_alphanumeric() || c == '_';
    line.match_indices(word).any(|(start, _)| {
        let before = line[..start].chars().next_back();
        let after = line[start + word.len()..].chars().next();
        !before.is_some_and(is_ident) && !after.is_some_and(is_ident)
    })
}

/// Reports whether `line` calls `method`, as a method or as a path.
fn calls(line: &str, method: &str) -> bool {
    line.contains(&format!(".{method}(")) || line.contains(&format!("::{method}("))
}

fn assert_no_violations(violations: Vec<String>, rule: &str) {
    assert!(violations.is_empty(), "{rule}:\n{}", violations.join("\n"));
}

/// The barrier kinds of `docs/guides/caching.md`.
const BARRIER_KINDS: &[&str] = &["after the work", "after the proving read", "fresh state"];

/// The lines above a barrier capture that its `// Barrier:` comment can
/// start on. A comment that explains the capture can take a few lines.
const BARRIER_COMMENT_WINDOW: usize = 12;

/// Reports whether `line` captures a barrier.
fn captures_barrier(line: &str) -> bool {
    calls(line, "currentness_barrier") && !line.contains("fn currentness_barrier(")
        || line.contains("::currentness_barrier)")
}

#[test]
fn each_barrier_capture_names_its_kind() {
    let mut violations = Vec::new();
    for source in production_sources(&["crates/glassdb-storage/src", "crates/glassdb-trans/src"]) {
        let lines: Vec<_> = source.text.lines().collect();
        for (line_number, line) in code_lines(&source) {
            if !captures_barrier(line) {
                continue;
            }
            // The lines above, nearest first, up to an earlier capture: each
            // capture needs its own comment.
            let above: Vec<_> = lines
                [line_number.saturating_sub(BARRIER_COMMENT_WINDOW + 1)..line_number - 1]
                .iter()
                .rev()
                .take_while(|line| !captures_barrier(line))
                .collect();
            // A method that only forwards the capture is mechanism. Its callers
            // name the kind.
            let forwards = above
                .iter()
                .take(4)
                .take_while(|line| !line.trim_end().ends_with('}'))
                .any(|line| line.contains("fn currentness_barrier("));
            let named = above.iter().any(|line| {
                line.split_once("// Barrier: ")
                    .is_some_and(|(_, kind)| BARRIER_KINDS.iter().any(|k| kind.starts_with(k)))
            });
            if !forwards && !named {
                violations.push(format!("{}:{line_number}", source.path.display()));
            }
        }
    }
    assert_no_violations(
        violations,
        "each barrier capture needs a `// Barrier: <kind> (<what it follows>).` comment \
         with a kind from docs/guides/caching.md, \"Currentness barriers\"",
    );
}

/// The files that write nodes outside the shared CAS of a leaf coordinator
/// round. Each one has a proof that it is the only writer: a structural gate, a
/// fenced revision, a new node, a reclaimable collection, or a coordinator
/// round without other members (ADR-128).
const DIRECT_NODE_WRITERS: &[&str] = &[
    "crates/glassdb-trans/src/collections/lifecycle.rs",
    "crates/glassdb-trans/src/leaf_coord/owned_leaf.rs",
    "crates/glassdb-trans/src/structural/merge.rs",
    "crates/glassdb-trans/src/structural/nodes.rs",
    "crates/glassdb-trans/src/structural/recovery.rs",
    "crates/glassdb-trans/src/structural/split.rs",
];

/// The node writes of `NodeStore`, and the files that can call them.
///
/// `NodeStore::converge` is not here. It is the read-modify-write step of a
/// single writer (docs/guides/caching.md), and a text match cannot tell it
/// from `CollectionStore::converge`.
const NODE_WRITES: &[(&str, &[&str])] = &[
    ("store_node", DIRECT_NODE_WRITERS),
    ("store_node_at", DIRECT_NODE_WRITERS),
    ("store_root", DIRECT_NODE_WRITERS),
    ("delete_node", DIRECT_NODE_WRITERS),
    ("create_root", DIRECT_NODE_WRITERS),
    // The CAS of a coordinator round.
    ("commit_leaf", &["crates/glassdb-trans/src/leaf_coord.rs"]),
    // The root of the permanent collection, before the engine starts.
    ("ensure_root_on", &["crates/glassdb-trans/src/engine.rs"]),
];

#[test]
fn only_listed_files_write_nodes_outside_the_coordinator_round() {
    let mut violations = Vec::new();
    for source in production_sources(&["crates/glassdb/src", "crates/glassdb-trans/src"]) {
        for (line_number, line) in code_lines(&source) {
            for (method, writers) in NODE_WRITES {
                if calls(line, method) && !writers.iter().any(|w| source.path == Path::new(w)) {
                    violations.push(format!(
                        "{}:{line_number} calls `{method}`",
                        source.path.display()
                    ));
                }
            }
        }
    }
    assert_no_violations(
        violations,
        "every leaf mutation goes through one LeafCoordinator; a new single writer \
         goes into NODE_WRITES with its proof (docs/architecture.md, \
         \"Separate policy from mechanism\")",
    );
}

/// The files of `Algo` and the names that they must not use, from its "Must
/// not know" column.
const ALGO_FILES: &[&str] = &[
    "crates/glassdb-trans/src/algo.rs",
    "crates/glassdb-trans/src/algo/handle_state.rs",
];
const ALGO_FORBIDDEN: &[&str] = &[
    "NodeStore",
    "CollectionStore",
    "KeyResolver",
    "CutSearch",
    "CachedStore",
    "TreeRouter",
    "Monitor",
    "Timeline",
    "CurrentnessBarrier",
    "BackupMarks",
    "LeafMarker",
    "Background",
    "GcHints",
];

#[test]
fn algo_does_not_use_what_it_must_not_know() {
    assert_forbidden_names("Algo", ALGO_FILES, ALGO_FORBIDDEN);
}

/// The files that schedule GC, and the names that they must not use, because
/// `Reclaimer` checks and reclaims a record.
const GC_FILES: &[&str] = &[
    "crates/glassdb-trans/src/gc.rs",
    "crates/glassdb-trans/src/gc/budget.rs",
    "crates/glassdb-trans/src/gc/pipeline.rs",
    "crates/glassdb-trans/src/gc/scan.rs",
];
const GC_FORBIDDEN: &[&str] = &[
    "NodeStore",
    "StructuralIntentStore",
    "CollectionLifecycle",
    "TreeRouter",
    "Locker",
    "TopologyMembership",
    "Monitor",
];

#[test]
fn gc_scheduling_does_not_use_what_it_must_not_know() {
    assert_forbidden_names("Gc", GC_FILES, GC_FORBIDDEN);
}

#[test]
fn a_backup_copy_does_not_use_what_it_must_not_know() {
    assert_forbidden_names(
        "InstantCopy",
        &["crates/glassdb-trans/src/backup/copy.rs"],
        &["Locker", "LeafMarker", "BackupMarks", "ListedBackups"],
    );
}

/// `LocalTxs` and its parts change their state in atomic steps under a lock, so
/// they do no backend I/O and start no task.
#[test]
fn local_transaction_state_does_not_use_what_it_must_not_know() {
    assert_forbidden_names(
        "LocalTxs",
        &[
            "crates/glassdb-trans/src/monitor/final_status.rs",
            "crates/glassdb-trans/src/monitor/local_history.rs",
            "crates/glassdb-trans/src/monitor/local_txs.rs",
            "crates/glassdb-trans/src/monitor/owner.rs",
        ],
        &[
            "TxRecordStore",
            "async",
            "await",
            "spawn",
            "Background",
            "ProtocolTiming",
        ],
    );
}

/// Returns the names that follow `crate::` in `line`.
fn crate_paths(line: &str) -> impl Iterator<Item = &str> {
    let is_ident = |c: char| c.is_alphanumeric() || c == '_';
    line.match_indices("crate::")
        .filter_map(move |(start, path)| {
            let name = &line[start + path.len()..];
            let end = name.find(|c| !is_ident(c)).unwrap_or(name.len());
            (!line[..start].ends_with(is_ident)).then_some(&name[..end])
        })
}

// It reads the paths that start with `crate::`, which is how the modules name
// each other.
#[test]
fn the_modules_of_glassdb_trans_have_no_import_cycle() {
    let root = Path::new("crates/glassdb-trans/src");
    let sources = production_sources(&["crates/glassdb-trans/src"]);
    let module = |source: &RustSource| {
        let path = source.path.strip_prefix(root).expect("a crate source");
        let top = Path::new(path.iter().next().expect("a file name"));
        top.file_stem().unwrap().to_str().unwrap().to_string()
    };
    let modules: BTreeSet<_> = sources.iter().map(module).collect();
    let mut imports = BTreeMap::new();
    let mut unknown = Vec::new();
    for source in &sources {
        let from = module(source);
        for (line_number, line) in code_lines(source) {
            for to in crate_paths(line) {
                if !modules.contains(to) {
                    unknown.push(format!("{}:{line_number}", source.path.display()));
                } else if to != from {
                    imports
                        .entry((from.clone(), to.to_string()))
                        .or_insert_with(|| format!("{}:{line_number}", source.path.display()));
                }
            }
        }
    }
    assert!(!imports.is_empty(), "the test found no import");
    assert_no_violations(
        unknown,
        "each `crate::` path in glassdb-trans names one top-level module, so \
         that this test sees each import",
    );
    // An import is on no cycle if its module has no user, or if the imported
    // module imports nothing. Without these imports, only the cycles and the
    // paths between them stay.
    loop {
        let users: BTreeSet<_> = imports.keys().map(|(from, _)| from.clone()).collect();
        let used: BTreeSet<_> = imports.keys().map(|(_, to)| to.clone()).collect();
        let before = imports.len();
        imports.retain(|(from, to), _| used.contains(from) && users.contains(to));
        if imports.len() == before {
            break;
        }
    }
    assert_no_violations(
        imports
            .iter()
            .map(|((from, to), place)| format!("{place}: `{from}` imports `{to}`"))
            .collect(),
        "the top-level modules of glassdb-trans import each other in a cycle \
         (docs/architecture.md, \"Separate policy from mechanism\")",
    );
}

#[test]
fn only_listed_backups_uses_the_backup_registry() {
    const USERS: &[&str] = &[
        "crates/glassdb-trans/src/listed_backups.rs",
        // Creates the store.
        "crates/glassdb-trans/src/engine.rs",
    ];
    let mut violations = Vec::new();
    for source in production_sources(&["crates/glassdb-trans/src"]) {
        if USERS.iter().any(|file| source.path == Path::new(file)) {
            continue;
        }
        for (line_number, line) in code_lines(&source) {
            if contains_word(line, "BackupRegistryStore") {
                violations.push(format!("{}:{line_number}", source.path.display()));
            }
        }
    }
    assert_no_violations(
        violations,
        "ListedBackups owns the backup registry (docs/architecture.md, \
         \"Separate policy from mechanism\")",
    );
}

fn assert_forbidden_names(component: &str, files: &[&str], forbidden: &[&str]) {
    let mut violations = Vec::new();
    for source in production_sources(&["crates/glassdb-trans/src"]) {
        if !files.iter().any(|file| source.path == Path::new(file)) {
            continue;
        }
        for (line_number, line) in code_lines(&source) {
            for name in forbidden.iter().filter(|name| contains_word(line, name)) {
                violations.push(format!(
                    "{}:{line_number} uses `{name}`",
                    source.path.display()
                ));
            }
        }
    }
    assert_no_violations(
        violations,
        &format!(
            "{component} uses a name from its \"Must not know\" column \
             (docs/architecture.md, \"Separate policy from mechanism\")"
        ),
    );
}

/// The `glassdb_storage` items that the public crate can use: settings and
/// reports that are part of its public API. Stores, nodes, locks, and
/// transaction records are not.
const PUBLIC_STORAGE_ITEMS: &[&str] = &[
    "CacheStats",
    "InlinePolicy",
    "InvalidNodeSizePolicy",
    "NodeSizePolicy",
    "NodeSizePolicyBuilder",
    "PersistentCacheConfig",
    "PersistentCacheMedia",
    "StorageError",
];

/// Simulation support of the public crate: the module file and its children.
/// It builds and inspects physical state on purpose.
const PUBLIC_SIMULATION_SUPPORT: [&str; 2] =
    ["crates/glassdb/src/sim.rs", "crates/glassdb/src/sim"];

/// Returns the items that the code at the start of `text` names after
/// `glassdb_storage::`: one path, or each path of a `{...}` group.
fn storage_items(text: &str) -> Vec<String> {
    let is_path = |c: char| c.is_alphanumeric() || c == '_' || c == ':' || c == '*';
    match text.strip_prefix('{') {
        Some(group) => group
            .split('}')
            .next()
            .unwrap_or_default()
            .split(',')
            .map(|item| item.trim().to_string())
            .filter(|item| !item.is_empty())
            .collect(),
        None => vec![text.chars().take_while(|c| is_path(*c)).collect()],
    }
}

#[test]
fn the_public_crate_uses_only_public_storage_items() {
    let mut violations = Vec::new();
    for source in production_sources(&["crates/glassdb/src"]) {
        if PUBLIC_SIMULATION_SUPPORT
            .iter()
            .any(|support| source.path.starts_with(support))
        {
            continue;
        }
        let lines = code_lines(&source);
        for (idx, (line_number, line)) in lines.iter().enumerate() {
            for (start, _) in line.match_indices("glassdb_storage") {
                // A group can span lines, so the items start at this line and
                // run on through the lines after it.
                let rest: String = std::iter::once(&line[start + "glassdb_storage".len()..])
                    .chain(lines[idx + 1..].iter().map(|(_, line)| *line))
                    .collect::<Vec<_>>()
                    .join(" ");
                let items = match rest.strip_prefix("::") {
                    Some(path) => storage_items(path.trim_start()),
                    None => vec![rest.trim().to_string()],
                };
                for item in items {
                    if !PUBLIC_STORAGE_ITEMS.contains(&item.as_str()) {
                        violations.push(format!(
                            "{}:{line_number} uses `glassdb_storage` item `{item}`",
                            source.path.display()
                        ));
                    }
                }
            }
        }
    }
    assert_no_violations(
        violations,
        "the public crate uses a storage item that is not part of its API; \
         no physical node, lock, or store crosses the boundary \
         (docs/architecture.md, \"Crates and boundaries\")",
    );
}

/// Reports whether `line` is an attribute that compiles its item only for
/// tests: `#[cfg(test)]`, or `#[cfg(all(...))]` with `test` in it.
fn is_test_only_attribute(line: &str) -> bool {
    line == "#[cfg(test)]"
        || line.starts_with("#[cfg(all(")
            && contains_word(line, "test")
            && !line.contains("not(test")
}

/// Reports whether `item` declares a module of tests: a module in its own
/// file, or an inline module named `tests` or `<name>_tests`.
fn is_test_module(item: &str) -> bool {
    let item = item.strip_prefix("pub(crate) ").unwrap_or(item);
    let Some(name) = item.strip_prefix("mod ") else {
        return false;
    };
    name.ends_with(';')
        || name
            .strip_suffix(" {")
            .is_some_and(|name| name == "tests" || name.ends_with("_tests"))
}

/// Returns the line numbers of the test-only attributes in `source` that are
/// not on a module of tests. Any other item gives the tests a way into
/// production code.
fn test_only_items(source: &RustSource) -> Vec<usize> {
    let lines: Vec<_> = source.text.lines().map(str::trim_start).collect();
    let mut items = Vec::new();
    for (idx, line) in lines.iter().enumerate() {
        if !is_test_only_attribute(line) {
            continue;
        }
        let item = lines[idx + 1..]
            .iter()
            .find(|line| !line.starts_with("#["))
            .unwrap_or(&"");
        if !is_test_module(item) {
            items.push(idx + 1);
        }
    }
    items
}

/// The kinds of a `#[cfg(test)]` item in production code
/// (docs/guides/change-standards.md, "Tests").
const TEST_ONLY_KINDS: &[&str] = &["// Probe: ", "// Fixture: "];

/// Reports whether a comment that starts with a kind from `TEST_ONLY_KINDS`
/// is above the attributes and the doc comments of the item at the 1-based
/// `line_number`.
fn names_test_only_kind(source: &RustSource, line_number: usize) -> bool {
    let is_comment = |line: &&str| line.starts_with("//") && !line.starts_with("///");
    let lines: Vec<_> = source.text.lines().take(line_number - 1).collect();
    let mut above = lines
        .iter()
        .map(|line| line.trim_start())
        .rev()
        .skip_while(|line| line.starts_with("#[") || line.starts_with("///"))
        .peekable();
    let mut first = None;
    while let Some(line) = above.next_if(is_comment) {
        first = Some(line);
    }
    first.is_some_and(|line| TEST_ONLY_KINDS.iter().any(|kind| line.starts_with(kind)))
}

#[test]
fn each_test_only_item_says_why() {
    let mut violations = Vec::new();
    for source in production_sources(&["crates"]) {
        for line_number in test_only_items(&source) {
            if !names_test_only_kind(&source, line_number) {
                violations.push(format!("{}:{line_number}", source.path.display()));
            }
        }
    }
    assert_no_violations(
        violations,
        "a test-only item in production code needs a `// Probe: <why no public \
         signal exists>` or `// Fixture: <what it sets up>` comment above it \
         (docs/guides/change-standards.md, \"Tests\")",
    );
}
