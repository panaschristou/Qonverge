use std::fs;
use std::path::{Path, PathBuf};

const IMPLEMENTATION_LINE_LIMIT: usize = 1_500;
const REVIEW_LINE_THRESHOLD: usize = 1_000;
const TEST_LINE_LIMIT: usize = 2_000;

const REVIEWED_COHESION_EXEMPTIONS: &[(&str, &str)] = &[
    ("ir/lowering/builder.rs", "one stateful lowering builder that owns a single validated construction transaction"),
    ("ir/lowering/source.rs", "one source-authority parser and validator with shared canonical metadata rules"),
    ("ir/template/program.rs", "one Program aggregate implementation whose methods enforce shared graph invariants"),
    ("qec/window.rs", "one exact QEC window state machine with inseparable lane and boundary invariants"),
    ("resource/arbiter.rs", "one resource-arbiter model facade after algorithms were extracted to child modules"),
    ("resource/route.rs", "one route authority and deterministic path-selection implementation"),
    ("scheduler/kernel/admission.rs", "one global admission pass with shared candidate population and tie-breaking state"),
    ("scheduler/kernel/mod.rs", "one canonical boundary-kernel facade coordinating phase ordering and atomic transition composition"),
    ("scheduler/state/invariants.rs", "one whole-state invariant audit whose value is a single cross-index proof"),
    ("scheduler/state/preflight/delta.rs", "one transition-delta preflight transaction with shared projected endpoints"),
    ("scheduler/state/preflight/resources.rs", "one resource preflight proof covering the atomic resource journal"),
    ("scheduler/state/preflight/structural.rs", "one structural-authority preflight proof across coupled exact indexes"),
    ("workload/structural/recurrence/store.rs", "one reversible recurrence authority store with mutually dependent indexes"),
];

fn rust_files(root: &Path, files: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(root).expect("engine_v2 source directory must be readable") {
        let path = entry
            .expect("engine_v2 directory entry must be readable")
            .path();
        if path.is_dir() {
            rust_files(&path, files);
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            files.push(path);
        }
    }
}

fn is_test_file(path: &Path) -> bool {
    fn is_test_name(name: &std::ffi::OsStr) -> bool {
        name.to_str().is_some_and(|name| {
            name == "tests" || name.ends_with("_tests") || name.ends_with("_cases")
        })
    }

    path.components()
        .any(|component| is_test_name(component.as_os_str()))
        || path.file_stem().is_some_and(is_test_name)
}

fn is_inside_central_test_tree(path: &Path, root: &Path) -> bool {
    path.strip_prefix(root)
        .ok()
        .and_then(|relative| relative.components().next())
        .is_some_and(|component| component.as_os_str() == "tests")
}

fn contains_inline_test_module(source: &str) -> bool {
    let mut test_cfg = false;

    for line in source.lines() {
        let line = line.trim();
        if line == "#[cfg(test)]" {
            test_cfg = true;
            continue;
        }
        if !test_cfg || line.is_empty() {
            continue;
        }
        if line.starts_with("#[") {
            continue;
        }
        if line.starts_with("mod ") && line.ends_with('{') {
            return true;
        }
        test_cfg = false;
    }

    false
}

#[test]
fn native_core_has_only_canonical_production_roots() {
    use std::collections::BTreeSet;
    use syn::{Item, Meta};

    let lib = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/lib.rs");
    let source = fs::read_to_string(lib).expect("lib.rs must be readable UTF-8");
    let parsed = syn::parse_file(&source).expect("lib.rs must parse as Rust");
    let roots = parsed
        .items
        .into_iter()
        .filter_map(|item| match item {
            Item::Mod(item)
                if !item.attrs.iter().any(|attribute| {
                    matches!(
                        &attribute.meta,
                        Meta::List(meta)
                            if meta.path.is_ident("cfg")
                                && meta.tokens.to_string().contains("test")
                    )
                }) =>
            {
                Some(item.ident.to_string())
            }
            _ => None,
        })
        .collect::<BTreeSet<_>>();

    assert_eq!(
        roots,
        BTreeSet::from([
            "api".to_string(),
            "engine_v2".to_string(),
            "ingress".to_string(),
        ]),
    );
}

#[test]
fn engine_v2_modules_respect_line_limits() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/engine_v2");
    let mut files = Vec::new();
    rust_files(&root, &mut files);
    files.sort();

    let violations = files
        .into_iter()
        .filter_map(|path| {
            let source = fs::read_to_string(&path).expect("Rust source must be readable UTF-8");
            let lines = source.lines().count();
            let limit = if is_test_file(&path) {
                TEST_LINE_LIMIT
            } else {
                IMPLEMENTATION_LINE_LIMIT
            };
            (lines > limit).then_some((path, lines, limit))
        })
        .collect::<Vec<_>>();

    assert!(
        violations.is_empty(),
        "oversized engine_v2 modules:\n{}",
        violations
            .iter()
            .map(|(path, lines, limit)| format!(
                "{}: {lines} lines exceeds {limit}",
                path.strip_prefix(&root).unwrap_or(path).display()
            ))
            .collect::<Vec<_>>()
            .join("\n")
    );
}

#[test]
fn engine_v2_large_owners_have_reviewed_exemptions() {
    use std::collections::{BTreeMap, BTreeSet};

    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/engine_v2");
    let exemptions = REVIEWED_COHESION_EXEMPTIONS
        .iter()
        .copied()
        .collect::<BTreeMap<_, _>>();
    assert_eq!(
        exemptions.len(),
        REVIEWED_COHESION_EXEMPTIONS.len(),
        "review-threshold exemptions must be unique"
    );
    assert!(
        exemptions.values().all(|reason| !reason.trim().is_empty()),
        "every review-threshold exemption needs a rationale"
    );

    let mut files = Vec::new();
    rust_files(&root, &mut files);
    files.sort();
    let oversized = files
        .into_iter()
        .filter(|path| !is_test_file(path))
        .filter_map(|path| {
            let source = fs::read_to_string(&path).expect("Rust source must be readable UTF-8");
            let lines = source.lines().count();
            (lines > REVIEW_LINE_THRESHOLD).then_some((path, lines))
        })
        .collect::<Vec<_>>();

    let mut used = BTreeSet::new();
    let mut unexpected = Vec::new();
    for (path, lines) in &oversized {
        let relative = path
            .strip_prefix(&root)
            .unwrap_or(path)
            .components()
            .map(|component| component.as_os_str().to_string_lossy())
            .collect::<Vec<_>>()
            .join("/");
        if exemptions.contains_key(relative.as_str()) {
            used.insert(relative);
        } else {
            unexpected.push((relative, *lines));
        }
    }

    let stale = exemptions
        .keys()
        .filter(|path| !used.contains(**path))
        .copied()
        .collect::<Vec<_>>();
    assert!(
        unexpected.is_empty() && stale.is_empty(),
        "engine_v2 review-threshold contract failed.\nUnreviewed owners:\n{}\nStale exemptions:\n{}",
        unexpected
            .iter()
            .map(|(path, lines)| format!("{path}: {lines} lines"))
            .collect::<Vec<_>>()
            .join("\n"),
        stale.join("\n")
    );
}

#[test]
fn engine_v2_test_sources_are_centralized() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/engine_v2");
    let tests_root = root.join("tests");
    assert!(
        tests_root.join("mod.rs").is_file(),
        "engine_v2 must expose one central tests module"
    );

    let mut files = Vec::new();
    rust_files(&root, &mut files);
    files.sort();

    let violations = files
        .into_iter()
        .filter(|path| !is_inside_central_test_tree(path, &root))
        .filter_map(|path| {
            let source = fs::read_to_string(&path).expect("Rust source must be readable UTF-8");
            let test_named = is_test_file(&path);
            let inline_module = contains_inline_test_module(&source);
            (test_named || inline_module).then_some((path, test_named, inline_module))
        })
        .collect::<Vec<_>>();

    assert!(
        violations.is_empty(),
        "engine_v2 test sources must live under src/engine_v2/tests:\n{}",
        violations
            .iter()
            .map(|(path, test_named, inline_module)| format!(
                "{}{}{}",
                path.strip_prefix(&root).unwrap_or(path).display(),
                if *test_named {
                    " [test-named path]"
                } else {
                    ""
                },
                if *inline_module {
                    " [inline test module]"
                } else {
                    ""
                }
            ))
            .collect::<Vec<_>>()
            .join("\n")
    );
}

#[test]
fn engine_v2_root_contains_only_canonical_domains() {
    const DOMAINS: &[&str] = &[
        "workload",
        "accounting",
        "foundation",
        "ir",
        "qec",
        "resource",
        "runtime",
        "scheduler",
        "tests",
    ];

    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/engine_v2");
    let mut violations = fs::read_dir(&root)
        .expect("engine_v2 source directory must be readable")
        .filter_map(|entry| {
            let path = entry.expect("engine_v2 entry must be readable").path();
            let name = path
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or_default();
            let allowed = if path.is_dir() {
                DOMAINS.contains(&name)
            } else {
                name == "mod.rs"
            };
            (!allowed).then_some(path)
        })
        .collect::<Vec<_>>();
    violations.sort();

    assert!(
        violations.is_empty(),
        "engine_v2 root contains non-domain owners:\n{}",
        violations
            .iter()
            .map(|path| path
                .strip_prefix(&root)
                .unwrap_or(path)
                .display()
                .to_string())
            .collect::<Vec<_>>()
            .join("\n")
    );
}
