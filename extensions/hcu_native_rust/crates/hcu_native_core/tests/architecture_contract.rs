use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};

use syn::visit::Visit;
use syn::{Item, UseTree, Visibility};

const CANONICAL_DOMAINS: &[&str] = &[
    "accounting",
    "foundation",
    "ir",
    "qec",
    "resource",
    "runtime",
    "scheduler",
    "workload",
];

// These allowances freeze pre-hardening violations by rule and exact owner.
// Migration is complete. Keep this list empty; any future exception requires an
// explicit architecture-policy change rather than an inline test workaround.
const TEMPORARY_RULE_ALLOWANCES: &[(&str, &str)] = &[];

// Each value is the reviewed ceiling for `pub` and `pub(crate)` syntax at every
// level, including fields and associated items. Tightening visibility is always
// accepted; adding visibility requires architecture review.
const MODULE_VISIBILITY_CEILINGS: &[(&str, usize)] = &[
    ("accounting/delta.rs", 2),
    ("accounting/ledger.rs", 1),
    ("accounting/mod.rs", 6),
    ("accounting/summary.rs", 3),
    ("accounting/trace.rs", 10),
    ("accounting/trace/model.rs", 4),
    ("accounting/trace/projection.rs", 4),
    ("accounting/trace/query.rs", 3),
    ("accounting/trace/sink.rs", 4),
    ("accounting/trace/sink/off.rs", 1),
    ("accounting/trace/structural.rs", 6),
    ("foundation/error.rs", 4),
    ("foundation/ids.rs", 6),
    ("foundation/limits.rs", 4),
    ("foundation/mod.rs", 17),
    ("foundation/parallel.rs", 2),
    ("foundation/queue.rs", 4),
    ("foundation/rng.rs", 9),
    ("foundation/status.rs", 1),
    ("foundation/time.rs", 3),
    ("foundation/timeline.rs", 6),
    ("foundation/timeline/topology.rs", 3),
    ("ir/cursor.rs", 9),
    ("ir/cursor/structural.rs", 3),
    ("ir/instance.rs", 2),
    ("ir/lowering.rs", 7),
    ("ir/lowering/arrival.rs", 9),
    ("ir/lowering/builder.rs", 1),
    ("ir/lowering/cutting_model.rs", 3),
    ("ir/lowering/expansion/compilation.rs", 3),
    ("ir/lowering/expansion/cutting.rs", 2),
    ("ir/lowering/expansion/qem.rs", 3),
    ("ir/lowering/expansion/quality.rs", 1),
    ("ir/lowering/model.rs", 2),
    ("ir/lowering/planning.rs", 5),
    ("ir/lowering/profile.rs", 5),
    ("ir/lowering/source.rs", 12),
    ("ir/mod.rs", 8),
    ("ir/stages.rs", 2),
    ("ir/structural/behavior.rs", 2),
    ("ir/structural/binding.rs", 2),
    ("ir/structural/descriptor.rs", 3),
    ("ir/structural/fallback.rs", 1),
    ("ir/structural/key.rs", 1),
    ("ir/structural/mod.rs", 12),
    ("ir/template.rs", 4),
    ("ir/template/control.rs", 22),
    ("ir/template/operation.rs", 5),
    ("ir/template/program.rs", 1),
    ("mod.rs", 45),
    ("qec/fault.rs", 9),
    ("qec/grounding.rs", 1),
    ("qec/interval.rs", 3),
    ("qec/mod.rs", 8),
    ("qec/ownership.rs", 4),
    ("qec/params.rs", 6),
    ("qec/process.rs", 8),
    ("qec/profile.rs", 5),
    ("qec/retry.rs", 3),
    ("qec/routing.rs", 1),
    ("qec/window.rs", 9),
    ("resource/arbiter.rs", 14),
    ("resource/batch.rs", 19),
    ("resource/buffer.rs", 3),
    ("resource/classification.rs", 2),
    ("resource/demand.rs", 6),
    ("resource/divisible.rs", 10),
    ("resource/divisible/rate.rs", 2),
    ("resource/divisible/server.rs", 4),
    ("resource/exclusive.rs", 1),
    ("resource/lock.rs", 1),
    ("resource/mod.rs", 22),
    ("resource/operation.rs", 6),
    ("resource/operation/bundle.rs", 1),
    ("resource/ownership.rs", 1),
    ("resource/partitioned.rs", 2),
    ("resource/preemptive.rs", 6),
    ("resource/replicated.rs", 1),
    ("resource/route.rs", 9),
    ("runtime/archive.rs", 5),
    ("runtime/mod.rs", 5),
    ("runtime/observation.rs", 3),
    ("runtime/session.rs", 2),
    ("runtime/session/model.rs", 1),
    ("scheduler/delta.rs", 25),
    ("scheduler/diagnostics.rs", 1),
    ("scheduler/event.rs", 8),
    ("scheduler/executor/dense.rs", 8),
    ("scheduler/executor/effect.rs", 17),
    ("scheduler/executor/interner.rs", 3),
    ("scheduler/executor/lowering.rs", 7),
    ("scheduler/executor/mod.rs", 11),
    ("scheduler/executor/proof.rs", 2),
    ("scheduler/executor/scratch.rs", 1),
    ("scheduler/executor/shape.rs", 5),
    ("scheduler/executor/slot.rs", 3),
    ("scheduler/executor/validator.rs", 3),
    ("scheduler/executor/validator/batch.rs", 1),
    ("scheduler/executor/validator/dense.rs", 1),
    ("scheduler/kernel/mod.rs", 3),
    ("scheduler/mod.rs", 19),
    ("scheduler/policy.rs", 12),
    ("scheduler/state/batch_provenance.rs", 7),
    ("scheduler/state/indexes.rs", 7),
    ("scheduler/state/mod.rs", 12),
    ("scheduler/state/model.rs", 5),
    ("scheduler/state/queue_identity.rs", 4),
    ("scheduler/state/stores.rs", 11),
    ("workload/mod.rs", 1),
    ("workload/structural/behavior_partition.rs", 2),
    ("workload/structural/completion_locus.rs", 5),
    ("workload/structural/contracts.rs", 7),
    ("workload/structural/family/mod.rs", 13),
    ("workload/structural/family/preflight.rs", 5),
    ("workload/structural/formula/mod.rs", 9),
    ("workload/structural/mod.rs", 11),
    ("workload/structural/recurrence/mod.rs", 37),
    ("workload/structural/recurrence/ready.rs", 1),
    ("workload/structural/recurrence/store.rs", 1),
    ("workload/structural/resource_behavior.rs", 7),
    ("workload/structural/sticky_binding.rs", 5),
];

const VISIBILITY_CEILINGS: &[(&str, usize)] = &[
    ("accounting/delta.rs", 22),
    ("accounting/ledger.rs", 21),
    ("accounting/mod.rs", 6),
    ("accounting/summary.rs", 11),
    ("accounting/trace/model.rs", 54),
    ("accounting/trace/projection.rs", 58),
    ("accounting/trace/query.rs", 23),
    ("accounting/trace/sink/off.rs", 1),
    ("accounting/trace/sink.rs", 19),
    ("accounting/trace/structural/compact.rs", 4),
    ("accounting/trace/structural/digest.rs", 8),
    ("accounting/trace/structural/formula.rs", 3),
    ("accounting/trace/structural/range.rs", 6),
    ("accounting/trace/structural.rs", 6),
    ("accounting/trace.rs", 10),
    ("foundation/error.rs", 9),
    ("foundation/ids.rs", 35),
    ("foundation/limits.rs", 29),
    ("foundation/mod.rs", 17),
    ("foundation/parallel.rs", 5),
    ("foundation/queue.rs", 19),
    ("foundation/rng.rs", 36),
    ("foundation/status.rs", 2),
    ("foundation/time.rs", 20),
    ("foundation/timeline/topology.rs", 14),
    ("foundation/timeline.rs", 21),
    ("ir/cursor/materialize/decision.rs", 11),
    ("ir/cursor/materialize/execution.rs", 2),
    ("ir/cursor/materialize/family.rs", 4),
    ("ir/cursor/materialize/progress.rs", 2),
    ("ir/cursor/materialize.rs", 4),
    ("ir/cursor/retry.rs", 3),
    ("ir/cursor/signature.rs", 4),
    ("ir/cursor/structural.rs", 3),
    ("ir/cursor.rs", 23),
    ("ir/instance.rs", 11),
    ("ir/lowering/arrival.rs", 28),
    ("ir/lowering/builder.rs", 1),
    ("ir/lowering/cutting_model.rs", 14),
    ("ir/lowering/expansion/compilation.rs", 4),
    ("ir/lowering/expansion/cutting.rs", 2),
    ("ir/lowering/expansion/qem.rs", 6),
    ("ir/lowering/expansion/quality.rs", 1),
    ("ir/lowering/model.rs", 18),
    ("ir/lowering/planning.rs", 26),
    ("ir/lowering/profile.rs", 42),
    ("ir/lowering/source.rs", 91),
    ("ir/lowering.rs", 7),
    ("ir/mod.rs", 8),
    ("ir/qec/mod.rs", 13),
    ("ir/stages.rs", 8),
    ("ir/structural/behavior.rs", 11),
    ("ir/structural/binding.rs", 8),
    ("ir/structural/descriptor.rs", 26),
    ("ir/structural/fallback.rs", 3),
    ("ir/structural/key.rs", 7),
    ("ir/structural/mod.rs", 60),
    ("ir/template/control.rs", 79),
    ("ir/template/operation.rs", 44),
    ("ir/template/program.rs", 41),
    ("ir/template.rs", 4),
    ("mod.rs", 45),
    ("qec/fault.rs", 52),
    ("qec/grounding.rs", 3),
    ("qec/interval.rs", 9),
    ("qec/mod.rs", 8),
    ("qec/ownership.rs", 31),
    ("qec/params.rs", 72),
    ("qec/process/edit.rs", 1),
    ("qec/process/lanes.rs", 1),
    ("qec/process/state.rs", 12),
    ("qec/process/store.rs", 16),
    ("qec/process.rs", 50),
    ("qec/profile.rs", 41),
    ("qec/retry.rs", 13),
    ("qec/routing.rs", 4),
    ("qec/window.rs", 83),
    ("resource/arbiter/buffer_claim.rs", 1),
    ("resource/arbiter/cancellation.rs", 2),
    ("resource/arbiter/catalog.rs", 25),
    ("resource/arbiter/placement.rs", 18),
    ("resource/arbiter/preemption.rs", 14),
    ("resource/arbiter/query.rs", 35),
    ("resource/arbiter/service/batch.rs", 22),
    ("resource/arbiter/service/execution.rs", 3),
    ("resource/arbiter/service/test_support.rs", 14),
    ("resource/arbiter/service/timeout.rs", 9),
    ("resource/arbiter/topology.rs", 2),
    ("resource/arbiter/validation.rs", 1),
    ("resource/arbiter.rs", 47),
    ("resource/batch/planning.rs", 5),
    ("resource/batch.rs", 87),
    ("resource/buffer.rs", 8),
    ("resource/classification.rs", 3),
    ("resource/demand.rs", 62),
    ("resource/divisible/rate.rs", 24),
    ("resource/divisible/server.rs", 7),
    ("resource/divisible.rs", 25),
    ("resource/exclusive.rs", 4),
    ("resource/lock.rs", 3),
    ("resource/mod.rs", 22),
    ("resource/operation/bundle.rs", 54),
    ("resource/operation.rs", 32),
    ("resource/ownership.rs", 7),
    ("resource/partitioned.rs", 8),
    ("resource/preemptive.rs", 16),
    ("resource/replicated.rs", 5),
    ("resource/route.rs", 33),
    ("runtime/archive.rs", 30),
    ("runtime/mod.rs", 5),
    ("runtime/observation.rs", 7),
    ("runtime/session/archive.rs", 2),
    ("runtime/session/model.rs", 5),
    ("runtime/session.rs", 16),
    ("scheduler/bootstrap.rs", 2),
    ("scheduler/delta/merge.rs", 11),
    ("scheduler/delta/structural.rs", 2),
    ("scheduler/delta.rs", 137),
    ("scheduler/diagnostics.rs", 8),
    ("scheduler/event.rs", 47),
    ("scheduler/executor/dense.rs", 57),
    ("scheduler/executor/effect.rs", 27),
    ("scheduler/executor/interner.rs", 21),
    ("scheduler/executor/lowering.rs", 7),
    ("scheduler/executor/mod.rs", 11),
    ("scheduler/executor/proof.rs", 4),
    ("scheduler/executor/scratch.rs", 1),
    ("scheduler/executor/shape.rs", 22),
    ("scheduler/executor/slot.rs", 10),
    ("scheduler/executor/validator/batch.rs", 1),
    ("scheduler/executor/validator/dense.rs", 1),
    ("scheduler/executor/validator.rs", 3),
    ("scheduler/kernel/admission.rs", 10),
    ("scheduler/kernel/mod.rs", 21),
    ("scheduler/mod.rs", 19),
    ("scheduler/policy.rs", 55),
    ("scheduler/state/batch_provenance.rs", 49),
    ("scheduler/state/binding.rs", 1),
    ("scheduler/state/commit.rs", 1),
    ("scheduler/state/executable.rs", 3),
    ("scheduler/state/indexes.rs", 7),
    ("scheduler/state/invariants.rs", 1),
    ("scheduler/state/lookup.rs", 10),
    ("scheduler/state/mod.rs", 22),
    ("scheduler/state/model.rs", 87),
    ("scheduler/state/preflight/resources.rs", 1),
    ("scheduler/state/projection.rs", 2),
    ("scheduler/state/queue_identity.rs", 20),
    ("scheduler/state/runtime.rs", 29),
    ("scheduler/state/signature.rs", 2),
    ("scheduler/state/snapshot.rs", 1),
    ("scheduler/state/stores.rs", 26),
    ("workload/mod.rs", 1),
    ("workload/structural/behavior_partition.rs", 11),
    ("workload/structural/completion_locus.rs", 19),
    ("workload/structural/contracts.rs", 13),
    ("workload/structural/family/fallback.rs", 25),
    ("workload/structural/family/mod.rs", 58),
    ("workload/structural/family/preflight.rs", 6),
    ("workload/structural/family/store.rs", 30),
    ("workload/structural/formula/mod.rs", 57),
    ("workload/structural/mod.rs", 11),
    ("workload/structural/recurrence/completion.rs", 15),
    ("workload/structural/recurrence/edits.rs", 16),
    ("workload/structural/recurrence/lifecycle.rs", 15),
    ("workload/structural/recurrence/mod.rs", 74),
    ("workload/structural/recurrence/planning.rs", 26),
    ("workload/structural/recurrence/ready.rs", 20),
    ("workload/structural/recurrence/retirement.rs", 15),
    ("workload/structural/recurrence/state.rs", 24),
    ("workload/structural/recurrence/store.rs", 20),
    ("workload/structural/recurrence/witness.rs", 40),
    ("workload/structural/resource_behavior.rs", 30),
    ("workload/structural/sticky_binding.rs", 22),
];

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct Violation {
    rule: &'static str,
    file: String,
    detail: String,
}

impl Violation {
    fn new(rule: &'static str, file: &str, detail: impl Into<String>) -> Self {
        Self {
            rule,
            file: file.to_owned(),
            detail: detail.into(),
        }
    }
}

impl fmt::Display for Violation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}: {}", self.file, self.rule, self.detail)
    }
}

fn engine_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("src/engine_v2")
}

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

fn is_production_file(relative: &Path) -> bool {
    !relative
        .components()
        .any(|component| component.as_os_str() == "tests")
}

fn relative_name(path: &Path) -> String {
    path.components()
        .map(|component| component.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/")
}

fn module_segments(relative: &Path) -> Vec<String> {
    let mut segments = relative
        .components()
        .map(|component| component.as_os_str().to_string_lossy().into_owned())
        .collect::<Vec<_>>();
    let file = segments
        .pop()
        .expect("Rust source path must have a file name");
    if file != "mod.rs" {
        segments.push(file.trim_end_matches(".rs").to_owned());
    }
    segments
}

fn source_domain(relative: &Path) -> Option<&str> {
    relative
        .components()
        .next()
        .and_then(|component| component.as_os_str().to_str())
        .filter(|candidate| CANONICAL_DOMAINS.contains(candidate))
}

fn flatten_use_tree(tree: &UseTree, prefix: &mut Vec<String>, paths: &mut Vec<Vec<String>>) {
    match tree {
        UseTree::Path(path) => {
            prefix.push(path.ident.to_string());
            flatten_use_tree(&path.tree, prefix, paths);
            prefix.pop();
        }
        UseTree::Name(name) => {
            prefix.push(name.ident.to_string());
            paths.push(prefix.clone());
            prefix.pop();
        }
        UseTree::Rename(rename) => {
            prefix.push(rename.ident.to_string());
            paths.push(prefix.clone());
            prefix.pop();
        }
        UseTree::Glob(_) => {
            prefix.push("*".to_owned());
            paths.push(prefix.clone());
            prefix.pop();
        }
        UseTree::Group(group) => {
            for item in &group.items {
                flatten_use_tree(item, prefix, paths);
            }
        }
    }
}

fn import_paths(parsed: &syn::File) -> Vec<Vec<String>> {
    fn collect(items: &[Item], paths: &mut Vec<Vec<String>>) {
        for item in items {
            match item {
                Item::Use(item_use) => {
                    flatten_use_tree(&item_use.tree, &mut Vec::new(), paths);
                }
                Item::Mod(item_mod) => {
                    if let Some((_, nested)) = &item_mod.content {
                        collect(nested, paths);
                    }
                }
                _ => {}
            }
        }
    }

    let mut paths = Vec::new();
    collect(&parsed.items, &mut paths);
    paths
}

fn resolve_engine_path(relative: &Path, import: &[String]) -> Option<Vec<String>> {
    if import.starts_with(&["crate".to_owned(), "engine_v2".to_owned()]) {
        return Some(import[2..].to_vec());
    }

    if import
        .first()
        .is_some_and(|part| part == "super" || part == "self")
    {
        let mut resolved = module_segments(relative);
        let mut index = 0;
        while import.get(index).is_some_and(|part| part == "super") {
            resolved.pop();
            index += 1;
        }
        if import.get(index).is_some_and(|part| part == "self") {
            index += 1;
        }
        resolved.extend_from_slice(&import[index..]);
        return Some(resolved);
    }

    None
}

fn edge_is_allowed(source: &str, target: &str, resolved: &[String]) -> bool {
    if source == target {
        return true;
    }

    let lower_domains: &[&str] = match source {
        "foundation" => &[],
        "resource" => &["foundation"],
        "qec" => &["foundation", "resource"],
        "ir" => &["foundation", "resource", "qec"],
        "accounting" => &["foundation", "resource", "qec", "ir"],
        "scheduler" => &[
            "foundation",
            "resource",
            "qec",
            "ir",
            "accounting",
            "workload",
        ],
        "workload" => &[
            "foundation",
            "resource",
            "qec",
            "ir",
            "accounting",
            "scheduler",
        ],
        "runtime" => &[
            "foundation",
            "resource",
            "qec",
            "ir",
            "accounting",
            "scheduler",
            "workload",
        ],
        _ => &[],
    };
    if !lower_domains.contains(&target) {
        return false;
    }

    // Workload code may inspect scheduler contracts but cannot invoke the
    // scheduler kernel. The kernel remains the sole composer.
    !(source == "workload"
        && target == "scheduler"
        && resolved.get(1).is_some_and(|part| part == "kernel"))
}

fn path_text(parts: &[String]) -> String {
    parts.join("::")
}

fn visibility_is_cross_domain(visibility: &Visibility) -> bool {
    match visibility {
        Visibility::Public(_) => true,
        Visibility::Restricted(restricted) => {
            let parts = restricted
                .path
                .segments
                .iter()
                .map(|segment| segment.ident.to_string())
                .collect::<Vec<_>>();
            parts == ["crate"]
        }
        Visibility::Inherited => false,
    }
}

fn public_declaration_count(parsed: &syn::File) -> usize {
    #[derive(Default)]
    struct Counter {
        expanded: usize,
    }

    impl<'ast> Visit<'ast> for Counter {
        fn visit_visibility(&mut self, visibility: &'ast Visibility) {
            if visibility_is_cross_domain(visibility) {
                self.expanded += 1;
            }
            syn::visit::visit_visibility(self, visibility);
        }
    }

    let mut counter = Counter::default();
    counter.visit_file(parsed);
    counter.expanded
}

fn module_public_declaration_count(parsed: &syn::File) -> usize {
    parsed
        .items
        .iter()
        .filter_map(|item| match item {
            Item::Const(item) => Some(&item.vis),
            Item::Enum(item) => Some(&item.vis),
            Item::ExternCrate(item) => Some(&item.vis),
            Item::Fn(item) => Some(&item.vis),
            Item::Mod(item) => Some(&item.vis),
            Item::Static(item) => Some(&item.vis),
            Item::Struct(item) => Some(&item.vis),
            Item::Trait(item) => Some(&item.vis),
            Item::TraitAlias(item) => Some(&item.vis),
            Item::Type(item) => Some(&item.vis),
            Item::Union(item) => Some(&item.vis),
            Item::Use(item) => Some(&item.vis),
            _ => None,
        })
        .filter(|visibility| visibility_is_cross_domain(visibility))
        .count()
}

fn analyze_source(relative: &Path, source: &str) -> Vec<Violation> {
    let file = relative_name(relative);
    let parsed = syn::parse_file(source)
        .unwrap_or_else(|error| panic!("{file}: Rust syntax must parse: {error}"));
    let domain = source_domain(relative);
    let mut violations = Vec::new();

    for import in import_paths(&parsed) {
        let text = path_text(&import);
        if import.last().is_some_and(|part| part == "*") {
            violations.push(Violation::new(
                "rust.glob_import",
                &file,
                format!("production import `{text}` must name explicit contracts"),
            ));
        }

        if import.len() >= 2
            && import[0] == "crate"
            && ["compat", "engine", "model", "policies"].contains(&import[1].as_str())
        {
            violations.push(Violation::new(
                "rust.compatibility_dependency",
                &file,
                format!("canonical code imports compatibility path `{text}`"),
            ));
        }

        if import.len() >= 3
            && import[0] == "crate"
            && import[1] == "engine_v2"
            && !CANONICAL_DOMAINS.contains(&import[2].as_str())
            && import[2] != "*"
        {
            violations.push(Violation::new(
                "rust.root_facade_dependency",
                &file,
                format!("canonical code imports flattened v2 facade `{text}`"),
            ));
        }

        let Some(source) = domain else {
            continue;
        };
        let Some(resolved) = resolve_engine_path(relative, &import) else {
            continue;
        };
        let Some(target) = resolved
            .first()
            .map(String::as_str)
            .filter(|target| CANONICAL_DOMAINS.contains(target))
        else {
            continue;
        };
        if !edge_is_allowed(source, target, &resolved) {
            violations.push(Violation::new(
                "rust.domain_dependency",
                &file,
                format!("forbidden domain edge `{source} -> {target}` via `{text}`"),
            ));
        }
    }

    let expanded = public_declaration_count(&parsed);
    let ceiling = VISIBILITY_CEILINGS
        .iter()
        .find_map(|(path, ceiling)| (*path == file).then_some(*ceiling))
        .unwrap_or(0);
    if expanded > ceiling {
        violations.push(Violation::new(
            "rust.visibility_expansion",
            &file,
            format!("{expanded} public declarations exceed reviewed ceiling {ceiling}"),
        ));
    }

    let module_expanded = module_public_declaration_count(&parsed);
    let module_ceiling = MODULE_VISIBILITY_CEILINGS
        .iter()
        .find_map(|(path, ceiling)| (*path == file).then_some(*ceiling))
        .unwrap_or(0);
    if module_expanded > module_ceiling {
        violations.push(Violation::new(
            "rust.module_visibility_expansion",
            &file,
            format!(
                "{module_expanded} module-level public declarations exceed reviewed ceiling {module_ceiling}"
            ),
        ));
    }

    violations.sort();
    violations.dedup();
    violations
}

fn repository_violations() -> Vec<Violation> {
    let root = engine_root();
    let mut files = Vec::new();
    rust_files(&root, &mut files);
    files.sort();

    files
        .into_iter()
        .filter_map(|path| {
            let relative = path
                .strip_prefix(&root)
                .expect("engine source must remain below engine_v2")
                .to_owned();
            is_production_file(&relative).then_some((path, relative))
        })
        .flat_map(|(path, relative)| {
            let source = fs::read_to_string(&path).expect("Rust source must be readable UTF-8");
            analyze_source(&relative, &source)
        })
        .collect()
}

#[test]
fn parser_reports_representative_import_and_visibility_violations() {
    let source = r#"
use super::*;
use crate::ingress::simulate_once_from_json;
use crate::engine_v2::SchedulerState;
use crate::engine::sim::simulate_once;
use crate::engine_v2::scheduler::Kernel;
pub(crate) struct LeakedContract;
"#;
    let violations = analyze_source(Path::new("resource/example.rs"), source);
    let rendered = violations
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>();

    assert!(rendered.iter().any(|line| {
        line == "resource/example.rs: rust.glob_import: production import `super::*` must name explicit contracts"
    }));
    assert!(rendered.iter().any(|line| {
        line == "resource/example.rs: rust.root_facade_dependency: canonical code imports flattened v2 facade `crate::engine_v2::SchedulerState`"
    }));
    assert!(rendered.iter().any(|line| {
        line == "resource/example.rs: rust.compatibility_dependency: canonical code imports compatibility path `crate::engine::sim::simulate_once`"
    }));
    assert!(rendered.iter().any(|line| {
        line == "resource/example.rs: rust.domain_dependency: forbidden domain edge `resource -> scheduler` via `crate::engine_v2::scheduler::Kernel`"
    }));
    assert!(rendered.iter().any(|line| {
        line == "resource/example.rs: rust.visibility_expansion: 1 public declarations exceed reviewed ceiling 0"
    }));
    assert!(!rendered
        .iter()
        .any(|line| line.contains("crate::ingress::simulate_once_from_json")));
}

#[test]
fn accounting_accepts_lower_domains_and_rejects_workload_internals() {
    let contract = analyze_source(
        Path::new("accounting/example.rs"),
        "use crate::engine_v2::foundation::Tick;",
    );
    assert!(!contract
        .iter()
        .any(|violation| violation.rule == "rust.domain_dependency"));

    let facade = analyze_source(
        Path::new("accounting/example.rs"),
        "use crate::engine_v2::workload::structural::StructuralFamilyStore;",
    );
    assert!(facade
        .iter()
        .any(|violation| violation.rule == "rust.domain_dependency"));
}

#[test]
fn repository_obeys_rust_dependency_and_visibility_contract() {
    let violations = repository_violations();
    let allowances = TEMPORARY_RULE_ALLOWANCES
        .iter()
        .copied()
        .collect::<BTreeSet<_>>();
    assert_eq!(
        allowances.len(),
        TEMPORARY_RULE_ALLOWANCES.len(),
        "temporary Rust architecture allowances must be unique"
    );

    let mut used = BTreeSet::new();
    let mut unexpected = Vec::new();
    for violation in &violations {
        let key = (violation.rule, violation.file.as_str());
        if allowances.contains(&key) {
            used.insert(key);
        } else {
            unexpected.push(violation);
        }
    }

    let stale = allowances.difference(&used).copied().collect::<Vec<_>>();
    assert!(
        unexpected.is_empty() && stale.is_empty(),
        "Rust architecture contract failed.\nUnexpected violations:\n{}\nStale allowances:\n{}",
        unexpected
            .iter()
            .map(|violation| violation.to_string())
            .collect::<Vec<_>>()
            .join("\n"),
        stale
            .iter()
            .map(|(rule, file)| format!("{file}: {rule}"))
            .collect::<Vec<_>>()
            .join("\n")
    );
}

#[test]
fn architecture_manifests_are_sorted_and_unique() {
    let allowances = TEMPORARY_RULE_ALLOWANCES
        .iter()
        .copied()
        .collect::<BTreeSet<_>>();
    assert_eq!(allowances.len(), TEMPORARY_RULE_ALLOWANCES.len());

    let ceilings = VISIBILITY_CEILINGS
        .iter()
        .copied()
        .collect::<BTreeMap<_, _>>();
    assert_eq!(ceilings.len(), VISIBILITY_CEILINGS.len());
    let module_ceilings = MODULE_VISIBILITY_CEILINGS
        .iter()
        .copied()
        .collect::<BTreeMap<_, _>>();
    assert_eq!(module_ceilings.len(), MODULE_VISIBILITY_CEILINGS.len());
    assert!(TEMPORARY_RULE_ALLOWANCES
        .windows(2)
        .all(|pair| pair[0] < pair[1]));
    let unsorted_module_visibility = MODULE_VISIBILITY_CEILINGS
        .windows(2)
        .find(|pair| pair[0] >= pair[1]);
    assert!(
        unsorted_module_visibility.is_none(),
        "module visibility ceilings must be sorted; offending pair: {unsorted_module_visibility:?}"
    );
    let unsorted_visibility = VISIBILITY_CEILINGS
        .windows(2)
        .find(|pair| Path::new(pair[0].0) >= Path::new(pair[1].0));
    assert!(
        unsorted_visibility.is_none(),
        "visibility ceilings must be path-sorted; offending pair: {unsorted_visibility:?}"
    );
}
