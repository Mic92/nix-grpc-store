//! Content-addressed derivations through the build hook, which the client
//! builds into a store of its own with the experimental features they need:
//! in NIX_CONFIG, so that the hook gets them too.

use super::helpers::*;
use crate::harness::*;

const EXPR: &str = "/root/ca.nix";
const STORE: &str = "/root/ca-client";

/// `nix build` of ca.nix's `attr` for `tag` through the build hook. The
/// hook's machine supports `ca-derivations`, which nix requires of a
/// content-addressed derivation; an unplaceable build fails at once.
fn build_ca(attr: &str, tag: &str) -> Out {
    write_file(CLIENT, EXPR, include_str!("../ca.nix"));
    let sys = system();
    let builders = format!(
        "{}&system={sys}&restart-grace=5 {sys} - 4 1 ca-derivations",
        envoy()
    );
    run_t(
        CLIENT,
        &[
            "env",
            "NIX_CONFIG=extra-experimental-features = ca-derivations dynamic-derivations impure-derivations",
            "nix",
            "build",
            "-L",
            "--print-out-paths",
            "--no-link",
            "--store",
            STORE,
            "--max-jobs",
            "0",
            "--builders",
            &builders,
            "-f",
            EXPR,
            attr,
            "--argstr",
            "tag",
            tag,
        ],
        300,
    )
}

/// The output path STORE has a realisation for, of ca.nix's `attr` for
/// `tag`. Nothing is built for this: a missing one fails.
fn realised(attr: &str, tag: &str) -> String {
    let info = succeed(
        CLIENT,
        &[
            "env",
            "NIX_CONFIG=extra-experimental-features = ca-derivations",
            "nix",
            "store",
            "build-trace",
            "info",
            "--store",
            STORE,
            "-f",
            EXPR,
            attr,
            "--argstr",
            "tag",
            tag,
        ],
    );
    info.split_whitespace().last().unwrap_or_default().to_string()
}

fn content(path: &str) -> String {
    succeed(CLIENT, &["nix", "store", "cat", "--store", STORE, path])
        .trim()
        .to_string()
}

/// The client resolves `b`, on the floating `a`, and the farm builds both;
/// the client's store records the realisations of both.
#[test]
fn a_floating_derivation_on_another_is_resolved_by_the_client() {
    farm_ready();
    // The farm's own planner needs output paths before the build.
    write_file(CLIENT, EXPR, include_str!("../ca.nix"));
    let planned = run_t(
        CLIENT,
        &[
            "env",
            "NIX_CONFIG=extra-experimental-features = ca-derivations",
            "nix",
            "build",
            "--store",
            &envoy(),
            "--eval-store",
            STORE,
            "-f",
            EXPR,
            "a",
            "--argstr",
            "tag",
            "planned",
        ],
        300,
    );
    assert_ne!(planned.code, 0, "{}", planned.combined());
    assert!(
        planned
            .combined()
            .contains("needs statically known input and output paths"),
        "{}",
        planned.combined()
    );

    let o = build_ca("b", "fb");
    assert_eq!(o.code, 0, "{}", o.combined());
    let out = o.stdout.trim();
    assert_eq!(content(out), "b-a-fb");
    assert_eq!(realised("b", "fb"), out);
    assert_eq!(content(&realised("a", "fb")), "a-fb");
}

/// The farm builds the floating, text-hashed producer, the floating
/// derivation it outputs, and the derivation that reads that one's output,
/// each resolved by the client.
#[test]
fn a_dynamic_derivation_is_built_on_the_farm() {
    farm_ready();
    let o = build_ca("dynamic", "dyn");
    assert_eq!(o.code, 0, "{}", o.combined());
    let out = succeed(
        CLIENT,
        &["nix", "store", "cat", "--store", STORE, o.stdout.trim()],
    );
    assert_eq!(out.trim(), "dynamic-inner-dyn");
}

/// A builder offers its `system-features` and those its experimental
/// features add: farm.nix's enable ca-derivations, dynamic-derivations and
/// recursive-nix.
#[test]
fn build_info_shows_the_features_a_builder_offers() {
    farm_ready();
    for w in WORKERS {
        let set = succeed(w, &["nix", "config", "show", "system-features"]);
        let mut set = set.split_whitespace().collect::<Vec<_>>();
        set.extend(["builder-rpc-v0", "ca-derivations", "recursive-nix"]);
        set.sort_unstable();
        set.dedup();
        let label = format!(r#"features="{}""#, set.join(","));
        let metrics = worker_metrics(w);
        assert!(
            metrics
                .iter()
                .any(|l| l.starts_with("nix_grpc_build_info{") && l.contains(&label)),
            "{} lacks {label}: {metrics:?}",
            w.0
        );
    }
}

/// nix requires ca-derivations of an impure derivation too, which the
/// hook's machine supports. Builders would turn it down, so the hook
/// refuses it.
#[test]
fn the_hook_refuses_an_impure_derivation() {
    farm_ready();
    let o = build_ca("impure", "impure");
    let out = o.combined();
    assert_ne!(o.code, 0, "{out}");
    assert!(
        out.contains("the farm does not build impure derivations"),
        "{out}"
    );
}

/// A build that requires recursive-nix, which these builders offer for
/// their recursive-nix experimental feature, is placed on one and built.
/// Placement only: the job does not call nix.
#[test]
fn a_build_that_requires_recursive_nix_is_placed() {
    farm_ready();
    let top = build(
        &envoy(),
        "recursive",
        &["--arg", "features", r#"["recursive-nix"]"#],
    );
    assert!(!holders(&top).is_empty(), "{top}");
}
