//! Floating content-addressed derivations through the build hook. The
//! client builds into a store of its own, so that the hook runs in `nix
//! build` and gets the experimental features from NIX_CONFIG.

use super::helpers::*;
use crate::harness::*;

/// The farm builds the floating `a` and `b`, which reads `a`'s output; the
/// client resolves `b` with the realisation of `a` the hook recorded.
#[test]
fn a_floating_derivation_and_one_that_reads_it_build_through_the_hook() {
    farm_ready();
    let tag = "fb";
    let expr = "/root/ca.nix";
    let store = "/root/ca-client";
    write_file(CLIENT, expr, include_str!("../ca.nix"));
    let sys = system();
    // Nix requires ca-derivations of a floating derivation's machine.
    let builders = format!("{}&system={sys} {sys} - 4 1 ca-derivations", envoy());
    let out = succeed(
        CLIENT,
        &[
            "env",
            "NIX_CONFIG=extra-experimental-features = ca-derivations",
            "nix",
            "build",
            "--print-out-paths",
            "--no-link",
            "--store",
            store,
            "--max-jobs",
            "0",
            "--builders",
            &builders,
            "-f",
            expr,
            "b",
            "--argstr",
            "tag",
            tag,
        ],
    );
    let built = succeed(CLIENT, &["nix", "store", "cat", "--store", store, out.trim()]);
    assert_eq!(built.trim(), format!("b-a-{tag}"));
}

/// Builds `top` of dyn.nix into a store of the client's own, with
/// `max_jobs` local builds, and returns what `top` holds.
fn build_dynamic(tag: &str, max_jobs: &str, features: &str) -> String {
    let expr = "/root/dyn.nix";
    let store = format!("/root/dyn-{tag}");
    write_file(CLIENT, expr, include_str!("../dyn.nix"));
    let nix = succeed(
        CLIENT,
        &[
            "sh",
            "-c",
            "dirname $(dirname $(readlink -f $(command -v nix)))",
        ],
    );
    let nix = nix.trim();
    succeed(
        CLIENT,
        &["nix", "copy", "--no-check-sigs", "--to", &store, nix],
    );
    let sys = system();
    let builders = format!("{}&system={sys} {sys} - 4 1 {features}", envoy());
    let out = succeed(
        CLIENT,
        &[
            "env",
            "NIX_CONFIG=extra-experimental-features = ca-derivations dynamic-derivations",
            "nix",
            "build",
            "--print-out-paths",
            "--no-link",
            "--store",
            &store,
            "--max-jobs",
            max_jobs,
            "--builders",
            &builders,
            "-f",
            expr,
            "top",
            "--argstr",
            "tag",
            tag,
            "--argstr",
            "nix",
            nix,
        ],
    );
    succeed(
        CLIENT,
        &["nix", "store", "cat", "--store", &store, out.trim()],
    )
    .trim()
    .to_string()
}

/// The client runs the producer of a dynamic derivation, as a lock-file
/// fetcher that prefers a local build. The farm builds the floating
/// derivation it made and the floating one that reads its output, each on
/// another builder.
#[test]
fn a_dynamic_derivation_made_on_the_client_builds_on_the_farm() {
    farm_ready();
    let built = build_dynamic("dc", "1", "ca-derivations,vip,w2");
    assert_eq!(built, "top-made-dc");
}

/// Without local builds the producer goes to a builder, which offers
/// builder-rpc-v0 because its nix has dynamic-derivations.
#[test]
fn a_dynamic_derivation_made_on_a_builder_builds_on_the_farm() {
    farm_ready();
    let built = build_dynamic("db", "0", "ca-derivations,builder-rpc-v0,vip,w2");
    assert_eq!(built, "top-made-db");
    let made = "event=done drv=[a-z0-9]*-dyn-made-db.drv.drv .* outcome=BUILT";
    assert!(
        WORKERS.into_iter().any(|w| run_t(
            w,
            &[
                "sh",
                "-c",
                &format!("journalctl -u {UNIT} | grep -q '{made}'")
            ],
            60
        )
        .code
            == 0),
        "no builder ran the producer"
    );
}
