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
