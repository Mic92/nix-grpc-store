//! Builds floating content-addressed derivations through the build hook.
//!
//! The client uses its own local store instead of nix-daemon. `nix build`
//! then runs the hook itself, and NIX_CONFIG applies to it.

use super::helpers::*;
use crate::harness::*;

/// `b` reads the output of `a`. The client can only hand `b` to the farm
/// after the hook has recorded where the output of `a` ended up.
#[test]
fn a_floating_derivation_and_one_that_reads_it_build_through_the_hook() {
    farm_ready();
    let tag = "fb";
    let expr = "/root/ca.nix";
    let store = "/root/ca-client";
    write_file(CLIENT, expr, include_str!("../ca.nix"));
    let sys = system();
    // Nix sends floating derivations only to machines that list ca-derivations.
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
