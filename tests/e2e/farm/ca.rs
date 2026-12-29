//! Floating content-addressed and dynamic derivations, built through the
//! build hook and with the farm as the store.
//!
//! The hook tests use a local store of the client's own instead of
//! nix-daemon. `nix build` then runs the hook itself, and NIX_CONFIG
//! applies to it.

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

/// Builders run the producer too: they offer builder-rpc-v0 because their
/// nix has dynamic-derivations.
#[test]
fn a_dynamic_derivation_builds_through_the_hook() {
    farm_ready();
    let tag = "db";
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
    let builders = format!("{}&system={sys} {sys} - 4 1 ca-derivations,builder-rpc-v0,vip,w2", envoy());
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
            "0",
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
    let built = succeed(CLIENT, &["nix", "store", "cat", "--store", &store, out.trim()]);
    assert_eq!(built.trim(), format!("top-made-{tag}"));
    assert_built_by_a_builder(&format!("dyn-made-{tag}.drv.drv"));
}

fn assert_built_by_a_builder(drv_name: &str) {
    let made = format!("event=done drv=[a-z0-9]*-{drv_name} .* outcome=BUILT");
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
        "no builder ran {drv_name}"
    );
}

const FEATURES: &str = "NIX_CONFIG=extra-experimental-features = ca-derivations dynamic-derivations";

fn ca_expr() -> &'static str {
    let expr = "/root/ca.nix";
    write_file(CLIENT, expr, include_str!("../ca.nix"));
    expr
}

/// Runs `nix build` of `what` with the farm as the store.
fn store_build(what: &[&str]) -> Out {
    let store = envoy();
    let mut argv = vec![
        "env",
        FEATURES,
        "nix",
        "build",
        "-L",
        "--print-out-paths",
        "--no-link",
        "--store",
        &store,
        "--eval-store",
        "auto",
    ];
    argv.extend_from_slice(what);
    run_t(CLIENT, &argv, 300)
}

/// The output paths that a successful `store_build` printed.
fn built(what: &[&str]) -> Vec<String> {
    let out = store_build(what);
    assert_eq!(out.code, 0, "{}", out.combined());
    out.stdout.lines().map(str::to_string).collect()
}

fn farm_cat(path: &str) -> String {
    succeed(CLIENT, &["nix", "store", "cat", "--store", &envoy(), path])
        .trim()
        .to_string()
}

/// `nix build`, `nix build --json` and `nix-build` name the output of a
/// floating derivation, which only its build gives.
#[test]
fn a_floating_derivation_and_one_that_reads_it_build_in_the_farm_store() {
    farm_ready();
    let tag = "sb";
    let expr = ca_expr();
    let paths = built(&["-f", expr, "b", "--argstr", "tag", tag]);
    assert_eq!(paths.len(), 1, "{paths:?}");
    assert_eq!(farm_cat(&paths[0]), format!("b-a-{tag}"));

    let store = envoy();
    let common = ["--store", &store, "--eval-store", "auto"];
    let mut argv = vec!["env", FEATURES, "nix", "build", "--json", "--no-link"];
    argv.extend(common);
    argv.extend(["-f", expr, "b", "--argstr", "tag", tag]);
    let json = succeed(CLIENT, &argv);
    assert!(json.contains(&format!(r#""out":"{}""#, paths[0])), "{json}");

    let mut argv = vec!["env", FEATURES, "nix-build", "--no-out-link"];
    argv.extend(common);
    argv.extend([expr, "-A", "b", "--argstr", "tag", tag]);
    assert_eq!(succeed(CLIENT, &argv).trim(), paths[0]);
}

/// An input-addressed derivation, a floating one that reads it, and a
/// deferred one that reads the floating one.
#[test]
fn a_deferred_derivation_builds_in_the_farm_store_with_what_it_reads() {
    farm_ready();
    let tag = "sm";
    let expr = ca_expr();
    let paths = built(&["-f", expr, "deferred", "--argstr", "tag", tag]);
    assert_eq!(paths.len(), 1, "{paths:?}");
    assert_eq!(farm_cat(&paths[0]), format!("deferred-middle-static-{tag}"));
    let bottom = succeed(
        CLIENT,
        &["nix", "eval", "--raw", "-f", expr, "--argstr", "tag", tag, "static.outPath"],
    );
    assert_eq!(farm_cat(bottom.trim()), format!("static-{tag}"));
}

/// A fixed-output derivation has static paths whatever it reads, and so
/// has the input-addressed derivation above it.
#[test]
fn a_static_derivation_builds_in_the_farm_store_above_a_floating_one() {
    farm_ready();
    let tag = "sx";
    let expr = ca_expr();
    let args = ["-f", expr, "above", "--argstr", "tag", tag];
    let paths = built(&args);
    assert_eq!(paths.len(), 1, "{paths:?}");
    assert_eq!(farm_cat(&paths[0]), format!("above-fixed-{tag}"));
    // Now the farm has the fixed output, so nothing is left to resolve.
    assert_eq!(built(&args), paths);
}

/// Each build of `once` gives another output, so equal paths show that
/// the second run built nothing.
#[test]
fn a_second_build_in_the_farm_store_runs_no_builder_again() {
    farm_ready();
    let tag = "sr";
    let expr = ca_expr();
    let what = ["-f", expr, "again", "--argstr", "tag", tag, "--arg", "features", r#"[ "vip" ]"#];
    let first = store_build(&what);
    assert_eq!(first.code, 0, "{}", first.combined());
    for name in ["once", "again"] {
        assert!(first.stderr.contains(&format!("BUILDING-{name}-{tag}")), "{}", first.stderr);
    }
    let content = farm_cat(first.stdout.trim());
    assert!(content.starts_with("again-"), "{content}");

    let second = store_build(&what);
    assert_eq!(second.code, 0, "{}", second.combined());
    assert_eq!(second.stdout, first.stdout);
    assert!(!second.stderr.contains("BUILDING-"), "{}", second.stderr);
}

#[test]
fn a_floating_input_that_fails_fails_the_build_in_the_farm_store() {
    farm_ready();
    let tag = "sf";
    let out = store_build(&["-f", ca_expr(), "afterBroken", "--argstr", "tag", tag]);
    assert_ne!(out.code, 0, "{}", out.combined());
    assert_eq!(out.stdout, "");
    assert!(out.stderr.contains(&format!("BOOM-{tag}")), "{}", out.stderr);
    let why = format!("-ca-broken-{tag}.drv' failed");
    assert!(out.stderr.contains(&why), "{}", out.stderr);
}

/// The farm cannot know what is below a floating derivation before the
/// client resolves it, so a dry run names the derivation asked for.
#[test]
fn a_dry_run_in_the_farm_store_announces_a_floating_derivation() {
    farm_ready();
    let store = envoy();
    let expr = ca_expr();
    for attr in ["b", "deferred"] {
        let argv = [
            "env", FEATURES, "nix", "build", "--dry-run", "--store", &store, "--eval-store", "auto", "-f", expr,
            attr, "--argstr", "tag", "sd",
        ];
        let out = run_t(CLIENT, &argv, 60);
        assert_eq!(out.code, 0, "{}", out.combined());
        let name = format!("-ca-{attr}-sd.drv");
        assert!(out.stderr.contains("will be built") && out.stderr.contains(&name), "{}", out.combined());
    }
}

/// A builder runs the producer, another builds what it made, and the
/// first builds `top`, which reads that.
#[test]
fn a_dynamic_derivation_builds_in_the_farm_store() {
    farm_ready();
    let tag = "ds";
    let expr = "/root/dyn.nix";
    write_file(CLIENT, expr, include_str!("../dyn.nix"));
    let nix = succeed(CLIENT, &["sh", "-c", "dirname $(dirname $(readlink -f $(command -v nix)))"]);
    let paths = built(&["-f", expr, "top", "--argstr", "tag", tag, "--argstr", "nix", nix.trim()]);
    assert_eq!(paths.len(), 1, "{paths:?}");
    assert_eq!(farm_cat(&paths[0]), format!("top-made-{tag}"));
    assert_built_by_a_builder(&format!("dyn-made-{tag}.drv.drv"));
}

#[test]
fn a_check_in_the_farm_store_builds_a_request_that_another_request_reads() {
    farm_ready();
    let tag = "ck";
    let expr = ca_expr();
    let what = ["-f", expr, "readsChecked", "checked", "--argstr", "tag", tag];
    let first = store_build(&what);
    assert_eq!(first.code, 0, "{}", first.combined());
    assert!(first.stderr.contains(&format!("BUILDING-checked-{tag}")), "{}", first.stderr);

    let mut check = what.to_vec();
    check.push("--rebuild");
    let second = store_build(&check);
    assert_eq!(second.code, 0, "{}", second.combined());
    assert!(second.stderr.contains(&format!("BUILDING-checked-{tag}")), "{}", second.stderr);
}

/// As Nix's goals, the client takes a realisation from a cache only with a
/// signature by a trusted key, and from no cache without `substitute`.
#[test]
fn the_farm_store_takes_a_realisation_from_a_cache_as_nix_does() {
    farm_ready();
    let tag = "rt";
    let expr = ca_expr();
    let key = env("NGS_SIGNING_PUBKEY");
    let run = |options: &[&str]| {
        let mut what = vec![
            "-f", expr, "b", "--argstr", "tag", tag,
            "--option", "substituters", "http://lb:5751",
            "--option", "narinfo-cache-negative-ttl", "0",
        ];
        for pair in options.chunks(2) {
            what.extend(["--option", pair[0], pair[1]]);
        }
        let out = store_build(&what);
        assert_eq!(out.code, 0, "{}", out.combined());
        out.stderr
    };
    assert!(run(&["trusted-public-keys", &key]).contains("building '"));

    let signed = run(&["trusted-public-keys", &key]);
    assert!(!signed.contains("building '"), "{signed}");

    let unsigned = run(&["trusted-public-keys", ""]);
    assert!(unsigned.contains("building '"), "{unsigned}");
    assert!(unsigned.contains("that no key in 'trusted-public-keys' signed"), "{unsigned}");

    let off = run(&["trusted-public-keys", &key, "substitute", "false"]);
    assert!(off.contains("building '"), "{off}");
}

/// The cache names the output of `lost` and lists it, and has no NAR of it.
/// With a realisation from the cache, the builder of `lostUser` cannot
/// fetch it, so the client builds `lost` again. Without one a builder gets
/// `lost`, and publishes its copy again.
#[test]
fn a_floating_input_whose_nar_the_cache_lost_is_built_again() {
    farm_ready();
    let expr = ca_expr();
    for (tag, substitute) in [("ln", "true"), ("lf", "false")] {
        let options = [
            "--argstr", "tag", tag,
            "--option", "substituters", "http://lb:5751",
            "--option", "require-sigs", "false",
            "--option", "narinfo-cache-negative-ttl", "0",
            "--option", "substitute", substitute,
        ];
        let mut what = vec!["-f", expr, "lost"];
        what.extend(options);
        let lost = built(&what);
        assert_eq!(lost.len(), 1, "{lost:?}");
        lose_nar(&lost[0]);
        assert!(!cache_has_nar(&lost[0]));

        what[2] = "lostUser";
        let out = store_build(&what);
        assert_eq!(out.code, 0, "{}", out.combined());
        if substitute == "true" {
            let again = format!("-ca-lost-{tag}.drv' again");
            assert!(out.stderr.contains(&again), "{}", out.stderr);
        } else {
            assert!(cache_has_nar(&lost[0]), "{}", out.stderr);
        }
        assert_eq!(farm_cat(out.stdout.trim()), format!("user-lost-{tag}"));
    }
}

/// Fetching the identical published copy would break builds that read ours.
#[test]
fn a_builder_keeps_a_floating_output_that_the_cache_has() {
    farm_ready();
    let expr = ca_expr();
    let what = ["-f", expr, "lost", "--argstr", "tag", "kp", "--option", "substitute", "false"];
    let path = built(&what).remove(0);
    let inode = || succeed(WORKER1, &["stat", "-c", "%i", &path]);
    let first = inode();

    let again = store_build(&what);
    assert_eq!(again.code, 0, "{}", again.combined());
    assert!(again.stderr.contains("-ca-lost-kp.drv"), "{}", again.stderr);
    assert_eq!(inode(), first);
}

/// `bad` and `good` resolve to one derivation, whose job gets the inputs of
/// either. With `--keep-going` a failed input of `bad` must fail `bad` only.
#[test]
fn a_failed_input_of_one_derivation_does_not_fail_another_that_resolves_to_the_same() {
    farm_ready();
    let expr = ca_expr();
    let drv = |tag: &str, attr: &str| {
        let attr = format!("{attr}.drvPath");
        let argv = ["env", FEATURES, "nix", "eval", "--raw", "-f", expr, &attr, "--argstr", "tag", tag];
        succeed(CLIENT, &argv)
    };
    for set in ["badFirst", "goodFirst"] {
        let (bad, good) = (format!("{set}.bad"), format!("{set}.good"));
        for bad_sorts_first in [true, false] {
            let tag = (0..16)
                .map(|n| format!("{set}{n}"))
                .find(|tag| (drv(tag, &bad) < drv(tag, &good)) == bad_sorts_first)
                .expect("no tag gives this order");
            let out = store_build(&["-f", expr, &bad, &good, "--argstr", "tag", &tag, "--keep-going"]);
            assert_ne!(out.code, 0, "{}", out.combined());
            assert!(out.stderr.contains(&format!("BOOM-twin-{tag}")), "{}", out.stderr);
            assert!(out.stderr.contains(&format!("BUILDING-reads-twin-{tag}")), "{}", out.stderr);
            // Nix names each failed derivation when more than one failed.
            let good = drv(&tag, &good);
            assert!(!out.stderr.contains(&format!("{good}^")), "{}", out.stderr);
        }
    }
}

/// The store records only `same1` as the deriver of the output, and the
/// cache still has to name the output of `same2`.
#[test]
fn the_cache_names_the_output_of_each_derivation_that_makes_it() {
    farm_ready();
    let expr = ca_expr();
    let build = |attr: &str| {
        let out = store_build(&[
            "-f", expr, attr, "--argstr", "tag", "sm2",
            "--option", "substituters", "http://lb:5751",
            "--option", "require-sigs", "false",
            "--option", "narinfo-cache-negative-ttl", "0",
        ]);
        assert_eq!(out.code, 0, "{}", out.combined());
        out
    };
    let first = build("same1");
    let second = build("same2");
    assert_eq!(first.stdout, second.stdout);
    assert!(second.stderr.contains("building '"), "{}", second.stderr);
    let again = build("same2");
    assert!(!again.stderr.contains("building '"), "{}", again.stderr);
}

/// A build starts once its own inputs are built, whatever else still runs.
#[test]
fn a_floating_derivation_does_not_wait_for_an_unrelated_build() {
    farm_ready();
    let tag = "sq";
    let out = store_build(&["-f", ca_expr(), "slowAndQuick", "--argstr", "tag", tag]);
    assert_eq!(out.code, 0, "{}", out.combined());
    let at = |line: String| out.stderr.find(&line).unwrap_or_else(|| panic!("no {line}: {}", out.stderr));
    assert!(at(format!("BUILDING-quick2-{tag}")) < at(format!("DONE-slow-{tag}")), "{}", out.stderr);
    assert_eq!(farm_cat(out.stdout.trim()), format!("slow-quick1-{tag}"));
}
