use super::helpers::*;
use crate::harness::*;

/// worker2 fetches an input and keeps its narinfo. niks3's own collection
/// drops the input, and the farm builds it again with other bytes: the
/// input's next user on worker2 still gets it.
#[test]
fn an_input_the_cache_collected_and_got_again_with_other_bytes_reaches_its_user() {
    farm_ready();
    let dep = expr("DEP");
    let args = r#"tag = "collected"; nondet = true; features = [ "vip" ]; jobFeatures = [ "w2" ];"#;
    let out = format!("(import {dep} {{ {args} }}).input.outPath");
    let input = succeed(CLIENT, &["nix", "eval", "--raw", "--impure", "--expr", &out])
        .trim()
        .to_string();
    let narinfo = format!("{}.narinfo", &input["/nix/store/".len()..][..32]);
    let nar = || {
        let url = format!("{}/{narinfo}", env("NGS_NIKS3_URL"));
        let info = succeed(LB, &["curl", "-sf", &url]);
        let nar = info.lines().find_map(|l| l.strip_prefix("URL: "));
        nar.unwrap_or_else(|| panic!("no URL in {info}")).to_string()
    };
    // vip builds the input on worker1; w2 sends each user to worker2.
    let user = |salt: &str| {
        let job = format!(r#"(import {dep} {{ {args} salt = "{salt}"; }}).job"#);
        run_t(
            CLIENT,
            &[
                "nix",
                "build",
                "-L",
                "--no-link",
                "--store",
                &envoy(),
                "--eval-store",
                "auto",
                "--impure",
                "--expr",
                &job,
            ],
            300,
        )
    };
    let fetched = || gauge(WORKER2, r#"nix_grpc_build_inputs_total{state="fetched"}"#);
    let fetched0 = fetched();
    let o = user("first");
    assert_eq!(o.code, 0, "{}", o.combined());
    assert!(fetched() > fetched0, "worker2 did not fetch {input}");
    let first = nar();
    // A worker holds a session's paths for an hour: a restart lets them go.
    let held = holders(&input);
    for &w in &held {
        succeed(w, &["systemctl", "restart", "nix-grpc-daemon.service"]);
    }
    retry(60, "scheduler settled", settled);
    for w in held {
        succeed(w, &["nix-store", "--delete", &input]);
    }
    collect_cache();
    assert_eq!(cache_status(&narinfo), "404", "the collection kept {input}");
    assert_eq!(cache_status(&first), "404", "the collection kept {first}");
    let o = user("second");
    assert_ne!(nar(), first, "{input} came back with the same NAR");
    assert_eq!(o.code, 0, "{}", o.combined());
}
