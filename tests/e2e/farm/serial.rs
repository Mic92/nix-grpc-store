use std::time::Instant;

use super::helpers::*;
use crate::harness::*;

fn probe(query: &str) -> String {
    let system = succeed(CLIENT, &["readlink", "-f", "/run/current-system"]);
    let o = run_t(
        CLIENT,
        &[
            "nix",
            "path-info",
            "--store",
            &format!("grpc://lb:50051?{query}"),
            system.trim(),
        ],
        120,
    );
    let out = o.combined();
    if o.code == 0 || out.contains("is not valid") {
        "ok".into()
    } else {
        out
    }
}

#[test]
fn balancer_auth_client_cert_token_nothing_unknown_cn() {
    farm_ready();
    let certs = certs();
    let aud = env("NGS_OIDC_AUDIENCE");
    assert_eq!(probe(&ci()), "ok");
    succeed(
        CLIENT,
        &[
            "sh",
            "-c",
            r#"curl -sfG "$@" > /root/dev.jwt && test -s /root/dev.jwt"#,
            "sh",
            "http://lb:8081/issue",
            "--data-urlencode",
            &format!("aud={aud}"),
            "--data-urlencode",
            "sub=dev:alice",
        ],
    );
    for (from, to) in [("foreign.pem", "client.crt"), ("foreign.key", "client.key")] {
        succeed(
            CLIENT,
            &[
                "install",
                "-D",
                &format!("{certs}/{from}"),
                &format!("/var/lib/nix-grpc-store/{to}"),
            ],
        );
    }
    let out = probe("token-file=/root/dev.jwt");
    succeed(CLIENT, &["rm", "-r", "/var/lib/nix-grpc-store"]);
    assert_eq!(out, "ok");
    let out = probe("");
    assert!(out.contains("client certificate or bearer token"), "{out}");
    let out = probe(&format!(
        "client-cert={certs}/stranger.pem&client-key={certs}/stranger.key"
    ));
    assert!(out.contains("no access rule matches 'stranger'"), "{out}");
}

#[test]
fn one_node_schedules_and_both_builders_hold_a_worker_session() {
    farm_ready();
    let ldr = leader();
    let opened = journal_matches(ldr, "nix-grpc-daemon", "event=worker_session_open").join("\n");
    assert!(
        opened.contains("cn=worker-1 ") && opened.contains("cn=oidc:mock:node:worker2 "),
        "worker sessions opened on the leader:\n{opened}"
    );
    assert_eq!(gauge(ldr, r#"nix_grpc_sched{kind="leader"}"#), 1);
    assert_eq!(gauge(standby(), r#"nix_grpc_sched{kind="leader"}"#), 0);
    let slots = gauge_sum(ldr, r#"kind="slots""#);
    assert!(slots >= 2, "{slots}");
    assert_eq!(gauge_sum(ldr, r#"kind="free""#), slots);
    assert_eq!(gauge_sum(ldr, r#"kind="queued""#), 0);
}

fn input_counts() -> (i64, i64) {
    WORKERS.into_iter().fold((0, 0), |(inputs, builds), w| {
        (
            inputs
                + gauge(w, r#"nix_grpc_build_inputs_total{state="local"}"#)
                + gauge(w, r#"nix_grpc_build_inputs_total{state="fetched"}"#),
            builds + gauge(w, "nix_grpc_build_input_seconds_count"),
        )
    })
}

#[test]
fn dag_build_is_scheduled_across_workers_and_lands_in_the_cache() {
    farm_ready();
    let (inputs0, builds0) = input_counts();
    let top = build(&envoy(), "t1", &[]);
    assert_eq!(holders(&top).len(), 1, "{:?}", holders(&top));
    fail(CLIENT, &["test", "-e", &top]);
    succeed(
        CLIENT,
        &[
            "nix",
            "copy",
            "--from",
            &env("NGS_NIKS3_URL"),
            "--no-check-sigs",
            &top,
        ],
    );
    let content = succeed(CLIENT, &["cat", &top]);
    assert!(content.contains("farm-top-t1"), "{top} holds: {content}");
    let (inputs1, builds1) = input_counts();
    assert!(inputs1 - inputs0 >= 2, "{inputs0} -> {inputs1}");
    assert_eq!(builds1 - builds0, 3);
}

#[test]
fn repeat_is_answered_from_the_cache_without_building() {
    farm_ready();
    let top = build(&envoy(), "cached1", &[]);
    for w in WORKERS {
        // The client's session still roots it on the builder: end that
        // nix-daemon connection, as its expiry would.
        let script = format!(
            "nix-store -q --roots {top} | grep -o 'temp:[0-9]*' | cut -d: -f2 | xargs -r kill -9; \
             for _ in $(seq 50); do nix-store --delete {top} && exit; sleep 0.2; done; exit 1"
        );
        succeed(w, &["sh", "-c", &script]);
    }
    let (_, builds) = input_counts();
    build(&envoy(), "cached1", &[]);
    assert!(holders(&top).is_empty(), "{:?}", holders(&top));
    assert_eq!(input_counts().1, builds);
}

#[test]
fn inputs_already_in_the_cache_are_not_sent_to_the_scheduler() {
    farm_ready();
    build(&envoy(), "wants1", &[]);
    let wants = || journal_count(leader(), UNIT, "event=want ");
    let before = wants();
    build(&envoy(), "wants1", &["--argstr", "top", "wants1b"]);
    assert_eq!(wants() - before, 1);
}

#[test]
fn two_clients_wanting_the_same_drv_build_it_once() {
    farm_ready();
    let before = attached();
    spawn_build("dedup1", "dedup");
    wait_building();
    spawn_build("dedup2", "dedup");
    wait_attached(before);
    release_slow();
    wait_unit_done("dedup1 dedup2", 60);
    for unit in ["dedup1", "dedup2"] {
        assert_unit_success(unit);
    }
    let mut ids: Vec<Vec<String>> = WORKERS
        .into_iter()
        .map(|w| {
            journal_matches(w, UNIT, "method=BuildDerivation.*slow-dedup")
                .iter()
                .filter_map(|l| l.split_whitespace().find(|t| t.starts_with("assign_id=")))
                .map(String::from)
                .collect()
        })
        .collect();
    ids.sort_by_key(Vec::len);
    let (idle, busy) = (&ids[0], &ids[1]);
    assert!(
        idle.is_empty() && busy.len() == 2 && busy[0] == busy[1],
        "{ids:?}"
    );
    assert_eq!(attached() - before, 1);
}

#[test]
fn timeout_and_max_silent_time_reach_the_builder() {
    farm_ready();
    let before = failures("TimedOut");
    // Side by side, each on its own worker.
    std::thread::scope(|s| {
        for (flag, tag) in [("--timeout", "tmot"), ("--max-silent-time", "tmom")] {
            s.spawn(move || {
                let t0 = Instant::now();
                let o = run_t(
                    CLIENT,
                    &[
                        "nix",
                        "build",
                        "--store",
                        &envoy(),
                        "--eval-store",
                        "auto",
                        "-f",
                        &expr("SLOW"),
                        "--argstr",
                        "tag",
                        tag,
                        flag,
                        "5",
                    ],
                    120,
                );
                let out = o.combined();
                assert!(
                    o.code != 0 && out.contains("timed out") && t0.elapsed().as_secs() < 60,
                    "{flag} {} {out}",
                    o.code
                );
            });
        }
    });
    assert!(building().is_empty());
    assert_eq!(failures("TimedOut") - before, 2);
}

#[test]
fn a_failing_build_is_counted_with_its_own_reason() {
    farm_ready();
    let failed = || failures("PermanentFailure");
    let build_failed = || {
        WORKERS
            .into_iter()
            .map(|w| events(w, "build_failed"))
            .sum::<i64>()
    };
    let (before, events_before) = (failed(), build_failed());
    let o = run_t(
        CLIENT,
        &[
            "nix",
            "build",
            "-L",
            "--store",
            &envoy(),
            "--eval-store",
            "auto",
            "-f",
            &expr("FAIL"),
            "--argstr",
            "tag",
            "boom",
        ],
        120,
    );
    assert!(
        o.code != 0 && o.combined().contains("BOOM-boom"),
        "{}",
        o.combined()
    );
    assert_eq!(failed() - before, 1);
    assert_eq!(build_failed() - events_before, 1);
}

#[test]
fn the_first_client_leaving_does_not_fail_the_second() {
    farm_ready();
    let before = attached();
    spawn_build("share1", "share");
    wait_building();
    spawn_build("share2", "share");
    wait_attached(before);
    succeed(CLIENT, &["systemctl", "kill", "-s", "INT", "share1"]);
    wait_unit_done("share1", 30);
    wait_building();
    release_slow();
    wait_unit_done("share2", 120);
    assert_unit_success("share2");
}

#[test]
fn upload_whose_reference_the_worker_lacks_is_completed_from_the_cache() {
    farm_ready();
    let dep = expr("DEP");
    let sys = system();
    let nix_build = |attr: &str| {
        succeed(
            CLIENT,
            &[
                "nix-build",
                "--no-out-link",
                &dep,
                "-A",
                attr,
                "--argstr",
                "tag",
                "viacache",
            ],
        )
        .trim()
        .to_string()
    };
    let (rf, referrer) = (nix_build("input"), nix_build("referrer"));
    succeed(
        CLIENT,
        &[
            "sh",
            "-c",
            r#"nix-store --export "$1" > /tmp/shared/ref.closure"#,
            "sh",
            &rf,
        ],
    );
    succeed(
        WORKER1,
        &["sh", "-c", "nix-store --import < /tmp/shared/ref.closure"],
    );
    succeed(WORKER2, &["systemctl", "stop", "nix-grpc-daemon.service"]);
    wait_members(&sys, &[WORKER1]);
    succeed(CLIENT, &["nix", "path-info", "--store", &envoy(), &rf]);
    fail(WORKER2, &["test", "-e", &rf]);
    succeed(WORKER2, &["systemctl", "start", "nix-grpc-daemon.service"]);
    succeed(WORKER1, &["systemctl", "stop", "nix-grpc-daemon.service"]);
    wait_members(&sys, &[WORKER2]);
    succeed(
        CLIENT,
        &[
            "nix",
            "copy",
            "--no-check-sigs",
            "--to",
            &envoy(),
            &referrer,
        ],
    );
    succeed(WORKER2, &["test", "-e", &rf]);
    succeed(WORKER2, &["test", "-e", &referrer]);
    succeed(WORKER1, &["systemctl", "start", "nix-grpc-daemon.service"]);
    wait_members(&sys, &WORKERS);
}

/// A recovery that throws fails its job, not the whole client. The cache
/// lost the output of a fixed-output producer whose input is floating
/// content-addressed, which recover() cannot turn into a job.
#[test]
fn a_recovery_that_throws_fails_only_its_job() {
    farm_ready();
    let tag = "recoverthrows";
    let fixed = succeed(
        CLIENT,
        &[
            "sh",
            "-c",
            r#"set -e
d=$(mktemp -d)
echo fixed > "$d/fod-on-ca"
nix-store --add-fixed sha256 "$d/fod-on-ca""#,
        ],
    )
    .trim()
    .to_string();
    succeed(
        CLIENT,
        &["nix", "copy", "--no-check-sigs", "--to", &direct(WORKER1), &fixed],
    );
    succeed(CLIENT, &["nix-store", "--delete", &fixed]);
    succeed(WORKER1, &["nix-store", "--delete", &fixed]);
    lose_nar(&fixed);
    let file = format!("/root/{tag}.nix");
    write_file(
        CLIENT,
        &file,
        &format!(
            r#"let
  system = builtins.currentSystem;
  floating = derivation {{
    name = "floating-ca";
    inherit system;
    builder = "/bin/sh";
    args = [ "-c" "echo ca > $out" ];
    __contentAddressed = true;
    outputHashMode = "recursive";
    outputHashAlgo = "sha256";
  }};
  producer = derivation {{
    name = "fod-on-ca";
    inherit system;
    builder = "/bin/sh";
    args = [ "-c" "read x < ${{floating}}; echo fixed > $out" ];
    outputHashMode = "flat";
    outputHash = "sha256-DDBxQY5jVuYUiYyE7QZMqV6IVRvAgRtTS98ZUuza5TQ=";
  }};
in
{{
  requester = derivation {{
    name = "uses-fod-on-ca";
    inherit system;
    builder = "/bin/sh";
    args = [ "-c" "read x < ${{producer}}; echo $x > $out" ];
  }};
  other = derivation {{
    name = "{tag}-other";
    inherit system;
    builder = "/bin/sh";
    args = [ "-c" "echo {tag} > $out" ];
  }};
}}"#
        ),
    );
    let out = fail(
        CLIENT,
        &[
            "nix",
            "build",
            "--no-link",
            "--keep-going",
            "--extra-experimental-features",
            "ca-derivations",
            "--store",
            &envoy(),
            "--eval-store",
            "auto",
            "-f",
            &file,
            "requester",
            "other",
        ],
    );
    assert!(out.contains("has no statically known path"), "{out}");
    assert!(!out.contains("Nix crashed"), "{out}");
    let other = succeed(CLIENT, &["nix", "eval", "--raw", "-f", &file, "other.outPath"]);
    succeed(CLIENT, &["nix", "path-info", "--store", &envoy(), other.trim()]);
}

/// Two builds of a path that does not build reproducibly: the farm serves
/// the one the cache published, also from the builder that lost.
#[test]
fn a_builder_serves_the_build_the_cache_published() {
    farm_ready();
    let slow = expr("SLOW");
    let args = ["-f", &slow, "--argstr", "tag", "twice", "--arg", "unique", "true"];
    let mut farm = vec!["systemd-run", "--unit", "twice", "nix", "build", "--store"];
    let store = envoy();
    farm.extend_from_slice(&[&store, "--eval-store", "auto"]);
    farm.extend_from_slice(&args);
    succeed(CLIENT, &farm);
    wait_building();
    let loser = building()[0];
    let winner = if loser == WORKER1 { WORKER2 } else { WORKER1 };

    // The same derivation, built and pushed on the other node behind the farm's back.
    let mut inst = vec!["nix-instantiate"];
    inst.extend_from_slice(&args[1..]);
    let drv = succeed(CLIENT, &inst).trim().to_string();
    let script = format!("nix-store --export $(nix-store -qR {drv}) > /tmp/shared/twice.closure");
    succeed(CLIENT, &["sh", "-c", &script]);
    succeed(winner, &["sh", "-c", "nix-store --import < /tmp/shared/twice.closure"]);
    succeed(
        winner,
        &["systemd-run", "--unit", "twice-local", "nix-store", "--realise", &drv],
    );
    wait_until_succeeds(winner, BUILDER, 60);
    run_t(winner, &["pkill", "-f", "read -t [9]0 x"], 60);
    wait_until_succeeds(winner, &["sh", "-c", "! systemctl is-active twice-local"], 60);
    let mut eval = vec!["nix", "eval", "--raw"];
    eval.extend_from_slice(&args);
    eval.push("outPath");
    let out = succeed(CLIENT, &eval);
    let push = format!("{} {out}", env("NGS_NIKS3_PUSH"));
    succeed(winner, &["sh", "-c", &push]);

    run_t(loser, &["pkill", "-f", "read -t [9]0 x"], 60);
    wait_unit_done("twice", 120);
    assert_unit_success("twice");
    let hash = |w| succeed(w, &["nix-store", "--query", "--hash", &out]);
    assert_eq!(hash(loser), hash(winner), "{} kept its own build", loser.0);
}

/// A client that leaves while its finished build is being uploaded does not
/// waste the build: the next one finds it in the cache.
#[test]
fn a_finished_build_is_published_after_its_client_left() {
    farm_ready();
    // Uploads to garage hang, niks3 itself stays reachable.
    fn block(op: &str) {
        for ipt in ["iptables", "ip6tables"] {
            succeed(
                LB,
                &[ipt, op, "INPUT", "-i", "eth1", "-p", "tcp", "--dport", "9000", "-j", "DROP"],
            );
        }
    }
    struct Unblock;
    impl Drop for Unblock {
        fn drop(&mut self) {
            block("-D");
        }
    }
    let built = || WORKERS.into_iter().map(|w| events(w, "built")).sum::<i64>();
    let before = built();
    spawn_build("left", "left");
    wait_building();
    block("-I");
    let unblock = Unblock;
    release_slow();
    retry(60, "the build finished", || built() > before);
    succeed(CLIENT, &["systemctl", "stop", "left"]);
    // Longer than a builder takes to notice that its client is gone.
    sleep(5);
    drop(unblock);
    let out = succeed(
        CLIENT,
        &["nix", "eval", "--raw", "-f", &expr("SLOW"), "--argstr", "tag", "left", "outPath"],
    );
    let cache = env("NGS_NIKS3_URL");
    // An early miss must not be remembered.
    let fresh = ["--option", "narinfo-cache-negative-ttl", "0"];
    let mut query = vec!["nix", "path-info", "--store", &cache, &out];
    query.extend(fresh);
    wait_until_succeeds(CLIENT, &query, 120);
}

/// When niks3 can't take a build's outputs, the build fails with the upload
/// error instead of being rebuilt on the other worker.
#[test]
fn a_failed_upload_fails_the_build_instead_of_rebuilding_it() {
    farm_ready();
    let built = || WORKERS.into_iter().map(|w| events(w, "built")).sum::<i64>();
    let before = built();
    let failed = || WORKERS.into_iter().map(|w| events(w, "publish_failed")).sum::<i64>();
    let failed_before = failed();
    // Fail worker uploads to garage once the inputs are in, niks3 keeps
    // serving narinfos over lo. tcp-reset also breaks niks3 push's
    // kept-alive connection, which a plain REJECT would leave hanging.
    fn block(op: &str) {
        for ipt in ["iptables", "ip6tables"] {
            succeed(
                LB,
                &[ipt, op, "INPUT", "-i", "eth1", "-p", "tcp", "--dport", "9000", "-j", "REJECT", "--reject-with", "tcp-reset"],
            );
        }
    }
    struct Unblock;
    impl Drop for Unblock {
        fn drop(&mut self) {
            block("-D");
        }
    }
    spawn_build("pubdown", "pubdown");
    wait_building();
    block("-I");
    let unblock = Unblock;
    release_slow();
    wait_unit_done("pubdown", 120);
    drop(unblock);
    retry(60, "scheduler settled", settled);
    let log = journal(CLIENT, "pubdown");
    assert_ne!(unit_result(CLIENT, "pubdown"), "success", "{log}");
    assert!(log.contains("publish failed"), "{log}");
    assert_eq!(built() - before, 1, "{log}");
    assert_eq!(failed() - failed_before, 1, "{log}");
}

#[test]
fn a_niks3_restart_does_not_cost_the_leader_its_role() {
    farm_ready();
    let was = leader();
    let yields = || journal_count(was, UNIT, "event=scheduler_yield");
    let before = yields();
    succeed(LB, &["systemctl", "restart", "niks3.service"]);
    wait_for_unit(LB, "niks3.service");
    retry(60, "scheduler settled", settled);
    assert_eq!(leader(), was);
    assert_eq!(yields(), before);
    build(&envoy(), "after-niks3-restart", &[]);
}

#[test]
fn scheduler_down_the_other_node_takes_the_lock_and_keeps_it() {
    farm_ready();
    let (was, nxt) = (leader(), standby());
    let pattern = "event=scheduler_take_over";
    let before = journal_count(nxt, UNIT, pattern);
    succeed(was, &["systemctl", "stop", "nix-grpc-daemon.service"]);
    wait_journal_above(nxt, UNIT, pattern, before, 30);
    retry(30, "one worker on the new scheduler", || {
        sched_workers(nxt) == 1
    });
    build(&envoy(), "on-standby", &[]);
    succeed(was, &["systemctl", "start", "nix-grpc-daemon.service"]);
    retry(60, "scheduler settled", settled);
    assert_eq!(leader(), nxt);
    assert_eq!(sched_workers(was), 0);
}

#[test]
fn clean_scheduler_restart_peers_are_told_and_running_builds_survive() {
    farm_ready();
    spawn_build("rs", "rs");
    wait_building();
    let who = building();
    let (was, nxt) = (leader(), standby());
    let pattern = "event=scheduler_restarting addr=";
    let before = journal_count(nxt, UNIT, pattern);
    // --no-block: a build on the leader drains first, so the restart only
    // completes after release_slow().
    succeed(
        was,
        &[
            "systemctl",
            "restart",
            "--no-block",
            "nix-grpc-daemon.service",
        ],
    );
    sleep(5);
    assert_eq!(building(), who, "restart killed or moved the build");
    release_slow();
    wait_journal_above(nxt, UNIT, pattern, before, 60);
    wait_unit_done("rs", 120);
    assert_unit_success("rs");
    assert_no_journal(CLIENT, "rs", "reconnecting");
    retry(60, "scheduler settled", settled);
}

#[test]
fn scheduler_restart_mid_build_finishes_without_a_double_build() {
    farm_ready();
    spawn_build("mid", "mid");
    wait_building();
    assert_eq!(building().len(), 1, "{:?}", building());
    // The scheduler forgets the build. If it ran on the leader it dies with
    // the daemon. Either way no second copy may start while one is alive.
    let ldr = leader();
    succeed(
        ldr,
        &["systemctl", "kill", "-s", "KILL", "nix-grpc-daemon.service"],
    );
    succeed(ldr, &["systemctl", "start", "nix-grpc-daemon.service"]);
    sleep(5);
    assert!(building().len() <= 1, "{:?}", building());
    release_until_done("mid", 120);
    assert_unit_success("mid");
}

#[test]
fn interrupting_the_client_stops_the_build_on_the_worker() {
    farm_ready();
    spawn_build("intr", "intr");
    wait_building();
    succeed(CLIENT, &["systemctl", "kill", "-s", "INT", "intr"]);
    retry(20, "the build stopped", || building().is_empty());
}

#[test]
fn a_deploy_mid_build_drains_and_the_new_generation_takes_over() {
    farm_ready();
    spawn_build("sw", "sw");
    wait_building();
    let busy = if building() == [WORKER1] {
        WORKER1
    } else {
        WORKER2
    };
    if busy == WORKER2 {
        succeed(
            WORKER2,
            &[
                "timeout",
                "120",
                "/run/current-system/specialisation/next/bin/switch-to-configuration",
                "test",
            ],
        );
    } else {
        succeed(WORKER1, &["systemctl", "reload", "nix-grpc-daemon.service"]);
    }
    succeed(busy, BUILDER);
    build(&envoy(), "during-drain", &[]);
    succeed(busy, &["pkill", "-f", "read -t [9]0 x"]);
    wait_unit_done("sw", 90);
    assert_unit_success("sw");
    wait_until_succeeds(
        busy,
        &[
            "sh",
            "-c",
            "systemctl is-active nix-grpc-daemon.service || systemctl start nix-grpc-daemon.service",
        ],
        60,
    );
    wait_members(&system(), &WORKERS);
    retry(90, "scheduler settled", settled);
}

#[test]
fn queue_gauges_show_a_burst_while_every_build_blocks() {
    farm_ready();
    let sys = system();
    let queued = || gauge_sum(leader(), r#"kind="queued""#);
    let slots = gauge_sum(leader(), r#"kind="slots""#);
    let tags = (0..slots + 2)
        .map(|i| format!("\"q{i}\""))
        .collect::<Vec<_>>()
        .join(" ");
    let burst = format!(
        "map (tag: import {} {{ inherit tag; }}) [ {tags} ]",
        expr("SLOW")
    );
    succeed(
        CLIENT,
        &[
            "systemd-run",
            "--unit",
            "burst",
            "nix",
            "build",
            "--store",
            &envoy(),
            "--eval-store",
            "auto",
            "--impure",
            "--expr",
            &burst,
        ],
    );
    // The Wants arrive within a second and nothing else happens until a build
    // ends, so only the trailing export can show the queue.
    retry(10, "two builds queued", || queued() == 2);
    retry(90, "burst finished", || {
        release_slow();
        run_t(CLIENT, &["systemctl", "is-active", "burst"], 60).code != 0
    });
    assert_unit_success("burst");
    retry(10, "queue empty", || queued() == 0);
    let waits = gauge(
        leader(),
        &format!(r#"nix_grpc_queue_seconds_count{{system="{sys}"}}"#),
    );
    assert!(waits >= slots + 2, "{waits}");
}

fn has_vip_build_info(line: &str) -> bool {
    line.starts_with("nix_grpc_build_info{")
        && line.ends_with("} 1")
        && line.contains(r#"worker="node-a""#)
        && line
            .split_once(r#"features=""#)
            .is_some_and(|(_, rest)| rest.split('"').next().unwrap_or("").contains("vip"))
}

#[test]
fn required_system_features_are_placed_or_refused() {
    farm_ready();
    let job = expr("JOB");
    let vip = format!(
        r#"map (tag: import {job} {{ inherit tag; features = ["vip"]; }}) ["f1" "f2" "f3"]"#
    );
    let o = run_t(
        CLIENT,
        &[
            "nix",
            "build",
            "-L",
            "--store",
            &envoy(),
            "--eval-store",
            "auto",
            "--expr",
            &vip,
            "--impure",
        ],
        300,
    );
    assert_eq!(o.code, 0, "{}", o.combined());
    let out = o.combined();
    assert!(out.contains("node-a: building "), "{out}");
    assert!(
        out.lines()
            .filter(|l| l.contains(": building"))
            .all(|l| l.contains("node-a")),
        "{out}"
    );
    assert!(
        worker_metrics(WORKER1)
            .iter()
            .any(|l| has_vip_build_info(l))
    );

    succeed(
        CLIENT,
        &[
            "systemd-run",
            "--unit",
            "gpu",
            "nix",
            "build",
            "-L",
            "--store",
            &format!("{}&restart-grace=5", envoy()),
            "--eval-store",
            "auto",
            "-f",
            &job,
            "--argstr",
            "tag",
            "f5",
            "--arg",
            "features",
            r#"["gpu"]"#,
        ],
    );
    let unplaceable = format!(
        r#"nix_grpc_sched_system{{features="gpu",kind="unplaceable",system="{}"}}"#,
        system()
    );
    retry(60, "one unplaceable build", || {
        gauge(leader(), &unplaceable) == 1
    });
    retry(60, "gpu build failed", || {
        unit_result(CLIENT, "gpu") == "exit-code"
    });
    let out = query(CLIENT, &["journalctl", "-u", "gpu", "-o", "cat"]);
    assert!(out.contains("features {gpu}"), "{out}");
    retry(30, "no unplaceable build", || {
        gauge(leader(), &unplaceable) == 0
    });
}

/// A store that takes no new file drains the worker like one without bytes,
/// though the bytes `minFree` asks for are free.
#[test]
fn no_free_inode_drains_a_worker_and_builds_go_to_the_other() {
    /// Worker1's store takes no new file while it has bytes to spare.
    struct NoInodes(String);
    impl Drop for NoInodes {
        fn drop(&mut self) {
            let opts = format!("remount,nr_inodes={}", self.0);
            run_t(WORKER1, &["mount", "-o", &opts, "/nix/.rw-store"], 60);
        }
    }
    farm_ready();
    let count = |p: &str| journal_count(WORKER1, UNIT, p);
    let (down, up) = (
        "event=unhealthy reason=low_disk",
        "event=healthy reason=low_disk",
    );
    let (down0, up0) = (count(down), count(up));
    let slots = || gauge_sum(leader(), r#"kind="slots""#);
    let slots0 = slots();
    let df = succeed(WORKER1, &["df", "--output=itotal,iused", "/nix/.rw-store"]);
    let mut cols = df.lines().last().unwrap().split_whitespace().map(String::from);
    let (total, used) = (cols.next().unwrap(), cols.next().unwrap());
    let opts = format!("remount,nr_inodes={used}");
    succeed(WORKER1, &["mount", "-o", &opts, "/nix/.rw-store"]);
    let lack = NoInodes(total);
    let out = fail(WORKER1, &["touch", "/nix/.rw-store/probe"]);
    assert!(out.contains("No space left on device"), "{out}");
    wait_journal_above(WORKER1, UNIT, down, down0, 30);
    let top = build(&envoy(), "noinode", &[]);
    assert_eq!(holders(&top), [WORKER2]);
    drop(lack);
    wait_journal_above(WORKER1, UNIT, up, up0, 30);
    // The scheduler hears of it a moment after the worker logs it.
    retry(30, "the scheduler counts the worker's slots again", || slots() == slots0);
}

#[test]
fn low_disk_drains_a_worker_and_builds_go_to_the_other() {
    farm_ready();
    let count = |p: &str| journal_count(WORKER1, UNIT, p);
    let (down, up) = (
        "event=unhealthy reason=low_disk",
        "event=healthy reason=low_disk",
    );
    let (down0, up0) = (count(down), count(up));
    let slots = || gauge_sum(leader(), r#"kind="slots""#);
    let slots0 = slots();
    let avail = succeed(WORKER1, &["df", "--output=avail", "-B1", "/nix/store"]);
    let avail: u64 = avail.lines().last().unwrap().trim().parse().unwrap();
    succeed(
        WORKER1,
        &[
            "fallocate",
            "-l",
            &(avail - 100 * 1024 * 1024).to_string(),
            "/nix/.rw-store/fill",
        ],
    );
    wait_journal_above(WORKER1, UNIT, down, down0, 30);
    let top = build(&envoy(), "drain", &[]);
    assert_eq!(holders(&top), [WORKER2]);
    succeed(WORKER1, &["rm", "/nix/.rw-store/fill"]);
    wait_journal_above(WORKER1, UNIT, up, up0, 30);
    // The scheduler hears of it a moment after the worker logs it.
    retry(30, "the scheduler counts the worker's slots again", || slots() == slots0);
}

/// Worker2's build logs go to a directory that takes no new file, while its
/// store has room.
struct NoLogDir;

impl NoLogDir {
    fn new() -> Self {
        let cmd = "mkdir -p /nix/var/log/nix/drvs && mount -t tmpfs -o nr_inodes=1 nolog /nix/var/log/nix/drvs";
        succeed(WORKER2, &["sh", "-c", cmd]);
        let guard = NoLogDir;
        let out = fail(WORKER2, &["mkdir", "/nix/var/log/nix/drvs/probe"]);
        assert!(out.contains("No space left on device"), "{out}");
        guard
    }
}

impl Drop for NoLogDir {
    fn drop(&mut self) {
        run_t(WORKER2, &["umount", "-l", "/nix/var/log/nix/drvs"], 60);
    }
}

/// Worker2's store below `minFree`: it drains, so the scheduler places
/// nothing there and the balancer sends it no store calls.
struct LowDisk;

impl LowDisk {
    const FILL: &'static str = "/nix/.rw-store/fill";

    fn new() -> Self {
        let down = "event=unhealthy reason=low_disk";
        let down0 = journal_count(WORKER2, UNIT, down);
        let avail = succeed(WORKER2, &["df", "--output=avail", "-B1", "/nix/store"]);
        let avail: u64 = avail.lines().last().unwrap().trim().parse().unwrap();
        let size = (avail - 100 * 1024 * 1024).to_string();
        succeed(WORKER2, &["fallocate", "-l", &size, Self::FILL]);
        let guard = LowDisk;
        wait_journal_above(WORKER2, UNIT, down, down0, 30);
        wait_members(&system(), &[WORKER1]);
        guard
    }

    /// Gives the bytes back and keeps the file, so no inode comes free, and
    /// waits until worker2 takes work again.
    fn end(&self) {
        let up = "event=healthy reason=low_disk";
        let up0 = journal_count(WORKER2, UNIT, up);
        succeed(WORKER2, &["truncate", "-s", "0", Self::FILL]);
        wait_journal_above(WORKER2, UNIT, up, up0, 30);
    }
}

impl Drop for LowDisk {
    fn drop(&mut self) {
        run_t(WORKER2, &["rm", "-f", Self::FILL], 60);
    }
}

/// Worker2's temp roots take no new file, while its store has inodes and
/// bytes to spare: a disk that the worker's own check does not watch.
struct NoRoots;

impl NoRoots {
    const ROOTS: &'static str = "/nix/var/nix/temproots";

    fn new() -> Self {
        succeed(WORKER2, &["mount", "-t", "tmpfs", "-o", "nr_inodes=1", "noroots", Self::ROOTS]);
        let guard = NoRoots;
        let out = fail(WORKER2, &["touch", &format!("{}/probe", Self::ROOTS)]);
        assert!(out.contains("No space left on device"), "{out}");
        guard
    }
}

impl Drop for NoRoots {
    fn drop(&mut self) {
        run_t(WORKER2, &["umount", "-l", Self::ROOTS], 60);
    }
}

/// Worker2's store takes no new file while it has bytes to spare, which
/// drains it. Nor does the directory of its substituter lookups, which shares
/// the store's disk where the store is not a tmpfs.
struct NoInodes(String);

const LOOKUPS: &str = "/var/cache/nix-grpc-daemon/nix";

impl NoInodes {
    fn new() -> Self {
        let df = succeed(WORKER2, &["df", "--output=itotal,iused", "/nix/.rw-store"]);
        let mut cols = df.lines().last().unwrap().split_whitespace().map(String::from);
        let (total, used) = (cols.next().unwrap(), cols.next().unwrap());
        let opts = format!("remount,nr_inodes={used}");
        succeed(WORKER2, &["mount", "-o", &opts, "/nix/.rw-store"]);
        let guard = NoInodes(total);
        succeed(WORKER2, &["mount", "-t", "tmpfs", "-o", "nr_inodes=1", "nolookups", LOOKUPS]);
        for probe in ["/nix/.rw-store/probe".to_string(), format!("{LOOKUPS}/probe")] {
            let out = fail(WORKER2, &["touch", &probe]);
            assert!(out.contains("No space left on device"), "{out}");
        }
        guard
    }
}

impl Drop for NoInodes {
    fn drop(&mut self) {
        run_t(WORKER2, &["umount", "-l", LOOKUPS], 60);
        let opts = format!("remount,nr_inodes={}", self.0);
        run_t(WORKER2, &["mount", "-o", &opts, "/nix/.rw-store"], 60);
    }
}

fn instantiate(attr: &str, tag: &str, extra: &[&str]) -> String {
    let dep = expr("DEP");
    let mut cmd = vec!["nix-instantiate", dep.as_str(), "-A", attr, "--argstr", "tag", tag];
    cmd.extend_from_slice(extra);
    succeed(CLIENT, &cmd).trim().to_string()
}

/// `nix build` through the balancer in a unit of its own.
fn spawn_nix_build(unit: &str, args: &[&str]) {
    let envoy = envoy();
    let mut cmd = vec!["systemd-run", "--unit", unit, "nix", "build", "--store", envoy.as_str()];
    cmd.extend(["--eval-store", "auto"]);
    cmd.extend_from_slice(args);
    succeed(CLIENT, &cmd);
}

/// Builds `drv` while a slow build that only worker1 may run holds its one
/// slot, so the scheduler places `drv` on worker2, which `lack` leaves
/// without room. Worker2 has to give the drv back for its disk, and worker1
/// builds it once it is free. Returns the client's log.
fn built_by_worker1_once_worker2_gave_it_back<G>(tag: &str, drv: &str, lack: impl FnOnce() -> G) -> String {
    // After a panic both builds are still going. They end here, not during
    // a later test.
    struct Release(String);
    impl Drop for Release {
        fn drop(&mut self) {
            release_slow();
            let ended = format!("while systemctl is-active -q {}; do sleep 1; done", self.0);
            run_t(CLIENT, &["timeout", "120", "sh", "-c", &ended], 180);
        }
    }
    let (busy, unit) = (format!("busy-{tag}"), format!("build-{tag}"));
    let slow = format!(
        r#"derivation {{ name = "{busy}"; system = builtins.currentSystem; requiredSystemFeatures = [ "vip" ]; builder = "/bin/sh"; args = [ "-c" "/bin/sh -c 'read -t 90 x < /dev/zero'; echo {tag} > $out" ]; }}"#
    );
    spawn_nix_build(&busy, &["--impure", "--expr", &slow]);
    let _release = Release(format!("{busy} {unit}"));
    retry(60, "a slow build holds worker1", || building() == [WORKER1]);
    // While worker2 drains, every call the client makes before its build is
    // placed reaches worker1. Once the build waits for a slot, the drain
    // ends and the scheduler places the build on worker2, still without room.
    let drain = LowDisk::new();
    let lack = lack();
    let count = |kinds: &[&str]| -> i64 {
        WORKERS
            .into_iter()
            .map(|w| kinds.iter().map(|kind| events(w, kind)).sum::<i64>())
            .sum()
    };
    let given = || count(&["given_back_TRANSIENT_FAILURE"]);
    // Every way a worker ends an assignment it took up, bar a build.
    let answered = || count(&["done_FAILED", "done_GIVEN_BACK"]);
    let (given0, answered0) = (given(), answered());
    let store_calls = || {
        ["QueryMissing", "QueryValidPaths", "AddMultipleToStore"]
            .into_iter()
            .map(|method| rpcs(WORKER2, method))
            .sum::<i64>()
    };
    let (queried1, calls2) = (rpcs(WORKER1, "QueryMissing"), store_calls());
    spawn_nix_build(&unit, &[&format!("{drv}^*")]);
    retry(60, "the build waits for a slot", || {
        gauge_sum(leader(), r#"kind="queued""#) > 0
    });
    assert!(
        rpcs(WORKER1, "QueryMissing") > queried1 && store_calls() == calls2,
        "the client's store calls did not all go to worker1"
    );
    drain.end();
    retry(180, "worker2 answered for the drv, or the build ended", || {
        answered() > answered0 || unit_state(CLIENT, &unit) != "active"
    });
    assert!(
        given() > given0,
        "worker2 did not give {drv} back for its disk\n{}",
        journal(CLIENT, &unit)
    );
    drop(lack);
    release_slow();
    wait_unit_done(&format!("{busy} {unit}"), 120);
    assert_unit_success(&unit);
    let out = succeed(CLIENT, &["nix-store", "-q", "--outputs", drv]);
    assert_eq!(holders(out.trim()), [WORKER1]);
    // Worker2 builds again. A build that ends there also clears the
    // scheduler's count of its failures, which would rest it at the third.
    let after = build(&envoy(), &format!("{tag}-after"), &["--arg", "features", r#"["w2"]"#]);
    assert_eq!(holders(&after), [WORKER2]);
    journal(CLIENT, &unit)
}

/// The nix-daemon cannot create the build's log: its error names the full
/// disk, and the other worker builds the drv.
#[test]
fn a_drv_whose_log_its_worker_cannot_create_is_built_by_the_other() {
    farm_ready();
    let drv = instantiate("input", "nolog", &[]);
    built_by_worker1_once_worker2_gave_it_back("nolog", &drv, NoLogDir::new);
}

/// Worker2 has no room for the drv's temp roots: the other worker gets the
/// drv. A store without inodes would drain worker2 before it took the drv.
#[test]
fn a_drv_its_worker_has_no_room_for_temp_roots_is_built_by_the_other() {
    farm_ready();
    let drv = instantiate("input", "nodisk", &[]);
    built_by_worker1_once_worker2_gave_it_back("nodisk", &drv, NoRoots::new);
}

/// An input in the cache that worker2 has no disk to fetch is not missing
/// on the farm: the drv moves to worker1 and nothing is built again.
#[test]
fn an_input_its_worker_has_no_disk_for_is_not_rebuilt() {
    farm_ready();
    // vip builds the input on worker1, the job may run anywhere.
    let vip = ["--arg", "features", r#"["vip"]"#, "--arg", "jobFeatures", "[]"];
    let input = instantiate("input", "nodiskin", &vip);
    let envoy = envoy();
    let installable = format!("{input}^*");
    succeed(
        CLIENT,
        &["nix", "build", "--no-link", "--store", &envoy, "--eval-store", "auto", &installable],
    );
    let drv = instantiate("job", "nodiskin", &vip);
    succeed(CLIENT, &["nix", "copy", "--to", &direct(WORKER2), &drv]);
    let log = built_by_worker1_once_worker2_gave_it_back("nodiskin", &drv, NoRoots::new);
    assert!(!log.contains("farm lacks"), "{log}");
}

/// A worker without room for an upload answers that it is unavailable, which
/// the client retries: behind the balancer the next try can reach a worker
/// that has room. A client that names the worker gives up when its
/// `restart-grace` is spent. A path only the cache has it still serves, which
/// needs no new file, also when it has looked nothing up since it started.
#[test]
fn an_upload_its_worker_has_no_disk_for_is_retried() {
    succeed(WORKER2, &["systemctl", "restart", UNIT]);
    farm_ready();
    let drv = instantiate("input", "nodiskup", &[]);
    let src = "head -c 64 /dev/urandom > /tmp/nodiskfetch && nix store add-file /tmp/nodiskfetch";
    let src = succeed(CLIENT, &["sh", "-c", src]).trim().to_string();
    succeed(CLIENT, &["nix", "copy", "--to", &direct(WORKER1), &src]);
    let store = format!("{}&restart-grace=1", direct(WORKER2));
    let _lack = (NoRoots::new(), NoInodes::new());
    let o = run_t(CLIENT, &["nix", "copy", "--to", &store, &drv], 60);
    let out = o.combined();
    assert!(
        o.code != 0 && out.contains("out of space: ") && out.contains(", retrying"),
        "{out}"
    );
    let dump = r#"nix store dump-path --store "$1" "$2" > /dev/null"#;
    let o = run_t(CLIENT, &["sh", "-c", dump, "sh", &store, &src], 60);
    assert_eq!(o.code, 0, "{}", o.combined());
    fail(WORKER2, &["test", "-e", &src]);
}

/// The balancer sends a request to the worker in its `x-nix-worker` header,
/// for a system both workers build for and for one that nobody builds for.
/// Any other worker would refuse the build as "not scheduled here".
/// Counts requests, so nothing else may use the balancer meanwhile.
#[test]
fn x_nix_worker_picks_the_worker_on_every_system() {
    farm_ready();
    for cluster in ["riscv64-linux", "s390x-linux"] {
        wait_members(cluster, &WORKERS);
        let before = requests(cluster);
        // Any method will do: envoy counts the request at the host it picked.
        let script = format!(
            r#"for i in $(seq 20); do curl -s --http2 -o /dev/null --cacert {c}/public-ca.pem --cert {c}/ci.pem --key {c}/ci.key \
                 -H 'content-type: application/grpc' -H 'te: trailers' -H 'x-nix-system: {cluster}' -H 'x-nix-worker: {ip}:50051' \
                 --data-binary '' https://lb:50051/nix.remote.NixRemote/Probe || exit 1; done"#,
            c = certs(),
            ip = env("NGS_WORKER1_IP"),
        );
        succeed(LB, &["sh", "-c", &script]);
        let sent: Vec<(Node, i64)> = requests(cluster)
            .into_iter()
            .zip(before)
            .map(|((node, after), (_, before))| (node, after - before))
            .collect();
        assert_eq!(sent, vec![(WORKER1, 20), (WORKER2, 0)], "{cluster}");
    }
}

/// An input whose NAR the bucket lost is rebuilt and re-published, and both
/// of its users (one per worker) wait for that build. Both workers must be
/// free, or one user starts after the rebuild.
#[test]
fn an_input_whose_nar_the_cache_lost_is_built_again() {
    farm_ready();
    let (tag, dep) = ("lostnar", expr("DEP"));
    // vip pins it to worker1; copying it there publishes it to niks3.
    let input = succeed(
        CLIENT,
        &[
            "nix-build",
            "--no-out-link",
            "--option",
            "extra-system-features",
            "vip",
            &dep,
            "-A",
            "input",
            "--argstr",
            "tag",
            tag,
            "--arg",
            "features",
            r#"["vip"]"#,
        ],
    )
    .trim()
    .to_string();
    succeed(
        CLIENT,
        &[
            "nix",
            "copy",
            "--no-check-sigs",
            "--to",
            &direct(WORKER1),
            &input,
        ],
    );
    succeed(CLIENT, &["nix-store", "--delete", &input]);
    succeed(WORKER1, &["nix-store", "--delete", &input]);
    lose_nar(&input);
    let missed = |w| events(w, "input_not_substitutable");
    let (missed1, missed2) = (missed(WORKER1), missed(WORKER2));
    let users = format!(
        r#"map (f: (import {dep} {{ tag = "{tag}"; salt = f; features = [ "vip" ]; jobFeatures = [ f ]; }}).job) [ "vip" "w2" ]"#
    );
    let o = run_t(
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
            &users,
        ],
        300,
    );
    assert_eq!(o.code, 0, "{}", o.combined());
    assert!(
        missed(WORKER1) > missed1 && missed(WORKER2) > missed2,
        "not both users missed {input}"
    );
}
