use std::time::Instant;

use super::helpers::*;
use crate::harness::*;

fn probe(query: &str) -> String {
    let system = succeed(CLIENT, &["readlink", "-f", "/run/current-system"]);
    let o = run(
        CLIENT,
        &[
            "nix",
            "path-info",
            "--store",
            &format!("grpc://lb:50051?{query}"),
            system.trim(),
        ],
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
             until nix-store --delete {top}; do sleep 0.2; done"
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
    wait_building("dedup1");
    spawn_build("dedup2", "dedup");
    wait_attached(before);
    release_slow();
    wait_unit_done("dedup1 dedup2");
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
                let o = run(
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
    let o = run(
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
    wait_building("share1");
    spawn_build("share2", "share");
    wait_attached(before);
    succeed(CLIENT, &["systemctl", "kill", "-s", "INT", "share1"]);
    wait_unit_done("share1");
    wait_building("share2");
    release_slow();
    wait_unit_done("share2");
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
    wait_building("twice");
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
    retry(&[(winner, "twice-local")], "the local build of twice runs", || {
        run(winner, BUILDER).code == 0
    });
    run(winner, &["pkill", "-f", "read -t [9]0 x"]);
    retry(&[], "twice-local ended", || ended(winner, "twice-local"));
    let mut eval = vec!["nix", "eval", "--raw"];
    eval.extend_from_slice(&args);
    eval.push("outPath");
    let out = succeed(CLIENT, &eval);
    let push = format!("{} {out}", env("NGS_NIKS3_PUSH"));
    succeed(winner, &["sh", "-c", &push]);

    run(loser, &["pkill", "-f", "read -t [9]0 x"]);
    wait_unit_done("twice");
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
    wait_building("left");
    block("-I");
    let unblock = Unblock;
    release_slow();
    retry(&[], "the build finished", || built() > before);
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
    wait_until_succeeds(CLIENT, &query);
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
    wait_building("pubdown");
    block("-I");
    let unblock = Unblock;
    release_slow();
    wait_unit_done("pubdown");
    drop(unblock);
    retry(&[], "scheduler settled", settled);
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
    retry(&[], "scheduler settled", settled);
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
    wait_journal_above(nxt, UNIT, pattern, before, &[UNIT]);
    retry(&[], "one worker on the new scheduler", || {
        sched_workers(nxt) == 1
    });
    build(&envoy(), "on-standby", &[]);
    succeed(was, &["systemctl", "start", "nix-grpc-daemon.service"]);
    retry(&[], "scheduler settled", settled);
    assert_eq!(leader(), nxt);
    assert_eq!(sched_workers(was), 0);
}

#[test]
fn clean_scheduler_restart_peers_are_told_and_running_builds_survive() {
    farm_ready();
    spawn_build("rs", "rs");
    wait_building("rs");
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
    wait_journal_above(nxt, UNIT, pattern, before, &[UNIT]);
    wait_unit_done("rs");
    assert_unit_success("rs");
    assert_no_journal(CLIENT, "rs", "reconnecting");
    retry(&[], "scheduler settled", settled);
}

#[test]
fn scheduler_restart_mid_build_finishes_without_a_double_build() {
    farm_ready();
    spawn_build("mid", "mid");
    wait_building("mid");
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
    release_until_done("mid");
    assert_unit_success("mid");
}

#[test]
fn interrupting_the_client_stops_the_build_on_the_worker() {
    farm_ready();
    spawn_build("intr", "intr");
    wait_building("intr");
    // The scheduler's line for the build's end, and for its revoke.
    let done = "slow-intr.*outcome=";
    let cancelled = || journal_count(leader(), UNIT, "slow-intr.*outcome=CANCELLED");
    let (done0, cancelled0) = (journal_count(leader(), UNIT, done), cancelled());
    succeed(CLIENT, &["systemctl", "kill", "-s", "INT", "intr"]);
    // Not cancelled: the scheduler holds the build for a minute
    // (Core::holdMs) as a client's that left, then revokes it, before the
    // slow build would end by itself (90 s, tests/farm.nix). Either way
    // the build ends, and the scheduler logs how.
    sleep(10);
    assert!(!building().is_empty(), "the interrupt ended the build: a Cancel reached the scheduler");
    wait_journal_above(leader(), UNIT, done, done0, &[]);
    assert!(cancelled() > cancelled0, "the build ended by itself, not by the scheduler's revoke");
}

#[test]
fn a_client_interrupted_while_its_build_waits_for_a_worker_leaves() {
    farm_ready();
    succeed(
        CLIENT,
        &[
            "systemd-run",
            "--unit",
            "idle",
            "nix",
            "build",
            "--store",
            &envoy(),
            "--eval-store",
            "auto",
            "-f",
            &expr("JOB"),
            "--argstr",
            "tag",
            "idle",
            "--arg",
            "features",
            r#"["gpu"]"#,
        ],
    );
    // A client that does not leave must not stay for the next test.
    struct Stop;
    impl Drop for Stop {
        fn drop(&mut self) {
            run(CLIENT, &["systemctl", "stop", "idle"]);
        }
    }
    let _stop = Stop;
    // No worker offers the feature: the build waits at the scheduler and no
    // call of the client runs.
    let unplaceable = format!(
        r#"nix_grpc_sched_system{{features="gpu",kind="unplaceable",system="{}"}}"#,
        system()
    );
    retry(&[(CLIENT, "idle")], "one unplaceable build", || {
        gauge(leader(), &unplaceable) == 1
    });
    succeed(CLIENT, &["systemctl", "kill", "-s", "INT", "idle"]);
    wait_unit_done("idle");
    retry(&[], "no unplaceable build", || {
        gauge(leader(), &unplaceable) == 0
    });
}

#[test]
fn a_deploy_mid_build_drains_and_the_new_generation_takes_over() {
    farm_ready();
    spawn_build("sw", "sw");
    wait_building("sw");
    let busy = if building() == [WORKER1] {
        WORKER1
    } else {
        WORKER2
    };
    if busy == WORKER2 {
        succeed(
            WORKER2,
            &["/run/current-system/specialisation/next/bin/switch-to-configuration", "test"],
        );
    } else {
        succeed(WORKER1, &["systemctl", "reload", "nix-grpc-daemon.service"]);
    }
    succeed(busy, BUILDER);
    build(&envoy(), "during-drain", &[]);
    succeed(busy, &["pkill", "-f", "read -t [9]0 x"]);
    wait_unit_done("sw");
    assert_unit_success("sw");
    wait_until_succeeds(
        busy,
        &[
            "sh",
            "-c",
            "systemctl is-active nix-grpc-daemon.service || systemctl start nix-grpc-daemon.service",
        ],
    );
    wait_members(&system(), &WORKERS);
    retry(&[], "scheduler settled", settled);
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
    retry(&[(CLIENT, "burst")], "two builds queued", || queued() == 2);
    release_until_done("burst");
    assert_unit_success("burst");
    retry(&[], "queue empty", || queued() == 0);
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
    let o = run(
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
    retry(&[(CLIENT, "gpu")], "one unplaceable build", || {
        gauge(leader(), &unplaceable) == 1
    });
    retry(&[], "gpu build failed", || {
        unit_result(CLIENT, "gpu") == "exit-code"
    });
    let out = query(CLIENT, &["journalctl", "-u", "gpu", "-o", "cat"]);
    assert!(out.contains("features {gpu}"), "{out}");
    retry(&[], "no unplaceable build", || {
        gauge(leader(), &unplaceable) == 0
    });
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
    wait_journal_above(WORKER1, UNIT, down, down0, &[UNIT]);
    let top = build(&envoy(), "drain", &[]);
    assert_eq!(holders(&top), [WORKER2]);
    succeed(WORKER1, &["rm", "/nix/.rw-store/fill"]);
    wait_journal_above(WORKER1, UNIT, up, up0, &[UNIT]);
    // The scheduler hears of it a moment after the worker logs it.
    retry(&[], "the scheduler counts the worker's slots again", || slots() == slots0);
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
    let o = run(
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
    );
    assert_eq!(o.code, 0, "{}", o.combined());
    assert!(
        missed(WORKER1) > missed1 && missed(WORKER2) > missed2,
        "not both users missed {input}"
    );
}

/// Moves the scheduler to `w`.
fn lead(w: Node) {
    if leader() == w {
        return;
    }
    let was = leader();
    let pattern = "event=scheduler_take_over";
    let before = journal_count(w, UNIT, pattern);
    succeed(was, &["systemctl", "stop", "nix-grpc-daemon.service"]);
    wait_journal_above(w, UNIT, pattern, before, &[UNIT]);
    succeed(was, &["systemctl", "start", "nix-grpc-daemon.service"]);
    wait_members(&system(), &WORKERS);
    retry(&[], "scheduler settled", settled);
    assert_eq!(leader(), w);
}

#[test]
fn a_build_whose_stream_is_cut_while_its_client_rests_goes_on() {
    farm_ready();
    // Then the balancer's connections to worker1 carry the build only.
    lead(WORKER2);
    succeed(
        CLIENT,
        &[
            "systemd-run",
            "--unit",
            "flap",
            "nix",
            "build",
            "--store",
            // Cuts after which the client attaches again do not count.
            &format!("{}&reschedule-retries=1", envoy()),
            "--eval-store",
            "auto",
            "-f",
            &expr("SLOW"),
            "--argstr",
            "tag",
            "flap",
            "--arg",
            "features",
            r#"["vip"]"#,
        ],
    );
    // A failure here must not leave its build to the next test.
    struct Stop;
    impl Drop for Stop {
        fn drop(&mut self) {
            run(CLIENT, &["systemctl", "kill", "-s", "CONT", "flap"]);
            run(CLIENT, &["systemctl", "stop", "flap"]);
            release_slow();
        }
    }
    let _stop = Stop;
    wait_building("flap");
    assert_eq!(building(), [WORKER1]);
    let ip = env("NGS_WORKER1_IP");
    // The scheduler's line for a build its builder ended.
    let ended = || journal_count(WORKER2, UNIT, "slow-flap.*outcome=CANCELLED");
    let ended0 = ended();
    // The first cut finds the client frozen. After the others the client
    // rests by itself before it asks again, and only its follow keeps the
    // scheduler from ending the build meanwhile.
    for cut in 1..=3 {
        let attached = events(WORKER1, "attached");
        if cut == 1 {
            // Frozen, the client cannot ask for its build again.
            succeed(CLIENT, &["systemctl", "kill", "-s", "STOP", "flap"]);
        }
        // Like a tunnel or proxy on the way resetting the stream.
        succeed(LB, &["ss", "-tK", "dst", &ip, "dport", "=", ":50051"]);
        if cut == 1 {
            // Far longer than a builder takes to see that its call is gone.
            sleep(3);
            succeed(CLIENT, &["systemctl", "kill", "-s", "CONT", "flap"]);
        }
        let mut again = false;
        retry(&[(CLIENT, "flap")], "the client attached again, or the build ended", || {
            again = events(WORKER1, "attached") > attached;
            again || ended() > ended0
        });
        assert_eq!(
            ended(),
            ended0,
            "the builder ended the build while its client rested (cut {cut})"
        );
        assert!(
            again,
            "the client did not attach to its build after cut {cut}"
        );
    }
    release_slow();
    wait_unit_done("flap");
    assert_unit_success("flap");
}

/// A client that asks the scheduler to keep its builds (`grpc-linger`) is
/// killed while its build waits in the queue for a feature no builder has:
/// the build counts as `lingering`, and is forgotten once that time is over.
#[test]
fn a_queued_build_is_kept_for_the_linger_its_client_asked() {
    farm_ready();
    let series = |kind: &str| {
        gauge(
            leader(),
            &format!(
                r#"nix_grpc_sched_system{{features="linger",kind="{kind}",system="{}"}}"#,
                system()
            ),
        )
    };
    succeed(
        CLIENT,
        &[
            "systemd-run",
            "--unit",
            "linger",
            "nix",
            "build",
            "--store",
            &envoy(),
            "--eval-store",
            "auto",
            "--option",
            "grpc-linger",
            "20",
            "-f",
            &expr("JOB"),
            "--argstr",
            "tag",
            "linger",
            "--arg",
            "features",
            r#"["linger"]"#,
        ],
    );
    retry(&[(CLIENT, "linger")], "the build waits in the queue", || series("queued") > 0);
    succeed(CLIENT, &["systemctl", "kill", "-s", "KILL", "linger"]);
    retry(&[], "the queued build is kept", || series("lingering") > 0);
    retry(&[], "the kept build is forgotten", || {
        series("lingering") == 0
    });
}

/// A client that names its lease (`grpc-lease`) is killed while its build
/// waits in the queue: the build is kept for the lease. A Release of that
/// lease (`release-lease=true`) reports the one build it held and ends the
/// keeping at once.
#[test]
fn a_release_ends_the_lease_that_keeps_a_queued_build() {
    farm_ready();
    let lease = "e2e-chain-lease";
    let series = |kind: &str| {
        gauge(
            leader(),
            &format!(
                r#"nix_grpc_sched_system{{features="lease",kind="{kind}",system="{}"}}"#,
                system()
            ),
        )
    };
    succeed(
        CLIENT,
        &[
            "systemd-run",
            "--unit",
            "lease",
            "nix",
            "build",
            "--store",
            &envoy(),
            "--eval-store",
            "auto",
            "--option",
            "grpc-linger",
            "60",
            "--option",
            "grpc-lease",
            lease,
            "-f",
            &expr("JOB"),
            "--argstr",
            "tag",
            "lease",
            "--arg",
            "features",
            r#"["lease"]"#,
        ],
    );
    retry(&[(CLIENT, "lease")], "the build waits in the queue", || series("queued") > 0);
    succeed(CLIENT, &["systemctl", "kill", "-s", "KILL", "lease"]);
    retry(&[], "the queued build is kept", || series("lingering") > 0);
    let release = format!("{}&release-lease=true", envoy());
    let o = run(
        CLIENT,
        &[
            "nix",
            "store",
            "info",
            "--store",
            &release,
            "--option",
            "grpc-lease",
            lease,
        ],
    );
    let out = o.combined();
    assert!(
        o.code == 0 && out.contains("released lease e2e-chai on ") && out.contains(": 1 builds"),
        "{out}"
    );
    retry(&[], "the released build is forgotten", || {
        series("lingering") == 0
    });
}
