//! tests/handover.nix: a node that is its own scheduler's only builder,
//! reloaded while a build runs into other configurations (its
//! specialisations). Every wait has a deadline: `retry`, `run_t`,
//! `wait_journal_above`, and the 300 s of `succeed`.
use crate::fixtures::*;
use crate::harness::{MACHINE, env, journal_count, metrics, query, retry, unit_result};

const UNIT: &str = "nix-grpc-daemon.service";
const METRICS_PORT: u16 = 9464;
// For one step of the test to follow another.
const STEP_SECS: u64 = 120;

fn main_pid() -> String {
    query(MACHINE, &["systemctl", "show", "-P", "MainPID", UNIT])
        .trim()
        .to_string()
}

fn exe(pid: &str) -> String {
    query(MACHINE, &["readlink", &format!("/proc/{pid}/exe")])
        .trim()
        .to_string()
}

fn alive(pid: &str) -> bool {
    run_t(&["test", "-d", &format!("/proc/{pid}")], STEP_SECS).code == 0
}

fn store() -> String {
    // Short, so a refused build fails while the test still waits for it.
    format!("{STORE}&restart-grace=20")
}

fn build_argv<'a>(store: &'a str, slow: &'a str, tag: &'a str, hold: bool) -> Vec<&'a str> {
    vec![
        "nix",
        "build",
        "-L",
        "--no-link",
        "--print-out-paths",
        "--store",
        store,
        "--eval-store",
        "local",
        "-f",
        slow,
        "--argstr",
        "tag",
        tag,
        "--arg",
        "hold",
        if hold { "true" } else { "false" },
    ]
}

fn starts(tag: &str) -> usize {
    query(MACHINE, &["journalctl", "-u", tag])
        .lines()
        .filter(|l| l.contains(&format!("SLOW-STARTED-{tag}")))
        .count()
}

// A build through gRPC in unit `tag` that runs until `release`d; returns
// once it runs.
fn start_build(tag: &str) {
    let slow = env("NGS_SLOW_EXPR");
    let store = store();
    let out = format!(r#""$@" > /root/{tag}.out"#);
    let mut argv = vec![
        "systemd-run",
        "--unit",
        tag,
        // systemd-run looks up only `sh` on our PATH, the unit's is bare.
        "--setenv=PATH=/run/current-system/sw/bin",
        "sh",
        "-c",
        &out,
        "sh",
    ];
    argv.extend(build_argv(&store, &slow, tag, true));
    succeed(&argv);
    retry(STEP_SECS, "the build started", || starts(tag) > 0);
}

// Lets the running build of `tag` end: its builder reads a line from the
// fifo in its build directory. Nix starts a builder with its base name as
// argv[0], so the command line is `sh -c mkfifo ...`, which this probe's
// own does not start with. The fifo is opened without blocking: with no
// reader the open fails instead of waiting for one.
fn release(tag: &str) {
    let script = r#"p=$(pgrep -f "^sh -c mkfifo release; echo SLOW-STARTED-$1 ") && python3 -c '
import os, sys
os.write(os.open(sys.argv[1], os.O_WRONLY | os.O_NONBLOCK), b"\n")' "/proc/$p/cwd/release""#;
    retry(STEP_SECS, &format!("{tag} released"), || {
        run_t(&["sh", "-c", script, "sh", tag], STEP_SECS).code == 0
    });
}

// Waits for the build in unit `tag` and checks that it ran once, succeeded
// and left a valid output.
fn finished_once(tag: &str) {
    retry(STEP_SECS, &format!("{tag} ended"), || {
        assert_eq!(starts(tag), 1, "build {tag} was started again");
        !matches!(unit_state(tag).as_str(), "active" | "activating")
    });
    assert_eq!(
        unit_result(MACHINE, tag),
        "success",
        "{}",
        query(MACHINE, &["journalctl", "-u", tag])
    );
    let out = succeed(&["cat", &format!("/root/{tag}.out")])
        .trim()
        .to_string();
    succeed(&["nix-store", "--verify-path", &out]);
    assert_eq!(succeed(&["cat", &out]).trim(), tag);
}

// A short build, which has to succeed: one the daemon refuses fails once
// the store's restart-grace has run out.
fn quick_build(tag: &str) {
    let slow = env("NGS_SLOW_EXPR");
    let store = store();
    let out = run_t(&build_argv(&store, &slow, tag, false), STEP_SECS);
    assert_eq!(out.code, 0, "build {tag} failed:\n{}", out.combined());
}

// `config` is a path under the base system: a specialisation, or `.` for
// the configuration they are of.
fn switch_to(config: &str) -> crate::harness::Out {
    let bin = format!(
        "{}/{config}/bin/switch-to-configuration",
        env("NGS_BASE_SYSTEM")
    );
    run_t(&[&bin, "test"], STEP_SECS)
}

// The upgrade: a switch to a configuration with another daemon package
// reloads the unit. Returns the old and the new main process once the node
// is handed over.
fn hand_over_to(config: &str) -> (String, String) {
    let old = main_pid();
    let handed = journal_count(MACHINE, UNIT, "event=handed_over pid=");
    let out = switch_to(config);
    assert_eq!(out.code, 0, "{}", out.combined());
    wait_journal_above(UNIT, "event=handed_over pid=", handed, STEP_SECS);
    let new = main_pid();
    assert_ne!(new, old, "no new main process after the reload");
    (old, new)
}

// When systemd last heard from the unit's main process, on its monotonic
// clock; 0 while the unit's watchdog is stopped.
fn watchdog_ping() -> u64 {
    let stamp = query(
        MACHINE,
        &["systemctl", "show", "-P", "WatchdogTimestampMonotonic", UNIT],
    );
    stamp.trim().parse().unwrap_or(0)
}

// Whether process `pid` wrote a line with `event` to the journal.
fn logged(pid: &str, event: &str) -> bool {
    let own = format!("_PID={pid}");
    let journal = query(MACHINE, &["journalctl", "--no-pager", &own]);
    journal.contains(event)
}

// How many clients the scheduler behind the metrics port has; 0 while
// nothing answers there.
fn sched_clients() -> f64 {
    let url = format!("http://127.0.0.1:{METRICS_PORT}/metrics");
    let out = run_t(&["curl", "-sf", &url], STEP_SECS);
    let count = out
        .stdout
        .lines()
        .find_map(|l| l.strip_prefix(r#"nix_grpc_sched{kind="clients"} "#))
        .and_then(|n| n.trim().parse().ok());
    count.unwrap_or(0.0)
}

#[test]
fn a_reload_hands_the_node_over_while_a_build_runs() {
    quick_build("warm");
    assert_eq!(unit_state(UNIT), "active");
    // Two builds: every slot of the node is taken (tests/handover.nix).
    start_build("long");
    start_build("fill");
    let placed = "event=assigned drv=.*-slow-long.drv";
    let before = journal_count(MACHINE, UNIT, placed);
    let (old, new) = hand_over_to("specialisation/next");
    assert!(exe(&new).contains("nix-grpc-daemon-next"), "{}", exe(&new));

    // The new main process got systemd's notify socket from the old one:
    // its pings reach the unit's watchdog, which would end the unit without
    // them, and a restart of the unit would bring another main process.
    let pinged = watchdog_ping();
    retry(
        STEP_SECS,
        "the unit's main process pinged the watchdog",
        || watchdog_ping() > pinged,
    );
    assert_eq!(main_pid(), new, "the unit was restarted");

    // The old scheduler sent its clients over: the new one, which serves
    // the metrics on the port the old one had, has both.
    retry(
        STEP_SECS,
        "the clients of the running builds came to the new scheduler",
        || sched_clients() >= 2.0,
    );

    // They ask it for the builds that still run at the old process, and
    // say so: those take no slot here, and the new generation takes a
    // build while the old one runs as many as the node has slots.
    quick_build("after");
    for tag in ["long", "fill"] {
        assert_eq!(
            unit_state(tag),
            "active",
            "{tag} was over before the build after it, which then proves nothing"
        );
    }
    assert_eq!(
        journal_count(MACHINE, UNIT, placed),
        before,
        "the new scheduler placed a build that runs at the old process"
    );

    // Both builds complete, once, and their outputs are valid.
    for tag in ["long", "fill"] {
        release(tag);
        finished_once(tag);
    }

    // The old process goes once its build is over, and the new one sees it go.
    retry(STEP_SECS, "the old generation exited", || !alive(&old));
    assert_journal(UNIT, "event=handed_over_exit");
    wait_journal_above(
        UNIT,
        &format!("event=predecessor_exited pid={old}"),
        0,
        STEP_SECS,
    );
    assert_eq!(main_pid(), new);
    assert_eq!(unit_state(UNIT), "active");
    quick_build("later");
    // The old process left by its own exit.
    assert_no_journal(UNIT, "terminate called");
}

// The new generation is told to stop while the old one still builds: it
// drains and waits for the old one, whose build systemd would end with the
// unit's main process. The tests run one at a time, by name: the one above
// left the node on `next`.
#[test]
fn a_stop_after_a_handover_waits_for_the_old_generation() {
    quick_build("warm-stop");
    start_build("stop-long");
    let (old, new) = hand_over_to(".");
    succeed(&["kill", "-TERM", &new]);
    retry(
        STEP_SECS,
        "the new generation drains",
        || logged(&new, "event=draining"),
    );
    release("stop-long");
    finished_once("stop-long");
    retry(STEP_SECS, "the old generation exited", || !alive(&old));
    wait_journal_above(
        UNIT,
        &format!("event=predecessor_exited pid={old}"),
        0,
        STEP_SECS,
    );
    retry(STEP_SECS, "the stopped generation exited", || !alive(&new));
}

// A main process from before takeovers offers none: the reload's command
// tells it to drain, as a reload did then, and succeeds. Any process that
// does not listen for a successor stands for it.
#[test]
fn a_main_process_without_an_offer_is_told_to_drain() {
    let unit = "no-offer";
    succeed(&["systemd-run", "--unit", unit, "sleep", "infinity"]);
    let pid = query(MACHINE, &["systemctl", "show", "-P", "MainPID", unit])
        .trim()
        .to_string();
    assert!(alive(&pid), "unit {unit} has no main process: {pid}");
    // The daemon's executable, from the unit once a build has started it.
    quick_build("no-offer-warm");
    let daemon = exe(&main_pid());
    let out = run_t(&[&daemon, "--take-over", &pid], STEP_SECS);
    assert_eq!(
        out.code,
        0,
        "--take-over of a process without an offer failed:\n{}",
        out.combined()
    );
    assert!(
        out.stderr
            .contains(&format!("process {pid} offers no takeover")),
        "{}",
        out.combined()
    );
    retry(
        STEP_SECS,
        "the process without an offer was told to drain",
        || !alive(&pid),
    );
    assert_eq!(unit_state(UNIT), "active");
}

// The new generation cannot start: the reload fails and the old one takes
// builds again at once.
#[test]
fn a_takeover_that_fails_leaves_the_old_generation_serving() {
    quick_build("warm-broken");
    start_build("broken-long");
    let old = main_pid();
    let failed = journal_count(MACHINE, UNIT, "event=takeover_failed");
    let out = switch_to("specialisation/broken");
    assert_ne!(
        out.code, 0,
        "the reload into a daemon that cannot start succeeded"
    );
    wait_journal_above(UNIT, "event=takeover_failed", failed, STEP_SECS);
    assert_eq!(main_pid(), old);
    quick_build("broken-after");
    assert!(!metrics(MACHINE, METRICS_PORT).is_empty());
    release("broken-long");
    finished_once("broken-long");
}
