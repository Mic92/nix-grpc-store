//! tests/handover.nix: a node that is its own scheduler's only builder,
//! reloaded while a build runs into another configuration.
use crate::fixtures::*;
use crate::harness::{MACHINE, journal_count, query, retry, unit_result};

const UNIT: &str = "nix-grpc-daemon.service";
// A step: a reload, a build, a process's exit.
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
    run_t(&["test", "-d", &format!("/proc/{pid}")], 60).code == 0
}

fn build_argv<'a>(slow: &'a str, tag: &'a str, hold: bool) -> Vec<&'a str> {
    vec![
        "nix",
        "build",
        "-L",
        "--no-link",
        "--print-out-paths",
        "--store",
        STORE,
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
    submit(tag, tag);
    retry(STEP_SECS, &format!("{tag} started"), || starts(tag) > 0);
}

// Asks in unit `unit` for the build of `tag`, held until `release`d.
fn submit(unit: &str, tag: &str) {
    let slow = env("NGS_SLOW_EXPR");
    let out = format!(r#""$@" > /root/{unit}.out"#);
    let mut argv = vec![
        "systemd-run",
        "--unit",
        unit,
        // systemd-run looks up only `sh` on our PATH, the unit's is bare.
        "--setenv=PATH=/run/current-system/sw/bin",
        "sh",
        "-c",
        &out,
        "sh",
    ];
    argv.extend(build_argv(&slow, tag, true));
    succeed(&argv);
}

// The sum of the main process's `metric` samples of `kind`.
fn gauge(metric: &str, kind: &str) -> u64 {
    let script = "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:9464/metrics').read().decode())";
    let pattern = format!("kind=\"{kind}\"");
    query(MACHINE, &["python3", "-c", script])
        .lines()
        .filter(|l| l.starts_with(&format!("{metric}{{")) && l.contains(&pattern))
        .filter_map(|l| l.rsplit(' ').next()?.parse::<f64>().ok())
        .sum::<f64>() as u64
}

// The node's scheduler's count of `kind` (running, queued), over every system.
fn sched(kind: &str) -> u64 {
    gauge("nix_grpc_sched_system", kind)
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
        run_t(&["sh", "-c", script, "sh", tag], 60).code == 0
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
    let out = succeed(&["cat", &format!("/root/{tag}.out")]).trim().to_string();
    succeed(&["nix-store", "--verify-path", &out]);
    assert_eq!(succeed(&["cat", &out]).trim(), tag);
}

// A short build, which has to succeed.
fn quick_build(tag: &str) {
    let slow = env("NGS_SLOW_EXPR");
    let out = run_t(&build_argv(&slow, tag, false), STEP_SECS);
    assert_eq!(out.code, 0, "build {tag} failed:\n{}", out.combined());
}

// A configuration whose daemon is not the running configuration's: the
// specialisation, or `.` for the configuration it is of.
fn other() -> &'static str {
    let next = format!("{}/specialisation/next", env("NGS_BASE_SYSTEM"));
    let resolve = |path: &str| query(MACHINE, &["readlink", "-f", path]).trim().to_string();
    if resolve("/run/current-system") == resolve(&next) {
        "."
    } else {
        "specialisation/next"
    }
}

// When systemd last heard from the unit's main process, on its monotonic
// clock.
fn watchdog_ping() -> u64 {
    query(MACHINE, &["systemctl", "show", "-P", "WatchdogTimestampMonotonic", UNIT])
        .trim()
        .parse()
        .unwrap_or(0)
}

// Reloads the unit by a switch to the configuration the machine is not in,
// whose daemon is another package: returns once the reload is done, with the
// new main process.
fn switch_over(from: &str) -> String {
    let handed = journal_count(MACHINE, UNIT, "event=handed_over pid=");
    // Read now: a generation with nothing left to drain is gone at once.
    let from_exe = exe(from);
    let target = other();
    let bin = format!("{}/{target}/bin/switch-to-configuration", env("NGS_BASE_SYSTEM"));
    let out = run_t(&[&bin, "test"], STEP_SECS);
    assert_eq!(out.code, 0, "{}", out.combined());
    wait_journal_above(UNIT, "event=handed_over pid=", handed, STEP_SECS);
    let new = main_pid();
    assert_ne!(new, from, "no new main process after the reload");
    assert_ne!(exe(&new), from_exe);
    assert_journal(UNIT, &format!("event=handed_over pid={new}"));
    new
}

// Where main process `pid` offers takeovers.
fn offer(pid: &str) -> String {
    format!("/run/nix-grpc-daemon-takeover/{pid}")
}

#[test]
fn a_reload_hands_the_node_over_while_a_build_runs() {
    quick_build("warm");
    assert_eq!(unit_state(UNIT), "active");
    start_build("long");
    let first = main_pid();
    // The upgrade: a switch to a configuration with another daemon package
    // reloads the unit. And at once another, back: the second generation
    // hands over before the first has drained.
    let second = switch_over(&first);
    let next_exe = exe(&second);
    assert!(alive(&first), "the first generation is gone with its build");
    let new = switch_over(&second);
    retry(STEP_SECS, "the second generation exited", || !alive(&second));
    wait_journal_above(UNIT, &format!("event=predecessor_exited pid={second}"), 0, STEP_SECS);

    // The new main process got systemd's notify socket from the old one:
    // its pings reach the unit's watchdog, which would end the unit without
    // them.
    let pinged = watchdog_ping();
    retry(STEP_SECS, "the unit's main process pinged the watchdog", || {
        watchdog_ping() > pinged
    });

    // The new generation's scheduler places the first one's build where it
    // runs: one placement, in one of the node's two slots.
    retry(STEP_SECS, "the running build placed by the new scheduler", || sched("running") == 1);
    // A second client asking for it waits for that build, and the first
    // generation counts it as waiting.
    submit("long2", "long");
    retry(STEP_SECS, "the second client attached to the running build", || {
        gauge("nix_grpc_events_total", "attached") == 1
    });
    wait_journal_above(UNIT, "-slow-long.drv waits=1", 0, STEP_SECS);
    // The new generation takes a build while the old one still runs its own,
    // and no more: a third waits.
    start_build("q1");
    submit("q2", "q2");
    retry(STEP_SECS, "q2 queued behind the two running builds", || {
        sched("queued") == 1 && sched("running") == 2
    });
    assert_eq!(starts("q2"), 0, "q2 started beyond max-jobs");

    // The first client leaves; the build goes on for the second, completes
    // once, and its output is valid.
    succeed(&["systemctl", "stop", "long"]);
    release("long");
    retry(STEP_SECS, "long2 ended", || {
        !matches!(unit_state("long2").as_str(), "active" | "activating")
    });
    assert_eq!(
        unit_result(MACHINE, "long2"),
        "success",
        "{}",
        query(MACHINE, &["journalctl", "-u", "long2"])
    );
    let out = succeed(&["cat", "/root/long2.out"]).trim().to_string();
    succeed(&["nix-store", "--verify-path", &out]);
    assert_eq!(succeed(&["cat", &out]).trim(), "long");
    assert_eq!(starts("long"), 1, "long was built again");
    assert_eq!(journal_count(MACHINE, "long2", "SLOW-STARTED-long"), 0, "long was built again");
    // Its slot is free again.
    retry(STEP_SECS, "q2 started", || starts("q2") > 0);
    release("q1");
    release("q2");
    finished_once("q1");
    finished_once("q2");

    // The first process goes once its build is over, and the new one sees it
    // go.
    retry(STEP_SECS, "the first generation exited", || !alive(&first));
    assert_journal(UNIT, "event=handed_over_exit");
    wait_journal_above(UNIT, &format!("event=predecessor_exited pid={first}"), 0, STEP_SECS);
    assert_eq!(main_pid(), new, "the unit was restarted");
    assert_eq!(unit_state(UNIT), "active");
    quick_build("later");

    // A main process that offers no takeover, as one from before takeovers,
    // is stopped by the reload as without them: it drains and exits, and the
    // next connection starts the new one.
    let unoffered = journal_count(MACHINE, UNIT, "event=takeover_unoffered");
    succeed(&["rm", &offer(&new)]);
    let bin = format!("{}/{}/bin/switch-to-configuration", env("NGS_BASE_SYSTEM"), other());
    let out = run_t(&[&bin, "test"], STEP_SECS);
    assert_eq!(out.code, 0, "{}", out.combined());
    wait_journal_above(UNIT, "event=takeover_unoffered", unoffered, STEP_SECS);
    retry(STEP_SECS, "the unoffered main process drained and exited", || !alive(&new));
    quick_build("restarted");
    let restarted = main_pid();
    assert_ne!(restarted, new);
    assert_eq!(exe(&restarted), next_exe);
    assert_eq!(
        run_t(&["test", "-S", &offer(&restarted)], 60).code,
        0,
        "the new main process offers nothing"
    );

    // A pid that is no process of the unit is not signalled: without an
    // offer, the reload from it fails.
    succeed(&["systemd-run", "--unit=bystander", "sleep", "infinity"]);
    let bystander = query(MACHINE, &["systemctl", "show", "-P", "MainPID", "bystander.service"])
        .trim()
        .to_string();
    let reload = query(MACHINE, &["systemctl", "show", "-P", "ExecReload", UNIT]);
    let argv: Vec<String> = reload
        .split("argv[]=")
        .nth(1)
        .and_then(|rest| rest.split(" ;").next())
        .unwrap_or_default()
        .split_whitespace()
        .map(|arg| if arg == "$MAINPID" { bystander.clone() } else { arg.to_string() })
        .collect();
    let args: Vec<&str> = argv.iter().map(String::as_str).collect();
    assert!(args.contains(&bystander.as_str()), "{reload}");
    let out = run_t(&args, STEP_SECS);
    assert_ne!(out.code, 0, "{}", out.combined());
    assert!(out.combined().contains("ours=0"), "{}", out.combined());
    assert!(alive(&bystander), "the reload signalled a process of another unit");
}
