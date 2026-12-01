//! tests/handover.nix: a node that is its own scheduler's only builder,
//! reloaded while a build runs into other configurations (its
//! specialisations). Every wait has a deadline: `retry`, `run_t`,
//! `wait_journal_above`, and the 300 s of `succeed`.
use crate::fixtures::*;
use crate::harness::{MACHINE, env, journal_count, metrics, query, retry, unit_result};

const UNIT: &str = "nix-grpc-daemon.service";
const CGROUP_PROCS: &str = "/sys/fs/cgroup/system.slice/nix-grpc-daemon.service/cgroup.procs";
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

// The processes of the unit, main and others. None once it has stopped.
fn unit_pids() -> Vec<String> {
    query(
        MACHINE,
        &[
            "sh",
            "-c",
            &format!("cat {CGROUP_PROCS} 2>/dev/null || true"),
        ],
    )
    .split_whitespace()
    .map(String::from)
    .collect()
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
fn try_release(tag: &str) -> bool {
    let script = r#"p=$(pgrep -f "^sh -c mkfifo release; echo SLOW-STARTED-$1 ") && python3 -c '
import os, sys
os.write(os.open(sys.argv[1], os.O_WRONLY | os.O_NONBLOCK), b"\n")' "/proc/$p/cwd/release""#;
    run_t(&["sh", "-c", script, "sh", tag], STEP_SECS).code == 0
}

fn release(tag: &str) {
    retry(STEP_SECS, &format!("{tag} released"), || try_release(tag));
}

// Whether unit `tag` is over.
fn ended(unit: &str) -> bool {
    matches!(unit_state(unit).as_str(), "inactive" | "failed")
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
// the store's restart-grace has run out. Returns its output.
fn quick_build(tag: &str) -> String {
    let slow = env("NGS_SLOW_EXPR");
    let store = store();
    let out = run_t(&build_argv(&store, &slow, tag, false), STEP_SECS);
    assert_eq!(out.code, 0, "build {tag} failed:\n{}", out.combined());
    out.stdout.trim().to_string()
}

// The live processes whose temp roots name `path`: the nix-daemon
// connections that keep it from the garbage collector.
fn holders(path: &str) -> Vec<String> {
    query(
        MACHINE,
        &[
            "sh",
            "-c",
            r#"for f in $(grep -lF -e "$1" /nix/var/nix/temproots/* 2>/dev/null); do
  p=${f##*/}; [ -d "/proc/$p" ] && echo "$p"; done; true"#,
            "sh",
            path,
        ],
    )
    .split_whitespace()
    .map(String::from)
    .collect()
}

// Whether the temp-roots file of nix-daemon process `pid` is there.
fn temp_roots_file(pid: &str) -> bool {
    run_t(&["test", "-e", &format!("/nix/var/nix/temproots/{pid}")], STEP_SECS).code == 0
}

// The connections of process `pid` to the nix-daemon: its unix sockets whose
// peer is the nix-daemon socket's side of a connection. `ss -xpn` fields:
// netid, state, queues, local path and inode, peer path and inode, process.
fn daemon_connections(pid: &str) -> usize {
    query(
        MACHINE,
        &[
            "bash",
            "-c",
            r#"set -o pipefail
ss -xpn | awk -v me="pid=$1," '
  { line[NR] = $0; peer[NR] = $8 }
  $5 ~ /daemon-socket\/socket$/ { daemon[$6] = 1 }
  END { for (i = 1; i <= NR; i++) if (index(line[i], me) && (peer[i] in daemon)) n++; print n + 0 }'"#,
            "sh",
            pid,
        ],
    )
    .trim()
    .parse()
    .expect("a count")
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

// A configuration whose daemon is not the running configuration's.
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

#[test]
fn a_reload_hands_the_node_over_while_a_build_runs() {
    quick_build("warm");
    assert_eq!(unit_state(UNIT), "active");
    start_build("long");
    let reasked = "event=assigned drv=.*-slow-long.drv";
    let asked = journal_count(MACHINE, UNIT, reasked);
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

    // The new generation takes a build while the first one still runs at
    // the old one, and serves the metrics on the port the old one had.
    quick_build("after");
    assert_eq!(
        unit_state("long"),
        "active",
        "the first build was over before the second, so the second proves nothing"
    );
    assert!(!metrics(MACHINE, METRICS_PORT).is_empty());

    // The old scheduler sent its client over: the new one is asked for the
    // build that still runs at the old process.
    wait_journal_above(UNIT, reasked, asked, STEP_SECS);

    // The first build completes, once, and its output is valid.
    release("long");
    finished_once("long");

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
// unit's main process. The tests run one at a time, by name: those before
// left the node on another configuration.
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
    // No successor is left in the unit.
    assert_eq!(unit_pids(), vec![old]);
}

// After a takeover the unit's main process is one systemd did not start. A
// stop still has to drain it, as it drains one systemd started, and with it
// the old generation that still drains; a build on each completes once.
#[test]
fn a_stop_after_a_takeover_drains_and_the_running_builds_complete_once() {
    quick_build("warm-stopped");
    start_build("stopped-old");
    let (old, new) = hand_over_to(other());
    start_build("stopped-new");
    let kills = journal_count(MACHINE, UNIT, "SIGKILL");
    succeed(&["systemctl", "stop", "--no-block", UNIT]);
    // The stop drains: had it killed the held builds, they would not finish
    // once below, and the journal would count a SIGKILL.
    retry(STEP_SECS, "the stop drains", || match unit_state(UNIT).as_str() {
        "deactivating" => true,
        "active" => false,
        s => panic!(
            "the stop did not drain: {s}\n{}",
            query(MACHINE, &["journalctl", "-u", UNIT, "--no-pager"])
        ),
    });
    assert!(alive(&old) && alive(&new), "a generation did not drain");
    release("stopped-old");
    release("stopped-new");
    finished_once("stopped-old");
    finished_once("stopped-new");
    retry(STEP_SECS, "the stopped daemon ended", || ended(UNIT));
    assert_eq!(
        journal_count(MACHINE, UNIT, "SIGKILL"),
        kills,
        "the stop killed processes"
    );
    assert_eq!(unit_result(MACHINE, UNIT), "success");
    // The socket starts it again.
    quick_build("after-stopped");
}

// systemd kills a reload that takes too long. The new generation it started
// dies with it, and the old one serves on.
#[test]
fn a_reload_that_systemd_times_out_leaves_the_old_generation_serving() {
    quick_build("warm-timeout");
    let old = main_pid();
    let gave_up = journal_count(MACHINE, UNIT, "systemd gave up on the reload");
    // The old process answers nothing, so the new one waits for the sockets.
    succeed(&["kill", "-STOP", &old]);
    let out = switch_to("specialisation/quick-timeout");
    let timed_out = query(MACHINE, &["journalctl", "-u", UNIT, "--no-pager"])
        .contains("Reload operation timed out");
    let others: Vec<String> = unit_pids().into_iter().filter(|p| *p != old).collect();
    // Counted, so that the old process goes on before the test fails.
    let mut left = others.clone();
    for _ in 0..STEP_SECS * 2 {
        left.retain(|p| alive(p));
        if left.is_empty() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(500));
    }
    // It may be gone: the unit's watchdog ends a main process stopped for
    // longer than its limit, as when the successor outlives the reload.
    let _ = run_t(&["kill", "-CONT", &old], STEP_SECS);
    assert_ne!(out.code, 0, "the reload succeeded:\n{}", out.combined());
    assert!(timed_out, "systemd did not time the reload out");
    assert!(
        left.is_empty(),
        "the successor outlived the reload: {left:?} of {others:?}"
    );
    wait_journal_above(UNIT, "systemd gave up on the reload", gave_up, STEP_SECS);
    assert_eq!(main_pid(), old);
    quick_build("timeout-after");
}

// Connects to the main process's takeover offer from a process that is not
// its successor: it is refused and the main process serves on.
fn refused(prefix: &str, what: &str) {
    let pid = main_pid();
    let refusals = journal_count(MACHINE, UNIT, "event=takeover_refused");
    let script = format!(
        "import socket; s = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET); \
         s.connect(b'\\0nix-grpc-daemon/takeover/{pid}'); \
         print('received', len(s.recv(8192)))"
    );
    let out = succeed(&[
        "sh",
        "-c",
        &format!(r#"{prefix} python3 -c "$1""#),
        "connect",
        &script,
    ]);
    assert_eq!(out.trim(), "received 0", "{what}: the offer answered");
    assert!(
        journal_count(MACHINE, UNIT, "event=takeover_refused") > refusals,
        "{what}: no takeover_refused"
    );
    assert_eq!(main_pid(), pid);
    quick_build(&format!("refused-{}", refusals + 1));
}

#[test]
fn the_offer_refuses_another_unit_and_another_user() {
    quick_build("warm-refused");
    // Same user, another cgroup: that of the e2e agent's unit.
    refused(
        "exec setpriv --reuid=nix-grpc-daemon --regid=nix-grpc-daemon --clear-groups",
        "another cgroup",
    );
    // Same cgroup, another user: root moved into the unit.
    refused(&format!("echo $$ > {CGROUP_PROCS} && exec"), "another user");
}

// A reload while the previous generation still drains, and another: the
// second generation, with nothing of its own to drain, exits while the first
// still builds, and the main process sees the first one go itself.
#[test]
fn a_middle_generation_exits_once_drained_while_the_first_still_builds() {
    quick_build("warm-chain");
    start_build("chain");
    let (first, second) = hand_over_to(other());
    quick_build("chain-second");
    let (_, third) = hand_over_to(other());
    quick_build("chain-third");
    retry(STEP_SECS, "the second generation exited", || !alive(&second));
    assert_eq!(
        unit_state("chain"),
        "active",
        "the long build was over too soon"
    );
    assert!(alive(&first), "the first generation left early");
    release("chain");
    finished_once("chain");
    retry(STEP_SECS, "the first generation exited", || !alive(&first));
    assert_eq!(main_pid(), third);
    retry(
        STEP_SECS,
        "the main process saw the first generation exit",
        || logged(&third, &format!("event=predecessor_exited pid={first}")),
    );
    assert_eq!(unit_state(UNIT), "active");
    quick_build("chain-later");
}

// Steps of 500 ms the main process is watched draining while the oldest
// generation still builds: 10 s, ten of its checks (one a second).
const STOP_HOLD_STEPS: u32 = 20;

// After two reloads the second generation is gone, by itself or killed,
// while the first still builds. A stop then drains the main process, which
// stays until the first generation's build is over: had it exited, systemd
// would have killed that build (KillMode=mixed).
#[test]
fn the_main_process_outlives_the_first_generation_once_the_second_is_gone() {
    quick_build("warm-oldest");
    start_build("oldest");
    let (first, second) = hand_over_to(other());
    let (_, third) = hand_over_to(other());
    // A generation that waits for its predecessor would not go by itself.
    let _ = run_t(&["kill", "-KILL", &second], STEP_SECS);
    retry(STEP_SECS, "the second generation gone", || !alive(&second));
    retry(
        STEP_SECS,
        "the main process saw the second generation go",
        || logged(&third, &format!("event=predecessor_exited pid={second}")),
    );
    let kills = journal_count(MACHINE, UNIT, "SIGKILL");
    succeed(&["systemctl", "stop", "--no-block", UNIT]);
    retry(STEP_SECS, "the main process drains", || {
        logged(&third, "event=draining")
    });
    for _ in 0..STOP_HOLD_STEPS {
        assert!(
            alive(&third),
            "the main process exited while the first generation still built\n{}",
            query(MACHINE, &["journalctl", "-u", UNIT, "--no-pager"])
        );
        assert!(alive(&first), "the first generation was gone before its build was over");
        assert_eq!(unit_state("oldest"), "active", "the first generation's build ended early");
        std::thread::sleep(std::time::Duration::from_millis(500));
    }
    release("oldest");
    finished_once("oldest");
    retry(STEP_SECS, "the stopped daemon ended", || {
        !matches!(unit_state(UNIT).as_str(), "active" | "deactivating")
    });
    assert_eq!(
        journal_count(MACHINE, UNIT, "SIGKILL"),
        kills,
        "the stop killed processes"
    );
    assert_eq!(unit_result(MACHINE, UNIT), "success");
    // The socket starts it again.
    quick_build("after-oldest");
}

// tests/handover.nix's short-sessions: --session-ttl.
const SESSION_TTL: u64 = 60;

// A generation that handed over and still builds lets its sessions go as one
// that serves does, SESSION_TTL after their last call, though it lives on
// for its build. It ends on the configuration the tests after it start from.
#[test]
fn a_generation_still_building_after_a_takeover_ends_its_sessions() {
    quick_build("warm-sessions");
    hand_over_to("specialisation/short-sessions");
    let held = quick_build("sessions-held");
    assert!(
        !holders(&held).is_empty(),
        "the session holds nothing, so its end proves nothing"
    );
    start_build("sessions-long");
    let (old, _) = hand_over_to(".");
    // The session's last call was quick_build's.
    retry(2 * SESSION_TTL, "the old generation's session ended", || {
        holders(&held).is_empty()
    });
    assert!(alive(&old), "the old generation exited, so this proves nothing");
    assert_eq!(unit_state("sessions-long"), "active");
    release("sessions-long");
    finished_once("sessions-long");
    retry(STEP_SECS, "the old generation exited", || !alive(&old));
}

// A new generation with an idle timeout outlives its draining predecessor,
// then idles out, and systemd sees it go.
#[test]
fn idle_exit_after_a_takeover_waits_for_the_predecessor() {
    quick_build("warm-idle");
    start_build("idle-long");
    let (old, new) = hand_over_to("specialisation/idle");
    release("idle-long");
    finished_once("idle-long");
    // 20 s idle timeout, counted from the last call.
    retry(STEP_SECS, "the daemon idled out", || ended(UNIT));
    assert!(!alive(&old) && !alive(&new));
    let log = query(MACHINE, &["journalctl", "-u", UNIT, "--no-pager"]);
    let at = |what: &str| {
        log.lines()
            .position(|l| l.contains(&format!("nix-grpc-daemon[{new}]:")) && l.trim_end().ends_with(what))
            .unwrap_or_else(|| panic!("no {what} from {new}:\n{log}"))
    };
    assert!(
        at(&format!("event=predecessor_exited pid={old}")) < at("event=idle_exit"),
        "the new generation idled out while its predecessor drained"
    );
    assert_eq!(unit_result(MACHINE, UNIT), "success");
    assert!(unit_pids().is_empty(), "{:?}", unit_pids());
    quick_build("after-idle");
}

// The new generation is killed while the old one still builds: the unit
// restarts, and the client gets its build, if need be from a new start.
#[test]
fn a_crash_of_the_new_generation_is_recovered_from() {
    quick_build("warm-crash");
    start_build("crash-long");
    let (_, new) = hand_over_to(other());
    succeed(&["kill", "-KILL", &new]);
    // Its client builds again: release each build until it ends.
    retry(3 * STEP_SECS, "crash-long ended", || {
        let _ = try_release("crash-long");
        ended("crash-long")
    });
    assert_eq!(
        unit_result(MACHINE, "crash-long"),
        "success",
        "{}",
        query(MACHINE, &["journalctl", "-u", "crash-long"])
    );
    println!("crash-long started {} times", starts("crash-long"));
    quick_build("after-crash");
}

// Reloads while older generations still build, with a rollback among them:
// tests/handover.nix with `oldDaemon` runs these alone.
pub mod chain {
    use super::*;

    // A generation that drained lets go of its nix-daemon connections, and
    // with them their temp roots, while an older generation still builds.
    #[test]
    fn a_drained_generation_keeps_no_nix_daemon_connection_while_an_older_one_builds() {
        quick_build("warm-roots");
        start_build("roots");
        let (_, second) = hand_over_to(other());
        let held = quick_build("roots-second");
        let workers = holders(&held);
        assert!(
            !workers.is_empty() && daemon_connections(&second) > 0,
            "the second generation holds nothing, so its letting go proves nothing: {workers:?}"
        );
        hand_over_to(other());
        retry(STEP_SECS, "the second generation's nix-daemon connections ended", || {
            daemon_connections(&second) == 0
        });
        retry(10, "its nix-daemon processes' temp roots are gone", || {
            workers.iter().all(|w| !temp_roots_file(w))
        });
        assert_eq!(holders(&held), Vec::<String>::new());
        assert_eq!(
            unit_state("roots"),
            "active",
            "the first generation's build was over, so this proves nothing"
        );
        release("roots");
        finished_once("roots");
    }

    // Steps of 500 ms a rollback's main process is watched draining while
    // the first generation still builds: 20 s, past the 6 s in which a
    // second generation that left at the takeover would have exited (its
    // 5 s shutdown grace and a second).
    const ROLLBACK_HOLD_STEPS: u32 = 40;

    // A rollback: the newest generation runs a daemon that predates the
    // links between generations (tests/handover.nix `old`) and watches its
    // predecessor alone. That one, having handed over to a successor that
    // does not watch the older generations, waits for them itself, so a
    // stop drains them all and the first generation's build completes.
    #[test]
    fn a_rollback_to_a_daemon_without_links_keeps_the_first_generations_build() {
        quick_build("warm-rollback");
        start_build("rollback");
        let first = main_pid();
        hand_over_to(other());
        let (_, third) = hand_over_to("specialisation/old");
        let old = env("NGS_OLD_DAEMON");
        assert!(exe(&third).starts_with(&old), "{} is not {old}", exe(&third));
        let kills = journal_count(MACHINE, UNIT, "SIGKILL");
        succeed(&["systemctl", "stop", "--no-block", UNIT]);
        retry(STEP_SECS, "the main process drains", || logged(&third, "event=draining"));
        for _ in 0..ROLLBACK_HOLD_STEPS {
            assert!(
                alive(&third),
                "the main process exited while the first generation still built\n{}",
                query(MACHINE, &["journalctl", "-u", UNIT, "--no-pager"])
            );
            assert!(alive(&first), "the first generation was gone before its build was over");
            assert_eq!(unit_state("rollback"), "active", "the first generation's build ended early");
            std::thread::sleep(std::time::Duration::from_millis(500));
        }
        release("rollback");
        finished_once("rollback");
        retry(STEP_SECS, "the stopped daemon ended", || ended(UNIT));
        assert_eq!(
            journal_count(MACHINE, UNIT, "SIGKILL"),
            kills,
            "the stop killed processes"
        );
        assert_eq!(unit_result(MACHINE, UNIT), "success");
        // Back to this daemon for any test after: the socket starts it.
        let out = switch_to(".");
        assert_eq!(out.code, 0, "switch to the base configuration:\n{}", out.combined());
        quick_build("after-rollback");
    }
}
