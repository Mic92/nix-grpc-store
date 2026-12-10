use std::time::{Duration, Instant};

use crate::fixtures::*;
use crate::harness::{ATTEMPT_SECS, COMMAND_SECS, MACHINE, POLL, query, retry, sleep};

#[test]
fn idle_exit_and_socket_activation() {
    succeed(&["systemctl", "stop", "nix-grpc-daemon.service"]);
    assert_eq!(unit_state("nix-grpc-daemon.service"), "inactive");
    let out = succeed(&["nix", "store", "info", "--json", "--store", STORE]);
    assert!(out.contains(r#""url":"grpc://127.0.0.1:50051"#), "{out}");
    assert_eq!(unit_state("nix-grpc-daemon.service"), "active");
    retry(30, "the daemon exits when idle", || {
        unit_state("nix-grpc-daemon.service") == "inactive"
    });
    assert_journal("nix-grpc-daemon", "event=idle_exit");
    succeed(&["nix", "store", "info", "--store", STORE]);
}

/// Connects while the daemon exits, idle or on `systemctl stop`: the
/// connection must wait for the next daemon, not reach this one. strace holds
/// the daemon's main thread in its one sd_notify after READY=1, STOPPING=1
/// (the VM runs it without a watchdog), until the client is queued or served.
/// Each wait gives up after the harness's attempt bound, the hold after its
/// command bound; every helper's exit status and stderr end up in the output.
fn connect_during_exit(how: &str) {
    let (command, attempt, step) = (
        COMMAND_SECS.to_string(),
        ATTEMPT_SECS.to_string(),
        POLL.as_secs_f64().to_string(),
    );
    let out = run_t(
        &[
            "bash",
            "-c",
            r#"store=$1 how=$2 command=$3 attempt=$4 step=$5
               trap '' PIPE
               log=$(mktemp -d)
               said() { echo "$1: exit $2"; sed "s/^/$1: /" "$log/$1" 2>/dev/null; }
               # poll WHAT FEED CHECK...: until CHECK, at most $attempt s.
               poll() {
                 local what=$1 feed=$2 end=$((SECONDS + attempt)); shift 2
                 until "$@"; do
                   [ "$SECONDS" -lt "$end" ] || { echo "$what: gave up after $attempt s"; return 1; }
                   # curl reads its body before it sends or reads anything: an
                   # empty gRPC message sends the call and answers the pings.
                   [ "$feed" = 0 ] || printf '\0\0\0\0\0' >&4
                   sleep "$step"
                 done
                 echo "$what: yes"
               }
               timeout "$command" systemctl stop nix-grpc-daemon.service </dev/null >"$log/stop0" 2>&1
               said stop0 $?
               mkfifo "$log/hold"
               # A Connect call open until we close its input: it starts a
               # daemon, which cannot go idle while the call lasts.
               timeout "$command" curl -sS --http2-prior-knowledge -X POST -T - -H "content-type: application/grpc" \
                 -H "te: trailers" http://127.0.0.1:50051/nix.remote.NixRemote/Connect <"$log/hold" >/dev/null 2>"$log/curl" &
               curl=$!
               exec 4>"$log/hold"
               trap 'kill "$strace" 2>/dev/null; exec 4>&-' EXIT
               call() {
                 pid=$(systemctl show -P MainPID nix-grpc-daemon.service)
                 [ "$pid" != 0 ] && journalctl _PID="$pid" -o cat | grep -q "event=rpc_start method=Connect"
               }
               poll call 1 call || { exec 4>&-; wait "$curl"; said curl $?; exit; }
               # The daemon serves before it sends READY=1; only once systemd
               # has it is STOPPING=1 the main thread's one sd_notify left.
               active() { [ "$(systemctl show -P ActiveState nix-grpc-daemon.service)" = active ]; }
               poll active 1 active && was=active
               timeout "$command" strace -qq -o /dev/null -p "$pid" -e trace=sendto,sendmsg \
                 -e inject=sendto,sendmsg:delay_enter="$((command * 1000000))" </dev/null 2>"$log/strace" 4>&- &
               strace=$!
               traced() { grep -q "^TracerPid:[[:space:]]*[1-9]" "/proc/$pid/status" || ! kill -0 "$strace"; }
               poll traced 1 traced
               kill -0 "$strace" || { wait "$strace"; said strace $?; exec 4>&-; wait "$curl"; said curl $?; exit; }
               if [ "$how" = stop ]; then
                 timeout "$command" systemctl stop nix-grpc-daemon.service </dev/null >"$log/stop" 2>&1 4>&- &
                 stop=$!
                 stopping() { [ "$(systemctl show -P ActiveState nix-grpc-daemon.service)" = deactivating ]; }
                 poll stopping 1 stopping
               fi
               exec 4>&-
               wait "$curl"
               said curl $?
               # sendto or sendmsg (x86_64 44, 46; aarch64 206, 211) by an active unit
               # after the exit line: the daemon is in STOPPING=1, which follows it.
               exit_logged() { journalctl _PID="$pid" -o cat | grep -q -E "event=(idle|signal)_exit"; }
               stopping_held() { read -r nr rest <"/proc/$pid/syscall" && case $nr in 44|46|206|211) [ "$was" = active ] && exit_logged;; *) false;; esac; }
               poll held 0 stopping_held || echo "held at: $(cat "/proc/$pid/syscall")"
               echo "exit line: $(journalctl _PID="$pid" -o cat | grep -o -m1 -E "event=(idle|signal)_exit")"
               timeout "$attempt" nix store info --store "$store" </dev/null >"$log/client" 2>&1 &
               client=$!
               # Queued on the listener, then seen still held: queued during the hold.
               queued() { ss -Hltn "sport = :50051" | grep -q "^LISTEN *[1-9]" && stopping_held && echo "queued while held"; }
               released() {
                 queued || ! kill -0 "$client" ||
                   journalctl _PID="$pid" -o cat | grep -A1000 -E "event=(idle|signal)_exit" | grep -q event=rpc_start
               }
               poll release 0 released
               kill "$strace"
               wait "$strace"
               said strace $?
               wait "$client"
               code=$?
               echo "client=$code"
               said client "$code"
               if [ "$how" = stop ]; then wait "$stop"; said stop $?; fi
               journalctl _PID="$pid" -o cat | awk '/event=(idle|signal)_exit/ { after = 1 } after && /event=rpc_start/ { n++ } END { print "late=" n + 0 }'"#,
            "bash",
            STORE,
            how,
            &command,
            &attempt,
            &step,
        ],
        COMMAND_SECS,
    );
    let o = out.combined();
    let left = if how == "stop" { "event=signal_exit" } else { "event=idle_exit" };
    assert!(o.contains("held: yes"), "the daemon never sat in STOPPING=1:\n{o}");
    assert!(o.contains(&format!("exit line: {left}")), "the daemon left another way:\n{o}");
    assert!(o.contains("queued while held"), "the client never reached the held daemon's listener:\n{o}");
    assert!(o.contains("client=0"), "the client failed:\n{o}");
    assert!(!o.contains(", retrying"), "the client lost its first connection:\n{o}");
    assert!(o.contains("late=0"), "the exiting daemon served it:\n{o}");
}

#[test]
fn a_connection_during_idle_exit_waits_for_the_next_daemon() {
    connect_during_exit("idle");
}

#[test]
fn a_connection_during_a_stop_waits_for_the_next_daemon() {
    connect_during_exit("stop");
}

#[test]
fn nix_daemon_restart_does_not_fail_the_next_rpc() {
    let p = hello_path();
    write_file("/tmp/warm", "warm");
    succeed(&["nix", "store", "add", "--store", STORE, "/tmp/warm"]);
    assert_journal(
        "nix-daemon",
        "accepted connection from pid .*nix-grpc-daemon",
    );
    let main_pid = || {
        query(
            MACHINE,
            &["systemctl", "show", "-P", "MainPID", "nix-daemon.service"],
        )
    };
    let pid = main_pid();
    // SIGKILL, like a crashed container: no orderly close of the pooled connections.
    succeed(&["systemctl", "kill", "-s", "KILL", "nix-daemon.service"]);
    // Not "inactive": the gRPC daemons reconnect on their own and may socket-activate a new one first.
    retry(30, "the killed nix-daemon is gone", || main_pid() != pid);
    succeed(&["systemctl", "start", "nix-daemon.socket"]);
    succeed(&["nix", "path-info", "--store", STORE, p]);
    write_file("/tmp/warm", "again");
    succeed(&["nix", "store", "add", "--store", STORE, "/tmp/warm"]);
}

fn build_argv<'a>(store: &'a str, file: &'a str) -> Vec<&'a str> {
    vec![
        "nix",
        "build",
        "--store",
        store,
        "--eval-store",
        "local",
        "--impure",
        "--no-link",
        "-f",
        file,
    ]
}

#[test]
fn a_failed_connection_while_nix_daemon_is_down_does_not_poison_the_worker() {
    let unit = "nix-grpc-daemon-mtls.service";
    wait_for_unit(unit);
    wait_for_open_port(50052);
    let store = cert_store("client");
    let main_pid = || query(MACHINE, &["systemctl", "show", "-P", "MainPID", unit]);
    let pid = main_pid();

    // Pool a connection first, then keep the daemon down long enough for an RPC to fail.
    succeed(&build_argv(&store, "/etc/hello.nix"));
    write_file(
        "/tmp/reconnect.nix",
        &drv_expr("reconnect-after-daemon-restart", "echo reconnected > $out"),
    );
    succeed(&[
        "systemctl",
        "stop",
        "nix-daemon.socket",
        "nix-daemon.service",
    ]);
    let mut down = vec!["timeout", "6s"];
    down.extend(build_argv(&store, "/tmp/reconnect.nix"));
    let out = run_t(&down, 15);
    succeed(&["systemctl", "start", "nix-daemon.socket"]);
    assert_ne!(out.code, 0, "build succeeded with the daemon down");
    assert!(
        out.combined().contains("local nix-daemon connection lost"),
        "RPC never reached the unavailable daemon: {}",
        out.combined()
    );

    wait_until_succeeds(&["nix", "store", "info", "--store", "daemon"], 30);
    wait_until_succeeds(&build_argv(&store, "/tmp/reconnect.nix"), 30);
    assert_eq!(
        pid,
        main_pid(),
        "the worker recovered only because it restarted"
    );
}

#[test]
fn renewed_server_certificate_is_served_without_restart() {
    wait_for_unit("nix-grpc-daemon-mtls.service");
    wait_for_open_port(50052);
    let d = cert_dir();
    succeed(&[
        "bash",
        "-c",
        r#"cd "$1" &&
           openssl req -newkey rsa:2048 -nodes -keyout new.key -out new.csr -subj /CN=localhost 2>/dev/null &&
           openssl x509 -req -in new.csr -days 1 -CA ca.pem -CAkey ca.key -set_serial 0x$RANDOM \
             -extfile <(printf 'subjectAltName=DNS:localhost,DNS:renewed.example') -out new.pem &&
           mv new.key server.key && mv new.pem server.pem"#,
        "bash",
        &d,
    ]);
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        // s_client may exit non-zero because the server wants a client
        // certificate, so only the printed SANs count.
        let sans = succeed(&[
            "sh",
            "-c",
            "openssl s_client -connect localhost:50052 </dev/null 2>/dev/null \
             | openssl x509 -noout -ext subjectAltName || true",
        ]);
        if sans.contains("renewed.example") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the server still presents the old certificate, SANs: {sans}"
        );
        sleep(1);
    }
    succeed(&[
        "nix",
        "store",
        "info",
        "--json",
        "--store",
        &cert_store("client"),
    ]);
}

#[test]
fn default_client_cert_lookup() {
    wait_for_unit("nix-grpc-daemon-mtls.service");
    wait_for_open_port(50052);
    let d = cert_dir();
    succeed(&["install", "-d", "/var/lib/nix-grpc-store"]);
    succeed(&[
        "install",
        "-m",
        "0644",
        &format!("{d}/client.pem"),
        "/var/lib/nix-grpc-store/client.crt",
    ]);
    succeed(&[
        "install",
        "-m",
        "0600",
        &format!("{d}/client.key"),
        "/var/lib/nix-grpc-store/client.key",
    ]);
    let out = run_t(
        &[
            "nix",
            "store",
            "add",
            "--store",
            &anon_store(),
            "/etc/hello.nix",
        ],
        120,
    );
    succeed(&["rm", "-r", "/var/lib/nix-grpc-store"]);
    assert_eq!(out.code, 0, "{}", out.combined());
}
