use std::time::{Duration, Instant};

use crate::fixtures::*;
use crate::harness::{MACHINE, query, retry, sleep};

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

/// The node has no niks3, so no cache can tell whether an input it cannot
/// get was lost: it names the input, and the client builds it. Here the
/// input goes after the client planned the build that needs it, as a
/// garbage collector would take it.
#[test]
fn an_input_deleted_after_the_plan_is_built_again() {
    let input = succeed(&["nix-build", "--no-out-link", "/etc/gc.nix", "-A", "input"])
        .trim()
        .to_string();
    let gate = ["pgrep", "-f", "read -t [9]0 x"];
    let built = std::thread::scope(|s| {
        let client = s.spawn(|| {
            run_t(
                &[
                    "nix",
                    "build",
                    "-L",
                    "--no-link",
                    "--store",
                    &format!("{STORE}&reschedule-retries=2"),
                    "--eval-store",
                    "local",
                    "-f",
                    "/etc/gc.nix",
                    "consumer",
                ],
                240,
            )
        });
        // The consumer waits for the gate: the client has planned, with the
        // input present.
        retry(60, "the gate builds", || {
            client.is_finished() || run_t(&gate, 60).code == 0
        });
        // The session that planned holds the input on a nix-daemon
        // connection of its own; that connection ends first, as at the
        // session's expiry.
        retry(30, "the input is deleted", || {
            run_t(
                &[
                    "sh",
                    "-c",
                    r#"for f in $(grep -lF -e "$1" /nix/var/nix/temproots/* 2>/dev/null); do
  p=${f##*/}; [ "$(cat "/proc/$p/comm" 2>/dev/null)" = nix-daemon ] && kill -9 "$p"; done; true"#,
                    "sh",
                    &input,
                ],
                60,
            );
            run_t(&["nix-store", "--delete", &input], 60).code == 0
        });
        run_t(&["pkill", "-f", "read -t [9]0 x"], 60);
        client.join().expect("the client")
    });
    let log = built.stderr;
    assert_eq!(built.code, 0, "{log}");
    assert!(log.contains(&format!("farm lacks '{input}'")), "not built again:\n{log}");
    assert_eq!(log.matches("GC-INPUT-BUILT").count(), 1, "{log}");
    succeed(&["nix-store", "--verify-path", &input]);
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

/// The worker marks every status its BuildDerivation handler returns
/// (src/build-answer.hh), so its client tells an answer from a stream that
/// broke (nixgrpc::buildGoesOn). Here one it refuses, a call in a protocol
/// it does not speak.
#[test]
fn a_worker_marks_its_build_answers() {
    let proto = env("NGS_PROTO");
    let out = run_t(
        &[
            "grpcurl",
            "-plaintext",
            "-v",
            "-import-path",
            &proto,
            "-proto",
            "nix_remote.proto",
            "-d",
            r#"{"protocol": 0}"#,
            "127.0.0.1:50051",
            "nix.remote.NixRemote/BuildDerivation",
        ],
        60,
    );
    let text = out.combined();
    assert!(
        text.contains("unsupported build protocol or mode"),
        "not the handler's answer: {text}"
    );
    assert!(text.contains("x-nix-answered: 1"), "the answer is not marked: {text}");
}
