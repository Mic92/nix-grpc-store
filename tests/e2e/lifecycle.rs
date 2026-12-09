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

/// Store paths the mTLS daemon's QueryPathInfos requests have named so far.
fn paths_asked() -> u64 {
    crate::harness::metrics(MACHINE, 9464)
        .iter()
        .find(|l| {
            l.starts_with("nix_grpc_paths_asked_total{") && l.contains(r#"method="QueryPathInfos""#)
        })
        .and_then(|l| l.split_whitespace().last()?.parse::<f64>().ok())
        .map_or(0, |n| n as u64)
}

#[test]
fn paths_named_in_query_path_infos_are_counted() {
    wait_for_unit("nix-grpc-daemon-mtls.service");
    wait_for_open_port(50052);
    let store = cert_store("client");
    let files: Vec<String> = (0..3).map(|i| format!("/tmp/asked{i}")).collect();
    random_files(&files, 64);
    let mut add = vec!["nix-store", "--add"];
    add.extend(files.iter().map(String::as_str));
    let added = succeed(&add);
    let paths: Vec<&str> = added.lines().collect();
    assert_eq!(paths.len(), 3);
    // An earlier test killed nix-daemon: let the daemon replace its lost
    // connection first, so that no request of the copy is repeated.
    wait_until_succeeds(&["nix", "path-info", "--store", &store, paths[0]], 30);
    let mut copy = vec![
        "nix",
        "copy",
        "--no-check-sigs",
        "--from",
        store.as_str(),
        "--to",
        "/root/asked",
    ];
    copy.extend(&paths);
    let before = paths_asked();
    succeed(&copy);
    // Each path once in the closure walk and once in topoSortPaths' prefetch,
    // however the walk batches its queries: the requests number 2 to 4.
    assert_eq!(paths_asked() - before, 6);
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
