//! `bkfwob serve` end to end: a real server process, other bkfwob processes going through it, and
//! the fake broker behind it.

use std::path::Path;
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use tempfile::TempDir;

fn bkfwob(dir: &Path, args: &[&str]) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_bkfwob"));
    cmd.args(args)
        .env("BKFWOB_STATE", dir.join("state"))
        .env("BKFWOB_CONFIG", dir.join("config.toml"))
        .env_remove("BKFWOB_LIVE")
        .stdin(Stdio::null());
    cmd
}

struct Served {
    dir: TempDir,
    server: Option<Child>,
}

impl Served {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("config.toml"),
            "[broker]\nkind = \"fake\"\n",
        )
        .unwrap();
        let mut served = Self { dir, server: None };
        served.start();
        served
    }

    fn start(&mut self) {
        self.server = Some(
            bkfwob(self.dir.path(), &["serve"])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        );
        let deadline = Instant::now() + Duration::from_secs(20);
        while !self.ok(&["serve", "status"]).contains("connected") {
            assert!(Instant::now() < deadline, "serve did not come up");
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn run(&self, args: &[&str]) -> Output {
        bkfwob(self.dir.path(), args).output().unwrap()
    }

    fn ok(&self, args: &[&str]) -> String {
        let out = self.run(args);
        assert!(
            out.status.success(),
            "bkfwob {}: {}",
            args.join(" "),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).into_owned()
    }
}

impl Drop for Served {
    fn drop(&mut self) {
        if let Some(mut server) = self.server.take() {
            let _ = server.kill();
            let _ = server.wait();
        }
    }
}

#[test]
fn commands_go_through_it_and_leave_their_orders_when_it_stops() {
    let mut s = Served::new();
    assert!(s.ok(&["status"]).contains("running: pid"));
    s.ok(&["buy", "AAPL", "5"]);
    assert!(s.ok(&["positions", "csv"]).contains("AAPL,5,"));
    let resting = s.ok(&["sell", "AAPL", "5", "lmt:999", "gtc", "jsonl"]);
    let order: serde_json::Value = serde_json::from_str(resting.trim()).unwrap();
    let id = order["client_id"].as_str().unwrap().to_string();

    // Guardrails run in the client, and refuse as they do without a server.
    let refused = s.run(&["buy", "AAPL", "1000"]);
    assert_eq!(refused.status.code(), Some(3));

    let second = s.run(&["serve"]);
    assert!(!second.status.success(), "one per state directory");

    let stopped = s.ok(&["serve", "stop"]);
    assert!(stopped.contains("1 order(s) keep working"), "{stopped}");
    s.server.take().unwrap().wait().unwrap();
    assert!(s.ok(&["serve", "status"]).contains("not running"));
    // Without it, commands connect by themselves and find the same account.
    assert!(s.ok(&["orders"]).contains(&id));
    s.start();
    s.ok(&["cancel", &id]);
    assert!(!s.ok(&["orders"]).contains(&id));
}

#[test]
fn a_halt_holds_through_it() {
    let s = Served::new();
    s.ok(&["halt", "test"]);
    assert!(s.ok(&["serve", "status"]).contains("connected"));
    let refused = s.run(&["buy", "AAPL", "1"]);
    assert_eq!(refused.status.code(), Some(3));
    s.ok(&["resume"]);
    s.ok(&["buy", "AAPL", "1"]);
}

#[test]
fn start_returns_and_leaves_it_running() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("config.toml"),
        "[broker]\nkind = \"fake\"\n",
    )
    .unwrap();
    let run = |args: &[&str]| {
        let out = bkfwob(dir.path(), args).output().unwrap();
        String::from_utf8_lossy(&out.stdout).into_owned() + &String::from_utf8_lossy(&out.stderr)
    };
    // `output` reads until the pipe closes, so this also shows the server let go of it.
    let started = run(&["serve", "start"]);
    let status = run(&["serve", "status"]);
    let stopped = run(&["serve", "stop"]);
    assert!(started.contains("connected"), "{started}");
    assert!(status.contains("running"), "{status}");
    assert!(stopped.contains("stopped"), "{stopped}");
}
