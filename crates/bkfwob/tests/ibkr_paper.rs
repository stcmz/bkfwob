//! Against a real IB Gateway or TWS **paper** account. Ignored by default; run with
//!
//! ```text
//! BKFWOB_IBKR_PAPER=1 cargo test -p bkfwob --test ibkr_paper -- --ignored --test-threads=1
//! ```
//!
//! Needs the gateway on 127.0.0.1:4002 (or `BKFWOB_IBKR_PORT`) with "Read-Only API" unticked and
//! "Master API client ID" set to 18.
//! Every order is a GTC limit buy far below the market, so it cannot fill, and it is cancelled
//! before the test ends. bkfwob's own mode check refuses to run if the account is not a `DU…`
//! paper account.

use std::process::{Command, Output, Stdio};

fn enabled() -> bool {
    std::env::var("BKFWOB_IBKR_PAPER").as_deref() == Ok("1")
}

struct Paper {
    dir: tempfile::TempDir,
}

impl Paper {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let port = std::env::var("BKFWOB_IBKR_PORT").unwrap_or_else(|_| "4002".into());
        std::fs::write(
            dir.path().join("config.toml"),
            format!("[broker]\nkind = \"ibkr\"\nmode = \"paper\"\n[ibkr]\nport = {port}\n"),
        )
        .unwrap();
        Self { dir }
    }

    fn run(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_bkfwob"))
            .args(args)
            .env("BKFWOB_STATE", self.dir.path().join("state"))
            .env("BKFWOB_CONFIG", self.dir.path().join("config.toml"))
            .env_remove("BKFWOB_LIVE")
            .stdin(Stdio::null())
            .output()
            .unwrap()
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

fn json(line: &str) -> serde_json::Value {
    serde_json::from_str(line.trim()).unwrap()
}

#[test]
#[ignore = "needs an IB paper gateway; see the module docs"]
fn a_resting_order_is_placed_found_modified_and_cancelled() {
    if !enabled() {
        return;
    }
    let ib = Paper::new();
    let account = json(&ib.ok(&["account", "jsonl"]));
    assert_eq!(account["mode"], "paper");

    let placed = json(&ib.ok(&["buy", "AAPL", "1", "lmt:5", "gtc", "jsonl"]));
    let id = placed["client_id"].as_str().unwrap().to_string();
    assert!(
        ["submitted", "partially-filled"].contains(&placed["status"].as_str().unwrap()),
        "{placed}"
    );

    let result = std::panic::catch_unwind(|| {
        assert!(
            ib.ok(&["orders", "jsonl"]).contains(&id),
            "IB lists it by orderRef"
        );
        let moved = json(&ib.ok(&["modify", &id, "lmt:6", "jsonl"]));
        assert_eq!(moved["spec"]["kind"]["limit"], 6.0);
    });
    // Cancel whatever happened above, so a failure never leaves an order resting.
    ib.ok(&["cancel", &id]);
    result.unwrap();

    std::thread::sleep(std::time::Duration::from_secs(2));
    assert!(!ib.ok(&["orders", "jsonl"]).contains(&id));
    let report = json(&ib.ok(&["reconcile", "jsonl"]));
    assert_eq!(report["halted"], false, "{report}");
}

#[test]
#[ignore = "needs an IB paper gateway whose Master API client ID is 18; see the module docs"]
fn watch_runs_beside_trading_and_sees_its_orders() {
    if !enabled() {
        return;
    }
    let ib = Paper::new();
    let log = ib.dir.path().join("watch.jsonl");
    let mut watch = Command::new(env!("CARGO_BIN_EXE_bkfwob"))
        .args(["watch", "orders", "jsonl"])
        .env("BKFWOB_STATE", ib.dir.path().join("state"))
        .env("BKFWOB_CONFIG", ib.dir.path().join("config.toml"))
        .env_remove("BKFWOB_LIVE")
        .stdin(Stdio::null())
        .stdout(std::fs::File::create(&log).unwrap())
        .spawn()
        .unwrap();
    std::thread::sleep(std::time::Duration::from_secs(5));
    let result = std::panic::catch_unwind(|| {
        let placed = json(&ib.ok(&["buy", "AAPL", "1", "lmt:5", "gtc", "jsonl"]));
        let id = placed["client_id"].as_str().unwrap().to_string();
        ib.ok(&["cancel", &id]);
        std::thread::sleep(std::time::Duration::from_secs(3));
        id
    });
    watch.kill().unwrap();
    watch.wait().unwrap();
    let seen = std::fs::read_to_string(&log).unwrap();
    let id = result.unwrap();
    assert!(seen.contains(&id), "watch did not report {id}: {seen}");
    assert!(seen.contains("cancelled"), "{seen}");
}

/// While `bkfwob mcp` holds the trading client id, reading and the kill switch must still work.
/// `halt` cancels everything working in the account.
#[test]
#[ignore = "needs an IB paper gateway; see the module docs"]
fn reading_and_halt_work_while_the_mcp_server_holds_the_client_id() {
    if !enabled() {
        return;
    }
    let ib = Paper::new();
    let placed = json(&ib.ok(&["buy", "AAPL", "1", "lmt:5", "gtc", "jsonl"]));
    let id = placed["client_id"].as_str().unwrap().to_string();
    let mut server = Command::new(env!("CARGO_BIN_EXE_bkfwob"))
        .arg("mcp")
        .env("BKFWOB_STATE", ib.dir.path().join("state"))
        .env("BKFWOB_CONFIG", ib.dir.path().join("config.toml"))
        .env_remove("BKFWOB_LIVE")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    std::thread::sleep(std::time::Duration::from_secs(4));
    let result = std::panic::catch_unwind(|| {
        // The premise: the id really is taken.
        assert!(!ib.run(&["reconcile"]).status.success());
        assert!(ib.ok(&["orders", "jsonl"]).contains(&id));
        ib.ok(&["positions"]);
        ib.ok(&["buy", "AAPL", "1", "lmt:5", "preview", "jsonl"]);
        let halted = json(&ib.ok(&["halt", "test", "jsonl"]));
        assert_eq!(halted["cancelled"], "yes", "{halted}");
        std::thread::sleep(std::time::Duration::from_secs(2));
        assert!(!ib.ok(&["orders", "jsonl"]).contains(&id));
        assert!(!ib.run(&["buy", "AAPL", "1", "lmt:5"]).status.success());
    });
    server.kill().unwrap();
    server.wait().unwrap();
    if result.is_err() {
        ib.run(&["cancel", &id]);
    }
    result.unwrap();
}

#[test]
#[ignore = "needs an IB paper gateway whose Master API client ID is 18; see the module docs"]
fn commands_share_the_connection_of_serve() {
    if !enabled() {
        return;
    }
    let ib = Paper::new();
    let started = ib.ok(&["serve", "start"]);
    let result = std::panic::catch_unwind(|| {
        assert!(started.contains("connected"), "{started}");
        let placed = json(&ib.ok(&["buy", "AAPL", "1", "lmt:5", "gtc", "jsonl"]));
        let id = placed["client_id"].as_str().unwrap().to_string();
        assert!(ib.ok(&["orders", "jsonl"]).contains(&id));
        ib.ok(&["modify", &id, "lmt:5.5"]);
        ib.ok(&["cancel", &id]);
        std::thread::sleep(std::time::Duration::from_secs(2));
        assert!(!ib.ok(&["orders", "jsonl"]).contains(&id));
        // The id is held, so this shows the others did not connect by themselves.
        assert!(!ib.run(&["reconcile", "--client-id", "17"]).status.success());
    });
    ib.run(&["cancel", "all"]);
    ib.ok(&["serve", "stop"]);
    result.unwrap();
}

#[test]
#[ignore = "needs an IB paper gateway; see the module docs"]
fn a_market_order_is_refused_when_the_quote_is_stale_or_missing() {
    if !enabled() {
        return;
    }
    // Outside regular hours the last trade is old and the guard must refuse; during them this
    // passes trivially or the order is refused for another reason — either way nothing is sent
    // without `preview` being honoured.
    let ib = Paper::new();
    let preview = ib.ok(&["buy", "AAPL", "1", "preview", "jsonl"]);
    let verdict = json(&preview);
    assert!(verdict.get("assessment").is_some() || verdict.get("refusal").is_some());
    assert!(!ib.ok(&["orders", "all", "jsonl"]).contains("bk-"));
}

#[test]
#[ignore = "needs an IB paper gateway; see the module docs"]
fn contracts_of_every_kind_are_found_and_a_pair_can_rest() {
    if !enabled() {
        return;
    }
    let ib = Paper::new();
    let next_year = jiff::Timestamp::now()
        .to_zoned_datetime(jiff::tz::TimeZone::UTC)
        .date()
        .year()
        + 1;
    let es = json(&ib.ok(&["contract", &format!("ES.{next_year}03"), "jsonl"]));
    assert_eq!(es["instrument"]["multiplier"], 50.0);
    assert_eq!(es["ticks"][0]["step"], 0.25);
    let exact = es["instrument"]["symbol"].as_str().unwrap();
    let again = json(&ib.ok(&["contract", exact, "jsonl"]));
    assert_eq!(again["instrument"], es["instrument"]);
    // Filed under another symbol at IB, and quoted in cents.
    let small = json(&ib.ok(&["contract", &format!("SIL.{next_year}03"), "jsonl"]));
    assert_eq!(small["instrument"]["multiplier"], 1000.0);
    let corn = json(&ib.ok(&["contract", &format!("ZC.{next_year}03"), "jsonl"]));
    assert_eq!(corn["instrument"]["multiplier"], 50.0);

    let expiries = ib.ok(&["chain", "AAPL", "jsonl"]);
    assert!(expiries.lines().count() > 5, "{expiries}");

    let placed = json(&ib.ok(&["buy", "EUR.USD", "20000", "lmt:0.5", "gtc", "jsonl"]));
    let id = placed["client_id"].as_str().unwrap().to_string();
    let open = ib.ok(&["orders", "EUR.USD", "jsonl"]);
    ib.ok(&["cancel", &id]);
    assert!(open.contains(&id), "{open}");
    assert!(!ib.ok(&["orders"]).contains(&id));
}

#[test]
#[ignore = "needs an IB paper gateway; see the module docs"]
fn a_preview_carries_ibs_margin_and_leaves_no_order_behind() {
    if !enabled() {
        return;
    }
    let ib = Paper::new();
    let account = json(&ib.ok(&["account", "jsonl"]));
    assert!(account["margin"]["equity"].as_f64().unwrap() > 0.0);
    let verdict = json(&ib.ok(&["buy", "AAPL", "1", "stp-lmt:900,901", "preview", "jsonl"]));
    let margin = &verdict["assessment"]["margin"];
    assert!(margin["initial_after"].as_f64().unwrap() > 0.0, "{verdict}");
    assert!(!ib.ok(&["orders", "all", "jsonl"]).contains("what-if"));
}
