//! `bkfwob serve`: one process that holds the broker connections, and every other bkfwob process
//! going through it.
//!
//! IB allows one connection per client id, and an order can be changed only by the id that placed
//! it, so a long-lived MCP server and a command line would otherwise take turns. Serve holds the
//! trading id and the master id for as long as it runs, across Gateway's daily restart.
//!
//! It is only a wire. Guardrails, the journal and the kill switch stay in the process that sends
//! the order: [`RemoteBroker`] is a [`Broker`] like any other. The one check made again here is
//! `HALT`, so a halt holds even for a client that has not noticed it.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::process::{Command, Stdio};
#[cfg(feature = "ibkr")]
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, RwLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use bkfwob_core::broker::{Broker, BrokerError, BrokerEvent, Capabilities};
use bkfwob_core::contract::{ChainQuery, ContractTerms, OptionChain};
use bkfwob_core::fake::FakeBroker;
use bkfwob_core::guard::{LIVE_ENV, live_gate};
use bkfwob_core::margin::MarginChange;
use bkfwob_core::types::{
    Account, ClientOrderId, Fill, Instrument, Order, OrderRequest, OrderSpec, Position, Quote,
};
use interprocess::local_socket::traits::ListenerExt;
use jiff::Timestamp;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::config::BrokerKind;
use crate::ipc::{self, Line};
use crate::session::Target;

/// A longer wait for events answers empty; the reader asks again.
const MAX_WAIT: Duration = Duration::from_secs(60);
const RETRY: Duration = Duration::from_secs(10);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

// ----- events ---------------------------------------------------------------------------------

/// The latest events, numbered. Numbers start at the clock, so they keep rising across restarts.
pub struct Ring {
    inner: Mutex<Kept>,
    grew: Condvar,
}

struct Kept {
    last: u64,
    events: VecDeque<(u64, BrokerEvent)>,
    /// Two connections may report the same thing.
    orders: HashMap<ClientOrderId, Order>,
    fills: HashSet<String>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Batch {
    pub events: Vec<(u64, BrokerEvent)>,
    /// Pass it as `after` to continue from here.
    pub last: u64,
    /// Events after the one asked for are gone.
    pub missed: bool,
}

impl Default for Ring {
    fn default() -> Self {
        Self {
            inner: Mutex::new(Kept {
                last: u64::try_from(Timestamp::now().as_microsecond()).unwrap_or(1),
                events: VecDeque::new(),
                orders: HashMap::new(),
                fills: HashSet::new(),
            }),
            grew: Condvar::new(),
        }
    }
}

impl Ring {
    const KEEP: usize = 10_000;

    pub fn push(&self, event: BrokerEvent) {
        let mut kept = lock(&self.inner);
        match &event {
            BrokerEvent::Order { order } => {
                let stale = kept.orders.get(&order.client_id).is_some_and(|before| {
                    before.status.is_terminal()
                        || *before
                            == Order {
                                updated_at: before.updated_at,
                                ..order.clone()
                            }
                });
                if stale {
                    return;
                }
                if kept.orders.len() >= Self::KEEP {
                    kept.orders.clear();
                }
                kept.orders.insert(order.client_id.clone(), order.clone());
            }
            BrokerEvent::Fill { fill } => {
                if kept.fills.len() >= Self::KEEP {
                    kept.fills.clear();
                }
                if !kept.fills.insert(fill.exec_id.clone()) {
                    return;
                }
            }
            _ => {}
        }
        kept.last += 1;
        let number = kept.last;
        kept.events.push_back((number, event));
        if kept.events.len() > Self::KEEP {
            kept.events.pop_front();
        }
        self.grew.notify_all();
    }

    pub fn last(&self) -> u64 {
        lock(&self.inner).last
    }

    /// Events after `after`, waiting up to `wait` for the first.
    pub fn read(&self, after: u64, wait: Duration) -> Batch {
        let deadline = Instant::now() + wait;
        let mut kept = lock(&self.inner);
        while kept.last <= after {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            kept = self
                .grew
                .wait_timeout(kept, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        let oldest = kept.events.front().map_or(kept.last + 1, |(n, _)| *n);
        Batch {
            events: kept
                .events
                .iter()
                .filter(|(n, _)| *n > after)
                .cloned()
                .collect(),
            last: kept.last,
            missed: after + 1 < oldest && after < kept.last,
        }
    }
}

// ----- the wire -------------------------------------------------------------------------------

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "kebab-case")]
enum Request {
    Hello,
    Account,
    Positions,
    OpenOrders,
    FindOrder { id: ClientOrderId },
    Fills { since: Timestamp },
    Quote { instrument: Instrument },
    Contract { instrument: Instrument },
    OptionChain { query: ChainQuery },
    KnownClientIds,
    Margin { spec: OrderSpec },
    Place { request: OrderRequest },
    Modify { id: ClientOrderId, spec: OrderSpec },
    Cancel { id: ClientOrderId },
    CancelAll,
    Events { after: u64, wait_ms: u64 },
    Stop,
}

/// What a server says about itself.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Hello {
    pub version: String,
    pub pid: u32,
    pub since: Timestamp,
    /// `None` until the broker is first reached.
    pub account: Option<String>,
    pub connected: bool,
    /// Why not, when it is not.
    pub trouble: Option<String>,
    broker: String,
    capabilities: Option<Capabilities>,
    last_event: u64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum Reply {
    Ok(Value),
    Err(BrokerError),
}

/// Distinguishes servers: broker, mode, port, and the state directory, whose `HALT` file and
/// journal a server's clients must share.
fn pipe_id(target: &Target) -> Result<String> {
    let root = target.state()?.root().to_path_buf();
    let root = std::fs::canonicalize(&root).unwrap_or(root);
    let mut text = root.to_string_lossy().into_owned();
    if cfg!(windows) {
        text = text.to_lowercase();
    }
    // FNV-1a: the same in every build, unlike the standard library's hasher.
    let hash = text.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    });
    let port = match target.kind {
        BrokerKind::Ibkr => format!("-{}", target.config.ibkr.port_for(target.mode)),
        _ => String::new(),
    };
    Ok(format!("serve-{}{port}-{:08x}", target.scope(), hash >> 32))
}

/// Asks a server that may not be there.
pub fn hello(target: &Target) -> Result<Option<Hello>> {
    let Some(mut line) = Line::connect(&target.state_root, &pipe_id(target)?) else {
        return Ok(None);
    };
    Ok(exchange(&mut line, &Request::Hello).ok())
}

fn exchange<T: DeserializeOwned>(line: &mut Line, request: &Request) -> Result<T, BrokerError> {
    let gone = |why: String| BrokerError::Disconnected(format!("`bkfwob serve` stopped ({why})"));
    line.send(request).map_err(|e| gone(e.to_string()))?;
    match line.receive::<Reply>() {
        Ok(Some(Reply::Ok(value))) => serde_json::from_value(value)
            .map_err(|e| BrokerError::Other(format!("reading `bkfwob serve`'s answer: {e}"))),
        Ok(Some(Reply::Err(error))) => Err(error),
        Ok(None) => Err(gone("it hung up".into())),
        Err(e) => Err(gone(e.to_string())),
    }
}

/// The broker as seen through a running server.
pub struct RemoteBroker {
    dir: PathBuf,
    id: String,
    line: Line,
    name: String,
    capabilities: Capabilities,
    seen: u64,
    waiting: VecDeque<BrokerEvent>,
}

impl RemoteBroker {
    /// `None` when no server runs for `target`.
    pub fn find(target: &Target) -> Result<Option<Self>> {
        let id = pipe_id(target)?;
        let Some(mut line) = Line::connect(&target.state_root, &id) else {
            return Ok(None);
        };
        let hello: Hello = exchange(&mut line, &Request::Hello)?;
        if hello.version != env!("CARGO_PKG_VERSION") {
            bail!(
                "`bkfwob serve` (pid {}) is version {}, this is {}; restart it with `bkfwob serve \
                 stop` and `bkfwob serve start`",
                hello.pid,
                hello.version,
                env!("CARGO_PKG_VERSION")
            );
        }
        let (Some(account), Some(capabilities)) = (&hello.account, hello.capabilities) else {
            return Err(BrokerError::Disconnected(format!(
                "`bkfwob serve` has not reached the broker yet: {}",
                hello.trouble.unwrap_or_else(|| "still connecting".into())
            ))
            .into());
        };
        if let Some(wanted) = &target.config.ibkr.account
            && target.kind == BrokerKind::Ibkr
            && wanted != account
        {
            bail!("`bkfwob serve` runs for account {account}, not {wanted}");
        }
        Ok(Some(Self {
            dir: target.state_root.clone(),
            id,
            line,
            name: hello.broker,
            capabilities,
            seen: hello.last_event,
            waiting: VecDeque::new(),
        }))
    }

    /// Whether the server is still there, connected to the broker or not.
    pub fn is_running(&self) -> bool {
        Line::connect(&self.dir, &self.id).is_some()
    }

    fn ask<T: DeserializeOwned>(&mut self, request: &Request) -> Result<T, BrokerError> {
        exchange(&mut self.line, request)
    }

    /// For a request that changes something: once it may have been sent, a lost answer means the
    /// outcome is not known.
    fn change<T: DeserializeOwned>(&mut self, request: &Request) -> Result<T, BrokerError> {
        // Find out about a server that went away before there is anything to lose.
        if self.ask::<Hello>(&Request::Hello).is_err() {
            self.line = Line::connect(&self.dir, &self.id)
                .ok_or_else(|| BrokerError::Disconnected("`bkfwob serve` stopped".into()))?;
            self.ask::<Hello>(&Request::Hello)?;
        }
        let unknown = |why: String| {
            BrokerError::Ambiguous(format!("`bkfwob serve` stopped before answering ({why})"))
        };
        self.line
            .send(request)
            .map_err(|e| unknown(e.to_string()))?;
        match self.line.receive::<Reply>() {
            Ok(Some(Reply::Ok(value))) => serde_json::from_value(value)
                .map_err(|e| BrokerError::Ambiguous(format!("unreadable answer: {e}"))),
            Ok(Some(Reply::Err(error))) => Err(error),
            Ok(None) => Err(unknown("it hung up".into())),
            Err(e) => Err(unknown(e.to_string())),
        }
    }
}

impl Broker for RemoteBroker {
    fn name(&self) -> &str {
        &self.name
    }
    fn capabilities(&self) -> Capabilities {
        self.capabilities.clone()
    }
    fn account(&mut self) -> Result<Account, BrokerError> {
        self.ask(&Request::Account)
    }
    fn positions(&mut self) -> Result<Vec<Position>, BrokerError> {
        self.ask(&Request::Positions)
    }
    fn open_orders(&mut self) -> Result<Vec<Order>, BrokerError> {
        self.ask(&Request::OpenOrders)
    }
    fn find_order(&mut self, id: &ClientOrderId) -> Result<Option<Order>, BrokerError> {
        self.ask(&Request::FindOrder { id: id.clone() })
    }
    fn fills(&mut self, since: Timestamp) -> Result<Vec<Fill>, BrokerError> {
        self.ask(&Request::Fills { since })
    }
    fn quote(&mut self, instrument: &Instrument) -> Result<Quote, BrokerError> {
        self.ask(&Request::Quote {
            instrument: instrument.clone(),
        })
    }
    fn contract(&mut self, instrument: &Instrument) -> Result<ContractTerms, BrokerError> {
        self.ask(&Request::Contract {
            instrument: instrument.clone(),
        })
    }
    fn option_chain(&mut self, query: &ChainQuery) -> Result<OptionChain, BrokerError> {
        self.ask(&Request::OptionChain {
            query: query.clone(),
        })
    }
    fn known_client_ids(&mut self) -> Result<Vec<ClientOrderId>, BrokerError> {
        self.ask(&Request::KnownClientIds)
    }
    fn margin(&mut self, spec: &OrderSpec) -> Result<MarginChange, BrokerError> {
        self.ask(&Request::Margin { spec: spec.clone() })
    }
    fn place(&mut self, request: &OrderRequest) -> Result<Order, BrokerError> {
        self.change(&Request::Place {
            request: request.clone(),
        })
    }
    fn modify(&mut self, id: &ClientOrderId, spec: &OrderSpec) -> Result<Order, BrokerError> {
        self.change(&Request::Modify {
            id: id.clone(),
            spec: spec.clone(),
        })
    }
    fn cancel(&mut self, id: &ClientOrderId) -> Result<(), BrokerError> {
        self.change(&Request::Cancel { id: id.clone() })
    }
    fn cancel_all(&mut self) -> Result<(), BrokerError> {
        self.change(&Request::CancelAll)
    }
    fn next_event(&mut self, timeout: Duration) -> Result<Option<BrokerEvent>, BrokerError> {
        if self.waiting.is_empty() {
            let batch: Batch = self.ask(&Request::Events {
                after: self.seen,
                wait_ms: u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
            })?;
            self.seen = batch.last;
            if batch.missed {
                // What a reader must do about lost events is what it does after a reconnect.
                self.waiting.push_back(BrokerEvent::Reconnected);
            }
            self.waiting
                .extend(batch.events.into_iter().map(|(_, event)| event));
        }
        Ok(self.waiting.pop_front())
    }
}

// ----- the server -----------------------------------------------------------------------------

/// The broker connections, shared by every client's thread.
#[derive(Clone)]
enum Link {
    Fake(Arc<Mutex<FakeBroker>>, PathBuf),
    /// Orders go out on the trading id. Reading uses the other connection, so that a slow answer
    /// never holds an order up.
    #[cfg(feature = "ibkr")]
    Ibkr {
        trade: Box<crate::ibkr::IbkrBroker>,
        read: Box<crate::ibkr::IbkrBroker>,
    },
}

struct Server {
    target: Target,
    since: Timestamp,
    link: RwLock<Option<Link>>,
    known: Mutex<Known>,
    events: Ring,
}

/// Kept while the broker is away.
#[derive(Default)]
struct Known {
    account: Option<String>,
    capabilities: Option<Capabilities>,
    trouble: Option<String>,
}

impl Server {
    fn link(&self) -> Option<Link> {
        self.link
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn set_link(&self, link: Option<Link>) {
        *self.link.write().unwrap_or_else(PoisonError::into_inner) = link;
    }

    fn with<T>(
        &self,
        trading: bool,
        f: impl FnOnce(&mut dyn Broker) -> Result<T, BrokerError>,
    ) -> Result<T, BrokerError> {
        match self.link() {
            None => Err(BrokerError::Disconnected(
                lock(&self.known)
                    .trouble
                    .clone()
                    .unwrap_or_else(|| "`bkfwob serve` is still connecting".into()),
            )),
            Some(Link::Fake(fake, path)) => {
                let _ = trading;
                let mut fake = lock(&fake);
                let result = f(&mut *fake);
                while let Ok(Some(event)) = fake.next_event(Duration::ZERO) {
                    self.events.push(event);
                }
                if let Err(e) = fake.save(&path) {
                    log(&format!("saving the fake account: {e:#}"));
                }
                result
            }
            #[cfg(feature = "ibkr")]
            Some(Link::Ibkr { trade, read }) => {
                let mut broker = if trading { trade } else { read };
                f(&mut *broker)
            }
        }
    }

    fn hello(&self) -> Hello {
        let connected = match self.link() {
            None => false,
            Some(Link::Fake(..)) => true,
            #[cfg(feature = "ibkr")]
            Some(Link::Ibkr { trade, read }) => trade.is_connected() && read.is_connected(),
        };
        let known = lock(&self.known);
        Hello {
            version: env!("CARGO_PKG_VERSION").into(),
            pid: std::process::id(),
            since: self.since,
            account: known.account.clone(),
            connected,
            trouble: known.trouble.clone(),
            broker: self.target.kind.to_string(),
            capabilities: known.capabilities.clone(),
            last_event: self.events.last(),
        }
    }

    /// `HALT` is each client's to check. Once more here costs nothing.
    fn check_halt(&self) -> Result<(), BrokerError> {
        let halted = self.target.state().ok().and_then(|s| s.halted());
        match halted {
            Some(halt) => Err(BrokerError::Rejected(format!(
                "trading is halted: {}",
                halt.reason
            ))),
            None => Ok(()),
        }
    }

    fn answer(&self, request: Request) -> Result<Value, BrokerError> {
        fn value(v: impl Serialize) -> Result<Value, BrokerError> {
            serde_json::to_value(v).map_err(|e| BrokerError::Other(e.to_string()))
        }
        match request {
            Request::Hello => value(self.hello()),
            Request::Account => value(self.with(false, |b| b.account())?),
            Request::Positions => value(self.with(false, |b| b.positions())?),
            Request::OpenOrders => value(self.with(false, |b| b.open_orders())?),
            Request::FindOrder { id } => value(self.with(false, |b| b.find_order(&id))?),
            Request::Fills { since } => value(self.with(false, |b| b.fills(since))?),
            Request::Quote { instrument } => value(self.with(false, |b| b.quote(&instrument))?),
            Request::Contract { instrument } => {
                value(self.with(false, |b| b.contract(&instrument))?)
            }
            Request::OptionChain { query } => value(self.with(false, |b| b.option_chain(&query))?),
            Request::KnownClientIds => value(self.with(false, |b| b.known_client_ids())?),
            Request::Margin { spec } => value(self.with(false, |b| b.margin(&spec))?),
            Request::Place { request } => {
                self.check_halt()?;
                value(self.with(true, |b| b.place(&request))?)
            }
            Request::Modify { id, spec } => {
                self.check_halt()?;
                value(self.with(true, |b| b.modify(&id, &spec))?)
            }
            Request::Cancel { id } => value(self.with(true, |b| b.cancel(&id))?),
            Request::CancelAll => value(self.with(true, |b| b.cancel_all())?),
            Request::Events { after, wait_ms } => value(
                self.events
                    .read(after, Duration::from_millis(wait_ms).min(MAX_WAIT)),
            ),
            Request::Stop => Ok(Value::Null),
        }
    }

    /// Answers one process until it hangs up.
    fn attend(&self, mut line: Line) {
        while let Ok(Some(request)) = line.receive::<Request>() {
            let stop = matches!(request, Request::Stop);
            let reply = match self.answer(request) {
                Ok(value) => Reply::Ok(value),
                Err(error) => Reply::Err(error),
            };
            let sent = line.send(&reply);
            if stop {
                log("told to stop");
                std::process::exit(0);
            }
            if sent.is_err() {
                return;
            }
        }
    }

    /// Checks the account before anything can be sent, and lets clients in.
    fn admit(&self, link: Link, broker: &mut dyn Broker) -> Result<()> {
        let account = broker.account()?;
        if account.mode != self.target.mode {
            // Not worth a retry: the wrong account stays wrong.
            log(&format!(
                "account {} is {}, the config says {}; refusing to serve it",
                account.id, account.mode, self.target.mode
            ));
            std::process::exit(1);
        }
        let mut known = lock(&self.known);
        known.capabilities = Some(broker.capabilities());
        known.trouble = None;
        log(&format!(
            "connected to {} {} account {}",
            self.target.kind, account.mode, account.id
        ));
        known.account = Some(account.id);
        drop(known);
        self.set_link(Some(link));
        Ok(())
    }

    /// Connects, and again whenever a connection ends for good.
    fn stay_connected(self: Arc<Self>) {
        let mut said = None;
        loop {
            if let Err(error) = self.connect() {
                let why = format!("{error:#}");
                if said.as_ref() != Some(&why) {
                    log(&format!("{why}; retrying every {} s", RETRY.as_secs()));
                    said = Some(why.clone());
                }
                lock(&self.known).trouble = Some(why);
            } else {
                said = None;
                lock(&self.known).trouble = Some("the connection ended; reconnecting".into());
            }
            self.set_link(None);
            std::thread::sleep(RETRY);
        }
    }

    /// Returns when the connection is over.
    fn connect(self: &Arc<Self>) -> Result<()> {
        match self.target.kind {
            BrokerKind::Fake => {
                let mut fake = self.target.fake()?;
                let shared = Arc::new(Mutex::new(self.target.fake()?));
                self.admit(Link::Fake(shared, self.target.fake_path()), &mut fake)?;
                loop {
                    std::thread::park();
                }
            }
            #[cfg(feature = "ibkr")]
            BrokerKind::Ibkr => {
                use crate::ibkr::IbkrBroker;
                let config = &self.target.config.ibkr;
                let trade = IbkrBroker::connect(config, self.target.mode, false, false)?;
                let mut reading = config.clone();
                reading.client_id = config.master_client_id;
                let read = IbkrBroker::connect(&reading, self.target.mode, true, false)
                    .context("the second connection, which `bkfwob watch` also uses")?;
                let link = Link::Ibkr {
                    trade: Box::new(trade.clone()),
                    read: Box::new(read.clone()),
                };
                self.admit(link, &mut trade.clone())?;
                // Both report the connection's own news, so take that from one. They end
                // together: a new pair needs both client ids free.
                let over = Arc::new(AtomicBool::new(false));
                let (server, ended, read_side) = (self.clone(), over.clone(), read.clone());
                let other = std::thread::Builder::new()
                    .name("master-events".into())
                    .spawn(move || {
                        server.follow(read, &ended, |event| {
                            !matches!(
                                event,
                                BrokerEvent::Disconnected { .. } | BrokerEvent::Reconnected
                            )
                        });
                    })?;
                let both = read_side;
                self.follow(trade, &over, |event| {
                    // Not before both are back: whoever hears it asks at once.
                    while matches!(event, BrokerEvent::Reconnected)
                        && !both.is_connected()
                        && !over.load(Ordering::SeqCst)
                    {
                        std::thread::sleep(Duration::from_millis(100));
                    }
                    true
                });
                self.set_link(None);
                let _ = other.join();
                Ok(())
            }
            #[cfg(not(feature = "ibkr"))]
            BrokerKind::Ibkr => bail!("this build has no ibkr adapter (feature `ibkr`)"),
            BrokerKind::Alpaca => bail!("the alpaca adapter is not built yet"),
        }
    }

    #[cfg(feature = "ibkr")]
    fn follow(
        &self,
        mut broker: crate::ibkr::IbkrBroker,
        over: &AtomicBool,
        take: impl Fn(&BrokerEvent) -> bool,
    ) {
        let mut up = true;
        let publish = |event: BrokerEvent| {
            if take(&event) {
                match &event {
                    BrokerEvent::Disconnected { reason } => log(&format!("disconnected: {reason}")),
                    BrokerEvent::Reconnected => log("reconnected"),
                    _ => {}
                }
                self.events.push(event);
            }
        };
        while !over.load(Ordering::SeqCst) {
            let event = broker.next_event(Duration::from_secs(1));
            // IB says nothing as it goes.
            let now = broker.is_connected();
            if up && !now {
                publish(BrokerEvent::Disconnected {
                    reason: "lost the connection to IB; reconnecting".into(),
                });
            }
            up = now;
            match event {
                Ok(Some(event)) => publish(event),
                Ok(None) => {}
                Err(_) => over.store(true, Ordering::SeqCst),
            }
        }
    }
}

fn log(message: &str) {
    eprintln!("{} {message}", crate::output::time(Timestamp::now()));
}

// ----- the command ----------------------------------------------------------------------------

/// `bkfwob serve [start|stop|status]`.
pub fn command(target: Target, action: Option<&str>) -> Result<()> {
    match action {
        None => run(target),
        Some("start") => start(&target),
        Some("stop") => stop(&target),
        Some("status") => status(&target),
        Some(other) => bail!("`{other}` is not a serve token; use start, stop or status"),
    }
}

fn describe(h: &Hello) -> String {
    let account = h.account.as_deref().unwrap_or("no account yet");
    format!(
        "running: pid {}, bkfwob {}, {account}, {}",
        h.pid,
        h.version,
        match (&h.trouble, h.connected) {
            (_, true) => "connected".to_string(),
            (Some(why), false) => format!("NOT connected: {why}"),
            (None, false) => "NOT connected; retrying".into(),
        }
    )
}

/// The line `bkfwob status` shows.
pub fn summary(target: &Target) -> String {
    match hello(target) {
        Ok(Some(h)) => describe(&h),
        Ok(None) => "not running".into(),
        Err(e) => format!("unknown: {e:#}"),
    }
}

fn status(target: &Target) -> Result<()> {
    println!("{} {}", target.scope(), summary(target));
    Ok(())
}

fn stop(target: &Target) -> Result<()> {
    let id = pipe_id(target)?;
    let Some(mut line) = Line::connect(&target.state_root, &id) else {
        println!("not running ({})", target.scope());
        return Ok(());
    };
    let working = exchange::<Vec<Order>>(&mut line, &Request::OpenOrders).map_or(0, |o| o.len());
    // It hangs up as it goes, which may beat the reply.
    let _ = exchange::<Value>(&mut line, &Request::Stop);
    drop(line);
    let deadline = Instant::now() + Duration::from_secs(10);
    while Line::connect(&target.state_root, &id).is_some() {
        if Instant::now() > deadline {
            bail!("it was told to stop but still answers");
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    println!("stopped");
    if working > 0 {
        println!("{working} order(s) keep working at the broker");
    }
    Ok(())
}

fn log_path(target: &Target) -> Result<PathBuf> {
    Ok(target.state()?.scope_dir().join("serve.log"))
}

/// Starts this program again with the same arguments, detached from the terminal.
fn start(target: &Target) -> Result<()> {
    gate(target)?;
    if let Some(h) = hello(target)? {
        bail!("already {}", describe(&h));
    }
    let log = log_path(target)?;
    let file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log)
        .with_context(|| format!("opening {}", log.display()))?;
    let mut command = Command::new(std::env::current_exe()?);
    let mut args: Vec<_> = std::env::args_os().skip(1).collect();
    if let Some(at) = args.iter().position(|a| a == "start") {
        args.remove(at);
    }
    command
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(file);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        // CREATE_NO_WINDOW | CREATE_NEW_PROCESS_GROUP: no console, so no Ctrl+C from this one.
        command.creation_flags(0x0800_0000 | 0x0000_0200);
        keep_our_output_to_ourselves();
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
    }
    let mut child = command.spawn().context("starting the background process")?;
    // Long enough to connect; without a broker it stays up and keeps trying.
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(exit) = child.try_wait()? {
            bail!("it exited at once ({exit}); see {}", log.display());
        }
        let h = hello(target)?;
        let settled = h
            .as_ref()
            .is_some_and(|h| h.connected || h.trouble.is_some());
        if settled || Instant::now() > deadline {
            let Some(h) = h else {
                bail!("it does not answer; see {}", log.display());
            };
            println!("{}", describe(&h));
            println!("log: {}", log.display());
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Windows gives a child every inheritable handle, not only the three it is started with. When our
/// output is a pipe, the server would hold it open, and whoever reads it would wait for its end
/// for as long as the server runs.
#[cfg(windows)]
fn keep_our_output_to_ourselves() {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Foundation::{HANDLE_FLAG_INHERIT, SetHandleInformation};
    for handle in [
        std::io::stdin().as_raw_handle(),
        std::io::stdout().as_raw_handle(),
        std::io::stderr().as_raw_handle(),
    ] {
        // SAFETY: a plain call on this process's own standard handles, which outlive it. One that
        // is missing or closed makes the call fail, which changes nothing.
        unsafe { SetHandleInformation(handle, HANDLE_FLAG_INHERIT, 0) };
    }
}

fn gate(target: &Target) -> Result<()> {
    live_gate(target.mode, std::env::var(LIVE_ENV).ok().as_deref()).map_err(anyhow::Error::msg)
}

/// Serves until told to stop. Answers from the start, connected or not.
fn run(target: Target) -> Result<()> {
    gate(&target)?;
    if let Some(h) = hello(&target)? {
        bail!("already {}", describe(&h));
    }
    let listener = ipc::listen(&target.state_root, &pipe_id(&target)?)?;
    log(&format!(
        "bkfwob serve {} is up for {}",
        env!("CARGO_PKG_VERSION"),
        target.scope()
    ));
    let server = Arc::new(Server {
        target,
        since: Timestamp::now(),
        link: RwLock::new(None),
        known: Mutex::default(),
        events: Ring::default(),
    });
    let connecting = server.clone();
    std::thread::Builder::new()
        .name("broker".into())
        .spawn(move || connecting.stay_connected())?;
    for stream in listener.incoming() {
        let Ok(stream) = stream else { continue };
        let server = server.clone();
        let _ = std::thread::Builder::new()
            .name("client".into())
            .spawn(move || server.attend(Line::new(stream)));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn note(text: &str) -> BrokerEvent {
        BrokerEvent::Notice {
            message: text.into(),
        }
    }

    #[test]
    fn a_reader_continues_where_it_left_off() {
        let ring = Ring::default();
        let start = ring.last();
        assert!(ring.read(start, Duration::ZERO).events.is_empty());
        ring.push(note("a"));
        ring.push(note("b"));
        let batch = ring.read(start, Duration::ZERO);
        assert_eq!(batch.events.len(), 2);
        assert!(!batch.missed);
        ring.push(note("c"));
        let batch = ring.read(batch.last, Duration::ZERO);
        assert_eq!(batch.events, [(start + 3, note("c"))]);
    }

    #[test]
    fn a_reader_who_fell_behind_is_told() {
        let ring = Ring::default();
        let start = ring.last();
        for _ in 0..=Ring::KEEP {
            ring.push(note("x"));
        }
        assert!(ring.read(start, Duration::ZERO).missed);
        assert!(!ring.read(start + 1, Duration::ZERO).missed);
        // A number from before a restart is behind everything too.
        assert!(ring.read(1, Duration::ZERO).missed);
    }

    #[test]
    fn a_waiting_reader_wakes_on_the_first_event() {
        let ring = Arc::new(Ring::default());
        let start = ring.last();
        let writer = ring.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            writer.push(note("now"));
        });
        let asked = Instant::now();
        let batch = ring.read(start, Duration::from_secs(20));
        assert_eq!(batch.events.len(), 1);
        assert!(asked.elapsed() < Duration::from_secs(10));
    }
}
