//! Interactive Brokers, through IB Gateway or TWS, with the `ibapi` crate's blocking client.
//!
//! Two layers, deliberately separate:
//!
//! - **Mapping** (`map`): pure functions between ibapi's types and bkfwob's. Every rule about how
//!   an IB status, order or execution reads lives here, and is unit-tested without a gateway.
//! - **Connection** ([`IbkrBroker`]): requests and waits. Each placement waits on its own order
//!   subscription for the first decisive answer; a background thread turns IB's global order
//!   update stream into [`BrokerEvent`]s.
//!
//! IB specifics worth knowing:
//!
//! - Our client order id travels in IB's `orderRef`, which IB stores with the order and returns
//!   on open orders, completed orders and executions. That is what lets an order of unknown fate
//!   be looked up after a timeout.
//! - IB's own numeric order id is per *API client id*, and an order can only be modified or
//!   cancelled by the client id that placed it. Hence the stable configured client id.
//! - Paper accounts are `DU…` (or `DF…` for advisors); the mode is read from the account id, never
//!   from the port.
//! - Notional (`usd:`) orders and fractional shares are not offered: IB's API supports them only
//!   in narrow cases, and an order IB would silently resize is worse than one refused up front.

use std::collections::{HashMap, HashSet};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bkfwob_core::broker::{Broker, BrokerError, BrokerEvent, Capabilities};
use bkfwob_core::types::{
    Account, ClientOrderId, Fill, Instrument, Mode, Order, OrderRequest, OrderSpec, Position,
    Quote, Tif,
};
use ibapi::accounts::AccountGroup;
use ibapi::accounts::{AccountSummaryResult, PositionUpdate};
use ibapi::client::blocking::Client;
use ibapi::orders::{
    ApiOnly, AutoBind, CancelOrder, CompletedOrder, ExecutionFilter, Executions, OrderData,
    OrderUpdate, Orders, PlaceOrder,
};
use ibapi::subscriptions::SubscriptionItem;
use jiff::Timestamp;

use crate::config::IbkrConfig;

pub mod map {
    //! ibapi <-> bkfwob. Pure; no I/O.

    use bkfwob_core::clock::EXCHANGE_TZ;
    use bkfwob_core::status::OrderStatus;
    use bkfwob_core::types::{
        ClientOrderId, Fill, Instrument, Mode, Order, OrderKind, OrderSpec, Qty, Quote, Session,
        Side, Tif, Trail,
    };
    use ibapi::contracts::tick_types::TickType;
    use ibapi::contracts::{Contract, Currency, Exchange, SecurityType, Symbol};
    use ibapi::market_data::realtime::TickTypes;
    use ibapi::orders::{
        Action, CompletedOrder, ExecutionData, ExecutionSide, OrderData, OrderStatusKind,
        OrderType, TimeInForce,
    };
    use jiff::Timestamp;
    use jiff::civil::DateTime;
    use jiff::tz::TimeZone;

    pub fn contract(instrument: &Instrument) -> Contract {
        let mut contract = Contract {
            symbol: Symbol(instrument.symbol.replace('.', " ")),
            security_type: Some(SecurityType::Stock),
            exchange: Exchange(instrument.exchange.clone()),
            currency: Currency(instrument.currency.clone()),
            ..Contract::default()
        };
        if let Some(primary) = &instrument.primary_exchange {
            contract.primary_exchange = Exchange(primary.clone());
        }
        contract
    }

    /// IB writes class shares with a space (`BRK B`); the toolchain writes `BRK.B`.
    pub fn instrument(contract: &Contract) -> Instrument {
        let mut instrument = Instrument::stock(contract.symbol.0.replace(' ', "."));
        instrument.currency = if contract.currency.0.is_empty() {
            "USD".into()
        } else {
            contract.currency.0.clone()
        };
        if !contract.primary_exchange.0.is_empty() {
            instrument.primary_exchange = Some(contract.primary_exchange.0.clone());
        }
        instrument
    }

    pub fn mode_of(account: &str) -> Mode {
        if account.starts_with("DU") || account.starts_with("DF") {
            Mode::Paper
        } else {
            Mode::Live
        }
    }

    /// An IB order for `spec`. The caller guarantees shares (capabilities refuse notional).
    pub fn order(
        spec: &OrderSpec,
        client_id: &ClientOrderId,
        account: &str,
    ) -> ibapi::orders::Order {
        let mut order = ibapi::orders::Order {
            action: match spec.side {
                Side::Buy => Action::Buy,
                Side::Sell => Action::Sell,
            },
            total_quantity: spec.qty.value(),
            tif: match spec.tif {
                Tif::Day => TimeInForce::Day,
                Tif::Gtc => TimeInForce::GoodTillCanceled,
                Tif::Ioc => TimeInForce::ImmediateOrCancel,
            },
            outside_rth: spec.session == Session::Extended,
            order_ref: client_id.to_string(),
            account: account.to_string(),
            transmit: true,
            ..ibapi::orders::Order::default()
        };
        match spec.kind {
            OrderKind::Market => order.order_type = Some(OrderType::Market),
            OrderKind::Limit { limit } => {
                order.order_type = Some(OrderType::Limit);
                order.limit_price = Some(limit);
            }
            OrderKind::Stop { stop } => {
                order.order_type = Some(OrderType::Stop);
                order.aux_price = Some(stop);
            }
            OrderKind::StopLimit { stop, limit } => {
                order.order_type = Some(OrderType::StopLimit);
                order.aux_price = Some(stop);
                order.limit_price = Some(limit);
            }
            OrderKind::Trailing { trail } => {
                order.order_type = Some(OrderType::TrailingStop);
                match trail {
                    Trail::Amount(a) => order.aux_price = Some(a),
                    Trail::Percent(p) => order.trailing_percent = Some(p),
                }
            }
        }
        order
    }

    /// What identifies an order in the stream. IB numbers orders per client id, and gives every
    /// hand-placed TWS order the id 0; those go by their permanent id.
    pub fn order_key(client_id: i32, order_id: i32, perm_id: i64) -> (i32, i64) {
        if order_id > 0 {
            (client_id, order_id.into())
        } else {
            (client_id, -perm_id)
        }
    }

    /// Our id for an IB order: the `orderRef` we set, or `ib-<permId>` for orders placed
    /// elsewhere (TWS by hand, another program).
    pub fn client_id(order_ref: &str, perm_id: i64) -> ClientOrderId {
        if order_ref.is_empty() {
            ClientOrderId::new(format!("ib-{perm_id}"))
        } else {
            ClientOrderId::new(order_ref)
        }
    }

    pub fn status(kind: &OrderStatusKind, filled: f64) -> OrderStatus {
        match kind {
            // IB's PendingSubmit means sent and not yet acknowledged by the venue: working, for us.
            OrderStatusKind::ApiPending
            | OrderStatusKind::PendingSubmit
            | OrderStatusKind::PreSubmitted
            | OrderStatusKind::Submitted => {
                if filled > 0.0 {
                    OrderStatus::PartiallyFilled
                } else {
                    OrderStatus::Submitted
                }
            }
            OrderStatusKind::PendingCancel => OrderStatus::PendingCancel,
            OrderStatusKind::ApiCancelled | OrderStatusKind::Cancelled => OrderStatus::Cancelled,
            OrderStatusKind::Filled => OrderStatus::Filled,
            // Inactive: rejected, or parked by IB pending something it will not do on its own.
            OrderStatusKind::Inactive => OrderStatus::Rejected,
            // A status this build does not know: assume it could still fill.
            OrderStatusKind::Unknown(_) => OrderStatus::Submitted,
        }
    }

    fn kind(order: &ibapi::orders::Order) -> Option<OrderKind> {
        let price = |p: Option<f64>| p.filter(|v| v.is_finite() && *v > 0.0);
        Some(match order.order_type.as_ref()? {
            OrderType::Market => OrderKind::Market,
            OrderType::Limit => OrderKind::Limit {
                limit: price(order.limit_price)?,
            },
            OrderType::Stop => OrderKind::Stop {
                stop: price(order.aux_price)?,
            },
            OrderType::StopLimit => OrderKind::StopLimit {
                stop: price(order.aux_price)?,
                limit: price(order.limit_price)?,
            },
            OrderType::TrailingStop => OrderKind::Trailing {
                trail: match price(order.trailing_percent) {
                    Some(p) => Trail::Percent(p),
                    None => Trail::Amount(price(order.aux_price)?),
                },
            },
            _ => return None,
        })
    }

    /// The spec of an IB order whose size, as ordered, is `qty`; `None` for something bkfwob
    /// does not model (options, combos, algos).
    fn spec_of(contract: &Contract, ib: &ibapi::orders::Order, qty: f64) -> Option<OrderSpec> {
        if contract.security_type != Some(SecurityType::Stock) {
            return None;
        }
        Some(OrderSpec {
            instrument: instrument(contract),
            side: match ib.action {
                Action::Buy => Side::Buy,
                _ => Side::Sell,
            },
            qty: Qty::Shares(qty),
            kind: kind(ib)?,
            tif: match ib.tif {
                TimeInForce::GoodTillCanceled => Tif::Gtc,
                TimeInForce::ImmediateOrCancel => Tif::Ioc,
                _ => Tif::Day,
            },
            session: if ib.outside_rth {
                Session::Extended
            } else {
                Session::Rth
            },
            tag: None,
        })
    }

    /// The bkfwob view of an open IB order, or `None` for something bkfwob does not model. Fill
    /// progress comes from the separate status message when there is one.
    pub fn order_from(
        data: &OrderData,
        status: Option<&ibapi::orders::OrderStatus>,
        now: Timestamp,
    ) -> Option<Order> {
        let ib = &data.order;
        let spec = spec_of(&data.contract, ib, ib.total_quantity)?;
        let (kind_status, filled, avg) = match status {
            Some(s) => (&s.status, s.filled, s.average_fill_price),
            None => (&data.order_state.status, ib.filled_quantity, None),
        };
        Some(Order {
            client_id: client_id(&ib.order_ref, ib.perm_id),
            broker_id: (ib.order_id > 0).then(|| ib.order_id.to_string()),
            spec,
            status: self::status(kind_status, filled),
            filled_qty: filled,
            avg_fill_price: avg.filter(|p| *p > 0.0),
            reason: None,
            updated_at: now,
        })
    }

    /// A finished order from `completed_orders`. IB sends its `total_quantity` as the quantity
    /// left unfilled (0 once filled), so the size ordered is that plus what filled; it carries
    /// no fill price (the book works one out from the executions).
    pub fn order_from_completed(done: &CompletedOrder, now: Timestamp) -> Option<Order> {
        let ib = &done.order;
        let status = done.status();
        let spec = spec_of(&done.contract, ib, ib.total_quantity + ib.filled_quantity)?;
        Some(Order {
            client_id: client_id(&ib.order_ref, ib.perm_id),
            broker_id: (ib.order_id > 0).then(|| ib.order_id.to_string()),
            spec,
            status: self::status(&status.status, status.filled),
            filled_qty: status.filled,
            avg_fill_price: status.average_fill_price.filter(|p| *p > 0.0),
            reason: None,
            updated_at: now,
        })
    }

    fn quote_parts(ticks: &[TickTypes]) -> (Quote, bool, Option<Timestamp>) {
        let mut quote = Quote {
            instrument: Instrument::stock(""),
            bid: None,
            ask: None,
            last: None,
            time: None,
        };
        let mut delayed = false;
        let mut traded_at = None;
        let mut put = |tick: &TickType, price: f64| {
            if !(price.is_finite() && price > 0.0) {
                return;
            }
            let slot = match tick {
                TickType::Bid => &mut quote.bid,
                TickType::Ask => &mut quote.ask,
                TickType::Last => &mut quote.last,
                TickType::DelayedBid => {
                    delayed = true;
                    &mut quote.bid
                }
                TickType::DelayedAsk => {
                    delayed = true;
                    &mut quote.ask
                }
                TickType::DelayedLast => {
                    delayed = true;
                    &mut quote.last
                }
                _ => return,
            };
            *slot = Some(price);
        };
        for tick in ticks {
            match tick {
                TickTypes::Price(p) => put(&p.tick_type, p.price),
                TickTypes::PriceSize(p) => put(&p.price_tick_type, p.price),
                TickTypes::String(s)
                    if matches!(
                        s.tick_type,
                        TickType::LastTimestamp | TickType::DelayedLastTimestamp
                    ) =>
                {
                    traded_at = s
                        .value
                        .trim()
                        .parse::<i64>()
                        .ok()
                        .and_then(|secs| Timestamp::from_second(secs).ok());
                }
                _ => {}
            }
        }
        (quote, delayed, traded_at)
    }

    /// Whether a snapshot has everything [`quote`] uses, so collection can stop early.
    pub fn quote_complete(ticks: &[TickTypes]) -> bool {
        let (q, _, traded_at) = quote_parts(ticks);
        q.bid.is_some() && q.ask.is_some() && q.last.is_some() && traded_at.is_some()
    }

    /// A quote from snapshot ticks.
    ///
    /// Its time is the **last trade's** time when IB sends it, not the moment the snapshot
    /// arrived: on a Sunday IB still returns Friday's bid and ask, and stamping them "now" would
    /// let the freshness guard wave a market order through a closed market. Without a trade time,
    /// delayed data is stamped fifteen minutes old and live data now.
    pub fn quote(instrument: &Instrument, ticks: &[TickTypes], now: Timestamp) -> Option<Quote> {
        let (mut quote, delayed, traded_at) = quote_parts(ticks);
        if quote.bid.is_none() && quote.ask.is_none() && quote.last.is_none() {
            return None;
        }
        quote.instrument = instrument.clone();
        quote.time = traded_at.or_else(|| {
            let age = if delayed { 15 * 60 } else { 0 };
            now.checked_sub(jiff::SignedDuration::from_secs(age)).ok()
        });
        Some(quote)
    }

    /// IB execution times come as `20261005 10:28:43 US/Eastern` (zone named) or
    /// `20261005-14:28:43` (UTC).
    pub fn exec_time(text: &str) -> Option<Timestamp> {
        let text = text.trim();
        if let Some((date, time)) = text.split_once('-')
            && !time.contains(' ')
        {
            let dt = DateTime::strptime("%Y%m%d %H:%M:%S", format!("{date} {time}")).ok()?;
            return dt
                .to_zoned_datetime(TimeZone::UTC)
                .ok()
                .map(|z| z.timestamp());
        }
        let mut parts = text.split_whitespace();
        let date = parts.next()?;
        let time = parts.next()?;
        let tz = parts
            .next()
            .and_then(|name| TimeZone::get(name).ok())
            .unwrap_or_else(|| TimeZone::get(EXCHANGE_TZ).unwrap_or(TimeZone::UTC));
        let dt = DateTime::strptime("%Y%m%d %H:%M:%S", format!("{date} {time}")).ok()?;
        dt.to_zoned_datetime(tz).ok().map(|z| z.timestamp())
    }

    pub fn fill(data: &ExecutionData, commission: Option<f64>, now: Timestamp) -> Fill {
        let e = &data.execution;
        Fill {
            exec_id: e.execution_id.clone(),
            client_id: client_id(&e.order_ref, e.perm_id),
            broker_order_id: Some(e.order_id.to_string()),
            instrument: instrument(&data.contract),
            side: match e.side {
                ExecutionSide::Bought => Side::Buy,
                ExecutionSide::Sold => Side::Sell,
            },
            qty: e.shares,
            price: e.price,
            commission,
            time: exec_time(&e.time).unwrap_or(now),
        }
    }
}

/// Classifies an ibapi error by what it means for an order that may have been sent.
fn classify(error: ibapi::Error, sent: bool) -> BrokerError {
    use ibapi::Error as E;
    match &error {
        E::Notice(notice) => BrokerError::Rejected(format!("{} ({})", notice.message, notice.code)),
        E::InvalidArgument(_) | E::Validation(_) | E::ServerVersion { .. } => {
            BrokerError::Rejected(error.to_string())
        }
        // Not sent (ibapi says so for its pre-send checks and for `Reconnecting`, a request it
        // refused while it rebuilds the socket), so the outcome is known: nothing happened.
        _ if !sent || error.is_unsent() => {
            if error.is_connection_lost()
                || matches!(
                    error,
                    E::ConnectionFailed | E::ConnectionRejected(_) | E::Shutdown | E::Reconnecting
                )
            {
                BrokerError::Disconnected(error.to_string())
            } else {
                BrokerError::Other(error.to_string())
            }
        }
        _ => BrokerError::Ambiguous(error.to_string()),
    }
}

/// Client ids for sessions that need no particular one: clear of the configured ids and of the low
/// numbers other tools use.
const ANY_CLIENT_ID: std::ops::Range<i32> = 1000..10_000;

fn random_client_id() -> i32 {
    use std::hash::{BuildHasher, Hasher};
    // The standard library's one source of randomness: the seed of a fresh hasher.
    let random = std::collections::hash_map::RandomState::new()
        .build_hasher()
        .finish();
    let span = u64::from(ANY_CLIENT_ID.end.abs_diff(ANY_CLIENT_ID.start));
    ANY_CLIENT_ID.start + i32::try_from(random % span).unwrap_or(0)
}

pub struct IbkrBroker {
    client: Arc<Client>,
    account: String,
    mode: Mode,
    timeout: Duration,
    events: Receiver<BrokerEvent>,
    /// Execution id -> commission, filled in by the event thread as reports arrive.
    commissions: Arc<Mutex<HashMap<String, f64>>>,
}

impl IbkrBroker {
    /// `watch` also reports the orders and fills of every other client id, which IB sends only to
    /// the one set as its master client id.
    ///
    /// `any_id` connects with a random free client id instead of the configured one: for a
    /// session that places and changes no order, so that it works while another holds that id.
    pub fn connect(
        config: &IbkrConfig,
        mode: Mode,
        watch: bool,
        any_id: bool,
    ) -> Result<Self, BrokerError> {
        let address = format!("{}:{}", config.host, config.port_for(mode));
        let mut tries = if any_id { 5 } else { 1 };
        let client = loop {
            let id = if any_id {
                random_client_id()
            } else {
                config.client_id
            };
            tries -= 1;
            match Client::connect(&address, id) {
                Ok(client) => break client,
                Err(ibapi::Error::ClientIdInUse { .. }) if tries > 0 => {}
                Err(e) => {
                    return Err(BrokerError::Disconnected(format!(
                        "cannot reach IB Gateway/TWS at {address} (client id {id}): {e}"
                    )));
                }
            }
        };
        let accounts = client.managed_accounts().map_err(|e| classify(e, false))?;
        let account = match (&config.account, accounts.as_slice()) {
            (Some(wanted), _) if accounts.iter().any(|a| a == wanted) => wanted.clone(),
            (Some(wanted), _) => {
                return Err(BrokerError::Other(format!(
                    "account {wanted} is not on this login (it has {})",
                    accounts.join(", ")
                )));
            }
            (None, [only]) => only.clone(),
            (None, many) => {
                return Err(BrokerError::Other(format!(
                    "this login has several accounts ({}); set [ibkr] account or --account",
                    many.join(", ")
                )));
            }
        };
        let client = Arc::new(client);
        let commissions = Arc::new(Mutex::new(HashMap::new()));
        let (sender, events) = mpsc::channel();
        if watch {
            spawn_watch_thread(Watcher::new(
                client.clone(),
                account.clone(),
                Duration::from_secs(config.timeout_secs.max(1)),
                sender.clone(),
                commissions.clone(),
            )?)?;
        }
        spawn_event_thread(client.clone(), account.clone(), sender, commissions.clone())?;
        Ok(Self {
            mode: map::mode_of(&account),
            client,
            account,
            timeout: Duration::from_secs(config.timeout_secs.max(1)),
            events,
            commissions,
        })
    }

    fn now() -> Timestamp {
        Timestamp::now()
    }

    /// Every open order in the account (all API clients and TWS), as IB order data plus the
    /// latest status of each.
    fn open_order_data(
        &self,
    ) -> Result<Vec<(OrderData, Option<ibapi::orders::OrderStatus>)>, BrokerError> {
        let subscription = self
            .client
            .all_open_orders()
            .map_err(|e| classify(e, false))?;
        collect_orders(subscription.timeout_iter(self.timeout))
    }

    fn completed_order_data(&self) -> Result<Vec<CompletedOrder>, BrokerError> {
        let subscription = self
            .client
            .completed_orders(ApiOnly::No)
            .map_err(|e| classify(e, false))?;
        let mut done = Vec::new();
        for item in subscription.timeout_iter(self.timeout) {
            if let SubscriptionItem::Data(order) = item.map_err(|e| classify(e, false))? {
                done.push(order);
            }
        }
        Ok(done)
    }

    /// IB's numeric id for one of our orders, checking it can be changed from this client.
    fn ib_order_id(&self, id: &ClientOrderId) -> Result<i32, BrokerError> {
        let open = self.open_order_data()?;
        let (data, _) = open
            .iter()
            .find(|(d, _)| map::client_id(&d.order.order_ref, d.order.perm_id) == *id)
            .ok_or_else(|| BrokerError::NotFound(id.clone()))?;
        if data.order.client_id != self.client.client_id() {
            return Err(BrokerError::Rejected(format!(
                "order {id} was placed by API client {} and IB only lets that client change it \
                 (this is client {}); cancel it there, or with `cancel all`",
                data.order.client_id,
                self.client.client_id()
            )));
        }
        Ok(data.order.order_id)
    }

    /// Sends `order` under IB id `order_id` and waits for the first decisive answer.
    fn send(
        &self,
        order_id: i32,
        spec: &OrderSpec,
        request_id: &ClientOrderId,
    ) -> Result<Order, BrokerError> {
        let contract = map::contract(&spec.instrument);
        let order = map::order(spec, request_id, &self.account);
        let subscription = self
            .client
            .place_order(order_id, &contract, &order)
            .map_err(|e| classify(e, false))?;
        let mut data: Option<OrderData> = None;
        let mut status = None;
        loop {
            match subscription.next_timeout(self.timeout) {
                Some(Ok(SubscriptionItem::Data(PlaceOrder::OpenOrder(d)))) => data = Some(d),
                Some(Ok(SubscriptionItem::Data(PlaceOrder::OrderStatus(s)))) => status = Some(s),
                Some(Ok(_)) => {}
                Some(Err(e)) => return Err(classify(e, true)),
                None if data.is_none() && status.is_none() => {
                    return Err(BrokerError::Ambiguous(format!(
                        "no answer from IB within {:?}",
                        self.timeout
                    )));
                }
                None => {}
            }
            if let (Some(d), Some(s)) = (&data, &status) {
                return map::order_from(d, Some(s), Self::now()).ok_or_else(|| {
                    BrokerError::Other("IB returned an order bkfwob cannot read".into())
                });
            }
            if data.is_some() || status.is_some() {
                // One half arrived; give the other a moment, then go with what we have.
                if let Some(Ok(SubscriptionItem::Data(item))) =
                    subscription.next_timeout(Duration::from_millis(500))
                {
                    match item {
                        PlaceOrder::OpenOrder(d) => data = Some(d),
                        PlaceOrder::OrderStatus(s) => status = Some(s),
                        _ => {}
                    }
                }
                return match &data {
                    Some(d) => map::order_from(d, status.as_ref(), Self::now()).ok_or_else(|| {
                        BrokerError::Other("IB returned an order bkfwob cannot read".into())
                    }),
                    None => {
                        // Accepted (a status arrived) but the order details did not: the order
                        // exists; describe it from what we sent.
                        let s = status.expect("one half arrived");
                        Ok(Order {
                            client_id: request_id.clone(),
                            broker_id: Some(order_id.to_string()),
                            spec: spec.clone(),
                            status: map::status(&s.status, s.filled),
                            filled_qty: s.filled,
                            avg_fill_price: s.average_fill_price,
                            reason: None,
                            updated_at: Self::now(),
                        })
                    }
                };
            }
        }
    }
}

type OrderRows = Vec<(OrderData, Option<ibapi::orders::OrderStatus>)>;

fn collect_orders<I>(items: I) -> Result<OrderRows, BrokerError>
where
    I: Iterator<Item = Result<SubscriptionItem<Orders>, ibapi::Error>>,
{
    let mut data: Vec<OrderData> = Vec::new();
    // By client as well as number: the list covers every client, and each numbers its own.
    let mut statuses: HashMap<(i32, i64), ibapi::orders::OrderStatus> = HashMap::new();
    for item in items {
        match item.map_err(|e| classify(e, false))? {
            SubscriptionItem::Data(Orders::OpenOrder(d)) => data.push(d),
            SubscriptionItem::Data(Orders::OrderStatus(s)) => {
                statuses.insert(map::order_key(s.client_id, s.order_id, s.perm_id), s);
            }
            SubscriptionItem::Notice(_) => {}
            // Items were lost (a reconnect mid-listing): a partial list would hide orders.
            SubscriptionItem::Gap(gap) => {
                return Err(BrokerError::Disconnected(format!(
                    "the order list was interrupted ({gap:?}); try again"
                )));
            }
        }
    }
    Ok(data
        .into_iter()
        .map(|d| {
            let o = &d.order;
            let s = statuses.remove(&map::order_key(o.client_id, o.order_id, o.perm_id));
            (d, s)
        })
        .collect())
}

/// The account's executions since `since`, from every client id.
fn list_fills(
    client: &Client,
    account: &str,
    timeout: Duration,
    commissions_seen: &Mutex<HashMap<String, f64>>,
    since: Timestamp,
) -> Result<Vec<Fill>, BrokerError> {
    let filter = ExecutionFilter {
        account: account.to_string(),
        // ibapi sends it in UTC (`yyyymmdd hh:mm:ss UTC`), which TWS accepts.
        time: time::OffsetDateTime::from_unix_timestamp(since.as_second()).ok(),
        ..ExecutionFilter::default()
    };
    let subscription = client.executions(filter).map_err(|e| classify(e, false))?;
    let mut executions = Vec::new();
    let mut commissions: HashMap<String, f64> = HashMap::new();
    for item in subscription.timeout_iter(timeout) {
        match item.map_err(|e| classify(e, false))? {
            SubscriptionItem::Data(Executions::ExecutionData(e)) => executions.push(e),
            SubscriptionItem::Data(Executions::CommissionAndFeesReport(r)) => {
                commissions.insert(r.execution_id, r.commission_and_fees);
            }
            SubscriptionItem::Notice(_) => {}
            // A partial list of executions would look like fills that never happened.
            SubscriptionItem::Gap(gap) => {
                return Err(BrokerError::Disconnected(format!(
                    "the execution list was interrupted ({gap:?}); try again"
                )));
            }
        }
    }
    let known = commissions_seen
        .lock()
        .map(|c| c.clone())
        .unwrap_or_default();
    let now = Timestamp::now();
    Ok(executions
        .iter()
        .filter(|e| e.contract.security_type == Some(ibapi::contracts::SecurityType::Stock))
        .map(|e| {
            let id = &e.execution.execution_id;
            let commission = commissions.get(id).or_else(|| known.get(id)).copied();
            map::fill(e, commission, now)
        })
        .filter(|f| f.time >= since)
        .collect())
}

/// Follows the orders of the login's *other* client ids, for `watch`.
///
/// IB pushes them to the master client id, but ibapi routes another client's frames only to
/// open-order listings, never to `order_update_stream`. The `auto_open_orders` stream is the
/// listing with no end, so it receives them for as long as it is held. Other clients' executions
/// are not delivered at all: they are fetched when an order's filled quantity grows.
struct Watcher {
    client: Arc<Client>,
    account: String,
    timeout: Duration,
    sender: Sender<BrokerEvent>,
    commissions: Arc<Mutex<HashMap<String, f64>>>,
    since: Timestamp,
    /// Executions already reported, or older than the watch.
    seen: HashSet<String>,
    orders: HashMap<(i32, i64), Watched>,
    /// Orders whose fills have not all shown up yet: filled quantity, and tries left.
    awaited: HashMap<ClientOrderId, (f64, u32)>,
}

struct Watched {
    data: OrderData,
    status: Option<ibapi::orders::OrderStatus>,
    /// What was last sent; IB repeats itself.
    sent: Option<Order>,
}

/// The watcher's receiver is gone: the session ended.
struct Closed;

impl Watcher {
    const TICK: Duration = Duration::from_millis(500);

    fn new(
        client: Arc<Client>,
        account: String,
        timeout: Duration,
        sender: Sender<BrokerEvent>,
        commissions: Arc<Mutex<HashMap<String, f64>>>,
    ) -> Result<Self, BrokerError> {
        let since = Timestamp::now()
            .checked_sub(jiff::SignedDuration::from_hours(24))
            .map_err(|e| BrokerError::Other(e.to_string()))?;
        let seen = list_fills(&client, &account, timeout, &commissions, since)?
            .into_iter()
            .map(|f| f.exec_id)
            .collect();
        Ok(Self {
            client,
            account,
            timeout,
            sender,
            commissions,
            since,
            seen,
            orders: HashMap::new(),
            awaited: HashMap::new(),
        })
    }

    fn send(&self, event: BrokerEvent) -> Result<(), Closed> {
        self.sender.send(event).map_err(|_| Closed)
    }

    fn notice(&self, message: String) -> Result<(), Closed> {
        self.send(BrokerEvent::Notice { message })
    }

    /// Says so when Gateway's master client id is not ours: watch would be silent for no visible
    /// reason. A gateway too old to be asked is left alone.
    fn check_master(&self) -> Result<(), Closed> {
        let ours = self.client.client_id();
        let Some(settings) = self
            .client
            .config()
            .ok()
            .and_then(|c| c.api)
            .and_then(|a| a.settings)
        else {
            return Ok(());
        };
        match settings.master_client_id {
            Some(id) if id == ours => Ok(()),
            other => self.notice(format!(
                "IB's Master API client ID is {}, not {ours}, so orders placed by other client \
                 ids will not show here; set it to {ours} in Gateway/TWS",
                other.map_or("not set".to_string(), |id| id.to_string())
            )),
        }
    }

    fn run(mut self) {
        if self.check_master().is_err() {
            return;
        }
        while self.follow().is_ok() {
            std::thread::sleep(Duration::from_secs(1));
        }
    }

    /// Reads one subscription until it ends; the caller opens another.
    fn follow(&mut self) -> Result<(), Closed> {
        let client = self.client.clone();
        let Ok(stream) = client.auto_open_orders(AutoBind::No) else {
            // Reported by the event thread, which watches the same connection.
            return self.notice("cannot follow other clients' orders; retrying".into());
        };
        self.list();
        loop {
            let asked = Instant::now();
            match stream.next_timeout(Self::TICK) {
                Some(Ok(SubscriptionItem::Data(Orders::OpenOrder(d)))) => self.opened(d)?,
                Some(Ok(SubscriptionItem::Data(Orders::OrderStatus(s)))) => self.moved(s)?,
                // The event thread reports the reconnect; here, only catch up.
                Some(Ok(SubscriptionItem::Gap(_))) => self.list(),
                Some(Ok(SubscriptionItem::Notice(_))) => {}
                Some(Err(_)) => return Ok(()),
                None if asked.elapsed() < Self::TICK / 2 => return Ok(()),
                None => {}
            }
            self.collect_fills()?;
        }
    }

    /// Asks for the open orders. The reply reaches the stream too, which is where it is read.
    fn list(&self) {
        if let Ok(listing) = self.client.all_open_orders() {
            listing.timeout_iter(self.timeout).for_each(drop);
        }
    }

    /// Another client's order in this account; our own are the event thread's.
    fn opened(&mut self, data: OrderData) -> Result<(), Closed> {
        let o = &data.order;
        if o.client_id == self.client.client_id()
            || !(o.account.is_empty() || o.account == self.account)
        {
            return Ok(());
        }
        let key = map::order_key(o.client_id, o.order_id, o.perm_id);
        let (status, sent) = match self.orders.remove(&key) {
            Some(w) => (w.status, w.sent),
            None => (None, None),
        };
        // An order first seen here is reported with the status that follows, which knows how
        // much has filled.
        let changed = status.is_some();
        self.orders.insert(key, Watched { data, status, sent });
        if changed { self.report(key) } else { Ok(()) }
    }

    fn moved(&mut self, status: ibapi::orders::OrderStatus) -> Result<(), Closed> {
        let key = map::order_key(status.client_id, status.order_id, status.perm_id);
        let Some(watched) = self.orders.get_mut(&key) else {
            return Ok(());
        };
        watched.status = Some(status);
        self.report(key)
    }

    fn report(&mut self, key: (i32, i64)) -> Result<(), Closed> {
        let Some(watched) = self.orders.get_mut(&key) else {
            return Ok(());
        };
        let Some(order) = map::order_from(&watched.data, watched.status.as_ref(), Timestamp::now())
        else {
            return Ok(());
        };
        let before = watched.sent.as_ref().map_or(0.0, |o| o.filled_qty);
        if watched.sent.as_ref().is_some_and(|last| {
            *last
                == Order {
                    updated_at: last.updated_at,
                    ..order.clone()
                }
        }) {
            return Ok(());
        }
        watched.sent = Some(order.clone());
        if order.filled_qty > before {
            self.awaited
                .insert(order.client_id.clone(), (order.filled_qty, 10));
        }
        self.send(BrokerEvent::Order { order })
    }

    /// Fetches the executions behind a filled quantity that grew, trying again while they lag.
    fn collect_fills(&mut self) -> Result<(), Closed> {
        if self.awaited.is_empty() {
            return Ok(());
        }
        let fills = list_fills(
            &self.client,
            &self.account,
            self.timeout,
            &self.commissions,
            self.since,
        )
        .unwrap_or_default();
        self.awaited.retain(|id, (filled, tries)| {
            let found: f64 = fills
                .iter()
                .filter(|f| f.client_id == *id)
                .map(|f| f.qty)
                .sum();
            *tries -= 1;
            found + 1e-9 < *filled && *tries > 0
        });
        for fill in fills {
            if self.seen.insert(fill.exec_id.clone()) {
                self.send(BrokerEvent::Fill { fill })?;
            }
        }
        Ok(())
    }
}

fn spawn_watch_thread(watcher: Watcher) -> Result<(), BrokerError> {
    std::thread::Builder::new()
        .name("ibkr-watch".into())
        .spawn(move || watcher.run())
        .map_err(|e| BrokerError::Other(e.to_string()))?;
    Ok(())
}

/// Turns IB's order update stream into events. Order details and statuses arrive
/// as separate messages; the thread keeps the latest details per IB order id so each status can
/// be reported as a whole order.
///
/// ibapi keeps this stream to the connection's own orders, even under the master client id;
/// `spawn_watch_thread` covers the others.
fn spawn_event_thread(
    client: Arc<Client>,
    account: String,
    sender: Sender<BrokerEvent>,
    commissions: Arc<Mutex<HashMap<String, f64>>>,
) -> Result<(), BrokerError> {
    let stream = client
        .order_update_stream()
        .map_err(|e| classify(e, false))?;
    std::thread::Builder::new()
        .name("ibkr-events".into())
        .spawn(move || {
            let mut known: HashMap<(i32, i64), OrderData> = HashMap::new();
            let ours = |a: &str| a.is_empty() || a == account;
            for item in stream.iter() {
                let now = Timestamp::now();
                let event = match item {
                    Ok(SubscriptionItem::Data(OrderUpdate::OpenOrder(d)))
                        if !ours(&d.order.account) =>
                    {
                        None
                    }
                    Ok(SubscriptionItem::Data(OrderUpdate::ExecutionData(e)))
                        if !ours(&e.execution.account) =>
                    {
                        None
                    }
                    Ok(SubscriptionItem::Data(OrderUpdate::OpenOrder(d))) => {
                        let event = map::order_from(&d, None, now)
                            .map(|order| BrokerEvent::Order { order });
                        let o = &d.order;
                        known.insert(map::order_key(o.client_id, o.order_id, o.perm_id), d);
                        event
                    }
                    Ok(SubscriptionItem::Data(OrderUpdate::OrderStatus(s))) => known
                        .get(&map::order_key(s.client_id, s.order_id, s.perm_id))
                        .and_then(|d| map::order_from(d, Some(&s), now))
                        .map(|order| BrokerEvent::Order { order }),
                    Ok(SubscriptionItem::Data(OrderUpdate::ExecutionData(e))) => {
                        let commission = commissions
                            .lock()
                            .ok()
                            .and_then(|c| c.get(&e.execution.execution_id).copied());
                        Some(BrokerEvent::Fill {
                            fill: map::fill(&e, commission, now),
                        })
                    }
                    Ok(SubscriptionItem::Data(OrderUpdate::CommissionAndFeesReport(r))) => {
                        if let Ok(mut c) = commissions.lock() {
                            c.insert(r.execution_id, r.commission_and_fees);
                        }
                        None
                    }
                    Ok(SubscriptionItem::Data(OrderUpdate::OrderBound(_))) => None,
                    // Updates were lost (a reconnect, or the reader fell behind): what we knew
                    // may be stale, which is what `Reconnected` tells the desk.
                    Ok(SubscriptionItem::Gap(_)) => Some(BrokerEvent::Reconnected),
                    Ok(SubscriptionItem::Notice(n)) => Some(BrokerEvent::Notice {
                        message: format!("{} ({})", n.message, n.code),
                    }),
                    Err(e) => Some(BrokerEvent::Disconnected {
                        reason: e.to_string(),
                    }),
                };
                if let Some(event) = event
                    && sender.send(event).is_err()
                {
                    return;
                }
            }
            let _ = sender.send(BrokerEvent::Disconnected {
                reason: "the IB order stream ended".into(),
            });
        })
        .map_err(|e| BrokerError::Other(e.to_string()))?;
    Ok(())
}

fn parse_money(value: &str) -> f64 {
    value.parse().unwrap_or(0.0)
}

impl Broker for IbkrBroker {
    fn name(&self) -> &str {
        "ibkr"
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            market: true,
            limit: true,
            stop: true,
            stop_limit: true,
            trailing_amount: true,
            trailing_percent: true,
            tifs: vec![Tif::Day, Tif::Gtc, Tif::Ioc],
            extended_hours: true,
            market_outside_rth: false,
            notional: false,
            fractional: false,
        }
    }

    fn account(&mut self) -> Result<Account, BrokerError> {
        let tags = ["TotalCashValue", "BuyingPower", "NetLiquidation"];
        let subscription = self
            .client
            .account_summary(AccountGroup("All".into()), &tags)
            .map_err(|e| classify(e, false))?;
        let mut account = Account {
            id: self.account.clone(),
            mode: self.mode,
            currency: "USD".into(),
            cash: 0.0,
            buying_power: 0.0,
            equity: 0.0,
        };
        for item in subscription.timeout_iter(self.timeout) {
            match item.map_err(|e| classify(e, false))? {
                SubscriptionItem::Data(AccountSummaryResult::Summary(s))
                    if s.account == self.account =>
                {
                    let v = parse_money(&s.value);
                    match s.tag.as_str() {
                        "TotalCashValue" => {
                            account.cash = v;
                            if !s.currency.is_empty() {
                                account.currency = s.currency.clone();
                            }
                        }
                        "BuyingPower" => account.buying_power = v,
                        "NetLiquidation" => account.equity = v,
                        _ => {}
                    }
                }
                SubscriptionItem::Data(AccountSummaryResult::End) => break,
                _ => {}
            }
        }
        subscription.cancel();
        Ok(account)
    }

    fn positions(&mut self) -> Result<Vec<Position>, BrokerError> {
        let subscription = self.client.positions().map_err(|e| classify(e, false))?;
        let mut out = Vec::new();
        for item in subscription.timeout_iter(self.timeout) {
            match item.map_err(|e| classify(e, false))? {
                SubscriptionItem::Data(PositionUpdate::Position(p)) => {
                    if p.account == self.account
                        && p.contract.security_type == Some(ibapi::contracts::SecurityType::Stock)
                        && p.position != 0.0
                    {
                        out.push(Position {
                            instrument: map::instrument(&p.contract),
                            qty: p.position,
                            avg_cost: p.average_cost,
                        });
                    }
                }
                SubscriptionItem::Data(PositionUpdate::End) => break,
                SubscriptionItem::Notice(_) => {}
                SubscriptionItem::Gap(gap) => {
                    return Err(BrokerError::Disconnected(format!(
                        "the position list was interrupted ({gap:?}); try again"
                    )));
                }
            }
        }
        subscription.cancel();
        Ok(out)
    }

    fn open_orders(&mut self) -> Result<Vec<Order>, BrokerError> {
        let now = Self::now();
        Ok(self
            .open_order_data()?
            .iter()
            .filter(|(d, _)| d.order.account.is_empty() || d.order.account == self.account)
            .filter_map(|(d, s)| map::order_from(d, s.as_ref(), now))
            .filter(|o| o.status.is_live())
            .collect())
    }

    fn find_order(&mut self, id: &ClientOrderId) -> Result<Option<Order>, BrokerError> {
        let now = Self::now();
        let matches = |d: &OrderData| map::client_id(&d.order.order_ref, d.order.perm_id) == *id;
        if let Some((d, s)) = self.open_order_data()?.iter().find(|(d, _)| matches(d)) {
            return Ok(map::order_from(d, s.as_ref(), now));
        }
        Ok(self
            .completed_order_data()?
            .iter()
            .find(|c| map::client_id(&c.order.order_ref, c.order.perm_id) == *id)
            .and_then(|c| map::order_from_completed(c, now)))
    }

    fn fills(&mut self, since: Timestamp) -> Result<Vec<Fill>, BrokerError> {
        list_fills(
            &self.client,
            &self.account,
            self.timeout,
            &self.commissions,
            since,
        )
    }

    fn quote(&mut self, instrument: &Instrument) -> Result<Quote, BrokerError> {
        let contract = map::contract(instrument);
        let subscription = self
            .client
            .market_data(&contract)
            .snapshot()
            .subscribe()
            .map_err(|e| classify(e, false))?;
        // IB holds a snapshot open for up to ~11 s before ending it; stop as soon as the parts
        // that matter are in.
        let collected = subscription.collect_until(self.timeout, map::quote_complete);
        subscription.cancel();
        // A rejection (no market data permission, an unknown contract) ends the stream with an
        // error; whatever arrived before it may still make a quote.
        let ticks = match collected {
            Ok(ticks) => ticks,
            Err(partial) if !partial.rows.is_empty() => partial.rows,
            Err(partial) => return Err(classify(partial.error, false)),
        };
        map::quote(instrument, &ticks, Self::now()).ok_or_else(|| {
            BrokerError::Other(format!(
                "no quote for {instrument} (market data permissions?)"
            ))
        })
    }

    fn place(&mut self, request: &OrderRequest) -> Result<Order, BrokerError> {
        let order_id = self.client.next_order_id();
        self.send(order_id, &request.spec, &request.client_id)
    }

    fn modify(&mut self, id: &ClientOrderId, spec: &OrderSpec) -> Result<Order, BrokerError> {
        let order_id = self.ib_order_id(id)?;
        self.send(order_id, spec, id)
    }

    fn cancel(&mut self, id: &ClientOrderId) -> Result<(), BrokerError> {
        let order_id = self.ib_order_id(id)?;
        let subscription = self
            .client
            .cancel_order(order_id)
            .map_err(|e| classify(e, false))?;
        match subscription.next_timeout(self.timeout) {
            Some(Ok(SubscriptionItem::Data(CancelOrder::OrderStatus(_)))) => Ok(()),
            // The confirmation arrives as an event, or the next look at open orders shows it.
            Some(Ok(SubscriptionItem::Notice(_) | SubscriptionItem::Gap(_))) | None => Ok(()),
            Some(Err(e)) => Err(classify(e, true)),
        }
    }

    fn known_client_ids(&mut self) -> Result<Vec<ClientOrderId>, BrokerError> {
        // Every API client's working orders, the account's finished ones (IB keeps the day's),
        // and the last week's executions, which IB keeps that long.
        let mut ids: Vec<ClientOrderId> = self
            .open_order_data()?
            .iter()
            .map(|(d, _)| map::client_id(&d.order.order_ref, d.order.perm_id))
            .collect();
        ids.extend(
            self.completed_order_data()?
                .iter()
                .map(|c| map::client_id(&c.order.order_ref, c.order.perm_id)),
        );
        let week = Timestamp::now() - jiff::SignedDuration::from_hours(7 * 24);
        ids.extend(self.fills(week)?.into_iter().map(|f| f.client_id));
        Ok(ids)
    }

    fn cancel_all(&mut self) -> Result<(), BrokerError> {
        self.client.global_cancel().map_err(|e| classify(e, false))
    }

    fn next_event(&mut self, timeout: Duration) -> Result<Option<BrokerEvent>, BrokerError> {
        match self.events.recv_timeout(timeout) {
            Ok(event) => Ok(Some(event)),
            Err(RecvTimeoutError::Timeout) => Ok(None),
            Err(RecvTimeoutError::Disconnected) => Err(BrokerError::Disconnected(
                "the IB event thread stopped".into(),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::map;
    use bkfwob_core::status::OrderStatus;
    use bkfwob_core::types::{
        ClientOrderId, Instrument, Mode, OrderKind, OrderSpec, Qty, Session, Side, Tif, Trail,
    };
    use ibapi::orders::{CompletedOrder, OrderData, OrderStatusKind};

    fn spec(kind: OrderKind) -> OrderSpec {
        OrderSpec::new(
            Instrument::stock("BRK.B"),
            Side::Sell,
            Qty::Shares(7.0),
            kind,
        )
    }

    fn round_trip(spec: &OrderSpec) -> OrderSpec {
        let id = ClientOrderId::new("bk-20261005-0001");
        let mut order = map::order(spec, &id, "DU1234567");
        order.order_id = 42;
        let data = OrderData {
            contract: map::contract(&spec.instrument),
            order,
            ..OrderData::default()
        };
        let order = map::order_from(&data, None, jiff::Timestamp::UNIX_EPOCH).unwrap();
        assert_eq!(order.client_id, id, "the client id rides in orderRef");
        assert_eq!(order.broker_id.as_deref(), Some("42"));
        order.spec
    }

    #[test]
    fn every_order_kind_survives_the_trip_through_ib() {
        for kind in [
            OrderKind::Market,
            OrderKind::Limit { limit: 410.25 },
            OrderKind::Stop { stop: 400.0 },
            OrderKind::StopLimit {
                stop: 400.0,
                limit: 399.5,
            },
            OrderKind::Trailing {
                trail: Trail::Amount(2.5),
            },
            OrderKind::Trailing {
                trail: Trail::Percent(1.5),
            },
        ] {
            let mut s = spec(kind);
            s.tif = Tif::Gtc;
            s.session = Session::Extended;
            assert_eq!(round_trip(&s), s, "{kind}");
        }
    }

    #[test]
    fn ib_order_fields() {
        let mut s = spec(OrderKind::StopLimit {
            stop: 400.0,
            limit: 399.5,
        });
        s.session = Session::Extended;
        let o = map::order(&s, &ClientOrderId::new("bk-1"), "DU1");
        assert_eq!(o.order_type, Some(ibapi::orders::OrderType::StopLimit));
        assert_eq!(o.aux_price, Some(400.0));
        assert_eq!(o.limit_price, Some(399.5));
        assert!(o.outside_rth);
        assert_eq!(o.order_ref, "bk-1");
        assert_eq!(o.account, "DU1");
        assert!(o.transmit);
        let regular = map::order(&spec(OrderKind::Market), &ClientOrderId::new("x"), "DU1");
        assert!(!regular.outside_rth, "regular hours unless asked");
    }

    #[test]
    fn class_shares_use_a_space_at_ib() {
        let c = map::contract(&Instrument::stock("BRK.B"));
        assert_eq!(c.symbol.0, "BRK B");
        assert_eq!(map::instrument(&c).symbol, "BRK.B");
    }

    #[test]
    fn statuses() {
        use OrderStatusKind as K;
        assert_eq!(map::status(&K::PreSubmitted, 0.0), OrderStatus::Submitted);
        assert_eq!(map::status(&K::PendingSubmit, 0.0), OrderStatus::Submitted);
        assert_eq!(
            map::status(&K::Submitted, 3.0),
            OrderStatus::PartiallyFilled
        );
        assert_eq!(
            map::status(&K::PendingCancel, 0.0),
            OrderStatus::PendingCancel
        );
        assert_eq!(map::status(&K::ApiCancelled, 0.0), OrderStatus::Cancelled);
        assert_eq!(map::status(&K::Filled, 7.0), OrderStatus::Filled);
        assert_eq!(map::status(&K::Inactive, 0.0), OrderStatus::Rejected);
        assert_eq!(
            map::status(&K::Unknown("Weird".into()), 0.0),
            OrderStatus::Submitted,
            "an unknown status is assumed live"
        );
    }

    #[test]
    fn foreign_orders_get_a_perm_id_based_id() {
        assert_eq!(map::client_id("", 98765).as_str(), "ib-98765");
        assert_eq!(map::client_id("bk-x", 98765).as_str(), "bk-x");
    }

    #[test]
    fn random_client_ids_vary_and_stay_in_range() {
        let ids: std::collections::HashSet<i32> =
            (0..200).map(|_| super::random_client_id()).collect();
        assert!(ids.iter().all(|id| super::ANY_CLIENT_ID.contains(id)));
        assert!(ids.len() > 100, "{} distinct of 200", ids.len());
    }

    #[test]
    fn orders_of_different_clients_are_told_apart() {
        // IB numbers orders per client id, and hand-placed TWS orders all have id 0.
        assert_ne!(map::order_key(17, 5, 100), map::order_key(18, 5, 200));
        assert_ne!(map::order_key(0, 0, 100), map::order_key(0, 0, 200));
        // The perm id can arrive after the order does.
        assert_eq!(map::order_key(17, 5, 0), map::order_key(17, 5, 100));
    }

    #[test]
    fn paper_accounts_are_d_prefixed() {
        assert_eq!(map::mode_of("DU1234567"), Mode::Paper);
        assert_eq!(map::mode_of("DF1234567"), Mode::Paper);
        assert_eq!(map::mode_of("U1234567"), Mode::Live);
        // Anything else D-something is not a known paper prefix: treated as live, which the
        // paper config then refuses.
        assert_eq!(map::mode_of("D1234567"), Mode::Live);
    }

    #[test]
    fn a_completed_order_reports_what_it_filled_not_a_zero_quantity() {
        // As `completed_orders` delivers it: total_quantity is what was left unfilled.
        let done = |total: f64, filled: f64, status: OrderStatusKind| {
            let mut order = map::order(
                &OrderSpec::new(
                    Instrument::stock("SPY"),
                    Side::Buy,
                    Qty::Shares(10.0),
                    OrderKind::Limit { limit: 729.7 },
                ),
                &ClientOrderId::new("bk-20261230-0004"),
                "DU1",
            );
            order.total_quantity = total;
            order.filled_quantity = filled;
            let mut c = CompletedOrder {
                contract: map::contract(&Instrument::stock("SPY")),
                order,
                ..CompletedOrder::default()
            };
            c.order_state.status = status;
            map::order_from_completed(&c, jiff::Timestamp::UNIX_EPOCH).unwrap()
        };
        let filled = done(0.0, 10.0, OrderStatusKind::Filled);
        assert_eq!(filled.client_id.as_str(), "bk-20261230-0004");
        assert_eq!(filled.spec.qty, Qty::Shares(10.0));
        assert_eq!(filled.filled_qty, 10.0);
        assert_eq!(filled.status, OrderStatus::Filled);
        assert_eq!(
            filled.broker_id, None,
            "a completed record has no live order id"
        );
        // Cancelled after 6 of 10: ordered 10, filled 6.
        let part = done(4.0, 6.0, OrderStatusKind::Cancelled);
        assert_eq!(part.spec.qty, Qty::Shares(10.0));
        assert_eq!(part.filled_qty, 6.0);
        assert_eq!(part.status, OrderStatus::Cancelled);
    }

    #[test]
    fn execution_times() {
        let named = map::exec_time("20261005 10:28:43 US/Eastern").unwrap();
        assert_eq!(named.to_string(), "2026-10-05T14:28:43Z");
        let utc = map::exec_time("20261005-14:28:43").unwrap();
        assert_eq!(utc, named);
        let bare = map::exec_time("20261005 10:28:43").unwrap();
        assert_eq!(bare, named, "no zone means New York");
        assert!(map::exec_time("garbage").is_none());
    }
}

#[cfg(test)]
mod quote_tests {
    use super::map;
    use bkfwob_core::types::Instrument;
    use ibapi::contracts::tick_types::TickType;
    use ibapi::market_data::realtime::{TickAttribute, TickPrice, TickString, TickTypes};
    use jiff::Timestamp;

    fn price(tick_type: TickType, price: f64) -> TickTypes {
        TickTypes::Price(TickPrice {
            tick_type,
            price,
            attributes: TickAttribute::default(),
        })
    }

    fn traded_at(secs: i64) -> TickTypes {
        TickTypes::String(TickString {
            tick_type: TickType::LastTimestamp,
            value: secs.to_string(),
        })
    }

    fn now() -> Timestamp {
        "2026-10-05T02:55:00Z".parse().unwrap() // Sunday evening, New York
    }

    /// Sunday night, IB still quotes Friday's book. The quote must carry Friday's time so a
    /// market order is refused as stale rather than sent into a closed market.
    #[test]
    fn a_weekend_quote_carries_the_last_trade_time_not_now() {
        let friday_close: Timestamp = "2026-10-02T20:00:00Z".parse().unwrap();
        let ticks = [
            price(TickType::Bid, 333.08),
            price(TickType::Ask, 333.5),
            price(TickType::Last, 333.37),
            traded_at(friday_close.as_second()),
        ];
        assert!(map::quote_complete(&ticks));
        let q = map::quote(&Instrument::stock("AAPL"), &ticks, now()).unwrap();
        assert_eq!(q.time, Some(friday_close));
        assert_eq!(
            (q.bid, q.ask, q.last),
            (Some(333.08), Some(333.5), Some(333.37))
        );
    }

    #[test]
    fn without_a_trade_time_delayed_data_is_aged_and_live_data_is_now() {
        let delayed = [price(TickType::DelayedLast, 100.0)];
        assert!(!map::quote_complete(&delayed));
        let q = map::quote(&Instrument::stock("X"), &delayed, now()).unwrap();
        assert_eq!(q.time.unwrap().as_second(), now().as_second() - 900);
        let live = [price(TickType::Bid, 100.0)];
        let q = map::quote(&Instrument::stock("X"), &live, now()).unwrap();
        assert_eq!(q.time, Some(now()));
    }

    #[test]
    fn no_prices_is_no_quote() {
        assert!(
            map::quote(
                &Instrument::stock("X"),
                &[price(TickType::Bid, -1.0)],
                now()
            )
            .is_none()
        );
        assert!(map::quote(&Instrument::stock("X"), &[], now()).is_none());
    }
}
