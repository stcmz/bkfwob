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
//! - Options, futures and forex are looked up before use: the name alone does not say the
//!   exchange, multiplier, tick or hours. The contract id found then identifies them in orders.
//! - Notional (`usd:`) orders and fractional shares are not offered: IB's API supports them only
//!   in narrow cases, and an order IB would silently resize is worse than one refused up front.

use std::collections::{HashMap, HashSet};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bkfwob_core::broker::{Broker, BrokerError, BrokerEvent, Capabilities};
use bkfwob_core::clock::exchange_date;
use bkfwob_core::contract::{ChainQuery, ContractTerms, Name, OptionChain, OptionQuote};
use bkfwob_core::margin::{Margin, MarginChange};
use bkfwob_core::types::{
    Account, AssetKind, ClientOrderId, Fill, Instrument, Mode, Order, OrderRequest, OrderSpec,
    Position, Quote, Tif,
};
use ibapi::accounts::AccountGroup;
use ibapi::accounts::{AccountSummaryResult, PositionUpdate};
use ibapi::client::blocking::Client;
use ibapi::contracts::{Contract, ContractDetails, SecurityType};
use ibapi::orders::{
    ApiOnly, AutoBind, CancelOrder, CompletedOrder, ExecutionFilter, Executions, OrderData,
    OrderState, OrderUpdate, Orders, PlaceOrder,
};
use ibapi::subscriptions::SubscriptionItem;
use jiff::Timestamp;

use crate::config::IbkrConfig;

pub mod map {
    //! ibapi <-> bkfwob. Pure; no I/O.

    use bkfwob_core::clock::EXCHANGE_TZ;
    use bkfwob_core::contract::{ContractTerms, Name, OptionQuote, Span, TickBand};
    use bkfwob_core::status::OrderStatus;
    use bkfwob_core::types::{
        AssetKind, ClientOrderId, Fill, Instrument, Mode, Order, OrderKind, OrderSpec, Qty, Quote,
        Session, Side, Tif, Trail,
    };
    use ibapi::contracts::tick_types::TickType;
    use ibapi::contracts::{
        Contract, ContractDetails, Currency, Exchange, MarketRule, OptionRight, SecurityType,
        Symbol,
    };
    use ibapi::market_data::realtime::TickTypes;
    use ibapi::orders::{
        Action, CompletedOrder, ExecutionData, ExecutionSide, OrderData, OrderStatusKind,
        OrderType, TimeInForce,
    };
    use jiff::Timestamp;
    use jiff::civil::DateTime;
    use jiff::tz::{TimeZone, TimeZoneDatabase};

    /// The contract to send an order or a request for. Anything but a stock must have been looked
    /// up first (see [`queries`]).
    pub fn contract(instrument: &Instrument) -> Contract {
        if instrument.kind != AssetKind::Stock {
            return Contract {
                contract_id: instrument.conid.unwrap_or_default(),
                security_type: Some(security_type(instrument.kind)),
                exchange: Exchange(instrument.exchange.clone()),
                currency: Currency(instrument.currency.clone()),
                ..Contract::default()
            };
        }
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

    fn security_type(kind: AssetKind) -> SecurityType {
        match kind {
            AssetKind::Stock => SecurityType::Stock,
            AssetKind::Option => SecurityType::Option,
            AssetKind::Future => SecurityType::Future,
            AssetKind::Forex => SecurityType::ForexPair,
        }
    }

    /// What to ask IB in order to find the contract `instrument` names, most likely first.
    pub fn queries(instrument: &Instrument) -> Vec<Contract> {
        if instrument.conid.is_some() {
            return vec![contract(instrument)];
        }
        let base = Contract {
            security_type: Some(security_type(instrument.kind)),
            exchange: Exchange(instrument.exchange.clone()),
            currency: Currency(instrument.currency.clone()),
            ..Contract::default()
        };
        match instrument.name() {
            Some(Name::Option { root, .. }) => {
                // IB's local symbol is the OCC one with the root padded to six.
                let terms = &instrument.symbol[root.len()..];
                vec![Contract {
                    local_symbol: format!("{root:<6}{terms}"),
                    ..base
                }]
            }
            Some(Name::Forex { base: symbol, .. }) => vec![Contract {
                symbol: Symbol(symbol),
                ..base
            }],
            Some(Name::Future {
                root,
                expiry,
                exchange,
            }) => {
                // A named exchange may list in another currency.
                let base = Contract {
                    currency: Currency(if exchange.is_some() {
                        String::new()
                    } else {
                        instrument.currency.clone()
                    }),
                    ..base
                };
                let mut out = vec![Contract {
                    symbol: Symbol(root.clone()),
                    last_trade_date_or_contract_month: expiry.parse().ok(),
                    ..base.clone()
                }];
                // IB files some contracts under another symbol (6E under EUR, SIL under SI); their
                // local symbol starts with the root. A contract can stop trading up to two months
                // before the one it is named for.
                let ahead = if expiry.len() == 8 { 3 } else { 1 };
                let year: usize = expiry[..4].parse().unwrap_or_default();
                let month: usize = expiry[4..6].parse().unwrap_or(1);
                for i in 0..ahead {
                    let at = year * 12 + month - 1 + i;
                    out.push(Contract {
                        local_symbol: format!(
                            "{root}{}{}",
                            char::from(b"FGHJKMNQUVXZ"[at % 12]),
                            at / 12 % 10
                        ),
                        ..base.clone()
                    });
                }
                out
            }
            _ => vec![contract(instrument)],
        }
    }

    /// What we call an IB contract; `None` for a kind bkfwob does not trade (combos, futures
    /// options, bonds).
    pub fn instrument(contract: &Contract) -> Option<Instrument> {
        let expiry = || {
            contract
                .last_trade_date_or_contract_month
                .as_ref()?
                .date()
                .map(|d| d.to_string())
        };
        let class = if contract.trading_class.is_empty() {
            &contract.symbol.0
        } else {
            &contract.trading_class
        };
        let name = match contract.security_type.as_ref()? {
            SecurityType::Stock => return Some(stock(contract)),
            SecurityType::ForexPair => format!("{}.{}", contract.symbol.0, contract.currency.0),
            SecurityType::Future => format!("{class}.{}", expiry()?),
            SecurityType::Option => format!(
                "{class}{}{}{:08.0}",
                expiry()?.get(2..)?,
                match contract.right.as_ref()? {
                    OptionRight::Call => "C",
                    OptionRight::Put => "P",
                },
                contract.strike? * 1000.0
            ),
            _ => return None,
        };
        let mut out = Instrument::parse(&name).ok()?;
        if out.kind == AssetKind::Option {
            out.underlying = Some(contract.symbol.0.replace(' ', "."));
        }
        if out.kind == AssetKind::Future {
            out.exchange = contract.exchange.0.clone();
        }
        if let Some(multiplier) = contract.multiplier.filter(|m| *m > 0.0) {
            out.multiplier = multiplier;
        }
        if !contract.currency.0.is_empty() {
            out.currency = contract.currency.0.clone();
        }
        out.conid = (contract.contract_id > 0).then_some(contract.contract_id);
        Some(out)
    }

    /// Of the contracts IB found, the ones `asked` can mean.
    pub fn candidates(asked: &Instrument, found: Vec<ContractDetails>) -> Vec<ContractDetails> {
        // IB's own algo destination is listed as another exchange for the same contract.
        let mut found: Vec<ContractDetails> = found
            .into_iter()
            .filter(|d| d.contract.exchange.0 != "QBALGO")
            .collect();
        if asked.conid.is_none()
            && let Some(Name::Future { root, expiry, .. }) = asked.name()
        {
            // SI finds both the 5,000 oz SI and the 1,000 oz SIL.
            if found.iter().any(|d| d.contract.trading_class == root) {
                found.retain(|d| d.contract.trading_class == root);
            }
            if expiry.len() == 8 {
                found.retain(|d| {
                    d.contract
                        .last_trade_date_or_contract_month
                        .as_ref()
                        .is_some_and(|e| e.to_string() == expiry)
                });
            }
        }
        found
    }

    /// The terms of a contract. IB quotes some in cents (`price_magnifier` 100) but gives their
    /// ticks and multiplier in dollars; here everything is in the units of the quote.
    pub fn terms(details: &ContractDetails, rule: Option<&MarketRule>) -> Option<ContractTerms> {
        let magnifier = f64::from(details.price_magnifier.max(1));
        let mut instrument = instrument(&details.contract)?;
        if instrument.kind != AssetKind::Stock {
            instrument.exchange = details.contract.exchange.0.clone();
            instrument.multiplier /= magnifier;
        }
        let mut ticks: Vec<TickBand> = rule
            .map(|r| r.price_increments.iter())
            .into_iter()
            .flatten()
            .map(|p| TickBand {
                from: p.low_edge * magnifier,
                step: p.increment * magnifier,
            })
            .collect();
        if ticks.is_empty() && details.min_tick > 0.0 {
            ticks.push(TickBand {
                from: 0.0,
                step: details.min_tick * magnifier,
            });
        }
        ticks.sort_by(|a, b| a.from.total_cmp(&b.from));
        Some(ContractTerms {
            last_trade_date: instrument.expiry(),
            instrument,
            description: details.long_name.clone(),
            ticks,
            trading_hours: hours(&details.trading_hours, &details.time_zone_id),
            regular_hours: hours(&details.liquid_hours, &details.time_zone_id),
        })
    }

    /// A time zone by the name IB uses. Those are often the older ones, such as `US/Central`, which
    /// Debian and Ubuntu leave out of the system's zone data; jiff's own copy has them all.
    fn zone(name: &str) -> Option<TimeZone> {
        TimeZone::get(name)
            .or_else(|_| TimeZoneDatabase::bundled().get(name))
            .ok()
    }

    /// `20261231:0930-20261231:1600` in the zone IB names; `20270101:CLOSED` is no session.
    pub fn hours(entries: &[String], zone: &str) -> Vec<Span> {
        let Some(tz) = self::zone(zone) else {
            return Vec::new();
        };
        let at = |text: &str| {
            DateTime::strptime("%Y%m%d:%H%M", text)
                .ok()?
                .to_zoned_datetime(tz.clone())
                .ok()
                .map(|z| z.timestamp())
        };
        entries
            .iter()
            .filter_map(|entry| {
                let (from, to) = entry.trim().split_once('-')?;
                Some(Span {
                    from: at(from)?,
                    to: at(to)?,
                })
            })
            .collect()
    }

    /// IB writes class shares with a space (`BRK B`); the toolchain writes `BRK.B`.
    fn stock(contract: &Contract) -> Instrument {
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
            // Forex has no other hours to be outside of, and IB warns about the flag.
            outside_rth: spec.session == Session::Extended
                && spec.instrument.kind != AssetKind::Forex,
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
    /// does not model (combos, algos).
    fn spec_of(contract: &Contract, ib: &ibapi::orders::Order, qty: f64) -> Option<OrderSpec> {
        Some(OrderSpec {
            instrument: instrument(contract)?,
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
            // Forex has no other hours, and IB drops the flag from a future's market order, which
            // works whenever the contract trades.
            session: if ib.outside_rth
                || contract.security_type == Some(SecurityType::ForexPair)
                || (contract.security_type == Some(SecurityType::Future)
                    && ib.order_type == Some(OrderType::Market))
            {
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
            close: None,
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
                TickType::Close | TickType::DelayedClose => &mut quote.close,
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
    pub fn quote_complete(kind: AssetKind, ticks: &[TickTypes]) -> bool {
        let (q, _, traded_at) = quote_parts(ticks);
        let touch = q.bid.is_some() && q.ask.is_some();
        match kind {
            // A currency pair has no trades, and an option may not have had one yet.
            AssetKind::Forex | AssetKind::Option => touch,
            _ => touch && q.last.is_some() && traded_at.is_some(),
        }
    }

    /// An option's quote with its greeks, preferring the ones from IB's model over those implied
    /// by a single price.
    pub fn option_quote(
        instrument: &Instrument,
        ticks: &[TickTypes],
        now: Timestamp,
    ) -> OptionQuote {
        let mut greeks = None;
        for tick in ticks {
            if let TickTypes::OptionComputation(c) = tick
                && (greeks.is_none()
                    || matches!(
                        c.tick_type,
                        TickType::ModelOption | TickType::DelayedModelOption
                    ))
            {
                greeks = Some(c);
            }
        }
        OptionQuote {
            quote: quote(instrument, ticks, now).unwrap_or(Quote {
                instrument: instrument.clone(),
                bid: None,
                ask: None,
                last: None,
                close: None,
                time: None,
            }),
            implied_volatility: greeks.and_then(|g| g.implied_volatility),
            delta: greeks.and_then(|g| g.delta),
            gamma: greeks.and_then(|g| g.gamma),
            theta: greeks.and_then(|g| g.theta),
            vega: greeks.and_then(|g| g.vega),
        }
    }

    pub fn has_greeks(ticks: &[TickTypes]) -> bool {
        ticks.iter().any(|t| {
            matches!(t, TickTypes::OptionComputation(c)
                if matches!(c.tick_type, TickType::ModelOption | TickType::DelayedModelOption))
        })
    }

    /// A quote from snapshot ticks.
    ///
    /// Its time is the **last trade's** time when IB sends it, not the moment the snapshot
    /// arrived: on a Sunday IB still returns Friday's bid and ask, and stamping them "now" would
    /// let the freshness guard wave a market order through a closed market. Without a trade time,
    /// delayed data is stamped fifteen minutes old and live data now. With the market closed IB may
    /// send only the previous close; that quote has no time.
    pub fn quote(instrument: &Instrument, ticks: &[TickTypes], now: Timestamp) -> Option<Quote> {
        let (mut quote, delayed, traded_at) = quote_parts(ticks);
        quote.instrument = instrument.clone();
        if !is_live(&quote) {
            return quote.close.is_some().then_some(quote);
        }
        quote.time = traded_at.or_else(|| {
            let age = if delayed { 15 * 60 } else { 0 };
            now.checked_sub(jiff::SignedDuration::from_secs(age)).ok()
        });
        Some(quote)
    }

    /// Whether a quote has any price besides the previous close.
    pub fn is_live(quote: &Quote) -> bool {
        quote.bid.is_some() || quote.ask.is_some() || quote.last.is_some()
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
            .and_then(zone)
            .unwrap_or_else(|| TimeZone::get(EXCHANGE_TZ).unwrap_or(TimeZone::UTC));
        let dt = DateTime::strptime("%Y%m%d %H:%M:%S", format!("{date} {time}")).ok()?;
        dt.to_zoned_datetime(tz).ok().map(|z| z.timestamp())
    }

    /// `None` for an execution in something bkfwob does not trade, or in a combo as a whole.
    pub fn fill(data: &ExecutionData, commission: Option<f64>, now: Timestamp) -> Option<Fill> {
        let e = &data.execution;
        Some(Fill {
            exec_id: e.execution_id.clone(),
            client_id: client_id(&e.order_ref, e.perm_id),
            broker_order_id: Some(e.order_id.to_string()),
            instrument: instrument(&data.contract)?,
            side: match e.side {
                ExecutionSide::Bought => Side::Buy,
                ExecutionSide::Sold => Side::Sell,
            },
            qty: e.shares,
            price: e.price,
            commission,
            time: exec_time(&e.time).unwrap_or(now),
        })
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

/// The `orderRef` of a question about margin.
const WHAT_IF: &str = "bk-what-if";

/// IB sends the answer to such a question down the order stream as well, as if it were an order.
fn is_what_if(order: &ibapi::orders::Order) -> bool {
    order.what_if || order.order_ref == WHAT_IF
}

/// A clone shares the connection.
#[derive(Clone)]
pub struct IbkrBroker {
    client: Arc<Client>,
    account: String,
    mode: Mode,
    timeout: Duration,
    events: Arc<Mutex<Receiver<BrokerEvent>>>,
    /// Execution id -> commission, filled in by the event thread as reports arrive.
    commissions: Arc<Mutex<HashMap<String, f64>>>,
    /// Contracts looked up, by every name they were asked for, and the day they were: hours
    /// cover about a week and a last trading day comes closer.
    contracts: Arc<Mutex<HashMap<String, (jiff::civil::Date, ContractTerms)>>>,
    listing: Listing,
    _connection: Arc<Connection>,
}

/// Held while reading a list IB sends without saying which request it answers. Threads that share
/// a connection would otherwise read parts of each other's.
type Listing = Arc<Mutex<()>>;

fn hold(listing: &Listing) -> std::sync::MutexGuard<'_, ()> {
    listing
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Hangs up when the last user of the connection is gone. The event threads hold the client too
/// and wait on it, so it would never be dropped by itself, and its client id never freed.
struct Connection(Arc<Client>);

impl Drop for Connection {
    fn drop(&mut self) {
        self.0.disconnect();
    }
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
                Err(ibapi::Error::ClientIdInUse { .. }) => {
                    return Err(BrokerError::Disconnected(format!(
                        "IB client id {id} is taken, probably by another bkfwob command or MCP \
                         server; it is free again once that ends"
                    )));
                }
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
        let connection = Arc::new(Connection(client.clone()));
        let listing = Listing::default();
        let commissions = Arc::new(Mutex::new(HashMap::new()));
        let (sender, events) = mpsc::channel();
        if watch {
            spawn_watch_thread(Watcher::new(
                client.clone(),
                account.clone(),
                Duration::from_secs(config.timeout_secs.max(1)),
                sender.clone(),
                commissions.clone(),
                listing.clone(),
            )?)?;
        }
        spawn_event_thread(client.clone(), account.clone(), sender, commissions.clone())?;
        Ok(Self {
            mode: map::mode_of(&account),
            client,
            account,
            timeout: Duration::from_secs(config.timeout_secs.max(1)),
            events: Arc::new(Mutex::new(events)),
            commissions,
            contracts: Arc::default(),
            listing,
            _connection: connection,
        })
    }

    pub fn is_connected(&self) -> bool {
        self.client.is_connected()
    }

    fn now() -> Timestamp {
        Timestamp::now()
    }

    /// Every open order in the account (all API clients and TWS), as IB order data plus the
    /// latest status of each.
    fn open_order_data(
        &self,
    ) -> Result<Vec<(OrderData, Option<ibapi::orders::OrderStatus>)>, BrokerError> {
        let _held = hold(&self.listing);
        let subscription = self
            .client
            .all_open_orders()
            .map_err(|e| classify(e, false))?;
        collect_orders(subscription.timeout_iter(self.timeout))
    }

    fn completed_order_data(&self) -> Result<Vec<CompletedOrder>, BrokerError> {
        completed_orders(&self.client, &self.listing, self.timeout)
    }

    /// The contracts matching `query`; none is not an error.
    fn details(&self, query: &Contract) -> Result<Vec<ContractDetails>, BrokerError> {
        match self.client.contract_details(query).fetch() {
            Ok(found) => Ok(found),
            // "No security definition has been found for the request."
            Err(ibapi::Error::Notice(n)) if n.code == 200 => Ok(Vec::new()),
            Err(e) => Err(classify(e, false)),
        }
    }

    fn look_up(&mut self, asked: &Instrument) -> Result<ContractTerms, BrokerError> {
        let today = exchange_date(Self::now());
        if let Ok(known) = self.contracts.lock()
            && let Some((day, terms)) = known.get(&asked.symbol)
            && *day == today
        {
            return Ok(terms.clone());
        }
        let mut found = Vec::new();
        for query in map::queries(asked) {
            found = map::candidates(asked, self.details(&query)?);
            if !found.is_empty() {
                break;
            }
        }
        let details = match found.as_slice() {
            [only] => only,
            [] => {
                return Err(BrokerError::Rejected(format!(
                    "IB knows no contract {asked}"
                )));
            }
            // The same contract on several exchanges is still one contract.
            [first, rest @ ..]
                if asked.conid.is_some()
                    && rest
                        .iter()
                        .all(|d| d.contract.contract_id == first.contract.contract_id) =>
            {
                first
            }
            many => {
                let names: Vec<String> = many
                    .iter()
                    .map(|d| {
                        let c = &d.contract;
                        let name =
                            map::instrument(c).map_or_else(|| c.local_symbol.clone(), |i| i.symbol);
                        format!("{name}@{}", c.exchange.0)
                    })
                    .collect();
                return Err(BrokerError::Rejected(format!(
                    "{asked} is ambiguous; name one of {}",
                    names.join(", ")
                )));
            }
        };
        // Without its rule, the smallest tick stands in; IB still rejects a price off the grid.
        let rule = details
            .market_rule_id(&details.contract.exchange.0)
            .and_then(|id| self.client.market_rule(id).ok());
        let terms = map::terms(details, rule.as_ref())
            .ok_or_else(|| BrokerError::Unsupported(format!("trading {asked}")))?;
        if let Ok(mut known) = self.contracts.lock() {
            for name in [&asked.symbol, &terms.instrument.symbol] {
                known.insert(name.clone(), (today, terms.clone()));
            }
        }
        Ok(terms)
    }

    /// Replaces an instrument read off an order, position or fill by the looked-up one. IB leaves
    /// out there that a contract is quoted in cents, which only futures are.
    fn settle(&mut self, instrument: &mut Instrument) {
        if instrument.kind == AssetKind::Future
            && let Ok(terms) = self.look_up(instrument)
        {
            *instrument = terms.instrument;
        }
    }

    /// The stock or index options are written on.
    fn underlying(&mut self, symbol: &str) -> Result<ContractDetails, BrokerError> {
        let stock = Contract::stock(symbol.replace('.', " ")).build();
        let index = Contract {
            symbol: symbol.into(),
            security_type: Some(SecurityType::Index),
            exchange: "".into(),
            ..Contract::default()
        };
        for query in [stock, index] {
            let Some(details) = self.details(&query)?.into_iter().next() else {
                continue;
            };
            return Ok(details);
        }
        Err(BrokerError::Rejected(format!(
            "IB knows no stock or index {symbol}"
        )))
    }

    fn last_price(&self, symbol: &str, contract: &Contract) -> Option<f64> {
        let probe = Instrument::stock(symbol);
        let last = |ticks: &[_]| {
            map::quote(&probe, ticks, Self::now()).and_then(|q| q.last.or_else(|| q.mid()))
        };
        let stream = self.client.market_data(contract).subscribe().ok()?;
        let wait = self.timeout.min(OPTION_QUOTE_WAIT);
        let ticks = match stream.collect_until(wait, |t| last(t).is_some()) {
            Ok(ticks) => ticks,
            Err(partial) => partial.rows,
        };
        last(&ticks)
    }

    /// Quotes and greeks for many options at once.
    fn option_quotes(&self, options: &[Instrument]) -> Vec<OptionQuote> {
        // Streams, as in `quote`; dropping them ends them.
        let contracts: Vec<Contract> = options.iter().map(map::contract).collect();
        let snapshots: Vec<_> = contracts
            .iter()
            .map(|c| self.client.market_data(c).subscribe())
            .collect();
        let deadline = Instant::now() + self.timeout.min(OPTION_QUOTE_WAIT);
        options
            .iter()
            .zip(snapshots)
            .map(|(instrument, snapshot)| {
                let left = deadline
                    .saturating_duration_since(Instant::now())
                    .max(Duration::from_millis(20));
                let ticks = match snapshot.map(|s| {
                    s.collect_until(left, |t| {
                        map::quote_complete(AssetKind::Option, t) && map::has_greeks(t)
                    })
                }) {
                    Ok(Ok(ticks)) => ticks,
                    Ok(Err(partial)) => partial.rows,
                    Err(_) => Vec::new(),
                };
                map::option_quote(instrument, &ticks, Self::now())
            })
            .collect()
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
            SubscriptionItem::Data(Orders::OpenOrder(d)) if is_what_if(&d.order) => {}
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
        .filter_map(|e| {
            let id = &e.execution.execution_id;
            let commission = commissions.get(id).or_else(|| known.get(id)).copied();
            map::fill(e, commission, now)
        })
        .filter(|f| f.time >= since)
        .collect())
}

/// How long to wait for option quotes; streams answer in a second or two, or not at all while the
/// market is shut.
const OPTION_QUOTE_WAIT: Duration = Duration::from_secs(4);

/// Follows the orders of the login's *other* client ids, for `watch`.
///
/// IB pushes them to the master client id, but ibapi routes another client's frames only to
/// open-order listings, never to `order_update_stream`. The `auto_open_orders` stream is the
/// listing with no end, so it receives them for as long as it is held. Other clients' executions
/// are not delivered at all, and once the client that placed an order has disconnected IB stops
/// pushing its status too. So both are also polled.
struct Watcher {
    client: Arc<Client>,
    account: String,
    timeout: Duration,
    sender: Sender<BrokerEvent>,
    commissions: Arc<Mutex<HashMap<String, f64>>>,
    listing: Listing,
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

/// Reads a list of finished orders to its end.
fn completed_orders(
    client: &Client,
    listing: &Listing,
    timeout: Duration,
) -> Result<Vec<CompletedOrder>, BrokerError> {
    let _held = hold(listing);
    let subscription = client
        .completed_orders(ApiOnly::No)
        .map_err(|e| classify(e, false))?;
    let mut done = Vec::new();
    for item in subscription.timeout_iter(timeout) {
        if let SubscriptionItem::Data(order) = item.map_err(|e| classify(e, false))? {
            done.push(order);
        }
    }
    Ok(done)
}

/// The watcher's receiver is gone: the session ended.
struct Closed;

impl Watcher {
    const TICK: Duration = Duration::from_millis(500);
    /// How often to look for what IB did not push.
    const POLL: Duration = Duration::from_secs(3);

    fn new(
        client: Arc<Client>,
        account: String,
        timeout: Duration,
        sender: Sender<BrokerEvent>,
        commissions: Arc<Mutex<HashMap<String, f64>>>,
        listing: Listing,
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
            listing,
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
        // Said once per outage. That it is over is for the event thread to say.
        let mut said = false;
        while self.follow().is_ok() {
            let up = self.client.is_connected();
            if !up && !said {
                let reason = "lost the connection to IB; reconnecting".into();
                if self.send(BrokerEvent::Disconnected { reason }).is_err() {
                    return;
                }
            }
            said = !up;
            std::thread::sleep(Duration::from_secs(1));
        }
    }

    /// Reads one subscription until it ends; the caller opens another.
    fn follow(&mut self) -> Result<(), Closed> {
        let client = self.client.clone();
        let Ok(stream) = client.auto_open_orders(AutoBind::No) else {
            return Ok(());
        };
        self.list();
        let mut polled = Instant::now();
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
            let due = polled.elapsed() >= Self::POLL;
            if due || !self.awaited.is_empty() {
                self.collect_fills()?;
            }
            if due {
                self.collect_ended()?;
                polled = Instant::now();
            }
        }
    }

    /// Asks for the open orders. The reply reaches the stream too, which is where it is read.
    fn list(&self) {
        let _held = hold(&self.listing);
        if let Ok(orders) = self.client.all_open_orders() {
            orders.timeout_iter(self.timeout).for_each(drop);
        }
    }

    /// Another client's order in this account; our own are the event thread's.
    fn opened(&mut self, data: OrderData) -> Result<(), Closed> {
        let o = &data.order;
        if is_what_if(o)
            || o.client_id == self.client.client_id()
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

    /// Reports how orders ended that left the open list without a word.
    fn collect_ended(&mut self) -> Result<(), Closed> {
        let live = |w: &Watched| w.sent.as_ref().is_some_and(|o| o.status.is_live());
        if !self.orders.values().any(live) {
            return Ok(());
        }
        let Ok(done) = completed_orders(&self.client, &self.listing, self.timeout) else {
            return Ok(());
        };
        let now = Timestamp::now();
        for order in done
            .iter()
            .filter_map(|c| map::order_from_completed(c, now))
        {
            let Some(watched) = self.orders.values_mut().find(|w| {
                w.sent
                    .as_ref()
                    .is_some_and(|o| o.client_id == order.client_id && o.status.is_live())
            }) else {
                continue;
            };
            let order = Order {
                broker_id: watched.sent.as_ref().and_then(|o| o.broker_id.clone()),
                ..order
            };
            watched.sent = Some(order.clone());
            self.send(BrokerEvent::Order { order })?;
        }
        Ok(())
    }

    /// Fetches the executions behind a filled quantity that grew, trying again while they lag.
    fn collect_fills(&mut self) -> Result<(), Closed> {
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
                        if !ours(&d.order.account) || is_what_if(&d.order) =>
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
                        map::fill(&e, commission, now).map(|fill| BrokerEvent::Fill { fill })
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

fn margin(initial: Option<f64>, maintenance: Option<f64>, equity: Option<f64>) -> Option<Margin> {
    Some(Margin {
        initial: initial?,
        maintenance: maintenance?,
        equity: equity?,
    })
}

/// What IB's answer to a what-if order says about margin. An answer with a warning and nothing
/// else says nothing.
fn margin_change(state: &OrderState) -> Option<MarginChange> {
    Some(MarginChange {
        before: margin(
            state.initial_margin_before,
            state.maintenance_margin_before,
            state.equity_with_loan_before,
        )?,
        after: margin(
            state.initial_margin_after,
            state.maintenance_margin_after,
            state.equity_with_loan_after,
        )?,
    })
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
        let tags = [
            "TotalCashValue",
            "BuyingPower",
            "NetLiquidation",
            "InitMarginReq",
            "MaintMarginReq",
            "EquityWithLoanValue",
        ];
        let (mut initial, mut maintenance, mut with_loan) = (None, None, None);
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
            margin: None,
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
                        "InitMarginReq" => initial = Some(v),
                        "MaintMarginReq" => maintenance = Some(v),
                        "EquityWithLoanValue" => with_loan = Some(v),
                        _ => {}
                    }
                }
                SubscriptionItem::Data(AccountSummaryResult::End) => break,
                _ => {}
            }
        }
        subscription.cancel();
        account.margin = margin(initial, maintenance, with_loan);
        Ok(account)
    }

    fn positions(&mut self) -> Result<Vec<Position>, BrokerError> {
        let held = self.listing.clone();
        let held = hold(&held);
        let subscription = self.client.positions().map_err(|e| classify(e, false))?;
        let mut out = Vec::new();
        for item in subscription.timeout_iter(self.timeout) {
            match item.map_err(|e| classify(e, false))? {
                SubscriptionItem::Data(PositionUpdate::Position(p)) => {
                    if p.account == self.account
                        && p.position != 0.0
                        && let Some(instrument) = map::instrument(&p.contract)
                    {
                        out.push(Position {
                            instrument,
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
        drop(held);
        for position in &mut out {
            self.settle(&mut position.instrument);
            // IB's average cost of an option or future is for the whole contract.
            position.avg_cost /= position.instrument.multiplier;
        }
        Ok(out)
    }

    fn open_orders(&mut self) -> Result<Vec<Order>, BrokerError> {
        let now = Self::now();
        let mut orders: Vec<Order> = self
            .open_order_data()?
            .iter()
            .filter(|(d, _)| d.order.account.is_empty() || d.order.account == self.account)
            .filter_map(|(d, s)| map::order_from(d, s.as_ref(), now))
            .filter(|o| o.status.is_live())
            .collect();
        for order in &mut orders {
            self.settle(&mut order.spec.instrument);
        }
        Ok(orders)
    }

    fn find_order(&mut self, id: &ClientOrderId) -> Result<Option<Order>, BrokerError> {
        let now = Self::now();
        let matches = |d: &OrderData| map::client_id(&d.order.order_ref, d.order.perm_id) == *id;
        let open = self.open_order_data()?;
        let mut order = match open.iter().find(|(d, _)| matches(d)) {
            Some((d, s)) => map::order_from(d, s.as_ref(), now),
            None => self
                .completed_order_data()?
                .iter()
                .find(|c| map::client_id(&c.order.order_ref, c.order.perm_id) == *id)
                .and_then(|c| map::order_from_completed(c, now)),
        };
        if let Some(order) = &mut order {
            self.settle(&mut order.spec.instrument);
        }
        Ok(order)
    }

    fn fills(&mut self, since: Timestamp) -> Result<Vec<Fill>, BrokerError> {
        let mut fills = list_fills(
            &self.client,
            &self.account,
            self.timeout,
            &self.commissions,
            since,
        )?;
        for fill in &mut fills {
            self.settle(&mut fill.instrument);
        }
        Ok(fills)
    }

    fn contract(&mut self, instrument: &Instrument) -> Result<ContractTerms, BrokerError> {
        self.look_up(instrument)
    }

    fn option_chain(&mut self, query: &ChainQuery) -> Result<OptionChain, BrokerError> {
        const NEAREST: usize = 10;
        const MOST: usize = 60;
        let underlying = self.underlying(&query.underlying)?;
        let mut expiries = Vec::new();
        let chains = self
            .client
            .option_chain(
                underlying.contract.symbol.clone(),
                underlying
                    .contract
                    .security_type
                    .clone()
                    .unwrap_or(SecurityType::Stock),
                underlying.contract.contract_id,
            )
            .subscribe()
            .map_err(|e| classify(e, false))?;
        for item in chains.timeout_iter(self.timeout) {
            if let SubscriptionItem::Data(chain) = item.map_err(|e| classify(e, false))?
                && chain.exchange == "SMART"
            {
                expiries.extend(chain.expirations.iter().filter_map(|e| {
                    let text = e.date()?.to_string();
                    jiff::civil::Date::strptime("%Y%m%d", text).ok()
                }));
            }
        }
        expiries.sort();
        expiries.dedup();
        let mut out = OptionChain {
            underlying: query.underlying.clone(),
            underlying_price: None,
            expiries,
            options: Vec::new(),
        };
        let Some(expiry) = query.expiry else {
            return Ok(out);
        };
        let listed = self.details(&Contract {
            symbol: underlying.contract.symbol.clone(),
            security_type: Some(SecurityType::Option),
            last_trade_date_or_contract_month: expiry.strftime("%Y%m%d").to_string().parse().ok(),
            ..Contract::default()
        })?;
        let mut options: Vec<(f64, bool, Instrument)> = listed
            .iter()
            .filter_map(|d| map::terms(d, None))
            .filter_map(|t| match t.instrument.name() {
                Some(Name::Option { strike, call, .. }) => Some((strike, !call, t.instrument)),
                _ => None,
            })
            .collect();
        if options.is_empty() {
            return Err(BrokerError::Rejected(format!(
                "no {} options expire on {expiry}",
                query.underlying
            )));
        }
        options.sort_by(|a, b| {
            a.0.total_cmp(&b.0)
                .then(a.1.cmp(&b.1))
                .then_with(|| a.2.symbol.cmp(&b.2.symbol))
        });
        let (low, high) = query.strikes.unwrap_or_else(|| {
            let mut strikes: Vec<f64> = options.iter().map(|o| o.0).collect();
            strikes.dedup();
            out.underlying_price = self.last_price(&query.underlying, &underlying.contract);
            let at = out.underlying_price.unwrap_or(strikes[strikes.len() / 2]);
            let middle = strikes.partition_point(|s| *s < at);
            let from = middle.saturating_sub(NEAREST / 2);
            let to = (from + NEAREST).min(strikes.len());
            (strikes[from.min(to - 1)], strikes[to - 1])
        });
        options.retain(|o| (low..=high).contains(&o.0));
        if options.len() > MOST {
            return Err(BrokerError::Rejected(format!(
                "{} options between {low} and {high}; quote at most {MOST} at a time by naming \
                 closer strikes",
                options.len()
            )));
        }
        let instruments: Vec<Instrument> = options.into_iter().map(|o| o.2).collect();
        out.options = self.option_quotes(&instruments);
        Ok(out)
    }

    fn quote(&mut self, instrument: &Instrument) -> Result<Quote, BrokerError> {
        let looked_up;
        let instrument = if instrument.kind == AssetKind::Stock {
            instrument
        } else {
            looked_up = self.look_up(instrument)?.instrument;
            &looked_up
        };
        let contract = map::contract(instrument);
        let request = self.client.market_data(&contract);
        // IB holds a snapshot open for up to ~11 s before ending it; stop as soon as the parts
        // that matter are in. An option's bid and ask may come only at that end, but at once in a
        // stream.
        let (request, wait) = match instrument.kind {
            AssetKind::Option => (request, self.timeout.min(OPTION_QUOTE_WAIT)),
            _ => (request.snapshot(), self.timeout),
        };
        let subscription = request.subscribe().map_err(|e| classify(e, false))?;
        let collected =
            subscription.collect_until(wait, |ticks| map::quote_complete(instrument.kind, ticks));
        subscription.cancel();
        // A rejection (no market data permission, an unknown contract) ends the stream with an
        // error; live prices that arrived before it still make a quote, a mere close does not.
        let (ticks, error) = match collected {
            Ok(ticks) => (ticks, None),
            Err(partial) => (partial.rows, Some(partial.error)),
        };
        let quote = map::quote(instrument, &ticks, Self::now());
        match (quote, error) {
            (Some(quote), None) => Ok(quote),
            (Some(quote), Some(_)) if map::is_live(&quote) => Ok(quote),
            (_, Some(error)) => Err(classify(error, false)),
            (None, None) => Err(BrokerError::Other(format!(
                "IB sent no prices for {instrument}"
            ))),
        }
    }

    /// A what-if order: IB works it out and places nothing. It leaves the other working orders out
    /// of its figures.
    fn margin(&mut self, spec: &OrderSpec) -> Result<MarginChange, BrokerError> {
        let order = map::order(spec, &ClientOrderId::new(WHAT_IF), &self.account);
        let state = self
            .client
            .analyze_order(
                self.client.next_order_id(),
                &map::contract(&spec.instrument),
                &order,
            )
            // Nothing is placed, so there is no outcome to be unsure of.
            .map_err(|e| classify(e, false))?;
        margin_change(&state)
            .ok_or_else(|| BrokerError::Other("IB's answer has no margin figures".into()))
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
        let received = self
            .events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .recv_timeout(timeout);
        match received {
            Ok(mut event) => {
                match &mut event {
                    BrokerEvent::Order { order } => self.settle(&mut order.spec.instrument),
                    BrokerEvent::Fill { fill } => self.settle(&mut fill.instrument),
                    _ => {}
                }
                Ok(Some(event))
            }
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
        assert_eq!(map::instrument(&c).unwrap().symbol, "BRK.B");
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
mod contract_tests {
    //! Contracts as IB paper returned them on 2026-12-31.

    use super::map;
    use bkfwob_core::contract::TickBand;
    use bkfwob_core::types::{AssetKind, Instrument};
    use ibapi::contracts::{Contract, ContractDetails, OptionRight, SecurityType};

    fn future(symbol: &str, class: &str, date: &str, exchange: &str, mult: f64) -> ContractDetails {
        ContractDetails {
            contract: Contract {
                contract_id: 1,
                symbol: symbol.into(),
                trading_class: class.into(),
                security_type: Some(SecurityType::Future),
                last_trade_date_or_contract_month: date.parse().ok(),
                exchange: exchange.into(),
                multiplier: Some(mult),
                ..Contract::default()
            },
            price_magnifier: 1,
            min_tick: 0.005,
            ..ContractDetails::default()
        }
    }

    fn parse(symbol: &str) -> Instrument {
        Instrument::parse(symbol).unwrap()
    }

    #[test]
    fn a_month_becomes_the_exact_contract() {
        let found = vec![
            future("ES", "ES", "20270319", "CME", 50.0),
            future("ES", "ES", "20270319", "QBALGO", 50.0),
        ];
        let left = map::candidates(&parse("ES.202703"), found);
        assert_eq!(left.len(), 1);
        let terms = map::terms(&left[0], None).unwrap();
        assert_eq!(terms.instrument.symbol, "ES.20270319");
        assert_eq!(terms.instrument.exchange, "CME");
        assert_eq!(terms.instrument.multiplier, 50.0);
        assert_eq!(terms.last_trade_date.unwrap().to_string(), "2027-03-19");
    }

    #[test]
    fn contracts_sharing_a_symbol_are_told_apart_by_class() {
        let found = || {
            vec![
                future("SI", "SI", "20270329", "COMEX", 5000.0),
                future("SI", "SIL", "20270329", "COMEX", 1000.0),
            ]
        };
        let big = map::candidates(&parse("SI.202703"), found());
        assert_eq!(big.len(), 1);
        assert_eq!(big[0].contract.multiplier, Some(5000.0));
        let small = map::instrument(&found()[1].contract).unwrap();
        assert_eq!(small.symbol, "SIL.20270329");
        // Asked for by its own class, IB only finds it by local symbol.
        let queries = map::queries(&parse("SIL.202703"));
        assert_eq!(queries[1].local_symbol, "SILH7");
    }

    #[test]
    fn an_exact_date_is_searched_in_the_months_it_can_be_named_for() {
        // Crude for March stops trading in February.
        let locals: Vec<String> = map::queries(&parse("CL.20270222"))
            .into_iter()
            .skip(1)
            .map(|q| q.local_symbol)
            .collect();
        assert_eq!(locals, ["CLG7", "CLH7", "CLJ7"]);
        assert_eq!(
            map::queries(&parse("CL.20261221"))[2].local_symbol,
            "CLF7",
            "into the next year"
        );
    }

    #[test]
    fn a_contract_quoted_in_cents_is_valued_in_dollars() {
        let mut corn = future("ZC", "ZC", "20270312", "CBOT", 5000.0);
        corn.price_magnifier = 100;
        corn.min_tick = 0.0025;
        let terms = map::terms(&corn, None).unwrap();
        // 449 x 50 = $22,450.
        assert_eq!(terms.instrument.multiplier, 50.0);
        assert_eq!(
            terms.ticks,
            [TickBand {
                from: 0.0,
                step: 0.25
            }]
        );
    }

    #[test]
    fn options_and_pairs_round_trip() {
        let query = &map::queries(&parse("AAPL270115C00250000"))[0];
        assert_eq!(query.local_symbol, "AAPL  270115C00250000");
        assert_eq!(query.security_type, Some(SecurityType::Option));
        let spx = map::instrument(&Contract {
            contract_id: 913_169_079,
            symbol: "SPX".into(),
            trading_class: "SPXW".into(),
            security_type: Some(SecurityType::Option),
            last_trade_date_or_contract_month: "20270115".parse().ok(),
            right: Some(OptionRight::Put),
            strike: Some(5800.0),
            multiplier: Some(100.0),
            ..Contract::default()
        })
        .unwrap();
        assert_eq!(spx.symbol, "SPXW270115P05800000");
        assert_eq!(spx.underlying.as_deref(), Some("SPX"));
        assert_eq!(map::contract(&spx).contract_id, 913_169_079);

        let pair = map::instrument(&Contract {
            contract_id: 12_087_792,
            symbol: "EUR".into(),
            security_type: Some(SecurityType::ForexPair),
            currency: "USD".into(),
            ..Contract::default()
        })
        .unwrap();
        assert_eq!(
            (pair.symbol.as_str(), pair.kind),
            ("EUR.USD", AssetKind::Forex)
        );
        assert_eq!(pair.exchange, "IDEALPRO");
        let combo = Contract {
            security_type: Some(SecurityType::Spread),
            ..Contract::default()
        };
        assert!(map::instrument(&combo).is_none());
    }

    #[test]
    fn hours_are_read_in_the_contracts_zone() {
        let entries = [
            "20261230:1700-20261231:1600".to_string(),
            "20270101:CLOSED".to_string(),
        ];
        let spans = map::hours(&entries, "US/Central");
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].from.to_string(), "2026-12-30T23:00:00Z");
        assert_eq!(spans[0].to.to_string(), "2026-12-31T22:00:00Z");
        assert!(map::hours(&entries, "Nowhere/Land").is_empty());
    }
}

#[cfg(test)]
mod quote_tests {
    use super::map;
    use bkfwob_core::types::{AssetKind, Instrument};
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
        assert!(map::quote_complete(AssetKind::Stock, &ticks));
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
        assert!(!map::quote_complete(AssetKind::Stock, &delayed));
        let q = map::quote(&Instrument::stock("X"), &delayed, now()).unwrap();
        assert_eq!(q.time.unwrap().as_second(), now().as_second() - 900);
        let live = [price(TickType::Bid, 100.0)];
        let q = map::quote(&Instrument::stock("X"), &live, now()).unwrap();
        assert_eq!(q.time, Some(now()));
    }

    /// What IB sends on a holiday. Without a time, nothing can take it for a current price.
    #[test]
    fn a_closed_market_still_shows_the_previous_close() {
        for tick in [TickType::Close, TickType::DelayedClose] {
            let ticks = [price(TickType::Bid, -1.0), price(tick, 457.31)];
            let q = map::quote(&Instrument::stock("MSFT"), &ticks, now()).unwrap();
            assert_eq!(q.instrument.symbol, "MSFT");
            assert_eq!((q.close, q.time), (Some(457.31), None));
            assert!(!map::is_live(&q));
        }
    }

    #[test]
    fn a_what_if_answer_with_only_a_warning_has_no_margin() {
        use ibapi::orders::OrderState;
        let warning = OrderState {
            warning_text: "check your price".into(),
            ..OrderState::default()
        };
        assert!(super::margin_change(&warning).is_none());
        let full = OrderState {
            initial_margin_before: Some(0.0),
            maintenance_margin_before: Some(0.0),
            equity_with_loan_before: Some(10_000.0),
            initial_margin_after: Some(7_656.73),
            maintenance_margin_after: Some(6_655.48),
            equity_with_loan_after: Some(10_273.89),
            ..OrderState::default()
        };
        let change = super::margin_change(&full).unwrap();
        assert_eq!(change.after.initial, 7_656.73);
        assert_eq!(change.before.equity, 10_000.0);
    }

    #[test]
    fn what_if_answers_are_not_orders() {
        let mut order = ibapi::orders::Order::default();
        assert!(!super::is_what_if(&order));
        order.order_ref = super::WHAT_IF.into();
        assert!(super::is_what_if(&order));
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
