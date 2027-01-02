//! The guardrails: what an order must pass before it is sent.
//!
//! Pure functions over a snapshot of the account, so each rule is testable on its own. The
//! [`crate::desk::Desk`] gathers the snapshot from the broker and the journal and calls
//! [`assess`] on every place and modify.
//!
//! Limits are deliberately conservative by default: the first live order should be small because
//! nobody raised the limits, not because someone remembered to type a small number.

use std::collections::BTreeSet;

use jiff::Timestamp;
use serde::{Deserialize, Serialize};

use crate::clock::exchange_date;
use crate::contract::{ContractTerms, Name};
use crate::margin::MarginCheck;
use crate::refusal::{Refusal, RefusalCode};
use crate::types::{
    AssetKind, Instrument, Mode, Order, OrderKind, OrderSpec, Position, Qty, Quote, Side, Trail,
};

/// Name of the environment variable that must be `1` for live trading.
pub const LIVE_ENV: &str = "BKFWOB_LIVE";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    /// Largest single order, in account currency.
    pub max_order_notional: f64,
    /// Total notional sent per exchange date, at each order's largest size.
    pub max_daily_notional: f64,
    /// Largest position value (long or, if allowed, short) an order may build toward, counting
    /// working orders on the same side.
    pub max_position_value: f64,
    /// Working orders in the account, ours or not.
    pub max_open_orders: usize,
    /// Places plus modifies in any 60 seconds.
    pub orders_per_minute: usize,
    /// How far through the market a limit price may be, in percent. 0 disables.
    pub collar_pct: f64,
    /// Market orders need a quote at most this old.
    pub quote_max_age_secs: i64,
    /// Largest share of equity that may be tied up as initial margin once this order and every
    /// other working order has filled, in percent. 0 disables. Not for a cash account.
    pub max_margin_pct: f64,
    /// Whether a sell may exceed the position (open a short).
    pub allow_short: bool,
    /// If non-empty, only these symbols may be traded.
    pub symbols: Vec<String>,
    /// These symbols may never be traded.
    pub deny: Vec<String>,
    /// Options have their own caps in place of the ones above.
    pub option: OptionLimits,
    pub future: FutureLimits,
    pub forex: ForexLimits,
}

/// Limits on options. A value is premium x contracts x multiplier.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct OptionLimits {
    pub max_order_notional: f64,
    pub max_daily_notional: f64,
    pub max_position_value: f64,
    /// Contracts in one order.
    pub max_contracts: f64,
    /// How far a limit may be through the middle of bid and ask, in percent. 0 disables.
    pub collar_pct: f64,
    /// Whether market orders are taken; option spreads are wide.
    pub allow_market: bool,
    /// Whether options may be sold that neither close a holding nor are calls covered by stock.
    /// Such a sale is valued at its strike, not its premium.
    pub allow_naked_options: bool,
    /// Whether a position may be opened on the last trading day.
    pub allow_last_day: bool,
}

impl Default for OptionLimits {
    fn default() -> Self {
        Self {
            max_order_notional: 1_000.0,
            max_daily_notional: 5_000.0,
            max_position_value: 2_000.0,
            max_contracts: 10.0,
            collar_pct: 20.0,
            allow_market: false,
            allow_naked_options: false,
            allow_last_day: false,
        }
    }
}

/// Limits on futures, which are off while a cap is 0. A value is price x contracts x multiplier,
/// many times the margin: one ES is worth several hundred thousand dollars.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FutureLimits {
    pub max_order_notional: f64,
    pub max_daily_notional: f64,
    pub max_position_value: f64,
    /// Contracts in one order.
    pub max_contracts: f64,
    pub collar_pct: f64,
    /// Whether a position may be opened on the last trading day.
    pub allow_last_day: bool,
}

impl Default for FutureLimits {
    fn default() -> Self {
        Self {
            max_order_notional: 0.0,
            max_daily_notional: 0.0,
            max_position_value: 0.0,
            max_contracts: 1.0,
            collar_pct: 2.0,
            allow_last_day: false,
        }
    }
}

/// Limits on currency pairs, in the account's currency.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ForexLimits {
    pub max_order_notional: f64,
    pub max_daily_notional: f64,
    pub max_position_value: f64,
    pub collar_pct: f64,
}

impl Default for ForexLimits {
    fn default() -> Self {
        Self {
            max_order_notional: 30_000.0,
            max_daily_notional: 100_000.0,
            max_position_value: 50_000.0,
            collar_pct: 1.0,
        }
    }
}

/// The limits that apply to one kind of instrument.
struct Caps {
    order: f64,
    daily: f64,
    position: f64,
    contracts: Option<f64>,
    collar_pct: f64,
    last_day: bool,
}

impl Limits {
    fn caps(&self, kind: AssetKind) -> Caps {
        match kind {
            AssetKind::Stock => Caps {
                order: self.max_order_notional,
                daily: self.max_daily_notional,
                position: self.max_position_value,
                contracts: None,
                collar_pct: self.collar_pct,
                last_day: true,
            },
            AssetKind::Option => Caps {
                order: self.option.max_order_notional,
                daily: self.option.max_daily_notional,
                position: self.option.max_position_value,
                contracts: Some(self.option.max_contracts),
                collar_pct: self.option.collar_pct,
                last_day: self.option.allow_last_day,
            },
            AssetKind::Future => Caps {
                order: self.future.max_order_notional,
                daily: self.future.max_daily_notional,
                position: self.future.max_position_value,
                contracts: Some(self.future.max_contracts),
                collar_pct: self.future.collar_pct,
                last_day: self.future.allow_last_day,
            },
            AssetKind::Forex => Caps {
                order: self.forex.max_order_notional,
                daily: self.forex.max_daily_notional,
                position: self.forex.max_position_value,
                contracts: None,
                collar_pct: self.forex.collar_pct,
                last_day: true,
            },
        }
    }

    /// The daily notional limit for one kind of instrument.
    pub fn daily_cap(&self, kind: AssetKind) -> f64 {
        self.caps(kind).daily
    }
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_order_notional: 5_000.0,
            max_daily_notional: 25_000.0,
            max_position_value: 10_000.0,
            max_open_orders: 20,
            orders_per_minute: 10,
            collar_pct: 5.0,
            quote_max_age_secs: 60,
            max_margin_pct: 50.0,
            allow_short: false,
            symbols: Vec::new(),
            deny: Vec::new(),
            option: OptionLimits::default(),
            future: FutureLimits::default(),
            forex: ForexLimits::default(),
        }
    }
}

/// Live trading needs two independent yeses: the config says `live` *and* the environment says
/// `BKFWOB_LIVE=1`. Either alone is refused. The config is what someone wrote down; the
/// environment is what someone is doing right now — a copied config or a stray shell variable
/// cannot trade real money on its own.
pub fn live_gate(configured: Mode, env: Option<&str>) -> Result<(), String> {
    let env_live = env == Some("1");
    match (configured, env_live) {
        (Mode::Paper, false) => Ok(()),
        (Mode::Live, true) => Ok(()),
        (Mode::Live, false) => Err(format!(
            "the config says live, but {LIVE_ENV}=1 is not set in the environment"
        )),
        (Mode::Paper, true) => Err(format!(
            "{LIVE_ENV}=1 is set but the config says paper; refusing the ambiguity"
        )),
    }
}

/// The account as it stands, for one order's assessment.
#[derive(Debug, Clone)]
pub struct Snapshot<'a> {
    pub quote: Option<&'a Quote>,
    /// Why the broker gave no quote, when it said.
    pub no_quote: Option<&'a str>,
    /// Every position in the account.
    pub positions: &'a [Position],
    /// What the broker says about the contract; `None` for a stock.
    pub terms: Option<&'a ContractTerms>,
    /// What one unit of the instrument's currency is worth in the account's.
    pub fx: f64,
    /// Every working order in the account (ours, others', and ours of unknown fate), except the
    /// one being modified.
    pub open_orders: &'a [Order],
    /// Notional already charged today for this kind of instrument, excluding the order being modified.
    pub charged_today: f64,
    /// For a modify: what the order was already charged; the charge never shrinks.
    pub charge_floor: f64,
    pub recent_submissions: usize,
    /// The cash, in a cash account; `None` where the account may borrow.
    pub cash_only: Option<f64>,
    pub now: Timestamp,
}

/// What passing the guardrails established about an order.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Assessment {
    /// The price used to value it.
    pub reference_price: f64,
    /// In the account's currency.
    pub est_notional: f64,
    /// Shares, contracts, or units of a pair's base currency.
    pub est_shares: f64,
    /// Whether it only shrinks a position, which exempts it from the size and margin limits.
    #[serde(default)]
    pub reducing: bool,
    /// The broker's figures, for an order that opens something.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub margin: Option<MarginCheck>,
}

fn refuse<T>(code: RefusalCode, detail: String) -> Result<T, Refusal> {
    Err(Refusal::new(code, detail))
}

/// Shares still working in `side` for `symbol`.
fn working_shares(orders: &[Order], symbol: &str, side: Side, price: f64) -> f64 {
    orders
        .iter()
        .filter(|o| o.status.is_live())
        .filter(|o| o.spec.instrument.symbol == symbol && o.spec.side == side)
        .map(|o| match o.spec.qty {
            Qty::Shares(q) => (q - o.filled_qty).max(0.0),
            Qty::Notional(v) => (v / price - o.filled_qty).max(0.0),
        })
        .fold(0.0, |a, b| a + b)
}

fn held(positions: &[Position], symbol: &str) -> f64 {
    positions
        .iter()
        .find(|p| p.instrument.symbol == symbol)
        .map_or(0.0, |p| p.qty)
}

/// Shares of `underlying` spoken for by calls sold against it, other than `except`: those short
/// now, and those that would be if the working sells filled.
fn covering_shares(s: &Snapshot, underlying: &str, except: Option<&str>) -> f64 {
    let on_it = |i: &Instrument| i.is_call() && i.underlying.as_deref() == Some(underlying);
    let held_calls = s.positions.iter().map(|p| &p.instrument);
    let working_calls = s.open_orders.iter().map(|o| &o.spec.instrument);
    let mut seen = BTreeSet::new();
    held_calls
        .chain(working_calls)
        .filter(|i| on_it(i) && Some(i.symbol.as_str()) != except)
        .filter(|i| seen.insert(i.symbol.as_str()))
        .map(|i| {
            let sells = working_shares(s.open_orders, &i.symbol, Side::Sell, 1.0);
            (sells - held(s.positions, &i.symbol)).max(0.0) * i.multiplier
        })
        .fold(0.0, |a, b| a + b)
}

/// Cash already spoken for: by puts sold, which may have to buy at their strike, and by working
/// orders that buy or sell more of them.
fn cash_tied_up(s: &Snapshot) -> f64 {
    let strike = |i: &Instrument| match i.name() {
        Some(Name::Option {
            strike,
            call: false,
            ..
        }) => Some(strike),
        _ => None,
    };
    let puts = s.positions.iter().filter_map(|p| {
        strike(&p.instrument).map(|k| (-p.qty).max(0.0) * k * p.instrument.multiplier)
    });
    let orders = s
        .open_orders
        .iter()
        .filter(|o| o.status.is_live())
        .map(|o| {
            let spec = &o.spec;
            let price = match spec.side {
                Side::Buy => match spec.kind {
                    OrderKind::Stop { stop } => Some(stop),
                    kind => kind.limit_price(),
                },
                Side::Sell if held(s.positions, &spec.instrument.symbol) > 0.0 => None,
                Side::Sell => strike(&spec.instrument),
            };
            let left = match spec.qty {
                Qty::Shares(q) => (q - o.filled_qty).max(0.0) * price.unwrap_or(0.0),
                Qty::Notional(v) => v,
            };
            left * spec.instrument.multiplier
        });
    puts.chain(orders).fold(0.0, |a, b| a + b)
}

/// The market price a limit is collared against, and how far through it may be.
fn collar(kind: AssetKind, quote: Option<&Quote>, market: f64, pct: f64) -> (f64, f64) {
    match kind {
        // An option's bid and ask are far apart, so the touch says little; and a nickel is a
        // large part of a cheap one, so the band has a floor.
        AssetKind::Option => {
            let mid = quote.and_then(Quote::mid).unwrap_or(market);
            (mid, (mid * pct / 100.0).max(0.05))
        }
        _ => (market, market * pct / 100.0),
    }
}

pub fn assess(limits: &Limits, spec: &OrderSpec, s: &Snapshot) -> Result<Assessment, Refusal> {
    let instrument = &spec.instrument;
    let symbol = instrument.symbol.as_str();
    let kind = instrument.kind;
    let caps = limits.caps(kind);
    if instrument.is_listed_in(&limits.deny)
        || (!limits.symbols.is_empty() && !instrument.is_listed_in(&limits.symbols))
    {
        return refuse(
            RefusalCode::SymbolNotAllowed,
            format!("{symbol} is not on the allowed list"),
        );
    }

    let quote_ref = s.quote.and_then(|q| q.reference(spec.side));
    let need_quote = |why: &str| {
        quote_ref.ok_or_else(|| {
            let detail = match (s.no_quote, s.quote.and_then(|q| q.close)) {
                (Some(error), _) => error.to_string(),
                (None, Some(close)) => {
                    format!("the market may be closed (last close {close})")
                }
                (None, None) => "the broker sent none".into(),
            };
            Refusal::new(
                RefusalCode::QuoteUnavailable,
                format!("no live price for {symbol}, needed {why}: {detail}"),
            )
        })
    };
    if spec.kind == OrderKind::Market {
        if kind == AssetKind::Option && !limits.option.allow_market {
            return refuse(
                RefusalCode::Unsupported,
                "market orders on options, whose spreads are wide; use a limit, or set [limits.option] \
                 allow_market"
                    .into(),
            );
        }
        if s.terms.and_then(|t| t.is_open(spec.session, s.now)) == Some(false) {
            return refuse(
                RefusalCode::MarketClosed,
                format!(
                    "{symbol} is outside its {} hours; a market order now would wait and fill \
                     at an unknown price",
                    match spec.session {
                        crate::types::Session::Rth => "regular",
                        crate::types::Session::Extended => "trading",
                    }
                ),
            );
        }
    }
    let reference = match spec.kind {
        OrderKind::Market => {
            let price = need_quote("to value a market order")?;
            let age = s
                .quote
                .and_then(|q| q.time)
                .map(|t| s.now.as_second() - t.as_second());
            match age {
                Some(age) if age <= limits.quote_max_age_secs => {}
                Some(age) => {
                    return refuse(
                        RefusalCode::QuoteStale,
                        format!(
                            "the {symbol} quote is {age}s old (limit {}s); a market order \
                             now would trade blind — the market may be closed",
                            limits.quote_max_age_secs
                        ),
                    );
                }
                None => {
                    return refuse(
                        RefusalCode::QuoteStale,
                        format!("the {symbol} quote has no time; cannot tell if it is current"),
                    );
                }
            }
            price
        }
        OrderKind::Limit { limit } | OrderKind::StopLimit { limit, .. } => limit,
        OrderKind::Stop { stop } => stop,
        OrderKind::Trailing { .. } => need_quote("to value a trailing stop")?,
    };

    if caps.collar_pct > 0.0
        && let Some(limit) = spec.kind.limit_price()
    {
        // A stop-limit's limit only works once the stop has traded, so it is collared against
        // the stop price, not today's market: a breakout buy stop-limit far above the market is
        // ordinary, a limit far through its own stop is the fat finger.
        let (market, band, against) = match spec.kind {
            OrderKind::StopLimit { stop, .. } => {
                let (market, band) = collar(kind, None, stop, caps.collar_pct);
                (market, band, "its stop")
            }
            _ => {
                let touch = need_quote("for the limit-price collar")?;
                let (market, band) = collar(kind, s.quote, touch, caps.collar_pct);
                (market, band, "the market")
            }
        };
        let through = match spec.side {
            Side::Buy => limit > market + band,
            Side::Sell => limit < market - band,
        };
        if through {
            return refuse(
                RefusalCode::Collar,
                format!(
                    "{} limit {limit} is more than {}% through {against} ({market})",
                    spec.side, caps.collar_pct
                ),
            );
        }
    }
    if let OrderKind::Trailing {
        trail: Trail::Amount(a),
    } = spec.kind
        && a >= reference
    {
        return refuse(
            RefusalCode::Invalid,
            format!("trailing amount {a} is not below the price {reference}"),
        );
    }

    // What one unit is worth in the account's currency.
    let unit = reference * instrument.multiplier * s.fx;
    let (est_shares, mut est_notional) = match spec.qty {
        Qty::Shares(q) => (q, q * unit),
        Qty::Notional(v) => (v / reference, v),
    };

    // An order that only shrinks the position — together with every working order on its side —
    // is exempt from the size caps. Those caps exist to stop an entry from getting too big; the
    // same cap blocking the exit of a position that grew past it (a rally, a raised limit last
    // week) would trap the account in exactly the risk the limits are meant to bound.
    let position = held(s.positions, symbol);
    let same_side = working_shares(s.open_orders, symbol, spec.side, reference);
    let reducing = match spec.side {
        Side::Sell => position > 0.0 && same_side + est_shares <= position + 1e-9,
        Side::Buy => position < 0.0 && same_side + est_shares <= -position + 1e-9,
    };

    // Oversell first: it is the most specific thing that can be wrong with a sell, and the one
    // that matters most. Counting working sells is what stops a resting stop-loss and a fresh
    // exit from *both* executing — the live version of the orphaned-stop short.
    let available = position.max(0.0);
    let committed_sells = same_side + est_shares;
    let mut uncovered = false;
    if spec.side == Side::Sell {
        if kind == AssetKind::Option {
            // Everything this contract would be short, including what already is.
            let short = (committed_sells - position).max(0.0);
            if !reducing && short > 1e-9 {
                let underlying = instrument.underlying.as_deref().unwrap_or(symbol);
                let free = held(s.positions, underlying)
                    - working_shares(s.open_orders, underlying, Side::Sell, reference)
                    - covering_shares(s, underlying, Some(symbol));
                let covered = instrument.is_call() && short * instrument.multiplier <= free + 1e-9;
                uncovered = !covered;
                if !covered && !limits.option.allow_naked_options {
                    return refuse(
                        RefusalCode::NakedOption,
                        format!(
                            "this would leave {short} {symbol} sold short with {} free shares of \
                             {underlying} to cover them; only closing sales and covered calls are \
                             allowed",
                            free.max(0.0)
                        ),
                    );
                }
                // The premium says nothing about what a naked option can cost.
                if !covered && let Some(Name::Option { strike, .. }) = instrument.name() {
                    est_notional =
                        est_notional.max(est_shares * strike * instrument.multiplier * s.fx);
                }
            }
        } else if !limits.allow_short {
            if committed_sells > available + 1e-9 {
                return refuse(
                    RefusalCode::Oversell,
                    format!(
                        "selling {est_shares} with {same_side} already working against a \
                         position of {position}; that would open a short. Cancel or shrink the \
                         working sells first"
                    ),
                );
            }
            let covering = covering_shares(s, symbol, None);
            if !limits.option.allow_naked_options
                && covering > 0.0
                && committed_sells + covering > available + 1e-9
            {
                return refuse(
                    RefusalCode::NakedOption,
                    format!(
                        "{covering} of the {available} {symbol} shares cover calls sold against \
                         them; selling {committed_sells} would leave those naked. Buy the calls \
                         back first"
                    ),
                );
            }
        }
    }

    // The broker would refuse these too; here the reason is plain and nothing is asked.
    if let Some(cash) = s.cash_only
        && !reducing
        && matches!(kind, AssetKind::Stock | AssetKind::Option)
    {
        let what = match (spec.side, kind) {
            (Side::Sell, AssetKind::Stock) => Some("selling short"),
            (Side::Sell, _) if uncovered && instrument.is_call() => Some("an uncovered call"),
            _ => None,
        };
        if let Some(what) = what {
            return refuse(
                RefusalCode::CashAccount,
                format!(
                    "{what} needs a margin account; this is a cash account ([broker] account_type)"
                ),
            );
        }
        let free = cash - cash_tied_up(s);
        // A put sold is charged at its strike above.
        if (spec.side == Side::Buy || uncovered) && est_notional > free + 1e-9 {
            return refuse(
                RefusalCode::CashAccount,
                format!(
                    "needs {est_notional:.2} in cash and {:.2} is free; a cash account cannot \
                     borrow the rest",
                    free.max(0.0)
                ),
            );
        }
    }

    if !reducing {
        if caps.order <= 0.0 || caps.daily <= 0.0 || caps.position <= 0.0 {
            return refuse(
                RefusalCode::KindNotAllowed,
                format!(
                    "{kind} trading is off; set max_order_notional, max_daily_notional and \
                     max_position_value in [limits.{kind}] to turn it on"
                ),
            );
        }
        let last_day = s
            .terms
            .and_then(|t| t.last_trade_date)
            .or_else(|| instrument.expiry());
        if let Some(day) = last_day
            && !caps.last_day
            && exchange_date(s.now) >= day
        {
            return refuse(
                RefusalCode::LastTradingDay,
                format!(
                    "{symbol} stops trading on {day}; opening a position then needs \
                     [limits.{kind}] allow_last_day"
                ),
            );
        }
        if let Some(most) = caps.contracts
            && est_shares > most
        {
            return refuse(
                RefusalCode::MaxContracts,
                format!("{est_shares} contracts is over the limit of {most} per order"),
            );
        }
    }

    if !reducing && est_notional > caps.order {
        return refuse(
            RefusalCode::OrderNotional,
            format!(
                "order is worth about {est_notional:.2}, over the {:.2} per-order limit",
                caps.order
            ),
        );
    }
    let charge = est_notional.max(s.charge_floor);
    if !reducing && s.charged_today + charge > caps.daily {
        return refuse(
            RefusalCode::DailyNotional,
            format!(
                "{:.2} already sent today; {charge:.2} more exceeds the {:.2} daily limit",
                s.charged_today, caps.daily
            ),
        );
    }
    if s.recent_submissions >= limits.orders_per_minute {
        return refuse(
            RefusalCode::RateLimit,
            format!(
                "{} orders in the last minute (limit {})",
                s.recent_submissions, limits.orders_per_minute
            ),
        );
    }
    let open = s.open_orders.iter().filter(|o| o.status.is_live()).count();
    if open >= limits.max_open_orders {
        return refuse(
            RefusalCode::OpenOrders,
            format!(
                "{open} orders already working (limit {})",
                limits.max_open_orders
            ),
        );
    }

    // Position value: where the position ends up if this order and every other working order on
    // the same side fill.
    match spec.side {
        Side::Sell => {
            let short = (committed_sells - position).max(0.0);
            if !reducing && short * unit > caps.position {
                return refuse(
                    RefusalCode::PositionValue,
                    format!(
                        "a short of {short} (~{:.2}) exceeds the {:.2} position limit",
                        short * unit,
                        caps.position
                    ),
                );
            }
        }
        Side::Buy => {
            let end = position + same_side + est_shares;
            let value = end.max(0.0) * unit;
            if value > caps.position && end > position.max(0.0) {
                return refuse(
                    RefusalCode::PositionValue,
                    format!(
                        "{symbol} would reach ~{value:.2} with working buys, over the {:.2} \
                         position limit",
                        caps.position
                    ),
                );
            }
        }
    }

    Ok(Assessment {
        reference_price: reference,
        est_notional,
        est_shares,
        reducing,
        margin: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contract::Span;
    use crate::status::OrderStatus;
    use crate::types::{ClientOrderId, OrderRequest, Session};

    fn now() -> Timestamp {
        "2026-10-05T14:00:00Z".parse().unwrap()
    }

    fn quote(bid: f64, ask: f64, age_secs: i64) -> Quote {
        Quote {
            instrument: Instrument::stock("AAPL"),
            bid: Some(bid),
            ask: Some(ask),
            last: Some((bid + ask) / 2.0),
            close: None,
            time: Some(Timestamp::from_second(now().as_second() - age_secs).unwrap()),
        }
    }

    fn spec(side: Side, qty: f64, kind: OrderKind) -> OrderSpec {
        OrderSpec::new(Instrument::stock("AAPL"), side, Qty::Shares(qty), kind)
    }

    fn working(side: Side, qty: f64, kind: OrderKind) -> Order {
        let request = OrderRequest {
            client_id: ClientOrderId::new("w"),
            spec: spec(side, qty, kind),
        };
        Order::new(&request, OrderStatus::Submitted, now())
    }

    struct Case {
        limits: Limits,
        quote: Option<Quote>,
        position: f64,
        open: Vec<Order>,
        charged: f64,
        recent: usize,
        cash: Option<f64>,
        /// Positions in anything but the order's own symbol.
        others: Vec<Position>,
        terms: Option<ContractTerms>,
        fx: f64,
    }

    impl Case {
        fn new() -> Self {
            Self {
                limits: Limits::default(),
                quote: Some(quote(99.99, 100.01, 1)),
                position: 0.0,
                open: Vec::new(),
                charged: 0.0,
                recent: 0,
                cash: None,
                others: Vec::new(),
                terms: None,
                fx: 1.0,
            }
        }
        fn run(&self, spec: &OrderSpec) -> Result<Assessment, RefusalCode> {
            let mut positions = self.others.clone();
            if self.position != 0.0 {
                positions.push(Position {
                    instrument: spec.instrument.clone(),
                    qty: self.position,
                    avg_cost: 100.0,
                });
            }
            let snapshot = Snapshot {
                quote: self.quote.as_ref(),
                no_quote: None,
                positions: &positions,
                terms: self.terms.as_ref(),
                fx: self.fx,
                open_orders: &self.open,
                charged_today: self.charged,
                charge_floor: 0.0,
                recent_submissions: self.recent,
                cash_only: self.cash,
                now: now(),
            };
            assess(&self.limits, spec, &snapshot).map_err(|r| r.code)
        }
    }

    #[test]
    fn a_small_order_passes_and_is_valued_at_the_touch() {
        let a = Case::new()
            .run(&spec(Side::Buy, 10.0, OrderKind::Market))
            .unwrap();
        assert_eq!(a.reference_price, 100.01);
        assert!((a.est_notional - 1000.1).abs() < 1e-9);
    }

    #[test]
    fn size_limits() {
        let case = Case::new();
        assert_eq!(
            case.run(&spec(Side::Buy, 60.0, OrderKind::Market)),
            Err(RefusalCode::OrderNotional)
        );
        let mut tired = Case::new();
        tired.charged = 24_500.0;
        assert_eq!(
            tired.run(&spec(Side::Buy, 10.0, OrderKind::Market)),
            Err(RefusalCode::DailyNotional)
        );
        let mut big = Case::new();
        big.position = 95.0;
        assert_eq!(
            big.run(&spec(Side::Buy, 10.0, OrderKind::Market)),
            Err(RefusalCode::PositionValue)
        );
    }

    #[test]
    fn an_exit_is_never_blocked_by_the_size_caps() {
        let mut big = Case::new();
        big.position = 200.0; // ~$20k, four times the per-order cap
        big.charged = 25_000.0; // and the daily budget spent
        assert!(big.run(&spec(Side::Sell, 200.0, OrderKind::Market)).is_ok());
        assert_eq!(
            big.run(&spec(Side::Buy, 1.0, OrderKind::Market)),
            Err(RefusalCode::DailyNotional),
            "adding to it is still capped"
        );
        let mut short = Case::new();
        short.position = -200.0;
        short.limits.allow_short = true;
        assert!(
            short
                .run(&spec(Side::Buy, 200.0, OrderKind::Market))
                .is_ok()
        );
        assert_eq!(
            short.run(&spec(Side::Buy, 201.0, OrderKind::Market)),
            Err(RefusalCode::OrderNotional),
            "covering past flat opens a new long"
        );
    }

    #[test]
    fn working_buys_count_toward_the_position_limit() {
        let mut case = Case::new();
        case.open = vec![working(Side::Buy, 49.0, OrderKind::Limit { limit: 100.0 })];
        case.position = 49.0;
        assert_eq!(
            case.run(&spec(Side::Buy, 10.0, OrderKind::Limit { limit: 100.0 })),
            Err(RefusalCode::PositionValue)
        );
    }

    #[test]
    fn rate_and_open_order_limits() {
        let mut busy = Case::new();
        busy.recent = 10;
        assert_eq!(
            busy.run(&spec(Side::Buy, 1.0, OrderKind::Market)),
            Err(RefusalCode::RateLimit)
        );
        let mut crowded = Case::new();
        crowded.open = (0..20)
            .map(|_| working(Side::Buy, 0.0001, OrderKind::Limit { limit: 1.0 }))
            .collect();
        assert_eq!(
            crowded.run(&spec(Side::Buy, 1.0, OrderKind::Market)),
            Err(RefusalCode::OpenOrders)
        );
    }

    #[test]
    fn symbol_lists() {
        let mut case = Case::new();
        case.limits.symbols = vec!["MSFT".into()];
        assert_eq!(
            case.run(&spec(Side::Buy, 1.0, OrderKind::Market)),
            Err(RefusalCode::SymbolNotAllowed)
        );
        let mut denied = Case::new();
        denied.limits.deny = vec!["AAPL".into()];
        assert_eq!(
            denied.run(&spec(Side::Buy, 1.0, OrderKind::Market)),
            Err(RefusalCode::SymbolNotAllowed)
        );
    }

    #[test]
    fn market_orders_need_a_fresh_quote_but_limits_do_not() {
        let mut stale = Case::new();
        stale.quote = Some(quote(99.99, 100.01, 3_600));
        assert_eq!(
            stale.run(&spec(Side::Buy, 1.0, OrderKind::Market)),
            Err(RefusalCode::QuoteStale)
        );
        assert!(
            stale
                .run(&spec(Side::Buy, 1.0, OrderKind::Limit { limit: 100.0 }))
                .is_ok(),
            "a GTC limit placed over the weekend is fine"
        );
        let mut none = Case::new();
        none.quote = None;
        assert_eq!(
            none.run(&spec(Side::Buy, 1.0, OrderKind::Market)),
            Err(RefusalCode::QuoteUnavailable)
        );
        none.limits.collar_pct = 0.0;
        assert!(
            none.run(&spec(Side::Buy, 1.0, OrderKind::Stop { stop: 100.0 }))
                .is_ok()
        );
    }

    #[test]
    fn the_last_close_explains_a_refusal_but_never_prices_an_order() {
        let closed = Quote {
            bid: None,
            ask: None,
            last: None,
            close: Some(457.31),
            time: None,
            ..quote(1.0, 1.0, 0)
        };
        let limits = Limits::default();
        let snapshot = |quote, no_quote| Snapshot {
            quote,
            no_quote,
            positions: &[],
            terms: None,
            fx: 1.0,
            open_orders: &[],
            charged_today: 0.0,
            charge_floor: 0.0,
            recent_submissions: 0,
            cash_only: None,
            now: now(),
        };
        for kind in [OrderKind::Market, OrderKind::Limit { limit: 457.0 }] {
            let order = spec(Side::Buy, 1.0, kind);
            let refusal = assess(&limits, &order, &snapshot(Some(&closed), None)).unwrap_err();
            assert_eq!(refusal.code, RefusalCode::QuoteUnavailable);
            assert!(refusal.detail.contains("last close 457.31"), "{refusal:?}");
            let refusal = assess(
                &limits,
                &order,
                &snapshot(None, Some("not subscribed (354)")),
            )
            .unwrap_err();
            assert!(
                refusal.detail.ends_with(": not subscribed (354)"),
                "{refusal:?}"
            );
        }
    }

    #[test]
    fn the_collar_catches_limits_through_the_market_only() {
        let case = Case::new();
        // A buy limit far *above* the market is the fat finger; far below is just patient.
        assert_eq!(
            case.run(&spec(Side::Buy, 1.0, OrderKind::Limit { limit: 110.0 })),
            Err(RefusalCode::Collar)
        );
        assert!(
            case.run(&spec(Side::Buy, 1.0, OrderKind::Limit { limit: 50.0 }))
                .is_ok()
        );
        let mut holder = Case::new();
        holder.position = 10.0;
        assert_eq!(
            holder.run(&spec(Side::Sell, 1.0, OrderKind::Limit { limit: 90.0 })),
            Err(RefusalCode::Collar)
        );
        assert!(
            holder
                .run(&spec(Side::Sell, 1.0, OrderKind::Limit { limit: 150.0 }))
                .is_ok()
        );
    }

    #[test]
    fn a_stop_limit_is_collared_against_its_stop_not_the_market() {
        let case = Case::new();
        // A breakout buy stop-limit 20% above the market, limit just over the stop: ordinary.
        let breakout = OrderKind::StopLimit {
            stop: 120.0,
            limit: 121.0,
        };
        assert!(case.run(&spec(Side::Buy, 1.0, breakout)).is_ok());
        // The limit far through its own stop is the fat finger.
        let fat = OrderKind::StopLimit {
            stop: 120.0,
            limit: 130.0,
        };
        assert_eq!(
            case.run(&spec(Side::Buy, 1.0, fat)),
            Err(RefusalCode::Collar)
        );
    }

    #[test]
    fn a_sell_cannot_open_a_short_by_default() {
        let mut case = Case::new();
        case.position = 10.0;
        assert!(case.run(&spec(Side::Sell, 10.0, OrderKind::Market)).is_ok());
        assert_eq!(
            case.run(&spec(Side::Sell, 11.0, OrderKind::Market)),
            Err(RefusalCode::Oversell)
        );
        case.limits.allow_short = true;
        assert!(case.run(&spec(Side::Sell, 11.0, OrderKind::Market)).is_ok());
    }

    /// Selling twice the position at a size that is also over the per-order cap: the refusal
    /// must name the oversell, the thing actually wrong, not the size.
    #[test]
    fn an_oversell_is_reported_as_such_even_when_also_too_big() {
        let mut case = Case::new();
        case.position = 40.0;
        assert_eq!(
            case.run(&spec(Side::Sell, 80.0, OrderKind::Market)),
            Err(RefusalCode::Oversell)
        );
    }

    /// The orphaned-stop bug from qtfwob's cis strategy, live: a protective stop is resting for
    /// the whole position, and an exit is sent for the whole position too. If both fill, the
    /// account ends up short. Refused until the stop is cancelled.
    #[test]
    fn an_exit_cannot_stack_on_a_resting_stop() {
        let mut case = Case::new();
        case.position = 10.0;
        case.open = vec![working(Side::Sell, 10.0, OrderKind::Stop { stop: 90.0 })];
        assert_eq!(
            case.run(&spec(Side::Sell, 10.0, OrderKind::Market)),
            Err(RefusalCode::Oversell)
        );
        case.open[0].filled_qty = 10.0;
        case.open[0].status = OrderStatus::Filled;
        case.position = 0.0;
        assert_eq!(
            case.run(&spec(Side::Sell, 1.0, OrderKind::Market)),
            Err(RefusalCode::Oversell)
        );
    }

    const CALL: &str = "AAPL261218C00100000";
    const PUT: &str = "AAPL261218P00100000";

    fn hold(symbol: &str, qty: f64) -> Position {
        Position {
            instrument: Instrument::parse(symbol).unwrap(),
            qty,
            avg_cost: 1.0,
        }
    }

    fn of(symbol: &str, side: Side, qty: f64, kind: OrderKind) -> OrderSpec {
        OrderSpec::new(
            Instrument::parse(symbol).unwrap(),
            side,
            Qty::Shares(qty),
            kind,
        )
    }

    fn option_case() -> Case {
        let mut case = Case::new();
        case.quote = Some(quote(1.0, 1.2, 1));
        case
    }

    fn lmt(limit: f64) -> OrderKind {
        OrderKind::Limit { limit }
    }

    #[test]
    fn an_option_is_worth_its_multiplier() {
        let case = option_case();
        let a = case.run(&of(CALL, Side::Buy, 3.0, lmt(1.1))).unwrap();
        assert!((a.est_notional - 330.0).abs() < 1e-9);
        assert_eq!(
            case.run(&of(CALL, Side::Buy, 10.0, lmt(1.1))),
            Err(RefusalCode::OrderNotional),
            "1,100 is over the option cap of 1,000, though far under the stock one"
        );
        let mut cheap = option_case();
        cheap.quote = Some(quote(0.05, 0.10, 1));
        assert_eq!(
            cheap.run(&of(CALL, Side::Buy, 11.0, lmt(0.1))),
            Err(RefusalCode::MaxContracts)
        );
    }

    #[test]
    fn options_take_limits_near_the_middle_and_no_market_orders() {
        let mut case = option_case();
        assert_eq!(
            case.run(&of(CALL, Side::Buy, 1.0, OrderKind::Market)),
            Err(RefusalCode::Unsupported)
        );
        assert!(case.run(&of(CALL, Side::Buy, 1.0, lmt(1.3))).is_ok());
        assert_eq!(
            case.run(&of(CALL, Side::Buy, 1.0, lmt(1.4))),
            Err(RefusalCode::Collar)
        );
        // A wide market: paying the ask is far through the middle.
        case.quote = Some(quote(1.0, 5.0, 1));
        assert_eq!(
            case.run(&of(CALL, Side::Buy, 1.0, lmt(5.0))),
            Err(RefusalCode::Collar)
        );
        // A nickel through a cheap one is not.
        case.quote = Some(quote(0.05, 0.10, 1));
        assert!(case.run(&of(CALL, Side::Buy, 1.0, lmt(0.1))).is_ok());
    }

    #[test]
    fn a_sold_option_must_close_a_holding_or_be_a_covered_call() {
        let sell = |symbol: &str, qty: f64| of(symbol, Side::Sell, qty, lmt(1.1));
        let mut case = option_case();
        assert_eq!(case.run(&sell(CALL, 1.0)), Err(RefusalCode::NakedOption));
        assert_eq!(case.run(&sell(PUT, 1.0)), Err(RefusalCode::NakedOption));

        case.others = vec![hold("AAPL", 250.0)];
        assert!(case.run(&sell(CALL, 2.0)).is_ok(), "covered");
        assert_eq!(case.run(&sell(CALL, 3.0)), Err(RefusalCode::NakedOption));
        assert_eq!(
            case.run(&sell(PUT, 1.0)),
            Err(RefusalCode::NakedOption),
            "stock does not cover a put"
        );

        // The same shares cannot cover twice: not a call already short...
        case.others.push(hold("AAPL261218C00110000", -2.0));
        assert_eq!(case.run(&sell(CALL, 1.0)), Err(RefusalCode::NakedOption));
        case.others.pop();
        // ...nor one being sold, nor while the shares themselves are.
        let mut resting = working(Side::Sell, 2.0, lmt(1.1));
        resting.spec.instrument = Instrument::parse("AAPL261218C00110000").unwrap();
        case.open = vec![resting];
        assert_eq!(case.run(&sell(CALL, 1.0)), Err(RefusalCode::NakedOption));
        case.open = vec![working(Side::Sell, 200.0, OrderKind::Stop { stop: 90.0 })];
        assert_eq!(case.run(&sell(CALL, 1.0)), Err(RefusalCode::NakedOption));

        let mut owner = option_case();
        owner.position = 5.0;
        assert!(owner.run(&sell(PUT, 5.0)).is_ok(), "closing");
        assert_eq!(owner.run(&sell(PUT, 6.0)), Err(RefusalCode::NakedOption));
    }

    #[test]
    fn stock_that_covers_calls_cannot_be_sold_from_under_them() {
        let mut case = Case::new();
        case.position = 250.0;
        case.others = vec![hold(CALL, -2.0)];
        assert!(case.run(&spec(Side::Sell, 50.0, OrderKind::Market)).is_ok());
        assert_eq!(
            case.run(&spec(Side::Sell, 51.0, OrderKind::Market)),
            Err(RefusalCode::NakedOption)
        );
        case.limits.option.allow_naked_options = true;
        assert!(
            case.run(&spec(Side::Sell, 250.0, OrderKind::Market))
                .is_ok()
        );
    }

    #[test]
    fn a_naked_option_is_valued_at_its_strike() {
        let mut case = option_case();
        case.limits.option.allow_naked_options = true;
        // 1.1 of premium, 100 of strike: 10,000 at risk, not 110.
        assert_eq!(
            case.run(&of(PUT, Side::Sell, 1.0, lmt(1.1))),
            Err(RefusalCode::OrderNotional)
        );
        case.limits.option.max_order_notional = 10_000.0;
        case.limits.option.max_daily_notional = 10_000.0;
        let a = case.run(&of(PUT, Side::Sell, 1.0, lmt(1.1))).unwrap();
        assert_eq!(a.est_notional, 10_000.0);
    }

    #[test]
    fn futures_are_off_until_their_caps_are_set() {
        let es = |side, qty| {
            let mut s = of("ES.20261218", side, qty, lmt(100.0));
            s.instrument.multiplier = 50.0;
            s
        };
        let mut case = Case::new();
        assert_eq!(
            case.run(&es(Side::Buy, 1.0)),
            Err(RefusalCode::KindNotAllowed)
        );
        case.position = 1.0;
        assert!(
            case.run(&es(Side::Sell, 1.0)).is_ok(),
            "one held can be sold"
        );
        case.position = 0.0;
        case.limits.future.max_order_notional = 6_000.0;
        case.limits.future.max_daily_notional = 6_000.0;
        case.limits.future.max_position_value = 6_000.0;
        let a = case.run(&es(Side::Buy, 1.0)).unwrap();
        assert_eq!(a.est_notional, 5_000.0);
        assert_eq!(case.run(&es(Side::Sell, 1.0)), Err(RefusalCode::Oversell));
        case.limits.allow_short = true;
        assert!(case.run(&es(Side::Sell, 1.0)).is_ok());
        assert_eq!(
            case.run(&es(Side::Buy, 2.0)),
            Err(RefusalCode::MaxContracts)
        );
    }

    #[test]
    fn a_pair_is_valued_in_the_accounts_currency() {
        let mut case = Case::new();
        case.quote = Some(quote(149.9, 150.1, 1));
        let order = of("USD.JPY", Side::Buy, 20_000.0, lmt(150.0));
        assert_eq!(order.instrument.currency, "JPY");
        assert_eq!(
            case.run(&order),
            Err(RefusalCode::OrderNotional),
            "3,000,000 if a yen were a dollar"
        );
        case.fx = 1.0 / 150.0;
        let a = case.run(&order).unwrap();
        assert!((a.est_notional - 20_000.0).abs() < 1e-6);
    }

    #[test]
    fn a_contract_is_not_opened_on_its_last_day() {
        let today = "AAPL261005C00100000"; // now() is 2026-10-05
        let mut case = option_case();
        let buy = of(today, Side::Buy, 1.0, lmt(1.1));
        assert_eq!(case.run(&buy), Err(RefusalCode::LastTradingDay));
        case.position = 1.0;
        assert!(
            case.run(&of(today, Side::Sell, 1.0, lmt(1.1))).is_ok(),
            "closing is fine"
        );
        case.position = 0.0;
        case.limits.option.allow_last_day = true;
        assert!(case.run(&buy).is_ok());
    }

    #[test]
    fn a_market_order_waits_for_the_contracts_own_hours() {
        let mut case = Case::new();
        case.limits.forex.collar_pct = 0.0;
        let mut order = of("EUR.USD", Side::Buy, 100.0, OrderKind::Market);
        let mut terms = ContractTerms::plain(order.instrument.clone());
        let at = |secs: i64| Timestamp::from_second(now().as_second() + secs).unwrap();
        terms.regular_hours = vec![Span {
            from: at(60),
            to: at(120),
        }];
        terms.trading_hours = vec![Span {
            from: at(-60),
            to: at(120),
        }];
        case.terms = Some(terms);
        assert_eq!(case.run(&order), Err(RefusalCode::MarketClosed));
        order.session = Session::Extended;
        assert!(case.run(&order).is_ok());
    }

    #[test]
    fn a_symbol_list_covers_what_is_written_on_the_symbol() {
        let mut case = option_case();
        case.limits.symbols = vec!["AAPL".into()];
        assert!(case.run(&of(CALL, Side::Buy, 1.0, lmt(1.1))).is_ok());
        case.limits.symbols.clear();
        case.limits.deny = vec!["AAPL".into()];
        assert_eq!(
            case.run(&of(CALL, Side::Buy, 1.0, lmt(1.1))),
            Err(RefusalCode::SymbolNotAllowed)
        );
    }

    #[test]
    fn the_live_gate_needs_both_keys() {
        assert!(live_gate(Mode::Paper, None).is_ok());
        assert!(live_gate(Mode::Live, Some("1")).is_ok());
        assert!(live_gate(Mode::Live, None).is_err());
        assert!(live_gate(Mode::Live, Some("true")).is_err());
        assert!(live_gate(Mode::Paper, Some("1")).is_err());
    }
}
