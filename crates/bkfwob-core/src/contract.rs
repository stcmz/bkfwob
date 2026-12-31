//! Names and terms of what can be traded.
//!
//! One name per contract, the same spelling as mdfwob's live commands:
//!
//! ```text
//! AAPL, BRK.B             stock
//! EUR.USD                 forex: base.quote, both known currency codes
//! ES.20270319             future: trading class and last trade date
//! ES.202703, ES.202703@CME    the same by contract month, looked up at the broker
//! AAPL270115C00200000     option: the OCC symbol (root, YYMMDD, C or P, strike x 1000)
//! ```
//!
//! A name is an instrument's identity everywhere (positions, limits, the journal), so what the
//! broker reports and what a person types must come out the same: [`crate::broker::Broker::contract`]
//! turns a month into the exact date before an order goes any further.

use std::fmt;

use jiff::Timestamp;
use jiff::civil::Date;
use serde::{Deserialize, Serialize};

use crate::types::{AssetKind, Instrument, Position, Quote, Session};

/// Codes that make `AAA.BBB` a currency pair rather than a share class (`BRK.B`).
const CURRENCIES: &[&str] = &[
    "AUD", "CAD", "CHF", "CNH", "CZK", "DKK", "EUR", "GBP", "HKD", "HUF", "ILS", "JPY", "KRW",
    "MXN", "NOK", "NZD", "PLN", "SEK", "SGD", "TRY", "USD", "ZAR",
];

/// What a name says about the contract.
#[derive(Debug, Clone, PartialEq)]
pub enum Name {
    Stock(String),
    Forex {
        base: String,
        quote: String,
    },
    Future {
        root: String,
        /// `YYYYMM`, or `YYYYMMDD` for the exact contract.
        expiry: String,
        exchange: Option<String>,
    },
    Option {
        root: String,
        expiry: Date,
        call: bool,
        strike: f64,
    },
}

fn digits(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit())
}

fn ticker(text: &str) -> bool {
    text.starts_with(|c: char| c.is_ascii_uppercase())
        && text.len() <= 12
        && text
            .chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '.' || c == '-')
}

/// A future's root may start with a digit (`6E`).
fn root(text: &str) -> bool {
    (1..=8).contains(&text.len())
        && text
            .bytes()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
        && text.bytes().any(|c| c.is_ascii_uppercase())
}

/// `YYYYMMDD` as a date.
fn compact_date(text: &str) -> Option<Date> {
    if text.len() != 8 || !digits(text) {
        return None;
    }
    Date::new(
        text[..4].parse().ok()?,
        text[4..6].parse().ok()?,
        text[6..].parse().ok()?,
    )
    .ok()
}

fn occ(text: &str) -> Option<Name> {
    if !text.is_ascii() || !(16..=21).contains(&text.len()) {
        return None;
    }
    let (root, tail) = text.split_at(text.len() - 15);
    let (date, rest) = tail.split_at(6);
    let (right, strike) = rest.split_at(1);
    if !ticker(root) || !digits(date) || !digits(strike) || !matches!(right, "C" | "P") {
        return None;
    }
    Some(Name::Option {
        root: root.into(),
        expiry: compact_date(&format!("20{date}"))?,
        call: right == "C",
        strike: strike.parse::<f64>().ok()? / 1000.0,
    })
}

fn future(text: &str) -> Option<Name> {
    let (body, exchange) = match text.split_once('@') {
        Some((body, exchange)) if root(exchange) => (body, Some(exchange.to_string())),
        Some(_) => return None,
        None => (text, None),
    };
    let (left, expiry) = body.split_once('.')?;
    let dated = match expiry.len() {
        6 => compact_date(&format!("{expiry}01")).is_some(),
        _ => compact_date(expiry).is_some(),
    };
    (root(left) && dated).then(|| Name::Future {
        root: left.into(),
        expiry: expiry.into(),
        exchange,
    })
}

impl Name {
    /// `None` for text that names nothing.
    pub fn parse(text: &str) -> Option<Self> {
        if let Some(name) = occ(text).or_else(|| future(text)) {
            return Some(name);
        }
        if let Some((base, quote)) = text.split_once('.')
            && CURRENCIES.contains(&base)
            && CURRENCIES.contains(&quote)
            && base != quote
        {
            return Some(Self::Forex {
                base: base.into(),
                quote: quote.into(),
            });
        }
        // `ES.202713` is a mistyped future, not a share class.
        let dated = text
            .rsplit_once('.')
            .is_some_and(|(_, tail)| tail.len() > 4 && digits(tail));
        (ticker(text) && !dated).then(|| Self::Stock(text.into()))
    }

    pub fn kind(&self) -> AssetKind {
        match self {
            Self::Stock(_) => AssetKind::Stock,
            Self::Forex { .. } => AssetKind::Forex,
            Self::Future { .. } => AssetKind::Future,
            Self::Option { .. } => AssetKind::Option,
        }
    }

    /// The last trading day, when the name carries it.
    pub fn expiry(&self) -> Option<Date> {
        match self {
            Self::Option { expiry, .. } => Some(*expiry),
            Self::Future { expiry, .. } => compact_date(expiry),
            _ => None,
        }
    }

    /// Whether the broker has to be asked which contract this is.
    pub fn is_exact(&self) -> bool {
        match self {
            Self::Future {
                expiry, exchange, ..
            } => expiry.len() == 8 && exchange.is_none(),
            _ => true,
        }
    }
}

impl fmt::Display for Name {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stock(symbol) => f.write_str(symbol),
            Self::Forex { base, quote } => write!(f, "{base}.{quote}"),
            Self::Future {
                root,
                expiry,
                exchange,
            } => {
                write!(f, "{root}.{expiry}")?;
                match exchange {
                    Some(exchange) => write!(f, "@{exchange}"),
                    None => Ok(()),
                }
            }
            Self::Option {
                root,
                expiry,
                call,
                strike,
            } => write!(
                f,
                "{root}{}{}{:08.0}",
                expiry.strftime("%y%m%d"),
                if *call { "C" } else { "P" },
                strike * 1000.0
            ),
        }
    }
}

/// A stretch of trading.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Span {
    pub from: Timestamp,
    pub to: Timestamp,
}

/// From this price up, prices move in steps of `step`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct TickBand {
    pub from: f64,
    pub step: f64,
}

/// What the broker says about one contract. Everything the guardrails need that a name does not
/// carry.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ContractTerms {
    /// Resolved: exact name, multiplier, currency, exchange and the broker's contract id.
    pub instrument: Instrument,
    pub description: String,
    /// In the units prices are quoted in, lowest first. Empty: not known.
    pub ticks: Vec<TickBand>,
    pub last_trade_date: Option<Date>,
    /// When it trades at all, for about a week ahead. Empty: not known.
    pub trading_hours: Vec<Span>,
    /// Its regular hours, which are its own and not the stock market's.
    pub regular_hours: Vec<Span>,
}

impl ContractTerms {
    /// Terms that say nothing beyond the instrument, for brokers with nothing to look up.
    pub fn plain(instrument: Instrument) -> Self {
        Self {
            description: instrument.symbol.clone(),
            last_trade_date: instrument.expiry(),
            instrument,
            ticks: Vec::new(),
            trading_hours: Vec::new(),
            regular_hours: Vec::new(),
        }
    }

    pub fn tick_at(&self, price: f64) -> Option<f64> {
        self.ticks
            .iter()
            .rev()
            .find(|band| price >= band.from)
            .or(self.ticks.first())
            .map(|band| band.step)
            .filter(|step| *step > 0.0)
    }

    /// Whether an order for `session` could execute at `now`; `None` when the hours are unknown.
    pub fn is_open(&self, session: Session, now: Timestamp) -> Option<bool> {
        let hours = match session {
            Session::Rth => &self.regular_hours,
            Session::Extended => &self.trading_hours,
        };
        if hours.is_empty() {
            return None;
        }
        Some(hours.iter().any(|h| h.from <= now && now < h.to))
    }
}

/// Which part of an option chain to fetch.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChainQuery {
    pub underlying: String,
    /// Without one, only the expiries are listed.
    pub expiry: Option<Date>,
    /// Lowest and highest strike. Default: the ones nearest the underlying's price.
    pub strikes: Option<(f64, f64)>,
}

/// One option of a chain.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OptionQuote {
    pub quote: Quote,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub implied_volatility: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delta: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gamma: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub theta: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vega: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OptionChain {
    pub underlying: String,
    /// The price the strikes were centred on.
    pub underlying_price: Option<f64>,
    pub expiries: Vec<Date>,
    /// For the expiry asked for, by strike, calls before puts.
    pub options: Vec<OptionQuote>,
}

/// Held contracts that expire within `days`, soonest first.
pub fn expiring(positions: &[Position], today: Date, days: i32) -> Vec<(String, Date)> {
    let mut out: Vec<(String, Date)> = positions
        .iter()
        .filter(|p| p.qty != 0.0)
        .filter_map(|p| Some((p.instrument.symbol.clone(), p.instrument.expiry()?)))
        .filter(|(_, expiry)| (*expiry - today).get_days() <= days)
        .collect();
    out.sort_by(|a, b| (a.1, &a.0).cmp(&(b.1, &b.0)));
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::civil::date;

    #[test]
    fn every_kind_parses_and_prints_back() {
        for (text, kind) in [
            ("AAPL", AssetKind::Stock),
            ("BRK.B", AssetKind::Stock),
            ("EUR.USD", AssetKind::Forex),
            ("ES.202703", AssetKind::Future),
            ("6E.20270315", AssetKind::Future),
            ("VX.20270120@CFE", AssetKind::Future),
            ("AAPL270115C00202500", AssetKind::Option),
            ("SPXW270115P05800000", AssetKind::Option),
        ] {
            let name = Name::parse(text).unwrap_or_else(|| panic!("{text}"));
            assert_eq!(name.kind(), kind, "{text}");
            assert_eq!(name.to_string(), text);
        }
    }

    #[test]
    fn what_is_not_a_name_is_refused() {
        for text in [
            "",
            "aapl",
            "10",
            "0.5",
            "AAPL@SMART",
            "ES.202713",
            "ES.20270231",
            "$SPX",
        ] {
            assert_eq!(Name::parse(text), None, "{text}");
        }
        // A date that does not exist is not an option, and is too long for a ticker.
        assert_eq!(Name::parse("AAPL270231C00200000"), None);
    }

    #[test]
    fn only_a_month_needs_a_lookup() {
        assert!(Name::parse("ES.20270319").unwrap().is_exact());
        assert!(!Name::parse("ES.202703").unwrap().is_exact());
        assert!(Name::parse("AAPL270115C00200000").unwrap().is_exact());
    }

    #[test]
    fn the_tick_depends_on_the_price() {
        let mut terms = ContractTerms::plain(Instrument::parse("SPXW270115P05800000").unwrap());
        assert_eq!(terms.tick_at(1.0), None);
        terms.ticks = vec![
            TickBand {
                from: 0.0,
                step: 0.05,
            },
            TickBand {
                from: 3.0,
                step: 0.1,
            },
        ];
        assert_eq!(terms.tick_at(2.95), Some(0.05));
        assert_eq!(terms.tick_at(3.0), Some(0.1));
    }

    #[test]
    fn held_contracts_near_expiry_are_named() {
        let hold = |symbol: &str| Position {
            instrument: Instrument::parse(symbol).unwrap(),
            qty: 1.0,
            avg_cost: 1.0,
        };
        let held = [
            hold("AAPL"),
            hold("AAPL270115C00200000"),
            hold("ES.20270114"),
        ];
        assert_eq!(expiring(&held, date(2027, 1, 12), 2).len(), 1);
        assert_eq!(
            expiring(&held, date(2027, 1, 13), 2)
                .into_iter()
                .map(|(s, _)| s)
                .collect::<Vec<_>>(),
            ["ES.20270114", "AAPL270115C00200000"]
        );
    }
}
