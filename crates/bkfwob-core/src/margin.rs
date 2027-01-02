//! Margin: what a broker holds back for positions, and the limit on it.
//!
//! The figures are always the broker's own. House rules, volatile stocks and concentration move
//! them far from the published formulas: IB was seen asking twice what Regulation T gives for an
//! uncovered option. So nothing here estimates, and an order whose margin is unknown is refused.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::refusal::{Refusal, RefusalCode};

/// How the account may borrow. The broker knows which one it is and calculates accordingly; this
/// says which rules bkfwob adds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AccountType {
    /// No borrowing: no shorts, no uncovered calls, and a put sold only against cash.
    Cash,
    /// A margin account under Regulation T.
    #[default]
    Margin,
    /// Margin set by the risk of the whole portfolio.
    PortfolioMargin,
}

impl fmt::Display for AccountType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Cash => "cash",
            Self::Margin => "margin",
            Self::PortfolioMargin => "portfolio-margin",
        })
    }
}

/// The account's margin now, in its currency.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Margin {
    /// Needed to open what is held.
    pub initial: f64,
    /// Needed to keep it. The broker closes positions when equity falls below this.
    pub maintenance: f64,
    /// What counts toward margin: less than the account's equity when it holds options.
    pub equity: f64,
}

impl Margin {
    /// Left for new positions.
    pub fn available(&self) -> f64 {
        self.equity - self.initial
    }
    /// How far equity may fall before the broker closes positions.
    pub fn excess(&self) -> f64 {
        self.equity - self.maintenance
    }
    pub fn used_pct(&self) -> f64 {
        used_pct(self.initial, self.equity)
    }
}

/// 0 when nothing is used, and no less than 100 when there is no equity to use.
fn used_pct(initial: f64, equity: f64) -> f64 {
    if initial <= 0.0 {
        0.0
    } else if equity <= 0.0 {
        f64::from(u16::MAX)
    } else {
        initial / equity * 100.0
    }
}

/// What the broker says an order would do to the account's margin, were it to fill now.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct MarginChange {
    pub before: Margin,
    pub after: Margin,
}

/// An order's margin as the limit sees it.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct MarginCheck {
    pub initial_before: f64,
    /// Extra margin the other working orders would need, which the broker leaves out.
    pub working_orders: f64,
    /// With this order and every other working order filled.
    pub initial_after: f64,
    pub maintenance_after: f64,
    pub equity_after: f64,
    pub available_after: f64,
    pub used_pct_after: f64,
}

impl MarginCheck {
    /// `working` is what each other opening order would do on its own.
    pub fn new(order: &MarginChange, working: &[MarginChange]) -> Self {
        // One order's relief is not counted for another: it may not fill.
        let more = |f: fn(&Margin) -> f64| -> f64 {
            working
                .iter()
                .map(|c| (f(&c.after) - f(&c.before)).max(0.0))
                .fold(0.0, |a, b| a + b)
        };
        let lost: f64 = working
            .iter()
            .map(|c| (c.before.equity - c.after.equity).max(0.0))
            .fold(0.0, |a, b| a + b);
        let working_orders = more(|m| m.initial);
        let after = Margin {
            initial: order.after.initial + working_orders,
            maintenance: order.after.maintenance + more(|m| m.maintenance),
            equity: order.after.equity - lost,
        };
        Self {
            initial_before: order.before.initial,
            working_orders,
            initial_after: after.initial,
            maintenance_after: after.maintenance,
            equity_after: after.equity,
            available_after: after.available(),
            used_pct_after: after.used_pct(),
        }
    }

    /// Refuses an order that leaves more than `max_pct` percent of equity in use. 0 disables. An
    /// order that lowers the margin passes, whatever is in use.
    pub fn within(&self, order: &MarginChange, max_pct: f64) -> Result<(), Refusal> {
        let lowers = order.after.initial < order.before.initial;
        if max_pct <= 0.0 || lowers || self.used_pct_after <= max_pct {
            return Ok(());
        }
        let working = if self.working_orders > 0.0 {
            format!(
                ", {:.2} of it for orders still working",
                self.working_orders
            )
        } else {
            String::new()
        };
        Err(Refusal::new(
            RefusalCode::MarginLimit,
            format!(
                "margin would be {:.2}{working}: {:.0}% of the {:.2} equity that counts toward \
                 it, over the {max_pct}% limit ([limits] max_margin_pct)",
                self.initial_after, self.used_pct_after, self.equity_after
            ),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(initial: f64, equity: f64) -> Margin {
        Margin {
            initial,
            maintenance: initial * 0.8,
            equity,
        }
    }

    fn change(before: Margin, after: Margin) -> MarginChange {
        MarginChange { before, after }
    }

    #[test]
    fn the_limit_is_a_share_of_the_equity_that_counts() {
        // IB's answer for one AAPL 300 put in a 10,000 account.
        let put = change(at(0.0, 10_000.0), at(7_656.73, 10_273.89));
        let check = MarginCheck::new(&put, &[]);
        assert!((check.used_pct_after - 74.5).abs() < 0.1);
        assert!((check.available_after - 2_617.16).abs() < 0.01);
        let refusal = check.within(&put, 50.0).unwrap_err();
        assert_eq!(refusal.code, RefusalCode::MarginLimit);
        assert!(refusal.detail.contains("75%"), "{}", refusal.detail);
        assert!(check.within(&put, 80.0).is_ok());
        assert!(check.within(&put, 0.0).is_ok(), "0 turns the limit off");
    }

    #[test]
    fn working_orders_count_though_the_broker_leaves_them_out() {
        let order = change(at(0.0, 10_000.0), at(3_000.0, 10_000.0));
        assert!(MarginCheck::new(&order, &[]).within(&order, 50.0).is_ok());
        let check = MarginCheck::new(&order, &[order]);
        assert_eq!(check.working_orders, 3_000.0);
        assert_eq!(check.initial_after, 6_000.0);
        assert!(check.within(&order, 50.0).is_err());
    }

    #[test]
    fn a_working_order_that_frees_margin_or_costs_equity_is_taken_at_its_worst() {
        let order = change(at(4_000.0, 10_000.0), at(4_500.0, 10_000.0));
        let hedge = change(at(4_000.0, 10_000.0), at(1_000.0, 9_500.0));
        let check = MarginCheck::new(&order, &[hedge]);
        assert_eq!(check.initial_after, 4_500.0);
        assert_eq!(check.equity_after, 9_500.0);
    }

    #[test]
    fn an_order_that_lowers_margin_passes_over_the_limit() {
        let hedge = change(at(9_000.0, 10_000.0), at(7_000.0, 9_800.0));
        assert!(MarginCheck::new(&hedge, &[]).within(&hedge, 50.0).is_ok());
    }

    #[test]
    fn no_equity_is_fully_used() {
        assert!(at(100.0, 0.0).used_pct() > 100.0);
        assert_eq!(at(0.0, 0.0).used_pct(), 0.0);
    }
}
