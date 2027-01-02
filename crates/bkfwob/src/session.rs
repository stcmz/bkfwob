//! Opening a desk: config, live gate, adapter, state scope, and the account-mode check, in that
//! order — every gate is passed before the first order could be.

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use bkfwob_core::broker::{Broker, BrokerError, BrokerEvent, Capabilities};
use bkfwob_core::clock;
use bkfwob_core::contract::{ChainQuery, ContractTerms, OptionChain};
use bkfwob_core::desk::Desk;
use bkfwob_core::fake::FakeBroker;
use bkfwob_core::guard::{LIVE_ENV, live_gate};
use bkfwob_core::margin::MarginChange;
use bkfwob_core::state::StateDir;
use bkfwob_core::types::{
    Account, ClientOrderId, Fill, Instrument, Mode, Order, OrderRequest, OrderSpec, Position, Quote,
};
use jiff::Timestamp;

use crate::config::{BrokerKind, Config};
use crate::serve::RemoteBroker;

/// Every adapter this build has, behind one type, so the desk stays monomorphic.
pub enum AnyBroker {
    Fake(Box<FakeBroker>),
    /// Through a running `bkfwob serve`.
    Remote(Box<RemoteBroker>),
    #[cfg(feature = "ibkr")]
    Ibkr(Box<crate::ibkr::IbkrBroker>),
}

macro_rules! each {
    ($self:ident, $b:ident => $e:expr) => {
        match $self {
            AnyBroker::Fake($b) => $e,
            AnyBroker::Remote($b) => $e,
            #[cfg(feature = "ibkr")]
            AnyBroker::Ibkr($b) => $e,
        }
    };
}

impl Broker for AnyBroker {
    fn name(&self) -> &str {
        each!(self, b => b.name())
    }
    fn capabilities(&self) -> Capabilities {
        each!(self, b => b.capabilities())
    }
    fn account(&mut self) -> Result<Account, BrokerError> {
        each!(self, b => b.account())
    }
    fn positions(&mut self) -> Result<Vec<Position>, BrokerError> {
        each!(self, b => b.positions())
    }
    fn open_orders(&mut self) -> Result<Vec<Order>, BrokerError> {
        each!(self, b => b.open_orders())
    }
    fn find_order(&mut self, id: &ClientOrderId) -> Result<Option<Order>, BrokerError> {
        each!(self, b => b.find_order(id))
    }
    fn fills(&mut self, since: Timestamp) -> Result<Vec<Fill>, BrokerError> {
        each!(self, b => b.fills(since))
    }
    fn quote(&mut self, instrument: &Instrument) -> Result<Quote, BrokerError> {
        each!(self, b => b.quote(instrument))
    }
    fn contract(&mut self, instrument: &Instrument) -> Result<ContractTerms, BrokerError> {
        each!(self, b => b.contract(instrument))
    }
    fn option_chain(&mut self, query: &ChainQuery) -> Result<OptionChain, BrokerError> {
        each!(self, b => b.option_chain(query))
    }
    fn known_client_ids(&mut self) -> Result<Vec<ClientOrderId>, BrokerError> {
        each!(self, b => b.known_client_ids())
    }
    fn margin(&mut self, spec: &OrderSpec) -> Result<MarginChange, BrokerError> {
        each!(self, b => b.margin(spec))
    }
    fn place(&mut self, request: &OrderRequest) -> Result<Order, BrokerError> {
        each!(self, b => b.place(request))
    }
    fn modify(&mut self, id: &ClientOrderId, spec: &OrderSpec) -> Result<Order, BrokerError> {
        each!(self, b => b.modify(id, spec))
    }
    fn cancel(&mut self, id: &ClientOrderId) -> Result<(), BrokerError> {
        each!(self, b => b.cancel(id))
    }
    fn cancel_all(&mut self) -> Result<(), BrokerError> {
        each!(self, b => b.cancel_all())
    }
    fn next_event(&mut self, timeout: Duration) -> Result<Option<BrokerEvent>, BrokerError> {
        each!(self, b => b.next_event(timeout))
    }
}

/// What the command line selected, before anything is connected.
#[derive(Debug, Clone)]
pub struct Target {
    pub config: Config,
    pub kind: BrokerKind,
    pub mode: Mode,
    pub state_root: PathBuf,
    /// Report every client's orders, not only this connection's (`watch`).
    pub watch: bool,
    /// Connect with any free client id: the command neither places nor changes a single order, so
    /// it need not be the client that did, and must not fail because that id is taken.
    pub any_client_id: bool,
    /// Connect directly even while `bkfwob serve` runs: a client id was asked for by name.
    pub direct: bool,
}

impl Target {
    /// `kind` overrides the config's broker. `mode`, if given, must *agree* with the config: a
    /// `live` token confirms a live config, it cannot turn a paper config live (that takes the
    /// config file and the environment), and `paper` guards a script against a live config.
    pub fn resolve(
        config: Config,
        kind: Option<BrokerKind>,
        mode: Option<Mode>,
        state_flag: Option<&Path>,
    ) -> Result<Self> {
        let configured = config.broker.mode;
        if let Some(mode) = mode
            && mode != configured
        {
            bail!(
                "the `{mode}` token does not match the config, which says {configured}. The mode \
                 token only confirms the config; switching to live takes `mode = \"live\"` in \
                 the config and {LIVE_ENV}=1"
            );
        }
        let state_root = config.state_root(state_flag);
        Ok(Self {
            kind: kind.unwrap_or(config.broker.kind),
            mode: configured,
            state_root,
            watch: false,
            any_client_id: false,
            direct: false,
            config,
        })
    }

    pub fn scope(&self) -> String {
        format!("{}-{}", self.kind, self.mode)
    }

    pub fn state(&self) -> Result<StateDir> {
        StateDir::open(&self.state_root, &self.scope())
    }

    pub(crate) fn fake_path(&self) -> PathBuf {
        self.state_root.join(self.scope()).join("fake.json")
    }

    pub(crate) fn fake(&self) -> Result<FakeBroker> {
        let mut fake =
            FakeBroker::load_or_new(&self.fake_path(), clock::system(), self.config.fake.cash)?;
        if self.mode == Mode::Live {
            fake.set_mode(Mode::Live, "FAKE-LIVE");
        }
        fake.set_account_type(self.config.broker.account_type);
        Ok(fake)
    }

    /// Connects, through `bkfwob serve` when it runs, and returns a desk whose account has been checked against the mode.
    pub fn open(&self) -> Result<Session> {
        live_gate(self.mode, std::env::var(LIVE_ENV).ok().as_deref())
            .map_err(anyhow::Error::msg)?;
        let state = self.state()?;
        let clock = clock::system();
        let served = if self.direct {
            None
        } else {
            RemoteBroker::find(self)?
        };
        let broker = match (served, self.kind) {
            (Some(remote), _) => AnyBroker::Remote(Box::new(remote)),
            (None, BrokerKind::Fake) => AnyBroker::Fake(Box::new(self.fake()?)),
            #[cfg(feature = "ibkr")]
            (None, BrokerKind::Ibkr) => {
                AnyBroker::Ibkr(Box::new(crate::ibkr::IbkrBroker::connect(
                    &self.config.ibkr,
                    self.mode,
                    self.watch,
                    self.any_client_id,
                )?))
            }
            #[cfg(not(feature = "ibkr"))]
            (None, BrokerKind::Ibkr) => bail!("this build has no ibkr adapter (feature `ibkr`)"),
            (None, BrokerKind::Alpaca) => bail!("the alpaca adapter is not built yet"),
        };
        let mut desk = Desk::open(broker, state, self.config.limits.clone(), clock)?
            .with_account_type(self.config.broker.account_type);
        let account = desk
            .verify_mode(self.mode)
            .with_context(|| format!("connecting to {}", self.kind))?;
        Ok(Session {
            desk,
            account,
            fake_path: (self.kind == BrokerKind::Fake).then(|| self.fake_path()),
        })
    }
}

pub struct Session {
    pub desk: Desk<AnyBroker>,
    pub account: Account,
    fake_path: Option<PathBuf>,
}

impl Session {
    pub fn is_served(&self) -> bool {
        matches!(self.desk.broker(), AnyBroker::Remote(_))
    }

    /// Journals whatever the broker queued during the command, and persists the fake.
    pub fn close(mut self) -> Result<()> {
        self.desk.drain()?;
        self.save()
    }

    pub fn save(&self) -> Result<()> {
        if let (Some(path), AnyBroker::Fake(fake)) = (&self.fake_path, self.desk.broker()) {
            fake.save(path)?;
        }
        Ok(())
    }
}
