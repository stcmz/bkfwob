# bkfwob

Broker integration layer for the fwob toolchain. [mdfwob](https://github.com/stcmz/mdfwob) owns
market data, [qtfwob](https://github.com/stcmz/qtfwob) owns research and backtesting; bkfwob owns
the account: positions, orders, fills, and the guardrails around sending them.

It trades stocks, options, futures and forex through Interactive Brokers, tested against a paper
account, and has a built-in `fake` broker for trying things out.

## What happens when you send an order

Every order goes through one path, the desk:

1. **Guardrails.** The kill switch, what the broker supports, then the limits: per-order, daily
   and position notional; open orders; orders per minute; symbol lists; a collar on limit prices
   that are far through the market; a fresh quote for market orders; and no sell larger than the
   position, counting sells already working. A refusal is journaled and nothing is sent (exit 3).
2. **Write-ahead.** The order gets a client id (`bk-YYYYMMDD-NNNN`) and is journaled to disk
   *before* the broker sees it.
3. **Classified outcome.** A rejection is final. A lost reply leaves the order `unknown`: it is
   never re-sent, and `bkfwob reconcile` looks it up by client id (exit 4).

`bkfwob reconcile` also checks positions against the fills since the last check. A position that
moved with no fill to explain it halts trading until a person looks.

## CLI

Tokens, not flags, in any order, case-sensitive: symbols are upper case and every keyword is
lower case.

```text
bkfwob status                              connection, mode, halt, today's usage
bkfwob account | positions | quote AAPL
bkfwob contract ES.202703                  exchange, multiplier, tick, hours, last trading day
bkfwob chain AAPL [2027-01-15] [strikes:180..220]    expiries, or quotes and greeks
bkfwob buy AAPL 10 lmt:185.50 gtc          mkt | lmt:P | stp:P | stp-lmt:S,L | trail:A | trail:P%
bkfwob sell AAPL usd:2000 preview          show the guardrail verdict, send nothing
bkfwob orders [open|done|all] [AAPL] [2026-10-01..]
bkfwob fills [AAPL] [START..END]
bkfwob modify bk-20261005-0007 lmt:184.90
bkfwob cancel ID... | all [SYMBOL...]
bkfwob flatten AAPL | all                  cancel, then close at market; works while halted
bkfwob reconcile
bkfwob watch [orders|fills|account]        live events; runs beside the other commands
bkfwob halt [REASON...] | resume           kill switch for every bkfwob process
```

Common tokens: a broker (`ibkr`, `fake`), a mode (`paper`, `live`), a format (`table`, `csv`,
`md`, `jsonl`), and an optional `CONFIG.toml` as the first argument. Orders default to `day`
and regular hours (`rth`); extended hours must be asked for with `eth`.

## Options, futures and forex

| Kind | Symbol | Quantity |
|---|---|---|
| Stock | `AAPL`, `BRK.B` | shares |
| Option | `AAPL270115C00200000`: root, expiry YYMMDD, `C` or `P`, strike x 1000 | contracts |
| Future | `ES.202703` (contract month) or `ES.20270319` (last trading day); `@CME` picks an exchange | contracts |
| Forex | `EUR.USD` | units of the first currency |

The root of a future is its trading class: `6E`, not `EUR`; `SIL` for the small silver contract. A
month is looked up once and the order, the position and the journal then carry the exact date.
A contract's own hours, tick and multiplier apply; an order's value is price x quantity x
multiplier in the account's currency.

Each kind has its own limits (`[limits.option]`, `[limits.future]`, `[limits.forex]`), and:

- **Options** take limit orders only, within 20% of the middle of bid and ask. A sale must close a
  holding or be a call covered by shares, and shares covering a sold call cannot be sold from under
  it. `allow_naked_options` lifts that, valuing a naked sale at its strike.
- **Futures** are off until their caps are set: one ES is worth 50 times its price.
- Nothing is opened on a contract's last trading day, and `positions` notes what expires within two
  days. A position that leaves the account by expiring is not treated as a mismatch.
- `flatten` closes futures and forex at any hour they trade; stocks and options wait for regular
  hours.

Combos and futures options are not supported.

## MCP

`bkfwob mcp` serves the account to an LLM agent over stdio:

```json
{ "mcpServers": { "bkfwob": { "command": "bkfwob", "args": ["mcp"] } } }
```

Read tools (`status`, `limits`, `account`, `positions`, `orders`, `fills`, `quote`, `contract`,
`option_chain`) and write
tools (`preview_order`, `place_order`, `modify_order`, `cancel_order`, `cancel_all`, `halt`),
all prefixed `bkfwob_`. Orders are previewed first: a preview that passes the guardrails returns
a single-use token, valid 60 seconds, and `place_order` takes only that token, so the agent
places exactly what it looked at. Refusals come back structured, with the same stable codes as
the CLI. The broker and mode are fixed when the server starts; no tool can reach a live account,
and a live account needs `[mcp] allow_live = true` as well as the usual two keys. An agent can
halt trading but not resume it. `--read-only` removes the write tools from the listing.

## Paper and live

Paper is the default. Live takes two keys: `mode = "live"` in the config **and** `BKFWOB_LIVE=1`
in the environment; the account the broker reports must also actually be live. The `live`
token on a command line only *confirms* a live config; it cannot switch one on. Live orders,
flattening and resuming ask for confirmation unless `--yes`.

## Configuration

See [`config.example.toml`](config.example.toml). Looked up as: a `.toml` first argument, else
`BKFWOB_CONFIG`, else `~/.bkfwob/config.toml`, else defaults (IBKR paper). Unknown keys are
errors. State (journals, the id sequence, the `HALT` file) lives in `BKFWOB_STATE` or
`~/.bkfwob`.

## Layout

- `crates/bkfwob-core`: broker-neutral types, the `Broker` trait, order lifecycle, guardrails,
  write-ahead journal, reconciliation, and a scriptable fake broker. No network code.
- `crates/bkfwob`: the CLI and broker adapters (`ibkr`, on by default) and the MCP server
  (`mcp`, on by default).

## IBKR

Talks to IB Gateway or TWS (Gateway ports 4002 paper / 4001 live by default; client id 17, kept
stable because IB only lets the placing client change an order). Our client order id rides in
IB's `orderRef`, which is how an order of unknown fate is found again. Paper or live is read
from the account id (`DU…` or `DF…` is paper), never from the port. Market orders outside regular hours,
notional quantities and fractional shares are refused up front. Quotes carry the last trade's
time, so on a closed market a market order is refused as stale.

IB allows one connection per client id, so `watch` connects with its own, `master_client_id` (18 by
default). Set the same number as "Master API client ID" in Gateway/TWS (Configure > API > Settings);
without that IB does not send it the orders other client ids place. Commands that only read, a
`preview`, and `halt` take a random free id (1000-9999), so they work while `bkfwob mcp` or another
command holds 17.

The opt-in paper suite: `BKFWOB_IBKR_PAPER=1 cargo test -p bkfwob --test ibkr_paper --
--ignored --test-threads=1`.

## Development

CI (`.github/workflows/ci.yml`) runs rustfmt, clippy, a build with the optional `ibkr` and `mcp`
features off, the tests on Linux (a release tests every platform), and a check on Rust 1.88, the
minimum supported version. Enable the rustfmt pre-commit hook per clone with
`git config core.hooksPath .githooks`.

## Release

From a clean `main` branch that exactly matches `origin/main`, bump, validate,
commit, tag, and push a release with:

```powershell
.\scripts\release.ps1 patch
```

The accepted levels are `major`, `minor`, and `patch`. The script updates
`Cargo.toml` (and the `bkfwob-core` requirement in `crates/bkfwob/Cargo.toml`) and
`Cargo.lock`, runs formatting, clippy, tests, and the release build, then atomically pushes
the release commit and annotated `vX.Y.Z` tag. The tag triggers
`.github/workflows/release.yml`: it validates the tag against the package version, tests and builds
Linux, Windows and macOS (Intel and Apple Silicon) archives with SHA-256 checksums, publishes
`bkfwob-core` then `bkfwob` to crates.io, and creates the GitHub release.

## License

Apache-2.0
