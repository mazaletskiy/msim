# msim — Pump.fun launch-sniper simulator

`msim` replays real Pump.fun bonding-curve trade tapes with **our** buy inserted at a chosen place and computes the
net result of each round by the curve formula. No real transactions are sent. It runs in five modes:

| Mode | What it does | Needs RPC |
|---|---|---|
| `live` (default) | paper trading on launches in real time (RPC WebSocket) | yes |
| `backtest` | replays saved tapes for a period | no (with `--fetch`, downloads first) |
| `fetch` | downloads launches, creator funders and trade tapes for a period | yes |
| `relive` | re-simulates a saved live journal on fresh tapes (tapes are cached, so the run becomes reproducible) | only for tapes not on disk |
| `teams` | builds the team (creator) list from tapes with an out-of-sample check | no |

This README is the technical manual: how to build, run, configure and verify the simulator; every table and field
is explained below. **Step-by-step guide with examples and sample output:
[`docs/USAGE.md`](docs/USAGE.md).**

---

## 1. Build

Requirements: Rust 1.80+ (`rustup`), a C toolchain, OpenSSL/native-tls (macOS and most Linux distributions have it).
Python 3.10+ (standard library only) for the verification scripts.

```bash
git clone https://github.com/mazaletskiy/msim.git
cd msim/msim
cargo build --release          # → msim/target/release/msim
cargo test --release --lib     # curve, exits, horizon, Mayhem shift, create-log parsing
cargo test --release --bin msim  # entry policy, drop / fail-sigs switches
```

All paths in the tool are relative to the repository root (the parent of the crate directory `msim/`);
data lives in `data/g2/`. Run the binary from `msim/` (configs are referenced as `configs/…`).

### RPC: Helius key or any RPC URL

Modes that touch the chain need a Solana RPC. Either give a [Helius](https://helius.dev) key or point to any RPC node by URL —
**only** via the environment or the command line, never in files:

```bash
export HELIUS_API_KEY=...                              # Helius; never write it into files or commit it
# or any Solana RPC node instead of a Helius key:
export RPC_URL=https://api.mainnet-beta.solana.com     # same as --rpc-url URL
export WS_URL=wss://api.mainnet-beta.solana.com        # optional; same as --ws-url URL (default: RPC URL with https → wss)
export SSL_CERT_FILE=/etc/ssl/cert.pem                 # macOS, if the WebSocket complains about certificates
```

Resolution order: `--rpc-url` → `RPC_URL` → Helius via `HELIUS_API_KEY`; the WebSocket: `--ws-url` → `WS_URL` → derived
from the RPC URL (`https://` → `wss://`, `http://` → `ws://`).

| | Helius (or `RPC_GTFA=1`) | Any other RPC |
|---|---|---|
| Tapes (`--rpc-tape`, `relive`, backtest `--fetch` of a mint) | one `getTransactionsForAddress` call per 100 txs | `getSignaturesForAddress` pages + one `getTransaction` per signature (slower, more requests) |
| In-block position (`transactionIndex`) | exact | order of the token's signatures inside the slot — same trade order, not the absolute block index |
| `--mode fetch` (history of the mint authority for past days) | works | not practical (too many signature pages) — use Helius or a node with `getTransactionsForAddress` |
| `live` WebSocket (`logsSubscribe`) | yes | yes, if the node serves WebSockets |

Set `RPC_GTFA=1` when your non-Helius node supports `getTransactionsForAddress`. A URL passed with `--rpc-url` is visible in
the process list; prefer `RPC_URL` if it contains a key. Error messages never print the URL.

### Data layout

```
data/g2/
  launches.jsonl            launches with dev buy, creator, platform, source (control = random sample)
  fetched/                  launches.jsonl, funders.jsonl, windows.jsonl written by --mode fetch
  tapes/<mint>.json.gz      one line: {mint, source, create{…, mayhem}, trades[…], complete}
  mayhem.jsonl              Mayhem flag from creation transactions for tapes fetched before the flag existed
  creator_funders.jsonl     first funder of creator wallets
  creators/                 creator / event-creator maps
  watchlist*.csv            team lists (NOT in the repository, delivered separately): type (creator | funder | serial),
                            address, …, creator_wallets — 10 columns
  econ_model.json           k-position weights used by the latency table
  live/live_<ts>.jsonl      live journals
  policy/                   team list trained on October (watchlist_D_train_to_2026-11-01.csv, delivered separately)
```

Tapes are not stored in the repository (≈100 MB); download them with `--mode fetch` (section 3.3).

Team lists are not stored in the repository either: they are delivered separately. Put them into `data/g2/`
under the names used in the examples (`watchlist.csv`, `watchlist_2026-11-28.csv`, `watchlist_2026-12-03.csv`,
`policy/watchlist_D_train_to_2026-11-01.csv`). Without a list (a missing path or `--watchlist /dev/null`) the list is
empty: no team entries, every entry goes by the signal. `--mode teams` builds a new list from the data.

---

## 2. The model in one page

A **tape** is every trade of one token in execution order for 40 slots after creation: buy/sell, SOL into or out of
the curve, tokens, curve reserves after the trade (from the Pump.fun `TradeEvent`).

1. The curve is a constant product of virtual reserves: `x · y = K` (x — SOL, y — tokens).
2. **Entry position k** — the number of other trades of this token executed between the creator's transaction and
   our buy. We insert our buy right after trade `tx_k`, in its slot; the starting state is the actual reserves after `tx_k`.
3. Our buy puts `size × (1 − f_buy)` SOL into the curve and each sell returns `out × (1 − f_sell)`. Both fees
   (Pump.fun + creator, at least 1.25%) come from the tape: `f_buy` is the highest fee of its buys, `f_sell` the highest
   fee of its trades after the creation slot. Since early December 2026 some tokens charge 1.95% + creator fee
   (instead of 0.95% + creator fee) on buys in the creation slot only, so the two sides can differ by 1%.
   Checked against a live wallet (29 round trips, 0.05 SOL, actual position, size and sell slot): the simulated
   curve result matched the on-chain one within 0.000026 SOL per trip.
4. Other trades after us are replayed by the formula: buys by their SOL amount (they get fewer tokens because we
   raised the price), sells by their token amount.
5. **Mayhem tokens.** In Mayhem mode the Mayhem program (`MAyhSm…`) trades the token itself; its trades execute by
   the formula, after which the program shifts the virtual SOL reserve (virtual − real SOL ≠ 30 SOL). The shift is
   carried from the tape onto our curve unchanged (assumed independent of our buy).
6. **Exit**: sell everything by the exit rule (section 4.3).
7. **Net** = proceeds − size − entry fee (`--entry-fee` + `--entry-tx-fee`) − 0.000105 SOL per sell −
   simulation correction `--realization + --realization-per-sol × size` (calibrated on real G2 trades).
8. If the exit is not observed inside the tape (horizon ended), the round is **not counted** — no sale at the last price.

**Entry policy** (keys `P|…` and `k2t|…` in the output grid):

```
skip if dev buy < --dev-min, created via the Pump.fun website, or (--no-mayhem) created in Mayhem mode
team  := creator / signer / their first funder is in the watchlist
branch k2t (team):    enter at k2 if tx_2 is in the creation slot (+ --slot-window)
branch P   (signal):  first k in 2..--max-k with tx_k in the creation slot (+ --slot-window)
                      and ahead/k ≥ --signal-sol, ahead = Σ buy SOL − Σ sell SOL of t1..tk
atomic tx: no position between trades of one transaction (multi-wallet buy); k2t then skips, P takes the first k after it
filter Ф8 (--max-t2-idx N, both branches): t2 in the creation slot and at most N block transactions after the
                      creation transaction; without the creation index (live without --rpc-tape-all) no entry
```

**Scenario switches** (change step 4 only, for `P|`, `k2t|` and the `k…` grid):
`--drop-same-slot-buys` — all other buys in the slot of `tx_k` after ours fail (worst case);
`--fail-sigs file` — only the listed buys fail (a text file, one transaction signature per line).

---

## 3. Usage

### 3.1 Backtest (no RPC)

```bash
cd msim
./target/release/msim --mode backtest --config configs/all_candidates.conf \
  --from 2026-11-28 --to 2026-12-03 --watchlist data/g2/watchlist_2026-11-28.csv \
  --no-mayhem --summary-out ../data/g2/policy/policy_week.json --out ../week.jsonl
```

The watchlist must be built only on data **before** `--from`, otherwise the backtest looks ahead.

### 3.2 Live paper trading

```bash
HELIUS_API_KEY=... ./target/release/msim --config configs/all_candidates.conf --rpc-tape-all --minutes 60 --no-mayhem
# same with any RPC node instead of a Helius key:
./target/release/msim --rpc-url https://api.mainnet-beta.solana.com --config configs/all_candidates.conf --rpc-tape-all --minutes 60 --no-mayhem
```

Per caught token the console prints `◉ caught` (creation), `≈ by socket` (quick estimate) and `▶ exact`
(after the RPC tape), plus a running table; the journal goes to `data/g2/live/live_<ts>.jsonl`.

### 3.3 Fetch a period

```bash
HELIUS_API_KEY=... ./target/release/msim --mode fetch --from 2026-12-04 --to 2026-12-11 --windows 80 --max-calls 5000
# or download and compute in one go:
HELIUS_API_KEY=... ./target/release/msim --mode backtest --fetch --from … --to … --config configs/all_candidates.conf
```

### 3.4 Re-simulate a live journal

```bash
HELIUS_API_KEY=... ./target/release/msim --mode relive --live-file ../data/g2/live/live_<ts>.jsonl --minutes 30 \
  --config configs/all_candidates.conf --sizes 3 --exit time:1 --summary-out ../relive.json
```

### 3.5 Build the team list

```bash
./target/release/msim --mode teams --config configs/best_5sol_t1.conf \
  --train-from 2026-10-29 --train-to 2026-11-21 --test-from 2026-11-21 --test-to 2026-11-28 \
  --rule D --list-out data/g2/watchlist_new.csv
```

### 3.6 Config files

`--config file` reads one `--key value` (or bare flag) per line, `#` starts a comment; command-line flags win.
`configs/policy_example.conf` is an annotated copy of the policy (every key explained, with the live / backtest / relive
commands). `configs/all_candidates.conf` is the working policy configuration:

```
--dev-min 0.5
--positions 2,3,4,5
--sizes 3
--exit time:1
--signal-sol 0.5
--max-k 5
--slot-window 0
--entry-fee 0.0006
```

---

## 4. Reference

### 4.1 Flags

| Flag | Default | Meaning |
|---|---|---|
| `--mode live\|backtest\|fetch\|relive\|teams` | `live` | run mode |
| `--config file` | — | read flags from a file |
| **Period / sample** | | |
| `--from YYYY-MM-DD`, `--to YYYY-MM-DD` | whole data | backtest / fetch range (`--to` exclusive, UTC) |
| `--sample control\|all` | `control` | backtest: random launches only; `all` adds G2 tokens (biased up) |
| `--watchlist path` | `data/g2/watchlist.csv` | team list |
| `--team-only` | off | only watchlist teams |
| `--dev-min SOL` | 0.5 | minimal creator buy |
| `--no-mayhem` | off | skip tokens created in Mayhem mode |
| **Entry policy** | | |
| `--signal-sol SOL` | 0.5 | demand signal: SOL per other trade ahead of us |
| `--max-k N` | 5 | farthest position for the signal branch |
| `--slot-window N` | 0 | `tx_k` must be within creation slot + N (1000 = no limit) |
| `--max-t2-idx N` | off | filter Ф8: t2 in the creation slot, ≤ N block transactions after creation (ТЗ: 14); live needs `--rpc-tape-all` |
| **Grid / positions** | | |
| `--positions 0,1,2` | 0…6 | positions k for the `k{k}|size|exit` grid |
| `--sizes 3,5` | 3,5 | entry sizes, SOL |
| `--exit "time:1;time:2@5"` | `time:3` | exit rules, `;`-separated (4.3) |
| `--deltas 1,3,10,…` | 1,3,10,20,40,60,100,150,300 | "place in block" table: +Δ transactions after the creator tx |
| `--latencies 0,10,20,…` | 0,10,20,50,100,200 | latency table, ms (assumes 1.5 tx/ms) |
| `--entry-delta N` | — | main entry exactly at create index + N (requires exact index) |
| `--latency-ms N` | — | main entry by latency |
| **Costs** | | |
| `--entry-fee SOL` | 0.0006 | priority fee / Jito tip for the entry |
| `--entry-tx-fee SOL` | 0.0001 | network fee of the entry tx |
| `--create-slot-fee F` | 0 (from tape) | Pump.fun + creator fee on our buy in the creation slot, fraction. Since 2026-12-04 the Block0 fee applies: `0.0225` (1.95% + 0.30%). Use it on archive tapes recorded before the change |
| `--other-limits file` | off | others' price limits: buys in our slot fail if our buy worsens their fill beyond their tolerance (`msim/configs/buy_limit_tolerance.txt`; `--limit-draws 20`, `--limit-slots 0`) — docs/USAGE.md, section 7 |
| `--realization SOL` | 0.012 | simulation correction, fixed part (calibrated on 1–5 SOL; use 0 for entries ≤ 0.1 SOL — docs/USAGE.md, section 6) |
| `--realization-per-sol x` | 0.018 | simulation correction per SOL of entry |
| **Scenarios** | | |
| `--drop-same-slot-buys` | off | other buys in `tx_k`'s slot after ours fail |
| `--fail-sigs file` | — | only listed signatures fail |
| **Tapes / RPC** | | |
| `--rpc-url URL` | `RPC_URL`, else Helius | HTTP URL of any Solana RPC instead of a Helius key |
| `--ws-url URL` | `WS_URL`, else from the RPC URL | WebSocket for live |
| `--tape-slots N` | 40 | slots to follow a launch |
| `--tape-max-txs N` | 6000 | max transactions per tape; truncated tapes are horizon-limited |
| `--rpc-tape` | off | live: exact RPC tape for team launches |
| `--rpc-tape-all` | off | live: exact RPC tape for every candidate |
| `--fetch` | off | backtest: download the period first |
| `--windows N`, `--window-slots N` | 40, 150 | fetch: random windows and their length |
| `--max-calls N` | 3000 | fetch: RPC request budget |
| **Live / relive** | | |
| `--minutes N` | 10 | live duration; relive: duration of the journal (for the pace) |
| `--feed-deltas 1,20,…` | 1,20,40,100 | live: block places printed per token |
| `--live-file path` | — | relive: journal to re-simulate |
| **Output** | | |
| `--out file.jsonl` | — | one JSON record per launch (4.4) |
| `--summary-out file.json` | — | all tables as JSON |
| `--pace 771,1548` | observed | trades per day for the Monte-Carlo income forecast |
| `--earnings-out f.jsonl --label X` | — | append income summary lines |
| **Teams mode** | | |
| `--train-from/--train-to/--test-from/--test-to` | — | training and out-of-sample windows |
| `--rule D\|A\|E` | D | team selection rule |
| `--shrink x`, `--min-mean x`, `--min-n N` | 5, 0.05, 3 | rule parameters |
| `--teams-source all\|control\|live` | all | where team statistics come from |
| `--list-out file.csv` | `data/g2/watchlist_teams.csv` | output list |
| `--apply` | off | replace `watchlist.csv` if the out-of-sample check passes |

### 4.2 Positions and slots

* `k` — other trades of this token (buys and sells) executed between the creator's transaction and ours.
* `Δ` — offset among **all** transactions of the block: our index = create index + Δ.
* Slot duration follows the date of the trade (Solana went 400 → 350 → 300 → 250 → 200 ms; 200 ms since 9 Oct 2026).

### 4.3 Exit rules

| Rule | Meaning |
|---|---|
| `time:N` | sell everything after all trades of slot `entry + N` (`time:1` — one full slot after the entry slot) |
| `time:N@P` | sell in slot `entry + N` after P other trades of the token (or at the slot end if fewer) |
| `ladder:wait,frac,pullback,gap,stop,deadline` | after `wait` slots sell `frac` of the rest on a `pullback` from the peak, at most every `gap` slots; all on a `stop` drawdown below entry or at `deadline` |
| `trail:wait,trail,deadline` | everything on a `trail` pullback from the peak after `wait` slots, or at `deadline` |
| `g2:tp,tp_frac,tp_wait,hold,frac,gap,pullback,deadline[,rest]` | once within `tp_wait` slots sell `tp_frac` at `tp` above entry; from `hold` sell `frac` of the rest on a `pullback` from the peak at most every `gap` slots (`frac` = 1: everything at `hold`; negative `pullback`: a step every `gap` slots by time); everything when ≤ `rest` of the bought tokens is left or at `deadline`. Sub-strategy hold k2/k3: timer `g2:0.05,0.3,1,10,1,8,0,185`, ladder `g2:0.05,0.3,1,10,0.3,8,-1,185,0.15` |

### 4.4 Output records (`--out`)

One line per launch: `mint, creator, team, time, dev, mayhem, mayhem_src, create_index, create_jito, trades,
funder_*, grid, weighted`. `grid` keys are `<kind>|<size>|<exit>`:

| Key | Content |
|---|---|
| `k{k}|3|time:1` | entry at position k: `net, sol_before, flow, be_flow, exit_slot_offset, sells, dslot, didx, next_*` |
| `P|3|time:1` | policy, signal branch: `net, k, ahead_sol, flow, be_flow` |
| `k2t|3|time:1` | policy, team branch (k2): `net, k, flow, be_flow` |
| `D{Δ}|…`, `L{ms}|…`, `N{j}|…` | block-place, latency and "next trade" tables |

`net` is SOL per round after all costs and the correction; `flow` is net SOL others put into the curve between our
buy and our sale; `be_flow` is the flow needed to break even.

### 4.5 Console tables

At the end of every mode: **single trade** (mean, 90% bootstrap interval clustered by team, win rate, p10/median/p90),
**possible income** (Monte-Carlo, 4 000 months), **positions on the curve**, **place in block**, **policy**.
Marks: `✓` tapes coverage ≥ 95%, n ≥ 30, ≥ 10 teams and lower 90% bound > 0; `?` mean > 0 but not proven; `✗` loss.

---

## 5. Verification

| Check | Command | What it shows |
|---|---|---|
| Unit tests | `cargo test --release --lib && cargo test --release --bin msim` | formulas, exits, horizon, Mayhem shift, policy branches, scenario switches |

Results of the 3 Dec 2026 verification: all unit tests pass; an independent re-computation of the same policy
trades matched msim to 1e-14 SOL (Nov 1–28 and Nov 28 – Dec 3, three scenarios, exits after 1 and 2 slots); trade
amounts follow the formula from the previous state for 99.99% of normal trades and 100% of Mayhem trades.

---

## 6. Rules

* The API key (or an RPC URL with a key in it) lives only in `HELIUS_API_KEY` / `RPC_URL`; never in files, configs or commits.
* Tapes and journals are data, not code — keep them out of git.
