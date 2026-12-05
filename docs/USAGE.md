# msim — how to use it

Step-by-step guide: build, modes, flags, which run checks which number of the spec, and how to read the output.
The full flag reference is in [`README.md`](../README.md). msim replays real Pump.fun trade tapes with our buy
inserted at a chosen place and computes the result by the bonding-curve formula. It never sends real transactions.

## 1. Build and data

```bash
git clone git@github.com:mazaletskiy/msim.git && cd msim/msim
cargo build --release                                           # → ./target/release/msim
cargo test --release --lib && cargo test --release --bin msim   # curve formulas, exits, horizon, Mayhem, policy branches, switches
mkdir -p ../runs                                                # folder for run results
```

- Run `msim` from `msim/msim` (configs are in `configs/…`).
- Team lists are **not in the repository**: they are delivered separately; put them into `data/g2/` under the names
  used below. A missing list is an empty list (no team entries, all entries by signal).
- `--watchlist` and `--fail-sigs` paths are **relative to the repository root** (`data/g2/…`); `--out`, `--summary-out`
  and `--live-file` are **relative to the current folder** (hence `../runs/…`).
- Modes that touch the chain (`fetch`, live, `relive`) need RPC: `export HELIUS_API_KEY=…` or `export RPC_URL=https://…`
  (any Solana node; `WS_URL` for live mode). Keep the key in the environment only — never in files, configs or commits.
- Tapes are not in the repository (≈ 100 MB): download them with `--mode fetch` for the period first. Downloading past
  days is practical only via Helius or a node with `getTransactionsForAddress` (`RPC_GTFA=1`).

```bash
HELIUS_API_KEY=… ./target/release/msim --mode fetch --from 2026-10-01 --to 2026-12-04 --windows 80 --max-calls 5000
```

## 2. Modes

| Mode | What it does | RPC |
|---|---|---|
| `--mode backtest` | replays downloaded tapes for `--from … --to …` (`--to` excluded, UTC) | no |
| `--mode fetch` | downloads launches, creator funders and tapes of random slot windows | yes |
| no `--mode` (live) | paper trading in real time: catches creations over WebSocket, decides by the policy, writes a journal | yes |
| `--mode relive` | re-simulates a saved live journal on freshly downloaded tapes — the run becomes reproducible | for tapes not on disk |
| `--mode teams` | builds the team list by rule D with a check on the next window | no |

## 3. Flags

The working policy is `configs/all_candidates.conf` (`--dev-min 0.5 --positions 2,3,4,5 --sizes 3 --exit time:1
--signal-sol 0.5 --max-k 5 --slot-window 0 --entry-fee 0.0006`); always add `--no-mayhem`. A flag on the command line
overrides the config — that is how scenarios are set.

**Annotated example:** `configs/policy_example.conf` — the same policy (plus `--no-mayhem`), every key with a comment,
and the live / backtest / relive commands at the top. It also sets `--create-slot-fee 0.0225` (Block0) and
`--max-t2-idx 14` (Ф8): November 184 trades +0.394 SOL per trade, week 28.11–03.12 607 trades +0.476
(without Ф8: 224 / +0.315 and 704 / +0.399). Our buy is never placed inside one transaction: when t2 and the next
buys are one multi-wallet transaction, k2 does not exist and the signal branch enters after the whole transaction (k3–k5).

| Flag | Policy value | What it changes |
|---|---|---|
| `--config file` | `configs/all_candidates.conf` | reads flags from a file (one per line, `#` comments) |
| `--from`, `--to` | test window | backtest or download period |
| `--watchlist path` | list built **before** `--from` | team list; branch "team → k2". A missing path (`/dev/null`) is an empty list: all entries by signal |
| `--dev-min SOL` | 0.5 | minimum creator buy |
| `--no-mayhem` | on | skip tokens in Mayhem mode |
| `--signal-sol SOL` | 0.5 | demand signal: ahead / k ≥ this value |
| `--max-k N` | 5 | furthest position of the signal branch |
| `--slot-window N` | 0 | tx_k no later than creation slot + N; 1000 = no limit |
| `--max-t2-idx N` | 14 | filter Ф8: t2 in the creation slot and ≤ N block transactions after the creation transaction (teams too). Needs the creation index: archive tapes have it, live needs `--rpc-tape-all` |
| `--sizes 3,5` | 3 | entry size, SOL |
| `--exit "rules"` | `time:1` | `time:N` — after all trades of slot "entry + N"; `time:N@P` — in slot "entry + N" after P other trades (`@999` = end of slot). Several rules separated by `;` |
| `--positions 2,3` | 2,3,4,5 | positions for the `k…` grid (fixed-k entry without the policy) |
| `--drop-same-slot-buys` | scenario | every other buy in the slot of tx_k after ours fails (worst case) |
| `--fail-sigs file` | scenario | only the listed buys fail: a text file, one transaction signature per line |
| `--entry-fee`, `--entry-tx-fee` | 0.0006, 0.0001 | entry and network fee, SOL |
| `--create-slot-fee` | 0 (from tape) | fee on our creation-slot buy; `0.0225` = Block0 fee in force since 2026-12-04 |
| `--other-limits file`, `--limit-draws N`, `--limit-slots N` | off, 20, 0 | others' price limits: other buys sent before ours landed fail if our buy worsened their fill beyond their tolerance (distribution of real limits, `msim/configs/buy_limit_tolerance.txt`); mean over N draws; `--limit-slots 1` also applies them to the next slot (strict scenario). Section 7 |
| `--realization`, `--realization-per-sol` | 0.012, 0.018 | simulation haircut: 0.012 + 0.018 × S. Calibrated on 1–5 SOL entries; for small entries (≤ 0.1 SOL) use `--realization 0`, see section 6 |
| `--sample control` or `all` | control | `all` adds G2 tokens — biased upwards, do not use for the policy |
| `--out file.jsonl` | — | one line per launch with the `grid` of results (section 5) |
| `--summary-out file.json` | — | all run tables as JSON |
| `--minutes N`, `--rpc-tape-all` | 60 | live mode: duration; exact tape from RPC for every candidate |

## 4. Which run checks which number

All commands run from `msim/msim` in bash or zsh. `B` is the common backtest prefix; `NOV` and `WEEK` are the test
windows with their team lists:

```bash
B() { ./target/release/msim --mode backtest --config configs/all_candidates.conf --no-mayhem "$@"; }
NOV=(--from 2026-11-01 --to 2026-11-28 --watchlist data/g2/policy/watchlist_D_train_to_2026-11-01.csv)   # list built on October
WEEK=(--from 2026-11-28 --to 2026-12-03 --watchlist data/g2/watchlist_2026-11-28.csv)                    # list built before 28 Nov
```

**1. Out-of-sample policy result.** Console block `=== ENTRY POLICY`, line `WHOLE POLICY`:
trades, mean [90%], share of launches, positions.

```bash
B "${NOV[@]}"  --summary-out ../runs/policy_nov.json
B "${WEEK[@]}" --summary-out ../runs/policy_week.json
```

**2. Sensitivity to signal and slot.**

```bash
for s in 0 0.5 1.0 1.5; do for sw in 0 1000; do
  B "${WEEK[@]}" --signal-sol $s --slot-window $sw --summary-out ../runs/sens_week_s${s}_w${sw}.json
done; done          # same with NOV
```

**3. Parameter choice on October only.** Empty team list: all entries by signal.

```bash
for s in 0 0.5 1.0 1.5; do for sw in 0 1000; do
  B --from 2026-10-01 --to 2026-11-01 --watchlist /dev/null --signal-sol $s --slot-window $sw --summary-out ../runs/oct_s${s}_w${sw}.json
done; done
```

**4. Exits and failing buys.** Four exit rules in one run, plus the worst case where every other buy in our slot fails.
Results per rule are in the console and in `grid` (section 5).

```bash
X="time:1;time:2@2;time:2@5;time:2@999"
B "${NOV[@]}"  --exit "$X" --out ../runs/nov.jsonl;  B "${NOV[@]}"  --exit "$X" --drop-same-slot-buys --out ../runs/nov_drop.jsonl
B "${WEEK[@]}" --exit "$X" --out ../runs/week.jsonl; B "${WEEK[@]}" --exit "$X" --drop-same-slot-buys --out ../runs/week_drop.jsonl
B "${WEEK[@]}" --fail-sigs ../runs/fail_sigs.txt --out ../runs/week_lim.jsonl   # only the listed buys fail (one signature per line)
```

**5. Checking the simulator itself.** Unit tests from section 1; for the Mayhem shift, the same runs without `--no-mayhem`:

```bash
./target/release/msim --mode backtest --config configs/all_candidates.conf "${WEEK[@]}" --summary-out ../runs/week_with_mayhem.json
```

**6. A new week — first check of the frozen policy.** The team list is built on data before 3 Dec, the window is after.

```bash
HELIUS_API_KEY=… ./target/release/msim --mode fetch --from 2026-12-04 --to 2026-12-11 --windows 80 --max-calls 5000
B --from 2026-12-04 --to 2026-12-11 --watchlist data/g2/watchlist_2026-12-03.csv --summary-out ../runs/policy_dec.json
```

**7. Weekly team list.** Training — 30 days before the window, check — the next week; `--apply` replaces
`watchlist.csv` only if the check passes. `--mode teams` always scores k2, 3 SOL, exit `time:1` on all candidates
with a creator buy ≥ 0.5 SOL, whatever the config says; the config only supplies the costs.

```bash
./target/release/msim --mode teams --config configs/best_5sol_t1.conf --train-from 2026-11-03 --train-to 2026-11-26 \
  --test-from 2026-11-26 --test-to 2026-12-03 --rule D --list-out data/g2/watchlist_new.csv
```

**8. Live check.** Policy decisions in real time. Per launch the console prints `◉ … caught` (creation caught),
`≈ … from socket` (quick estimate from the socket), `▶ … token` (exact result from the RPC tape) and the decision:
`policy: ENTER k2 (team) → …`, `ENTER k2 (signal: … SOL ahead of us) → …` or `no entry: …` with the reason. The journal is `data/g2/live/live_<ts>.jsonl`; replay it later
on fresh tapes:

```bash
HELIUS_API_KEY=… ./target/release/msim --config configs/all_candidates.conf --no-mayhem --rpc-tape-all --minutes 60
HELIUS_API_KEY=… ./target/release/msim --mode relive --live-file ../data/g2/live/live_<ts>.jsonl --minutes 60 \
  --config configs/all_candidates.conf --no-mayhem --summary-out ../runs/relive.json
```

**9. Your own hypothesis.** Any flag from section 3 on top of the config, e.g. 5 SOL entry and exit after 2 slots:
`B "${WEEK[@]}" --sizes 5 --exit time:2 --summary-out ../runs/try.json`. The test window must always be later than the
window used to choose parameters and the team list.

## 5. Reading the output

### Console (example)

Week 28 Nov – 3 Dec 2026, command `B "${WEEK[@]}" --out ../runs/week.jsonl` (excerpt; the grid tables in the middle are cut):

```text
settings: positions [2, 3, 4, 5], latency None ms, entry Δ=None, sizes [3.0], exit ["time:1"], creator ≥ 0.5 SOL, teams only false, fee 0.0007 SOL, haircut 0.012 SOL
list data/g2/watchlist_2026-11-28.csv: creators 231, funders 17
backtest: launches 1367 (sample: random launches), eligible share in control 26.34% → 9156 a day
backtest: tapes for 1367/2077 (65.8%; truncated ones count up to the observation horizon); with coverage < 95% ✓ and --apply are blocked

=== RESULT: single trade (SOL, net of Pump.fun fee, entry fee, simulation haircut) ===
   variant                         trades |       mean [90% by team] | profitable |    p10  median    p90 |  worst   best
   k2|3|time:1                       1131 |  +0.382 [ +0.334;  +0.433] |       56% |  -0.14   +0.06  +1.54 |  -1.07  +6.28  ? not proven (teams 826)
   k3|3|time:1                       1035 |  +0.236 [ +0.194;  +0.281] |       41% |  -0.14   -0.09  +1.07 |  -1.17  +5.08  ? not proven (teams 765)
   …
   Tape coverage 65.8% < 95%: economic conclusions and real money are blocked; re-download tapes with --tape-max-txs 6000

=== ENTRY POLICY (entry 3 SOL, exit time:1; signal ≥ 0.5 SOL per trade ahead of us, k ≤ 5, creation slot + 0) ===
   team → k2        trades   201  +0.538 [+0.453; +0.624] ✓
   demand signal    trades   584  +0.626 [+0.563; +0.690] ✓
   WHOLE POLICY     trades   785  +0.604 [+0.552; +0.656] ✓ · share of launches 57% · positions: k2 100% k3 0%
   forecast at 5258 trades a day: day +3182 [+2393; +3970], month +89109 [+78199; +99911], losing days 0%
```

- Blocks at the end of each mode: **single trade** (mean, 90% interval clustered by team, win rate, p10 / median / p90),
  **possible income** (Monte-Carlo, 4 000 months), **positions on the curve** (k grid), **place in block**, **entry policy**. The forecast line is a naive scaling by the observed pace, not an income forecast.
- Marks: `✓`: lower 90% bound > 0 (in the single-trade table also tape coverage ≥ 95%, n ≥ 30 and ≥ 10 teams);
  `?` — mean > 0 but not proven; `✗` — loss. In the example above `k2` is `?` only because coverage is 65.8%.

### `--out` (one line per launch)

Fields `mint, creator, team, time, dev, mayhem, create_index, trades, funder_*` and `grid` — results by key
`kind|size|exit`. A real record from the run above (grid trimmed to two keys, numbers rounded):

```json
{
 "mint": "2nmP7JnvYMUg29vebvebrkYrtSgR98Cf4pY37mwZThr4",
 "creator": "timeworn2X1EwMLSzeVhdVTbVSzSCKuibKd2kQ2Lsyn",
 "team": false, "time": 1795864915, "dev": 4.938, "mayhem": false, "create_index": 124, "trades": 20,
 "grid": {
  "P|3|time:1":  {"k": 2, "ahead_sol": 4.8395, "flow": 0.0119, "be_flow": 0.5667, "net": -0.1398},
  "k2|3|time:1": {"sol_before": 9.7778, "flow": 0.0119, "be_flow": 0.5667, "exit_slot_offset": 1, "sells": 1, "net": -0.1398}
 }
}
```

Here the signal fired (4.84 SOL ahead of us at k = 2), but after our buy others added only 0.012 SOL against a
break-even 0.567 SOL, so the trade lost 0.14 SOL.

| grid key kind | Contents |
|---|---|
| `P` | policy, signal branch: `net, k, ahead_sol, flow, be_flow` |
| `k2t` | policy, team branch (k2): `net, k, flow, be_flow` |
| `k2`, `k3`, … | fixed-k entry without the policy: `net, sol_before, flow, be_flow, exit_slot_offset, sells, …` |
| `D20`, `L50`, … | place in block: +Δ transactions from creation / entry by latency in ms |

The policy trade of a launch is `k2t` if `team = true` and it has `net`, otherwise `P` (msim's own "entry policy"
block counts it the same way). `net` — net result, SOL; `flow` — net other buyers' inflow after us (F); `be_flow` —
break-even inflow (F*). No key or no `net` — no entry, or the exit is not observed in the tape (not counted in n).

### `--summary-out`

The same tables as JSON; the `policy` block holds the policy result per branch (`n`, `mean`, `ci90`).

## 6. Small entries: the simulation haircut

**What the haircut is.** The replay puts our buy into the real tape and recomputes the curve. In reality the result is
worse: some other buys after ours fail on their own price limit, other bots react, the sell does not land exactly where
computed. msim subtracts a margin from every trade: `--realization + --realization-per-sol × S` = 0.012 + 0.018 × S SOL.

**Where the numbers come from.** Calibration on G2's real trades at 1–5 SOL: the same places replayed and compared with
the on-chain result. The fixed part (0.012) is per trade, the proportional part grows with the price impact of our buy.
At 3 SOL the haircut is 0.066 SOL, about 2% of the entry.

**Why it is wrong for small entries.** The fixed part does not shrink with size. At 0.05 SOL the haircut is
0.0129 SOL, 26% of the entry, larger than a typical result of such a trade (±0.005–0.02 SOL). A 0.05 SOL buy barely
moves the price, others' limits do not trigger, and the replay is near exact: on the bot's real 0.05 SOL trades
(wallet audit 04.12) the simulator matched the chain within 0.00003 SOL — 400 times less than the haircut.

**The case (live run 05.12, 21:23–21:53 MSK, 30 min).** Policy from `configs/policy_example.conf` (Ф8, k2, `time:1`),
the bot's actual costs `--entry-fee 0.0011 --entry-tx-fee 0.001`, relive on full tapes (130 of 130 launches), 44 entries
(13 team, 31 signal):

| Entry | With the default haircut | Without the haircut | Profitable |
|---|---:|---:|---:|
| 0.05 SOL | −0.171 SOL (−0.004 per trade), policy marked ✗ | **+0.396 SOL** (+0.009 per trade) | 12 → 35 of 44 |
| 3 SOL | +22.4 SOL (+0.509 per trade) | +25.3 SOL | 37 → 39 of 44 |

At 0.05 SOL the "loss" is the subtracted margin, not the market. At 3 SOL the conclusion does not depend on the haircut.

**What to do.**

- Small entries (≤ 0.1 SOL): `--realization 0` (keep `--realization-per-sol 0.018`; at 0.05 SOL it adds 0.0009).
- Large entries (≥ 1 SOL): keep the defaults and add `--other-limits` (section 7): at 3 SOL others' price limits cut
  the live result by 55–70%.
- Comparing sizes in one run (`--sizes 0.05,3`) applies one haircut formula to both; read the small size from a separate
  run with `--realization 0`, or add 0.012 back per trade.

## 7. Others' price limits

**What is modelled.** Every Pump.fun buy carries a price limit: `buy` / `buy_v3` — exactly N tokens for at most X SOL;
`buy_exact_sol_in` and its new version — X SOL for at least N tokens (often N = 1, no limit). Our buy raises the price
for the trades after it. Other buys **in our slot** were sent before ours landed: their limit counts from the price
without us, so some of them fail. Buys in later slots were built after our buy landed and count their limit from the
price that already includes it; our buy cannot trip them (they may still buy less — behaviour, not modelled).

**How.** The downloaded tapes carry the trades, not the instruction data, so each other buy draws its tolerance
s = how much worse a fill it accepts than the one it got on chain (`max_sol_cost / cost − 1`, or `tokens / min_tokens − 1`)
from the empirical distribution in `msim/configs/buy_limit_tolerance.txt`: 2,932 real other buys in the slot of our
entry (policy entries, November and 28.11–03.12), median 0.086, 10% ≤ 0.02, 20% > 2.4. The buy fails if tokens on
chain / tokens now > 1 + s. A failed buy fails its whole transaction (the other buys of that signature too), does not
move the curve, and the later sells of a wallet whose buys all failed are dropped (it holds nothing). The draw is
deterministic per trade; the result is the mean over `--limit-draws` (20). The `P|…` and `k2t|…` records get `failed`
(buys that failed, mean per draw) and `failed_sol`.

```bash
msim --mode relive --config configs/policy_example.conf --other-limits msim/configs/buy_limit_tolerance.txt \
  --live-file ../data/g2/live/live_<ts>.jsonl --minutes 30 --sizes 0.05,3
```

Paths are from the repository root, like `--watchlist`. No network: the tapes already downloaded are enough.

**Check.** At 0.05 SOL about 1% of others' buy SOL in our slot fails; at 3 SOL about 47–49% (the archive measurement with
each buy's own limit gave about a third; a group transaction fails whole, which adds to it).

**The case (live runs 05.12, policy with Ф8, k2, `time:1`, relive on the downloaded tapes).**

| Run | Entry | All other buys go through | With others' limits | Change |
|---|---|---:|---:|---:|
| 19:01–19:49 MSK, 54 trades | 3 SOL | +0.350 per trade | +0.136 per trade | −61% |
| 21:23–21:52 MSK, 44 trades, bot costs | 3 SOL | +0.509 per trade | +0.222 per trade | −56% |
| 21:23–21:52 MSK, 44 trades, bot costs, no haircut | 0.05 SOL | +396 mSOL | +389 mSOL | −2% |
| 19:01–19:49 MSK without Ф8, 75 trades | 3 SOL | +0.221 per trade | +0.049 per trade | −78% |

With `--limit-slots 1` (next-slot buys fail too, an upper bound): +0.097 and +0.185 per trade at 3 SOL.

At 0.05 SOL the conclusion does not change. At 3 SOL the policy stays profitable, but much of the replayed inflow is
others' buys that our buy itself would knock out: the larger the entry, the more of its own inflow it removes. This is
an argument against entries above 3 SOL and for checking 1–1.5 SOL on the same tapes. Archive backtest numbers in
section 4 are without limits.

**Entry size with limits (archive backtest, Ф8, `all_candidates.conf`, SOL per trade).** "Exact" — each other buy in
our slot with its own downloaded limit (`--fail-sigs data/g2/policy/econ/fail_sigs_<size>.txt`); "model" —
`--other-limits`:

| Entry | Nov, all through | Nov, exact | Nov, model | Week, all through | Week, exact | Week, model |
|---|---:|---:|---:|---:|---:|---:|
| 0.5 SOL | +0.067 | +0.055 | +0.050 | +0.082 | +0.070 | +0.066 |
| 1 SOL | +0.141 | +0.102 | +0.089 | +0.172 | +0.136 | +0.117 |
| 1.5 SOL | +0.210 | +0.135 | +0.104 | +0.255 | +0.182 | +0.143 |
| 3 SOL | +0.394 | +0.145 | +0.115 | +0.476 | +0.246 | +0.185 |
| 5 SOL | +0.587 | +0.076 | +0.072 | +0.710 | +0.238 | +0.174 |

The model is stricter than the exact limits (3 SOL: −0.03 in November, −0.06 in the week), so live results with
`--other-limits` are on the low side. With limits the result per trade stops growing at about 3 SOL and falls at 5 SOL;
per SOL of entry 0.5–1.5 SOL is best. On the live run 19:01–19:49 MSK 1.5 SOL gave the same total as 3 SOL (+4.6 SOL
on 51 entries).

