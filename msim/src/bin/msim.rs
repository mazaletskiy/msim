//! msim: Pump.fun launch-sniper simulator: paper trading on live launches (live), replay of saved
//! tapes (backtest) and download of periods (fetch). For each launch our buy is inserted into the tape at a given position
//! (k other trades after the creator's transaction, +Δ transactions in the block, latency) and computed by the curve formula; no real
//! trades. In live mode every caught token prints its tape with the result and a running table with a forecast.
//!
//! Flow: WebSocket logsSubscribe on the Pump.fun mint authority (every creation) → from the logs CreateEvent and
//! TradeEvent (creator buy) → candidate if the creator buy ≥ 0.5 SOL and not the Pump.fun site →
//! subscription to the mint for 40 slots (trades in arrival order) → simulation (msim::sim) → journal and summary.
//! Creator's team: the wallet is in data/g2/watchlist.csv or the source of its first SOL is in the list
//! (background lookup: getSignaturesForAddress + getTransaction, ~2 credits).
//!
//!   HELIUS_API_KEY=... ./target/release/msim [flags]           (or RPC_URL=https://… / --rpc-url: any Solana node)
//!     --rpc-url URL                HTTP URL of any Solana RPC instead of a Helius key (overrides RPC_URL and HELIUS_API_KEY)
//!     --ws-url URL                 WebSocket for live (default: from --rpc-url, https → wss); or WS_URL
//!     --config configs/all_candidates.conf   flags from a file (lines "--key value"); the command line wins
//!     --minutes 10                 duration
//!     --rpc-tape-all               live: exact tape from RPC for every candidate (not only teams), to build teams from the stream (~4.5k requests a day)
//!     --rpc-tape                   live: tapes of team launches come from RPC (exact order in block, ~1 request per launch)
//!     --max-t2-idx 14              entry policy filter Ф8: t2 in the creation slot, ≤ 14 block transactions after creation (live: needs --rpc-tape-all)
//!     --positions 0,1,2,3          entry positions (other trades before us after creation)
//!     --watchlist data/g2/watchlist.csv   team list (type,address,…,creator_wallets: 10 columns)
//!     --feed-deltas 1,20,40,100    live: places in block printed for each token (must be in --deltas)
//!     --summary-out f.json         all tables as JSON
//!     --deltas 1,3,10,40,100       "place in block" table: we land +Δ transactions after the creator's transaction (same slot)
//!     --latencies 0,10,20,50,100   "how to enter and exit" table: for each latency, where we land from the creator's transaction and the result per exit
//!     --entry-delta 20             main entry: exactly +Δ block transactions after the creator (D20)
//!     --latency-ms 20              alternative: entry by latency; 20 ms → +30 assuming 1.5 tx/ms
//!     --sizes 3,5                  entry sizes, SOL
//!     --exit "time:3;ladder:1,0.33,0.05,2,0.2,15;trail:1,0.15,30"   exit rules
//!     --dev-min 0.5                creator buy threshold, SOL
//!     --team-only                  summary only for teams from the list
//!     --entry-fee 0.0006           fee for entry ordering, SOL (priority fee or Jito tip)
//!     --entry-tx-fee 0.0001        entry network fee, SOL
//!     --realization 0.012 --realization-per-sol 0.018   realization haircut: 0.012 + 0.018 × entry SOL (simulation vs G2's actual result)
//!     --out f.jsonl                backtest: write results per launch (position grid and by latency)
//!     --earnings-out f.jsonl --label A1   backtest: append income results to a JSONL
//!     --pace 771,1548              backtest: income per day/week/month at this number of opportunities a day (Monte-Carlo)
//!     --tape-slots 40              how many slots to follow a launch
//!     --tape-max-txs 6000          tx limit per tape; incomplete tapes are excluded and re-downloaded
//!     --mode teams --train-from D --train-to D --test-from D --test-to D [--rule D|A|E] [--teams-source all|control|live] [--list-out f.csv] [--apply]
//!                                  build the team list from tapes and live journals with an out-of-sample check
//!     --mode live|backtest         live: real launches; backtest: tapes in data/g2/tapes
//!     --from 2026-11-01 --to 2026-11-28   backtest period
//!     --mode fetch --from D --to D  download launches, creator funders and tapes for a range via RPC
//!                                  (random windows) → data/g2/fetched/, data/g2/tapes/; key: HELIUS_API_KEY or RPC_URL
//!     --fetch                      in backtest mode: download the range first, then compute
//!     --windows 40 --window-slots 150   how many random windows of what length (slots) to take in the range
//!     --max-calls 3000             RPC request limit per download (each page is a request)
//!     --sample control|all         backtest: only random (control) launches, unbiased; all: plus G2 tokens (biased upwards)
//! Output: data/g2/live/live_<time>.jsonl, console summary every 60 s and at the end.
use anyhow::Result;
use base64::Engine;
use msim::io::read_jsonl;
#[allow(unused_imports)]
use std::collections::BTreeMap as _Bt;
use msim::pump::{create_event_full, dev_buy_sol, trade_from_event, Trade, CREATE_EVENT, MINT_AUTHORITY, TRADE_EVENT_DISC};
use msim::rpc::Rpc;
use msim::sim::{simulate_at_until, Costs, LimitModel, Rule};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::io::Write;
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tungstenite::{stream::MaybeTlsStream, Message, WebSocket};

const SITE: &str = "6Vo3245e";
const TEAM_METRIC: &str = "k2|3|time:1";

#[derive(Clone)]
struct Cfg {
    minutes: u64,
    positions: Vec<usize>,
    latencies: Vec<u64>,
    deltas: Vec<i64>,
    /// entry policy: demand signal, the mean SOL per other trade ahead of us (buys minus sells), at least this
    signal_sol: f64,
    /// entry policy: the furthest position k
    max_k: usize,
    /// entry policy: the trade tx_k we stand behind is no later than creation slot + slot_window (0 = creation slot only)
    slot_window: u64,
    /// entry policy, filter Ф8: t2 (second other trade) in the creation slot and at most this many block transactions
    /// after the creation transaction; None = no filter. Needs the exact tape (RPC/archive): without the creation index no entry
    max_t2_idx: Option<i64>,
    /// entry policy, worst case: other buys in the same slot after tx_k fail (they hit their own price limit)
    drop_same_slot_buys: bool,
    /// policy: skip tokens created in Mayhem mode
    no_mayhem: bool,
    rpc_url: Option<String>,
    ws_url: Option<String>,
    /// --mode relive: a live run journal (live_*.jsonl) to recompute with the current simulator
    live_file: Option<String>,
    /// policy: signatures of other buys in the slot of tx_k that would fail because of our buy (by their price limit; a file, one per line)
    fail_sigs: HashSet<String>,
    /// others' price limits: tolerance distribution of real buys (--other-limits file) and number of draws (--limit-draws)
    limits: Option<LimitModel>,
    feed_deltas: Vec<i64>,
    watchlist: String,
    summary_out: Option<String>,
    latency_ms: Option<u64>,
    entry_delta: Option<i64>,
    sizes: Vec<f64>,
    exits: Vec<(String, Rule)>,
    dev_min: f64,
    team_only: bool,
    entry_fee: f64,
    entry_tx_fee: f64,
    /// Pump.fun + creator fee on our buy in the creation slot, fraction (0 = from the tape). Since 05.12.2026
    /// ~00:00 MSK every token charges 1.95% + 0.30% on creation-slot trades: --create-slot-fee 0.0225.
    create_slot_fee: f64,
    realization: f64,
    realization_per_sol: f64,
    paces: Vec<f64>,
    earnings_out: Option<String>,
    out: Option<String>,
    fetch: bool,
    windows: usize,
    window_slots: u64,
    max_calls: usize,
    label: String,
    tape_slots: u64,
    tape_max_txs: usize,
    mode: String,
    sample: String,
    rpc_tape: bool,
    rpc_tape_all: bool,
    from: Option<i64>,
    to: Option<i64>,
}

fn parse_rule(s: &str) -> Option<(String, Rule)> {
    let (kind, args) = s.split_once(':').unwrap_or((s, ""));
    let a: Vec<f64> = args.split(',').filter_map(|x| x.trim().parse().ok()).collect();
    let rule = match kind.trim() {
        "time" if args.contains('@') => {
            let (h, p) = args.split_once('@')?;
            Rule::TimeAt { hold: h.trim().parse().ok()?, pos: p.trim().parse().ok()? }
        }
        "time" => Rule::Time { hold: *a.first()? as u64 },
        "ladder" if a.len() == 6 => Rule::Ladder { wait: a[0] as u64, frac: a[1], pullback: a[2], gap: a[3] as u64, stop: a[4], deadline: a[5] as u64 },
        "trail" if a.len() == 3 => Rule::Trail { wait: a[0] as u64, trail: a[1], deadline: a[2] as u64 },
        "g2" if a.len() == 8 || a.len() == 9 => Rule::G2 { tp: a[0], tp_frac: a[1], tp_wait: a[2] as u64, hold: a[3] as u64, frac: a[4], gap: a[5] as u64, pullback: a[6], deadline: a[7] as u64, rest: a.get(8).copied().unwrap_or(0.0) },
        _ => return None,
    };
    Some((s.trim().to_string(), rule))
}

/// "2026-11-01" → unix time of the start of the day (UTC)
fn date_ts(d: &str) -> Option<i64> {
    let p: Vec<i64> = d.split('-').filter_map(|x| x.parse().ok()).collect();
    if p.len() != 3 {
        return None;
    }
    let (y, m, day) = (p[0], p[1], p[2]);
    let (y2, m2) = if m <= 2 { (y - 1, m + 12) } else { (y, m) };
    let days = 365 * y2 + y2 / 4 - y2 / 100 + y2 / 400 + (153 * (m2 - 3) + 2) / 5 + day - 719469;
    Some(days * 86400)
}

fn slots_per_day(slot: u64) -> f64 {
    match slot / 432_000 {
        0..=1019 => 216_000.0,
        1020..=1023 => 86_400_000.0 / 350.0,
        1024..=1036 => 288_000.0,
        1037..=1052 => 345_600.0,
        _ => 432_000.0,
    }
}

fn slot_ms(slot: u64) -> f64 {
    86_400_000.0 / slots_per_day(slot)
}

fn parse_cfg() -> Cfg {
    parse_cfg_from(std::env::args().skip(1).collect())
}

/// Parse flags from an argument list (without the program name): for main and tests.
fn parse_cfg_from(mut args: Vec<String>) -> Cfg {
    // --config file: lines "--key value" (or a flag), # is a comment; command-line flags override the file
    if let Some(path) = args.iter().position(|a| a == "--config").and_then(|i| args.get(i + 1)).cloned() {
        let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("config {path}: {e}"));
        for line in text.lines().map(|l| l.split('#').next().unwrap_or("").trim()).filter(|l| !l.is_empty()) {
            let (k, v) = line.split_once(char::is_whitespace).map_or((line, ""), |(k, v)| (k, v.trim()));
            args.push(k.to_string());
            if !v.is_empty() {
                args.push(v.trim_matches('"').to_string());
            }
        }
    }
    let get = |k: &str| args.iter().position(|a| a == k).and_then(|i| args.get(i + 1)).cloned();
    let list = |k: &str, d: &str| -> Vec<f64> { get(k).unwrap_or(d.into()).split(',').filter_map(|x| x.trim().parse().ok()).collect() };
    let exits = get("--exit").unwrap_or("time:3".into()).split(';').filter_map(parse_rule).collect::<Vec<_>>();
    Cfg {
        minutes: get("--minutes").and_then(|x| x.parse().ok()).unwrap_or(10),
        positions: list("--positions", "0,1,2,3,4,5,6").into_iter().map(|x| x as usize).collect(),
        latencies: list("--latencies", "0,10,20,50,100,200").into_iter().map(|x| x as u64).collect(),
        signal_sol: get("--signal-sol").and_then(|x| x.parse().ok()).unwrap_or(0.5),
        max_k: get("--max-k").and_then(|x| x.parse().ok()).unwrap_or(5),
        slot_window: get("--slot-window").and_then(|x| x.parse().ok()).unwrap_or(0),
        max_t2_idx: get("--max-t2-idx").and_then(|x| x.parse().ok()),
        drop_same_slot_buys: args.iter().any(|a| a == "--drop-same-slot-buys"),
        no_mayhem: args.iter().any(|a| a == "--no-mayhem"),
        live_file: get("--live-file"),
        rpc_url: get("--rpc-url"),
        ws_url: get("--ws-url"),
        fail_sigs: get("--fail-sigs").map(|p| {
            let path = if Path::new(&p).is_absolute() { PathBuf::from(&p) } else { root().join(&p) };
            std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("--fail-sigs {}: {e}", path.display())).lines().map(|l| l.trim().to_string()).filter(|l| !l.is_empty()).collect()
        }).unwrap_or_default(),
        limits: get("--other-limits").map(|p| {
            let path = if Path::new(&p).is_absolute() { PathBuf::from(&p) } else { root().join(&p) };
            let txt = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("--other-limits {}: {e}", path.display()));
            let mut v: Vec<f64> = txt.lines().map(|l| l.split('#').next().unwrap_or("").trim()).filter(|l| !l.is_empty()).map(|l| l.parse().unwrap_or_else(|_| panic!("--other-limits: not a number: {l}"))).collect();
            assert!(!v.is_empty(), "--other-limits {}: empty", path.display());
            v.sort_by(|a, b| a.partial_cmp(b).unwrap());
            LimitModel { tolerance: Box::leak(v.into_boxed_slice()), draws: get("--limit-draws").and_then(|x| x.parse().ok()).unwrap_or(20), slots: get("--limit-slots").and_then(|x| x.parse().ok()).unwrap_or(0) }
        }),
        deltas: list("--deltas", "1,3,10,20,40,60,100,150,300").into_iter().map(|x| x as i64).collect(),
        feed_deltas: list("--feed-deltas", "1,20,40,100").into_iter().map(|x| x as i64).collect(),
        watchlist: get("--watchlist").unwrap_or_else(|| "data/g2/watchlist.csv".into()),
        summary_out: get("--summary-out"),
        latency_ms: get("--latency-ms").and_then(|x| x.parse().ok()),
        entry_delta: get("--entry-delta").and_then(|x| x.parse().ok()),
        sizes: list("--sizes", "3,5"),
        exits: if exits.is_empty() { vec![("time:3".into(), Rule::Time { hold: 3 })] } else { exits },
        dev_min: get("--dev-min").and_then(|x| x.parse().ok()).unwrap_or(0.5),
        team_only: args.iter().any(|a| a == "--team-only"),
        entry_fee: get("--entry-fee").and_then(|x| x.parse().ok()).unwrap_or(0.0006),
        entry_tx_fee: get("--entry-tx-fee").and_then(|x| x.parse().ok()).unwrap_or(0.0001),
        create_slot_fee: get("--create-slot-fee").and_then(|x| x.parse().ok()).unwrap_or(0.0),
        realization: get("--realization").and_then(|x| x.parse().ok()).unwrap_or(0.012),
        realization_per_sol: get("--realization-per-sol").and_then(|x| x.parse().ok()).unwrap_or(0.018),
        paces: list("--pace", ""),
        earnings_out: get("--earnings-out"),
        out: get("--out"),
        fetch: args.iter().any(|a| a == "--fetch"),
        windows: get("--windows").and_then(|x| x.parse().ok()).unwrap_or(40),
        window_slots: get("--window-slots").and_then(|x| x.parse().ok()).unwrap_or(150),
        max_calls: get("--max-calls").and_then(|x| x.parse().ok()).unwrap_or(3000),
        label: get("--label").unwrap_or_default(),
        tape_slots: get("--tape-slots").and_then(|x| x.parse().ok()).unwrap_or(40),
        tape_max_txs: get("--tape-max-txs").and_then(|x| x.parse().ok()).unwrap_or(6000),
        mode: get("--mode").unwrap_or("live".into()),
        sample: get("--sample").unwrap_or("control".into()),
        rpc_tape: args.iter().any(|a| a == "--rpc-tape"),
        rpc_tape_all: args.iter().any(|a| a == "--rpc-tape-all"),
        from: get("--from").and_then(|d| date_ts(&d)),
        to: get("--to").and_then(|d| date_ts(&d)),
    }
}

fn costs(cfg: &Cfg, fee: (f64, f64)) -> Costs {
    Costs { pump_fee: fee.0, sell_fee: fee.1, entry_tx: cfg.entry_fee + cfg.entry_tx_fee, exit_tx: 0.000105, limits: cfg.limits }
}

/// Pump.fun + creator fee from the tape, (buy, sell), at least 1.25% each. Buy: the highest fee of the tape's buys
/// (some tokens charge 1.95% + creator fee on buys in the creation slot); sell: the highest fee of trades after the
/// creation slot, where our sells happen. `create_slot_fee` raises the buy fee to that level (scenario for archive
/// tapes recorded before the change; the policy enters only in the creation slot, --slot-window 0).
fn tape_fees(trades: &[Trade], create_slot: u64, create_slot_fee: f64) -> (f64, f64) {
    let f = |x: &Trade| (x.fee_bps + x.creator_fee_bps) as f64 / 1e4;
    let buy = trades.iter().filter(|x| x.is_buy).map(f).fold(0.0125f64.max(create_slot_fee), f64::max);
    let sell = trades.iter().filter(|x| x.slot > create_slot).map(f).fold(0.0125, f64::max);
    (buy, sell)
}

/// Own launches + downloaded ones, one record per mint (the first seen): downloaded slot windows may overlap,
/// and a launch ends up in the file twice; the backtest must not count it twice.
fn merge_launches(mut base: Vec<Value>, extra: Vec<Value>) -> Vec<Value> {
    let mut known: HashSet<String> = HashSet::new();
    base.retain(|l| known.insert(l["mint"].as_str().unwrap_or("").to_string()));
    base.extend(extra.into_iter().filter(|l| known.insert(l["mint"].as_str().unwrap_or("").to_string())));
    base
}

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap().to_path_buf()
}
fn now_ms() -> u128 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis()
}

struct Cand {
    mint: String,
    creator: String,
    /// signer of the creation transaction ("deployer"); the token creator is `creator`
    signer: String,
    create_sig: String,
    create_slot: u64,
    seen_ms: u128,
    dev: f64,
    trades: Vec<Trade>,
    sub_req: u64,
    sub_id: Option<u64>,
    gap: bool,
    seen: HashSet<String>,
    quick_done: bool,
    /// created in Mayhem mode (from the creation transaction logs)
    mayhem: bool,
}

type Ws = WebSocket<MaybeTlsStream<TcpStream>>;

fn send(ws: &mut Ws, v: Value) -> Result<()> {
    ws.send(Message::Text(v.to_string()))?;
    Ok(())
}

fn events(logs: &[Value]) -> (Vec<(String, String, String)>, Vec<Vec<u8>>, bool, bool) {
    let mut creates = Vec::new();
    let mut trades = Vec::new();
    let mut site = false;
    for l in logs.iter().filter_map(Value::as_str) {
        if l.contains(SITE) {
            site = true;
        }
        if let Some(b) = l.strip_prefix("Program data: ") {
            if let Ok(d) = base64::engine::general_purpose::STANDARD.decode(b) {
                if d.len() > 8 && d[..8] == CREATE_EVENT {
                    if let Some(c) = create_event_full(&d[8..]) {
                        creates.push(c);
                    }
                } else if d.len() > 8 && d[..8] == TRADE_EVENT_DISC {
                    trades.push(d[8..].to_vec());
                }
            }
        }
    }
    (creates, trades, site, msim::pump::mayhem_in_logs(logs))
}

fn main() -> Result<()> {
    let cfg = parse_cfg();
    // node address: --rpc-url / --ws-url override the environment (RPC_URL, WS_URL, HELIUS_API_KEY); everything else reads the environment
    if let Some(u) = &cfg.rpc_url {
        std::env::set_var("RPC_URL", u);
    }
    if let Some(u) = &cfg.ws_url {
        std::env::set_var("WS_URL", u);
    }
    let minutes = cfg.minutes;
    if cfg.entry_delta.is_some() {
        eprintln!("entry model: hypothetical landing at the given Δ; the actual share of such landings is not measured on current tapes");
    }
    eprintln!("settings: positions {:?}, latency {:?} ms, entry Δ={:?}, sizes {:?}, exit {:?}, creator ≥ {} SOL, teams only {}, fee {} SOL, haircut {} SOL",
        cfg.positions, cfg.latency_ms, cfg.entry_delta, cfg.sizes, cfg.exits.iter().map(|e| e.0.clone()).collect::<Vec<_>>(), cfg.dev_min, cfg.team_only, cfg.entry_fee + cfg.entry_tx_fee, cfg.realization);
    let r = root();
    // team list: creator wallets and funders
    let mut team_creators: HashSet<String> = HashSet::new();
    let mut team_funders: HashSet<String> = HashSet::new();
    // team list: --watchlist (path from the repository root or absolute); format: data/g2/watchlist.csv
    let wl_path = if Path::new(&cfg.watchlist).is_absolute() { PathBuf::from(&cfg.watchlist) } else { r.join(&cfg.watchlist) };
    if let Ok(csv) = std::fs::read_to_string(&wl_path) {
        for line in csv.lines().skip(1) {
            let c: Vec<&str> = line.split(',').collect();
            if c.len() >= 10 {
                if c[0] == "funder" || c[0] == "источник" {
                    team_funders.insert(c[1].to_string());
                } else {
                    team_creators.insert(c[1].to_string());
                }
                for w in c[9].split(' ').filter(|w| !w.is_empty()) {
                    team_creators.insert(w.to_string());
                }
            }
        }
    }
    eprintln!("list {}: creators {}, funders {}", cfg.watchlist, team_creators.len(), team_funders.len());
    // position weights at latency ≤ 20 ms (segment "team + creator ≥ 0.5", model)
    let em: Value = serde_json::from_str(&std::fs::read_to_string(r.join("data/g2/econ_model.json"))?)?;
    let li = match cfg.latency_ms { Some(50) => 1, Some(100) => 2, Some(200) => 3, _ => 0 };
    let kd = &em["segments"].as_array().unwrap().iter().find(|s| s["segment"].as_str().unwrap_or("").starts_with("team")).unwrap()["latencies"][li]["k_dist"];
    let mut weights = [0.0f64; 7];
    for k in 0..7 {
        weights[k] = kd[k.to_string()].as_f64().unwrap_or(0.0);
    }
    let ws_sum: f64 = weights.iter().sum();
    for w in weights.iter_mut() {
        *w /= ws_sum;
    }
    if cfg.mode == "fetch" || (cfg.mode == "backtest" && cfg.fetch) {
        fetch(&cfg, &team_creators, &team_funders)?;
        if cfg.mode == "fetch" {
            return Ok(());
        }
    }
    if cfg.mode == "backtest" {
        return backtest(&cfg, &weights, &team_creators, &team_funders);
    }
    if cfg.mode == "teams" {
        return teams(&cfg, &weights);
    }
    if cfg.mode == "relive" {
        return relive(&cfg, &weights);
    }
    // background lookup of the creator's first-SOL source
    let (tx_q, rx_q) = mpsc::channel::<String>();
    let (tx_r, rx_r) = mpsc::channel::<(String, Option<String>)>();
    std::thread::spawn(move || {
        let rpc = Rpc::from_env().expect("RPC: RPC_URL / --rpc-url or HELIUS_API_KEY");
        for c in rx_q {
            let sigs = rpc.call("getSignaturesForAddress", json!([c, {"limit": 1000}])).unwrap_or_default();
            let oldest = sigs.as_array().filter(|a| a.len() < 1000).and_then(|a| a.last()).and_then(|x| x["signature"].as_str()).map(String::from);
            let funder = oldest.and_then(|s| {
                rpc.call("getTransaction", json!([s, {"encoding": "json", "maxSupportedTransactionVersion": 1}])).ok()
                    .and_then(|t| t["transaction"]["message"]["accountKeys"][0].as_str().map(String::from))
            });
            let _ = tx_r.send((c, funder));
        }
    });
    let mut funder_of: HashMap<String, Option<String>> = HashMap::new();

    let ws_url = msim::rpc::ws_url_from_env()?;
    // connect + subscribe to all creations; on a drop, reconnect and resubscribe
    let connect = || -> Result<Ws> {
        let (mut ws, _) = tungstenite::connect(ws_url.as_str())?;
        match ws.get_mut() {
            MaybeTlsStream::NativeTls(s) => s.get_mut().set_read_timeout(Some(Duration::from_millis(500)))?,
            MaybeTlsStream::Plain(s) => s.set_read_timeout(Some(Duration::from_millis(500)))?,
            _ => {}
        }
        send(&mut ws, json!({"jsonrpc": "2.0", "id": 1, "method": "logsSubscribe", "params": [{"mentions": [MINT_AUTHORITY]}, {"commitment": "processed"}]}))?;
        Ok(ws)
    };
    let mut ws = connect()?;
    let rpc_tape = if cfg.rpc_tape || cfg.rpc_tape_all { Some(Rpc::from_env()?) } else { None };
    if cfg.max_t2_idx.is_some() && !cfg.rpc_tape_all {
        eprintln!("warning: --max-t2-idx (Ф8) needs the creation tx index, known only from the RPC tape: add --rpc-tape-all, otherwise launches without it get no policy entry");
    }
    let mut last_ping = Instant::now();
    let mut reconnects = 0u32;
    let mut main_sub: Option<u64> = None;
    let mut next_id = 10u64;
    let mut cands: HashMap<String, Cand> = HashMap::new();
    let mut by_req: HashMap<u64, String> = HashMap::new();
    let mut by_sub: HashMap<u64, String> = HashMap::new();
    let mut cur_slot = 0u64;
    let (mut n_create, mut n_dev, mut arrival) = (0u64, 0u64, 0i64);
    let out_path = r.join(format!("data/g2/live/live_{}.jsonl", now_ms() / 1000));
    std::fs::create_dir_all(out_path.parent().unwrap())?;
    let mut out = std::fs::File::create(&out_path)?;
    let mut done: Vec<Value> = Vec::new();
    let (mut live_eligible, mut live_complete) = (0usize, 0usize);
    let mut cand_teams: HashMap<String, (usize, f64, bool)> = HashMap::new();
    let start = Instant::now();
    let mut last_report = Instant::now();

    while start.elapsed() < Duration::from_secs(minutes * 60) {
        while let Ok((c, f)) = rx_r.try_recv() {
            funder_of.insert(c, f);
        }
        let msg = match ws.read() {
            Ok(Message::Text(t)) => t,
            Ok(Message::Ping(p)) => {
                ws.send(Message::Pong(p))?;
                continue;
            }
            Ok(_) => continue,
            Err(tungstenite::Error::Io(e)) if e.kind() == std::io::ErrorKind::WouldBlock || e.kind() == std::io::ErrorKind::TimedOut => String::new(),
            Err(e) => {
                // drop: reconnect, resubscribe to open launches (their trades during the drop are lost: mark them)
                reconnects += 1;
                eprintln!("WebSocket dropped ({e}), reconnect #{reconnects}");
                let mut tries = 0;
                ws = loop {
                    std::thread::sleep(Duration::from_secs(2));
                    match connect() {
                        Ok(w) => break w,
                        Err(e2) if tries < 30 => { tries += 1; eprintln!("  failed ({e2}), retrying"); }
                        Err(e2) => return Err(e2),
                    }
                };
                by_req.clear();
                by_sub.clear();
                for c in cands.values_mut() {
                    c.sub_id = None;
                    c.sub_req = next_id;
                    c.gap = true;
                    let _ = send(&mut ws, json!({"jsonrpc": "2.0", "id": next_id, "method": "logsSubscribe", "params": [{"mentions": [c.mint.clone()]}, {"commitment": "confirmed"}]}));
                    by_req.insert(next_id, c.mint.clone());
                    next_id += 1;
                }
                continue;
            }
        };
        if last_ping.elapsed() > Duration::from_secs(20) {
            last_ping = Instant::now();
            let _ = ws.send(Message::Ping(vec![].into()));
        }
        if !msg.is_empty() {
            let v: Value = serde_json::from_str(&msg).unwrap_or(Value::Null);
            if let (Some(id), Some(res)) = (v["id"].as_u64(), v["result"].as_u64()) {
                if id == 1 {
                    main_sub = Some(res);
                } else if let Some(m) = by_req.remove(&id) {
                    by_sub.insert(res, m.clone());
                    if let Some(c) = cands.get_mut(&m) {
                        c.sub_id = Some(res);
                    }
                }
            }
            if v["method"] == "logsNotification" {
                let sub = v["params"]["subscription"].as_u64();
                let res = &v["params"]["result"];
                let slot = res["context"]["slot"].as_u64().unwrap_or(0);
                cur_slot = cur_slot.max(slot);
                let val = &res["value"];
                if val["err"].is_null() {
                    let sig = val["signature"].as_str().unwrap_or("").to_string();
                    let logs = val["logs"].as_array().cloned().unwrap_or_default();
                    let (creates, trades, site, mayhem) = events(&logs);
                    arrival += 1;
                    if sub == main_sub {
                        let event_trades: Vec<Trade> = trades.iter().filter_map(|b| trade_from_event(b, &sig, slot, arrival)).collect();
                        for (mint, signer, creator) in creates {
                            n_create += 1;
                            let dev = dev_buy_sol(&event_trades, &mint, &signer, &creator);
                            if dev < cfg.dev_min || site || cands.contains_key(&mint) || (cfg.no_mayhem && mayhem) {
                                continue;
                            }
                            n_dev += 1;
                            {
                                let known_team = [&creator, &signer].iter().any(|w| team_creators.contains(*w) || funder_of.get(*w).cloned().flatten().map_or(false, |f| team_funders.contains(&f)));
                                if !cfg.team_only || known_team {
                                    eprintln!("◉ {} UTC caught {} · {} · creator {:.2} SOL · slot {slot} · quick result in {} slots",
                                        chrono_now(), &mint[..8.min(mint.len())], if known_team { "TEAM" } else { "candidate" }, dev, close_after(&cfg));
                                }
                            }
                            for w in [&creator, &signer] {
                                if !team_creators.contains(w) && !funder_of.contains_key(w) {
                                    let _ = tx_q.send(w.clone());
                                }
                            }
                            let mut c = Cand { mint: mint.clone(), creator, signer: signer.clone(), create_sig: sig.clone(), create_slot: slot, seen_ms: now_ms(), dev, trades: vec![], sub_req: next_id, sub_id: None, gap: false, seen: HashSet::from([sig.clone()]), quick_done: false, mayhem };
                            for t in &event_trades {
                                if t.mint == mint {
                                    let mut t = t.clone();
                                    t.in_create = true;
                                    c.trades.push(t);
                                }
                            }
                            let _ = send(&mut ws, json!({"jsonrpc": "2.0", "id": next_id, "method": "logsSubscribe", "params": [{"mentions": [mint]}, {"commitment": "confirmed"}]}));
                            by_req.insert(next_id, mint.clone());
                            next_id += 1;
                            cands.insert(mint, c);
                        }
                    } else if let Some(m) = sub.and_then(|s| by_sub.get(&s)) {
                        if let Some(c) = cands.get_mut(m) {
                            // repeated notification of the same transaction: skip
                            if c.seen.insert(sig.clone()) {
                                for b in &trades {
                                    if let Some(t) = trade_from_event(b, &sig, slot, arrival) {
                                        if &t.mint == m {
                                            c.trades.push(t);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        // close candidates whose 40 slots have passed
        // quick result from the socket tape, as soon as the longest exit has passed
        for c in cands.values_mut().filter(|c| !c.quick_done && cur_slot > c.create_slot + close_after(&cfg)) {
            c.quick_done = true;
            let team = [&c.creator, &c.signer].iter().any(|w| team_creators.contains(*w) || funder_of.get(*w).cloned().flatten().map_or(false, |f| team_funders.contains(&f)));
            if cfg.team_only && !team {
                continue;
            }
            let mut trades: Vec<Trade> = c.trades.clone();
            trades.sort_by_key(|t| (t.slot, t.index));
            let base = trades.iter().position(|t| !t.in_create).unwrap_or(trades.len());
            let fee = tape_fees(&trades, c.create_slot, cfg.create_slot_fee);
            let size = cfg.sizes.iter().cloned().fold(0.0, f64::max);
            let (e0, r0) = cfg.exits[0].clone();
            let parts: Vec<String> = (0..4usize).filter_map(|k| {
                let ins = base + k;
                if ins > trades.len() || trades.is_empty() {
                    return None;
                }
                let entry_slot = if ins <= base { c.create_slot } else { trades[ins - 1].slot };
                simulate_at_until(&trades, ins, entry_slot, c.create_slot + cfg.tape_slots, size, r0, costs(&cfg, fee), &|_| false)
                    .map(|r| format!("k{k} {:+.2}", r.pnl - cfg.realization - cfg.realization_per_sol * size))
            }).collect();
            eprintln!("≈ {} UTC {} from socket ({size} SOL, {e0}): {} · trades {}; exact result after the RPC tape",
                chrono_now(), &c.mint[..8.min(c.mint.len())], if parts.is_empty() { "no trades".into() } else { parts.join(" · ") }, trades.len());
        }
        let ready: Vec<String> = cands.values().filter(|c| cur_slot > c.create_slot + cfg.tape_slots + 8).map(|c| c.mint.clone()).collect();
        for m in ready {
            let c = cands.remove(&m).unwrap();
            if let Some(s) = c.sub_id {
                by_sub.remove(&s);
                let _ = send(&mut ws, json!({"jsonrpc": "2.0", "id": next_id, "method": "logsUnsubscribe", "params": [s]}));
                next_id += 1;
            }
            let _ = c.sub_req;
            let team = [&c.creator, &c.signer].iter().any(|w| team_creators.contains(*w) || funder_of.get(*w).cloned().flatten().map_or(false, |f| team_funders.contains(&f)));
            let mut trades: Vec<Trade> = c.trades.iter().filter(|t| t.slot <= c.create_slot + cfg.tape_slots).cloned().collect();
            trades.sort_by_key(|t| (t.slot, t.index));
            let mut src = "websocket";
            let mut complete = !c.gap;
            let mut create_idx = None;
            let mut create_jito: Option<bool> = None;
            if (cfg.rpc_tape && team) || cfg.rpc_tape_all {
                if let Some(rpc) = &rpc_tape {
                    if let Ok(txs) = rpc.txs_for_address(&c.mint, c.create_slot, c.create_slot + cfg.tape_slots, cfg.tape_max_txs) {
                        let mut t2: Vec<Trade> = Vec::new();
                        for t in &txs {
                            let (cr, tr) = msim::pump::parse(t);
                            if let Some(cr) = cr {
                                if cr.mint == c.mint {
                                    create_idx = Some(cr.index);
                                    create_jito = Some(cr.jito_tip > 0);
                                }
                            }
                            t2.extend(tr.into_iter().filter(|x| x.mint == c.mint && x.slot <= c.create_slot + cfg.tape_slots));
                        }
                        t2.sort_by_key(|t| (t.slot, t.index));
                        for t in t2.iter_mut() {
                            t.in_create = t.sig == c.create_sig;
                        }
                        if !t2.is_empty() {
                            complete = txs.len() < cfg.tape_max_txs;
                            trades = t2;
                            src = "rpc";
                        }
                    }
                }
            }
            let base = trades.iter().position(|t| !t.in_create).unwrap_or(trades.len());
            let fee = tape_fees(&trades, c.create_slot, cfg.create_slot_fee);
            let (grid, weighted) = evaluate(&trades, base, c.create_slot, create_idx, fee, &cfg, &weights);
            let rec = json!({"mint": c.mint, "creator": c.creator, "signer": c.signer, "time": c.seen_ms / 1000,
                             "funder_creator": funder_of.get(&c.creator).cloned().flatten(), "funder_signer": funder_of.get(&c.signer).cloned().flatten(), "team": team, "dev": c.dev, "mayhem": c.mayhem, "create_slot": c.create_slot, "seen_ms": c.seen_ms,
                             "create_index": create_idx, "create_jito": create_jito, "trades": trades.len(), "tape": src, "gap": c.gap, "complete": complete, "weighted": weighted, "grid": grid});
            writeln!(out, "{rec}")?;
            if !cfg.team_only || team {
                live_eligible += 1;
                live_complete += complete as usize;
            }
            if !complete {
                eprintln!("  {} excluded from statistics: incomplete tape", &c.mint[..8.min(c.mint.len())]);
                continue;
            }
            paper_line(&rec, &cfg);
            // hint "team candidate": launches outside the list, result at +20 by the creator's/signer's team (rule D within the session)
            if !team {
                if let Some(x) = rec["grid"][TEAM_METRIC]["net"].as_f64() {
                    for (w, f) in [(&c.creator, funder_of.get(&c.creator).cloned().flatten()), (&c.signer, funder_of.get(&c.signer).cloned().flatten())] {
                        let k = f.map_or(format!("wallet {w}"), |f| format!("funder {f}"));
                        let e = cand_teams.entry(k.clone()).or_insert((0usize, 0.0f64, false));
                        e.0 += 1;
                        e.1 += x;
                        if !e.2 && e.0 >= 2 && e.1 / (e.0 as f64 + 5.0) > 0.05 {
                            e.2 = true;
                            eprintln!("☆ {} UTC team candidate: {k} · launches {} · sum {:+.2} SOL; verify with msim --mode teams", chrono_now(), e.0, e.1);
                        }
                    }
                }
            }
            done.push(rec);
            if !cfg.team_only || done.last().map_or(false, |d| d["team"] == true) {
                let sel: Vec<&Value> = done.iter().filter(|d| !cfg.team_only || d["team"] == true).collect();
                let pace = sel.len() as f64 / (start.elapsed().as_secs_f64() / 60.0).max(10.0) * 1440.0; // first 10 minutes: do not overstate the pace
                feed(done.last().unwrap(), &sel, &cfg, pace);
            }
        }
        if last_report.elapsed() > Duration::from_secs(60) {
            last_report = Instant::now();
            report(&done, n_create, n_dev, start.elapsed(), &cfg);
        }
    }
    report(&done, n_create, n_dev, start.elapsed(), &cfg);
    matrix(&done, &cfg, "all candidates", false);
    matrix(&done, &cfg, "teams from the list", true);
    let sel: Vec<Value> = done.iter().filter(|d| !cfg.team_only || d["team"] == true).cloned().collect();
    let pace = sel.len() as f64 / (start.elapsed().as_secs_f64() / 60.0).max(1e-9) * 1440.0;
    eprintln!("\nlive sample: {} launches in {:.0} min{} → pace {:.0} a day{}", sel.len(), start.elapsed().as_secs_f64() / 60.0,
        if cfg.team_only { " (teams from the list)" } else { " (all candidates)" }, pace,
        if sel.len() < 30 { "; fewer than 30 trades: intervals are wide, run longer" } else { "" });
    let coverage = live_complete as f64 / live_eligible.max(1) as f64;
    eprintln!("live tape completeness: {live_complete}/{live_eligible} ({:.1}%)", coverage * 100.0);
    earnings(&sel, &cfg, pace, coverage);
    let sel_owned: Vec<Value> = sel.clone();
    by_position(&sel_owned, &cfg, pace);
    block_table(&sel_owned, &cfg);
    positions_table(&sel_owned, &cfg, true);
    let pol = policy_table(&sel_owned, &cfg, pace);
    if let Some(p) = &cfg.summary_out {
        let mut sm = summary(&sel_owned, &cfg, pace, "live", coverage);
        sm["policy"] = pol;
        std::fs::write(p, serde_json::to_string_pretty(&sm)?)?;
        eprintln!("summary: {p}");
    }
    eprintln!("written: {}", out_path.display());
    Ok(())
}

/// Inserting at `ins` (after trades[ins-1]) would land inside one transaction: trades[ins] has the same signature.
/// Such places do not exist on chain — the whole transaction executes at once.
fn splits_tx(trades: &[Trade], ins: usize) -> bool {
    ins > 0 && ins < trades.len() && trades[ins].sig == trades[ins - 1].sig
}

/// Results by "position × size × exit" and latency-weighted: shared computation for live and backtest.
fn evaluate(trades: &[Trade], base: usize, create_slot: u64, create_idx: Option<i64>, fee: (f64, f64), cfg: &Cfg, weights: &[f64; 7]) -> (serde_json::Map<String, Value>, serde_json::Map<String, Value>) {
    evaluate_h(trades, base, create_slot, create_idx, fee, cfg, weights, create_slot + cfg.tape_slots)
}

/// Same with an explicit tape observation horizon (truncated tapes: up to the slot before the last trade).
fn evaluate_h(trades: &[Trade], base: usize, create_slot: u64, create_idx: Option<i64>, fee: (f64, f64), cfg: &Cfg, weights: &[f64; 7], horizon: u64) -> (serde_json::Map<String, Value>, serde_json::Map<String, Value>) {
    let c_slot = create_slot;
            let mut grid = serde_json::Map::new();
            let mut weighted = serde_json::Map::new();
            let ks: Vec<usize> = if cfg.latency_ms.is_some() { (0..7).collect() } else { cfg.positions.clone() };
            for size in &cfg.sizes {
                for (ename, rule) in &cfg.exits {
                    let mut w_sum = 0.0;
                    for &k in &ks {
                        let ins = base + k;
                        if trades.is_empty() || ins > trades.len() {
                            continue;
                        }
                        // one transaction is atomic: several trades of one tx (multi-wallet buy) cannot be split by our buy
                        if splits_tx(trades, ins) {
                            continue;
                        }
                        let entry_slot = if ins <= base { c_slot } else { trades[ins - 1].slot };
                        // as in the policy: with --drop-same-slot-buys / --fail-sigs remove other buys in the slot of tx_k after us
                        let tk_pos = if ins > base { Some((trades[ins - 1].slot, trades[ins - 1].index)) } else { None };
                        let drop_k = |t: &Trade| tk_pos.map_or(false, |(sl, ix)| t.is_buy && t.slot == sl && t.index > ix && (cfg.drop_same_slot_buys || cfg.fail_sigs.contains(&t.sig)));
                        if let Some(res) = simulate_at_until(&trades, ins, entry_slot, horizon, *size, *rule, costs(&cfg, fee), &drop_k) {
                            let net = res.pnl - cfg.realization - cfg.realization_per_sol * size;
                            // where this position is relative to the creation transaction: slot and tx index in block of the trade we stand behind
                            let (dslot, didx) = if ins == 0 || ins <= base { (0i64, Some(0i64)) } else {
                                let t = &trades[ins - 1];
                                (t.slot as i64 - c_slot as i64, create_idx.filter(|_| t.slot == c_slot).map(|ci| t.index - ci))
                            };
                            // whom we must beat to land at k: the trade currently in that place
                            let (nslot, nidx, njito) = trades.get(ins).map_or((None, None, None), |t| (Some(t.slot as i64 - c_slot as i64),
                                create_idx.filter(|_| t.slot == c_slot).map(|ci| t.index - ci), Some(t.jito_tip)));
                            grid.insert(format!("k{k}|{size}|{ename}"), json!({"net": net, "sol_before": res.sol_before, "flow": res.flow, "be_flow": res.be_flow, "exit_slot_offset": res.exit_slot.saturating_sub(c_slot), "sells": res.sells, "dslot": dslot, "didx": didx,
                                "next_dslot": nslot, "next_didx": nidx, "next_jito": njito, "slot_ms": slot_ms(c_slot)}));
                            if k < 7 {
                                w_sum += weights[k] * net;
                            }
                        }
                    }
                    // "how to enter and exit" table: for each latency L, insert after all creation-slot trades
                    // with tx index ≤ creation index + 1.5 × L (as in econ_model); 0 ms = right after the creator's transaction
                    // entry policy: the first position k in 2..=max_k where the mean SOL of other trades ahead of us ≥ signal_sol;
                    // key P|… is the signal result, k2t|… the k2 entry for a team from the list (chosen at aggregation by the team flag)
                    // Ф8: place of t2 in the block (tx index of t2 minus tx index of creation); team entries are not exempt
                    let t2_didx = trades.get(base + 1).filter(|t| t.slot == c_slot).and_then(|t| create_idx.map(|ci| t.index - ci));
                    let f8_ok = cfg.max_t2_idx.map_or(true, |m| t2_didx.map_or(false, |d| d <= m));
                    if f8_ok {
                        let mut entered = None;
                        for k in 2..=cfg.max_k {
                            let ins = base + k;
                            if ins > trades.len() { break; }
                            // past the creation slot (+ window) the inflow is gone: no entry
                            if trades[ins - 1].slot > c_slot + cfg.slot_window { break; }
                            if splits_tx(trades, ins) { continue; }
                            let ahead: f64 = trades[base..ins].iter().map(|t| if t.is_buy { t.sol as f64 } else { -(t.sol as f64) }).sum::<f64>() / 1e9;
                            if ahead / k as f64 >= cfg.signal_sol {
                                entered = Some((k, ins, ahead));
                                break;
                            }
                        }
                        if let Some((k, ins, ahead)) = entered {
                            // land right after tx_k, in its slot
                            let tk = &trades[ins - 1];
                            let drop = |t: &Trade| t.is_buy && t.slot == tk.slot && t.index > tk.index && (cfg.drop_same_slot_buys || cfg.fail_sigs.contains(&t.sig));
                            if let Some(res) = simulate_at_until(trades, ins, tk.slot, horizon, *size, *rule, costs(cfg, fee), &drop) {
                                grid.insert(format!("P|{size}|{ename}"), json!({"net": res.pnl - cfg.realization - cfg.realization_per_sol * size, "k": k, "ahead_sol": ahead, "t2_didx": t2_didx,
                                    "flow": res.flow, "be_flow": res.be_flow, "failed": res.failed, "failed_sol": res.failed_sol}));
                            }
                        }
                        if base + 2 <= trades.len() && trades[base + 1].slot <= c_slot + cfg.slot_window && !splits_tx(trades, base + 2) {
                            let tk = &trades[base + 1];
                            let drop = |t: &Trade| t.is_buy && t.slot == tk.slot && t.index > tk.index && (cfg.drop_same_slot_buys || cfg.fail_sigs.contains(&t.sig));
                            if let Some(res) = simulate_at_until(trades, base + 2, tk.slot, horizon, *size, *rule, costs(cfg, fee), &drop) {
                                grid.insert(format!("k2t|{size}|{ename}"), json!({"net": res.pnl - cfg.realization - cfg.realization_per_sol * size, "k": 2, "t2_didx": t2_didx, "flow": res.flow, "be_flow": res.be_flow, "failed": res.failed, "failed_sol": res.failed_sol}));
                            }
                        }
                    }
                    if let Some(ci) = create_idx {
                        // place in block: our transaction +Δ transactions after the creator's transaction, in its slot
                        for &dd in &cfg.deltas {
                            let ins = trades.iter().take_while(|x| x.slot == c_slot && x.index <= ci + dd).count().max(base);
                            if let Some(r) = simulate_at_until(&trades, ins, c_slot, horizon, *size, *rule, costs(&cfg, fee), &|_| false) {
                                grid.insert(format!("D{dd}|{size}|{ename}"), json!({"net": r.pnl - cfg.realization - cfg.realization_per_sol * size, "k": ins - base, "sol_before": r.sol_before, "flow": r.flow, "be_flow": r.be_flow, "entry_model": "fixed_delta_assumed"}));
                            }
                        }
                        for &l in &cfg.latencies {
                            let d = (l as f64 * 1.5) as i64;
                            let ins = trades.iter().take_while(|x| x.slot == c_slot && x.index <= ci + d).count().max(base);
                            if let Some(r) = simulate_at_until(&trades, ins, c_slot, horizon, *size, *rule, costs(&cfg, fee), &|_| false) {
                                let didx = if ins == base { 0 } else { trades[ins - 1].index - ci };
                                grid.insert(format!("L{l}|{size}|{ename}"), json!({"net": r.pnl - cfg.realization - cfg.realization_per_sol * size, "k": ins - base, "didx": didx}));
                            }
                        }
                    }
                    // Entry in later slots (reaction missed the creator's slot): N{j}a = first trades of the token in slot
                    // creation + j, N{j}m = after half of the token's trades in it, N{j}z = after all. The exit counts from that slot.
                    for j in 1..=2u64 {
                        let s = c_slot + j;
                        let before = trades.iter().take_while(|x| x.slot < s).count().max(base);
                        let in_s = trades.iter().skip(before).take_while(|x| x.slot == s).count();
                        for (tag, ins) in [("a", before), ("m", before + in_s / 2), ("z", before + in_s)] {
                            if ins > trades.len() {
                                continue;
                            }
                            if let Some(r) = simulate_at_until(&trades, ins, s, horizon, *size, *rule, costs(&cfg, fee), &|_| false) {
                                grid.insert(format!("N{j}{tag}|{size}|{ename}"), json!({"net": r.pnl - cfg.realization - cfg.realization_per_sol * size, "k": ins - base}));
                            }
                        }
                    }
                    // Main entry: an explicit Δ in block or a latency; without an exact index Δ is not replaced by the model distribution.
                    if let (Some(dd), Some(ci)) = (cfg.entry_delta, create_idx) {
                        let ins = trades.iter().take_while(|x| x.slot == c_slot && x.index <= ci + dd).count().max(base);
                        weighted.insert("lat_k".into(), json!(ins - base));
                        weighted.insert("entry_k".into(), json!(ins - base));
                        weighted.insert("entry_didx".into(), json!(dd));
                        weighted.insert("previous_token_didx".into(), json!(if ins == base { 0 } else { trades[ins - 1].index - ci }));
                        weighted.insert("entry_model".into(), json!("fixed_delta_assumed"));
                        let v = simulate_at_until(&trades, ins, c_slot, horizon, *size, *rule, costs(&cfg, fee), &|_| false).map(|r| r.pnl - cfg.realization - cfg.realization_per_sol * size);
                        if let Some(v) = v {
                            weighted.insert(format!("{size}|{ename}"), json!(v));
                        }
                    } else if let (Some(ms), Some(ci)) = (cfg.latency_ms, create_idx) {
                        let d = (ms as f64 * 1.5) as i64;
                        let ins = trades.iter().take_while(|x| x.slot == c_slot && x.index <= ci + d).count().max(base);
                        weighted.insert("lat_k".into(), json!(ins - base));
                        let v = simulate_at_until(&trades, ins, c_slot, horizon, *size, *rule, costs(&cfg, fee), &|_| false).map(|r| r.pnl - cfg.realization - cfg.realization_per_sol * size);
                        if let Some(v) = v {
                            weighted.insert(format!("{size}|{ename}"), json!(v));
                        }
                    } else if cfg.entry_delta.is_none() {
                        weighted.insert(format!("{size}|{ename}"), json!(w_sum));
                    }
                }
            }
    (grid, weighted)
}

/// Recompute a live run with the current simulator: the same launches from the journal (`--live-file`), tapes again from RPC
/// (saved to data/g2/tapes, source = live, so the run is reproducible without RPC), team flag as in the live run.
/// Pace: journal launches per `--minutes` minutes. Summary: `--summary-out` (as in live).
fn relive(cfg: &Cfg, weights: &[f64; 7]) -> Result<()> {
    let r = root();
    let path = cfg.live_file.clone().ok_or_else(|| anyhow::anyhow!("--live-file data/g2/live/live_<ts>.jsonl is required"))?;
    let recs = read_jsonl(Path::new(&path))?;
    let mut rpc: Option<Rpc> = None;
    let mut done: Vec<Value> = Vec::new();
    let (mut n_fetch, mut n_complete, mut n_skip_mayhem) = (0usize, 0usize, 0usize);
    for rec in &recs {
        let mint = rec["mint"].as_str().unwrap_or("");
        let cs = rec["create_slot"].as_u64().unwrap_or(0);
        let tp = r.join(format!("data/g2/tapes/{mint}.json.gz"));
        let row = match read_jsonl(&tp).ok().and_then(|v| v.into_iter().next()) {
            Some(row) => row,
            None => {
                if rpc.is_none() {
                    rpc = Some(Rpc::from_env()?);
                }
                let Ok(txs) = rpc.as_ref().unwrap().txs_for_address(mint, cs, cs + cfg.tape_slots, cfg.tape_max_txs) else { continue };
                n_fetch += 1;
                let mut create = None;
                let mut trades: Vec<Trade> = Vec::new();
                for t in &txs {
                    let (c, tr) = msim::pump::parse(t);
                    if let Some(c) = c { if c.mint == mint { create = Some(c); } }
                    trades.extend(tr.into_iter().filter(|x| x.mint == mint && x.slot <= cs + cfg.tape_slots));
                }
                trades.sort_by_key(|t| (t.slot, t.index));
                if create.is_none() {
                    continue;
                }
                let row = json!({"mint": mint, "source": "live", "create": create, "trades": trades, "complete": txs.len() < cfg.tape_max_txs});
                msim::io::write_jsonl(&tp, &[row.clone()])?;
                row
            }
        };
        let Ok(mut trades) = serde_json::from_value::<Vec<Trade>>(row["trades"].clone()) else { continue };
        if trades.is_empty() {
            continue;
        }
        let csig = row["create"]["sig"].as_str().unwrap_or("");
        let cslot = row["create"]["slot"].as_u64().unwrap_or(cs);
        trades.retain(|t| t.slot <= cslot + cfg.tape_slots);
        for t in trades.iter_mut() {
            t.in_create = t.sig == csig;
        }
        let mayhem = row["create"]["mayhem"].as_bool().unwrap_or(false);
        if cfg.no_mayhem && mayhem {
            n_skip_mayhem += 1;
            continue;
        }
        let complete = row["complete"] != false;
        n_complete += complete as usize;
        let base = trades.iter().position(|t| !t.in_create).unwrap_or(trades.len());
        let fee = tape_fees(&trades, cslot, cfg.create_slot_fee);
        let cidx = row["create"]["index"].as_i64();
        let horizon = msim::sim::tape_horizon(&trades, cslot, cfg.tape_slots, complete);
        let (grid, weighted) = evaluate_h(&trades, base, cslot, cidx, fee, cfg, weights, horizon);
        let mut x = rec.clone();
        x["grid"] = Value::Object(grid);
        x["weighted"] = Value::Object(weighted);
        x["trades"] = json!(trades.len());
        x["complete"] = json!(complete);
        x["tape"] = json!("rpc");
        x["mayhem"] = json!(mayhem);
        done.push(x);
    }
    let coverage = n_complete as f64 / recs.len().max(1) as f64;
    let pace = done.len() as f64 / cfg.minutes.max(1) as f64 * 1440.0;
    eprintln!("relive: {} of {} journal launches, tapes downloaded {n_fetch}, complete {n_complete}, Mayhem skipped {n_skip_mayhem}; pace {:.0} a day",
        done.len(), recs.len(), pace);
    let pol = policy_table(&done, cfg, pace);
    if let Some(p) = &cfg.summary_out {
        let mut sm = summary(&done, cfg, pace, "live", coverage);
        sm["policy"] = pol;
        sm["live_file"] = json!(path);
        std::fs::write(p, serde_json::to_string_pretty(&sm)?)?;
        eprintln!("summary: {p}");
    }
    if let Some(o) = &cfg.out {
        msim::io::write_jsonl(Path::new(o), &done)?;
    }
    Ok(())
}

fn backtest(cfg: &Cfg, weights: &[f64; 7], team_creators: &HashSet<String>, team_funders: &HashSet<String>) -> Result<()> {
    let (done, per_day, eligible) = bt_collect(cfg, weights, team_creators, team_funders)?;
    let coverage = done.len() as f64 / eligible.max(1) as f64;
    if let Some(p) = &cfg.out {
        msim::io::write_jsonl(Path::new(p), &done)?;
        eprintln!("per-launch results: {p}");
    }
    earnings(&done, cfg, per_day, coverage);
    by_position(&done, cfg, per_day);
    block_table(&done, cfg);
    positions_table(&done, cfg, true);
    let pol = policy_table(&done, cfg, per_day);
    if let Some(p) = &cfg.summary_out {
        let mut sm = summary(&done, cfg, per_day, "backtest", coverage);
        sm["policy"] = pol;
        std::fs::write(p, serde_json::to_string_pretty(&sm)?)?;
        eprintln!("summary: {p}");
    }
    Ok(())
}

/// Replay of saved tapes: result per launch of the period (shared by backtest and team building).
fn bt_collect(cfg: &Cfg, weights: &[f64; 7], team_creators: &HashSet<String>, team_funders: &HashSet<String>) -> Result<(Vec<Value>, f64, usize)> {
    let r = root();
    // own data + downloaded by fetch mode
    let mut fr = read_jsonl(&r.join("data/g2/creator_funders.jsonl")).unwrap_or_default();
    fr.extend(read_jsonl(&r.join("data/g2/fetched/funders.jsonl")).unwrap_or_default());
    let funders: HashMap<String, Option<String>> = fr.iter().filter(|f| f["history_complete"].as_bool().unwrap_or(true)).map(|f| (f["creator"].as_str().unwrap_or("").to_string(), f["funder"].as_str().map(String::from))).collect();
    // no file: no data yet (--mode fetch); one record per mint
    let launches = merge_launches(read_jsonl(&r.join("data/g2/launches.jsonl")).unwrap_or_default(), read_jsonl(&r.join("data/g2/fetched/launches.jsonl")).unwrap_or_default());
    let windows = read_jsonl(&r.join("data/g2/fetched/windows.jsonl")).unwrap_or_default();
    // creator from the event (fee receiver) if known: data/g2/creators/*.jsonl {mint, creator}
    let mut ev_creator: HashMap<String, String> = HashMap::new();
    if let Ok(rd) = std::fs::read_dir(r.join("data/g2/creators")) {
        for e in rd.flatten() {
            for x in read_jsonl(&e.path()).unwrap_or_default() {
                if let (Some(m), Some(c)) = (x["mint"].as_str(), x["creator"].as_str()) {
                    ev_creator.insert(m.to_string(), c.to_string());
                }
            }
        }
    }
    let in_team = |l: &Value| -> bool {
        let signer = l["creator"].as_str().unwrap_or("");
        let ev = ev_creator.get(l["mint"].as_str().unwrap_or("")).map(String::as_str);
        [Some(signer), ev].into_iter().flatten().any(|c| team_creators.contains(c) || funders.get(c).cloned().flatten().map_or(false, |f| team_funders.contains(&f)))
    };
    let in_period = |l: &Value| -> bool {
        let t = l["time"].as_i64().unwrap_or(0);
        cfg.from.map_or(true, |f| t >= f) && cfg.to.map_or(true, |x| t < x)
    };
    let ok = |l: &Value| l["dev_buy"].as_f64().unwrap_or(0.0) >= cfg.dev_min && l["platform"] != "Pump.fun site" && in_period(l);
    // per-day scaling: share of eligible launches in the control sample × 24,336 launches a day
    let ctrl: Vec<&Value> = launches.iter().filter(|l| l["source"] == "control" && in_period(l)).collect();
    let share = ctrl.iter().filter(|l| ok(l) && (!cfg.team_only || in_team(l))).count() as f64 / ctrl.len().max(1) as f64;
    // launches a day: from downloaded windows of this period (if any), otherwise 24,336 (Oct–Nov)
    let wn: Vec<&Value> = windows.iter().filter(|w| { let t = w["time"].as_i64().unwrap_or(0); cfg.from.map_or(true, |f| t >= f) && cfg.to.map_or(true, |x| t < x) }).collect();
    let lpd = if wn.is_empty() { 24_336.0 } else {
        let estimated: f64 = wn.iter().map(|w| w["creates"].as_f64().unwrap_or(0.0) * slots_per_day(w["from_slot"].as_u64().unwrap_or(0))).sum();
        estimated / wn.iter().map(|w| w["slots"].as_f64().unwrap_or(1.0)).sum::<f64>()
    };
    let per_day = share * lpd;
    if ctrl.is_empty() {
        eprintln!("backtest: no data for the period; download it: --mode fetch --from … --to … (or --fetch)");
    }
    eprintln!("backtest: launches a day {:.0} ({})", lpd, if wn.is_empty() { "Oct–Nov default" } else { "from downloaded windows of the period" });
    let mut done: Vec<Value> = Vec::new();
    let mut eligible = 0usize;
    // Mayhem flag from creation transactions, fetched for old tapes (optional data/g2/mayhem.jsonl)
    let mayhem_flags: HashMap<String, bool> = read_jsonl(&r.join("data/g2/mayhem.jsonl")).unwrap_or_default().iter()
        .filter_map(|v| Some((v["mint"].as_str()?.to_string(), v["mayhem"].as_bool()?))).collect();
    for l in launches.iter().filter(|l| ok(l) && (!cfg.team_only || in_team(l)) && (cfg.sample == "all" || l["source"] == "control")) {
        eligible += 1;
        let mint = l["mint"].as_str().unwrap_or("");
        let Ok(rows) = read_jsonl(&r.join(format!("data/g2/tapes/{mint}.json.gz"))) else { continue };
        let Ok(mut trades) = serde_json::from_value::<Vec<Trade>>(rows[0]["trades"].clone()) else { continue };
        if trades.is_empty() {
            continue;
        }
        let cs = rows[0]["create"]["sig"].as_str().unwrap_or("");
        let cslot = rows[0]["create"]["slot"].as_u64().unwrap_or(0);
        trades.retain(|t| t.slot <= cslot + cfg.tape_slots);
        for t in trades.iter_mut() {
            t.in_create = t.sig == cs;
        }
        let base = trades.iter().position(|t| !t.in_create).unwrap_or(trades.len());
        let fee = tape_fees(&trades, cslot, cfg.create_slot_fee);
        let cidx = rows[0]["create"]["index"].as_i64();
        // Mayhem mode: flag from the creation transaction (new tapes; data/g2/mayhem.jsonl for old ones), otherwise from
        // Mayhem program trades in the tape (finds ~94% of such tokens, no false positives)
        let (mayhem, mayhem_src) = if let Some(b) = rows[0]["create"]["mayhem"].as_bool() {
            (b, "create")
        } else if let Some(b) = mayhem_flags.get(mint) {
            (*b, "create")
        } else {
            (trades.iter().any(|t| t.fee_bps == 0 && t.creator_fee_bps == 0), "tape")
        };
        if cfg.no_mayhem && mayhem {
            eligible -= 1;
            continue;
        }
        // observation horizon: full tape = creation slot + tape_slots; truncated = the slot before the last trade
        let complete = rows[0]["complete"] != false;
        let horizon = msim::sim::tape_horizon(&trades, cslot, cfg.tape_slots, complete);
        let (grid, weighted) = evaluate_h(&trades, base, cslot, cidx, fee, cfg, weights, horizon);
        let cjito = rows[0]["create"]["jito_tip"].as_u64().unwrap_or(0) > 0;
        let signer = l["creator"].as_str().unwrap_or("");
        let event = ev_creator.get(mint).map(String::as_str);
        done.push(json!({"mint": mint, "creator": l["creator"], "event_creator": event, "source": l["source"], "team": in_team(l), "time": l["time"], "dev": l["dev_buy"], "mayhem": mayhem, "mayhem_src": mayhem_src, "create_index": cidx, "create_jito": cjito, "trades": trades.len(),
            "funder_signer": funders.get(signer).cloned().flatten(), "funder_creator": event.and_then(|w| funders.get(w).cloned().flatten()), "grid": grid, "weighted": weighted}));
    }
    let coverage = done.len() as f64 / eligible.max(1) as f64;
    eprintln!("backtest: launches {} (sample: {}), eligible share in control {:.2}% → {:.0} a day", done.len(), if cfg.sample == "all" { "control + G2 tokens, biased upwards" } else { "random launches" }, share * 100.0, per_day);
    eprintln!("backtest: tapes for {}/{eligible} ({:.1}%; truncated ones count up to the observation horizon); with coverage < 95% ✓ and --apply are blocked", done.len(), coverage * 100.0);
    Ok((done, per_day, eligible))
}

/// Team list build (--mode teams): training on [--train-from, --train-to), check on [--test-from, --test-to).
/// Data: saved tapes (control + a sample of G2 tokens) and live journals data/g2/live/*.jsonl (all caught candidates).
/// Launch result: one G2-style strategy filter: position k2, 3 SOL entry, exit after the full next slot, net.
/// Team: by creator and by signer (deployer): the first-SOL source if the wallet history is complete, otherwise the wallet itself.
/// Rules: D (default) shrunk mean Σ/(n + --shrink 5) > --min-mean 0.05; A: n ≥ --min-n 3 and mean > 0; E: n ≥ 3 and mean > 0.1.
fn teams(cfg: &Cfg, weights: &[f64; 7]) -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let get = |k: &str| args.iter().position(|a| a == k).and_then(|i| args.get(i + 1)).cloned();
    let tr0 = get("--train-from").and_then(|d| date_ts(&d)).unwrap_or(0);
    let tr1 = get("--train-to").and_then(|d| date_ts(&d)).unwrap_or(i64::MAX);
    let te0 = get("--test-from").and_then(|d| date_ts(&d)).unwrap_or(tr1);
    let te1 = get("--test-to").and_then(|d| date_ts(&d)).unwrap_or(i64::MAX);
    let rule = get("--rule").unwrap_or("D".into());
    let shrink: f64 = get("--shrink").and_then(|x| x.parse().ok()).unwrap_or(5.0);
    let min_mean: f64 = get("--min-mean").and_then(|x| x.parse().ok()).unwrap_or(if rule == "E" { 0.1 } else if rule == "A" { 0.0 } else { 0.05 });
    let min_n: usize = get("--min-n").and_then(|x| x.parse().ok()).unwrap_or(3);
    let source = get("--teams-source").unwrap_or("all".into()); // all | control | live
    let r = root();
    // 1) per-launch results from tapes
    let mut c2 = cfg.clone();
    c2.team_only = false;
    c2.sample = "all".into();
    c2.dev_min = 0.5; // teams train on all candidates from 0.5 SOL (more data); the entry threshold comes from the config
    c2.from = Some(tr0);
    c2.to = Some(te1);
    c2.sizes = vec![3.0];
    c2.exits = vec![parse_rule("time:1").unwrap()];
    c2.positions = vec![2];
    c2.entry_delta = None;
    c2.latency_ms = None;
    c2.deltas = vec![];
    c2.latencies = vec![];
    let (mut done, _, bt_eligible) = bt_collect(&c2, weights, &HashSet::new(), &HashSet::new())?;
    let bt_coverage = done.len() as f64 / bt_eligible.max(1) as f64;
    // 2) live journals
    if let Ok(rd) = std::fs::read_dir(r.join("data/g2/live")) {
        for e in rd.flatten().filter(|e| e.path().extension().map_or(false, |x| x == "jsonl")) {
            for mut x in read_jsonl(&e.path()).unwrap_or_default() {
                if x["complete"] == false || (x["gap"] == true && x["tape"] != "rpc") || x["grid"][TEAM_METRIC]["net"].is_null() {
                    continue;
                }
                x["source"] = json!("live");
                done.push(x);
            }
        }
    }
    // 3) funders: complete history → "funder", otherwise the wallet itself
    let mut fund: HashMap<String, (Option<String>, bool)> = HashMap::new();
    for p in ["data/g2/creator_funders.jsonl", "data/g2/fetched/funders.jsonl"] {
        for f in read_jsonl(&r.join(p)).unwrap_or_default() {
            fund.insert(f["creator"].as_str().unwrap_or("").into(), (f["funder"].as_str().map(String::from), f["history_complete"].as_bool().unwrap_or(false)));
        }
    }
    let key = |w: &str, live_funder: Option<&str>| -> String {
        match (fund.get(w), live_funder) {
            (Some((Some(f), true)), _) => format!("funder {f}"),
            (None, Some(f)) => format!("funder {f}"),
            _ => format!("wallet {w}"),
        }
    };
    let keys = |d: &Value| -> HashSet<String> {
        let mut k = HashSet::new();
        for (w, lf) in [(d["creator"].as_str(), d["funder_creator"].as_str()), (d["event_creator"].as_str(), None), (d["signer"].as_str(), d["funder_signer"].as_str())] {
            if let Some(w) = w.filter(|w| !w.is_empty()) {
                k.insert(key(w, lf));
            }
        }
        k
    };
    let net = |d: &Value| d["grid"][TEAM_METRIC]["net"].as_f64();
    let t = |d: &Value| d["time"].as_i64().unwrap_or(0);
    let src_ok = |d: &Value| match source.as_str() { "control" => d["source"] == "control", "live" => d["source"] == "live", _ => true };
    // 4) team statistics on training
    let mut st: HashMap<String, (usize, f64, usize, HashSet<String>)> = HashMap::new();
    for d in done.iter().filter(|d| t(d) >= tr0 && t(d) < tr1 && src_ok(d)) {
        let Some(v) = net(d) else { continue };
        for k in keys(d) {
            let e = st.entry(k).or_default();
            e.0 += 1;
            e.1 += v;
            e.2 += (d["source"] == "g2") as usize;
            for w in [d["creator"].as_str(), d["event_creator"].as_str(), d["signer"].as_str()].into_iter().flatten() {
                e.3.insert(w.to_string());
            }
        }
    }
    let pass = |n: usize, sum: f64| -> bool {
        match rule.as_str() {
            "A" | "E" => n >= min_n && sum / n as f64 > min_mean,
            _ => sum / (n as f64 + shrink) > min_mean,
        }
    };
    let list: HashSet<String> = st.iter().filter(|(_, v)| pass(v.0, v.1)).map(|(k, _)| k.clone()).collect();
    // 5) out-of-sample check: random and live launches
    let test: Vec<&Value> = done.iter().filter(|d| t(d) >= te0 && t(d) < te1 && (d["source"] == "control" || d["source"] == "live")).collect();
    let stat = |xs: &[f64]| -> String { if xs.is_empty() { return "—".into(); } let n = xs.len() as f64; let m = xs.iter().sum::<f64>() / n;
        let se = (xs.iter().map(|x| (x - m).powi(2)).sum::<f64>() / n).sqrt() / n.sqrt();
        format!("{m:+.3} [{:+.3}; {:+.3}] {}", m - 1.645 * se, m + 1.645 * se, profit_mark(xs.len(), m, se)) };
    let all: Vec<f64> = test.iter().filter_map(|d| net(d)).collect();
    let sel: Vec<f64> = test.iter().filter(|d| !keys(d).is_disjoint(&list)).filter_map(|d| net(d)).collect();
    let sel_obs: Vec<(f64, String)> = test.iter().filter(|d| !keys(d).is_disjoint(&list)).filter_map(|d| net(d).map(|x| (x, cluster_of(d)))).collect();
    let sel_mean = if sel.is_empty() { 0.0 } else { sel.iter().sum::<f64>() / sel.len() as f64 };
    let (sel_clusters, sel_ci_lo, sel_ci_hi, cluster_verified) = cluster_profit(&sel_obs, sel_mean);
    let verified = cluster_verified && bt_coverage >= 0.95;
    eprintln!("\n=== TEAM LIST BUILD (rule {rule}{}; data: {source}) ===", if rule == "D" { format!(": Σ/(n+{shrink}) > {min_mean}") } else { format!(": n ≥ {min_n}, mean > {min_mean}") });
    eprintln!("   training: {} launches with a result; teams with data {}, passed into the list {}", done.iter().filter(|d| t(d) >= tr0 && t(d) < tr1 && src_ok(d) && net(d).is_some()).count(), st.len(), list.len());
    eprintln!("   check (random + live launches): all candidates {} (n={}); by the list {} (n={}, share {:.0}%)",
        stat(&all), all.len(), stat(&sel), sel.len(), sel.len() as f64 / all.len().max(1) as f64 * 100.0);
    eprintln!("   --apply gate: n={}, teams={}, mean {:+.3}, bootstrap 90% [{:+.3}; {:+.3}], tape coverage {:.1}%: {}",
        sel.len(), sel_clusters, sel_mean, sel_ci_lo, sel_ci_hi, bt_coverage * 100.0, if verified { "✓" } else { "not passed" });
    // 6) list in watchlist.csv format
    let mut rows: Vec<(usize, String)> = Vec::new();
    for k in &list {
        let (n, sum, g2n, ws) = &st[k];
        let (typ, addr) = k.split_once(' ').unwrap_or(("wallet", k));
        let tx: Vec<f64> = test.iter().filter(|d| keys(d).contains(k)).filter_map(|d| net(d)).collect();
        let tm = if tx.is_empty() { String::new() } else { format!("{:.3}", tx.iter().sum::<f64>() / tx.len() as f64) };
        let mut wl: Vec<&String> = ws.iter().collect();
        wl.sort();
        rows.push((*n, format!("{},{addr},{},{n},{g2n},{:.3},{},,{tm},{}", if typ == "funder" { "funder" } else { "creator" }, ws.len(), sum / *n as f64, tx.len(),
            wl.iter().map(|w| w.as_str()).collect::<Vec<_>>().join(" "))));
    }
    rows.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
    let mut csv = String::from("type,address,creators,train_launches,g2_took_train,pos0_net_train,test_launches,pos0_net_test,k2_3sol_time1_net_test,creator_wallets\n");
    for (_, l) in &rows {
        csv.push_str(l);
        csv.push('\n');
    }
    let out = get("--list-out").unwrap_or("data/g2/watchlist_teams.csv".into());
    let out_p = if Path::new(&out).is_absolute() { PathBuf::from(&out) } else { r.join(&out) };
    std::fs::write(&out_p, &csv)?;
    eprintln!("   list: {} teams → {} (column pos0_net_train: mean strategy result on training)", rows.len(), out_p.display());
    if args.iter().any(|a| a == "--apply") {
        if verified {
            let cur = r.join("data/g2/watchlist.csv");
            if cur.exists() {
                std::fs::copy(&cur, r.join("data/g2/watchlist_prev.csv"))?;
            }
            std::fs::write(&cur, &csv)?;
            eprintln!("   watchlist.csv replaced (previous one: watchlist_prev.csv)");
        } else {
            eprintln!("   --apply not done: needs tape coverage ≥ 95%, ≥ 30 trades, ≥ 10 teams and a clustered 90% lower bound > 0");
        }
    }
    Ok(())
}

fn report(done: &[Value], n_create: u64, n_dev: u64, el: Duration, cfg: &Cfg) {
    let mins = el.as_secs_f64() / 60.0;
    let sel: Vec<&Value> = done.iter().filter(|d| !cfg.team_only || d["team"] == true).collect();
    let team_n = done.iter().filter(|d| d["team"] == true).count();
    eprintln!("[{:.1} min] launches {} ({:.0}/min), creator ≥ {} SOL: {}, closed {}, of them teams from the list: {}",
        mins, n_create, n_create as f64 / mins.max(1e-9), cfg.dev_min, n_dev, done.len(), team_n);
    // for every combination position × size × exit
    let mut acc: std::collections::BTreeMap<String, (u32, f64, u32)> = std::collections::BTreeMap::new();
    for d in &sel {
        for (k, v) in d["grid"].as_object().into_iter().flatten().filter(|(k, _)| !k.starts_with('L') && !k.starts_with('D') && !k.starts_with('P') && !k.starts_with("k2t")) {
            let e = acc.entry(k.clone()).or_default();
            let x = v["net"].as_f64().unwrap_or(0.0);
            e.0 += 1;
            e.1 += x;
            if x > 0.0 {
                e.2 += 1;
            }
        }
        if cfg.latency_ms.is_some() || cfg.entry_delta.is_some() {
            for (k, v) in d["weighted"].as_object().into_iter().flatten().filter(|(k, _)| !["lat_k", "entry_k", "entry_didx", "previous_token_didx", "entry_model"].contains(&k.as_str())) {
                let prefix = cfg.entry_delta.map_or_else(|| format!("by latency {} ms", cfg.latency_ms.unwrap()), |d| format!("by place +{d}"));
                let e = acc.entry(format!("{prefix}|{k}")).or_default();
                let x = v.as_f64().unwrap_or(0.0);
                e.0 += 1;
                e.1 += x;
                if x > 0.0 {
                    e.2 += 1;
                }
            }
        }
    }
    for (k, (n, s, w)) in &acc {
        if (cfg.latency_ms.is_some() || cfg.entry_delta.is_some()) && !k.starts_with("by latency") && !k.starts_with("by place") {
            continue;
        }
        let per_day = s / mins.max(1e-9) * 1440.0;
        eprintln!("   {:44} trades {:4}  result {:+.3} SOL/trade  profitable {:3.0}%  → {:+.0} SOL/day", k, n, s / *n as f64, *w as f64 / *n as f64 * 100.0, per_day);
    }
}

/// Paper trade: one line per closed launch, result by position for the largest size and every exit.
fn paper_line(rec: &Value, cfg: &Cfg) {
    if cfg.latency_ms.is_some() || cfg.entry_delta.is_some() {
        return;
    }
    let size = cfg.sizes.iter().cloned().fold(0.0, f64::max);
    let mut parts = Vec::new();
    for (ename, _) in &cfg.exits {
        let mut ks = Vec::new();
        for k in &cfg.positions {
            let v = rec["grid"][format!("k{k}|{size}|{ename}")]["net"].as_f64();
            ks.push(v.map_or("   —  ".to_string(), |x| format!("{x:+.2}")));
        }
        parts.push(format!("{ename}: {}", ks.join(" ")));
    }
    eprintln!("  paper {} {} creator {:.2} SOL, trades {:3} | {} SOL, k={:?} | {}",
        &rec["mint"].as_str().unwrap_or("")[..8], if rec["team"] == true { "TEAM" } else { "    " },
        rec["dev"].as_f64().unwrap_or(0.0), rec["trades"].as_u64().unwrap_or(0), size, cfg.positions, parts.join(" | "));
}

/// Final matrix "position × exit" (mean SOL per trade, share profitable) for the largest size.
fn matrix(done: &[Value], cfg: &Cfg, title: &str, team: bool) {
    if cfg.latency_ms.is_some() || cfg.entry_delta.is_some() {
        return;
    }
    let sel: Vec<&Value> = done.iter().filter(|d| !team || d["team"] == true).collect();
    for size in &cfg.sizes {
        eprintln!("\nmatrix ({title}, {} launches, entry {size} SOL): mean SOL/trade (profitable %)", sel.len());
        let mut head = format!("   {:>4}", "pos");
        for (e, _) in &cfg.exits {
            head += &format!(" | {:>28}", e.chars().take(28).collect::<String>());
        }
        eprintln!("{head}");
        for k in &cfg.positions {
            let mut line = format!("   k={:<2}", k);
            for (e, _) in &cfg.exits {
                let xs: Vec<f64> = sel.iter().filter_map(|d| d["grid"][format!("k{k}|{size}|{e}")]["net"].as_f64()).collect();
                if xs.is_empty() {
                    line += &format!(" | {:>28}", "—");
                } else {
                    let m = xs.iter().sum::<f64>() / xs.len() as f64;
                    let w = xs.iter().filter(|x| **x > 0.0).count() as f64 / xs.len() as f64 * 100.0;
                    line += &format!(" | {:>28}", format!("{m:+.3} ({w:.0}%, n={})", xs.len()));
                }
            }
            eprintln!("{line}");
        }
    }
}

/// Place in block from the creator's transaction: our buy in its slot +Δ transactions later. How many other trades of the token
/// execute first (position k), how often we are still first, result per exit; separately for creation without and with a Jito bundle.
fn block_table(done: &[Value], cfg: &Cfg) {
    let short = |e: &str| -> String { if e.starts_with("time:") { format!("after {} sl", &e[5..]) } else if e.starts_with("ladder") { "ladder".into() } else if e.starts_with("trail") { "trailing".into() } else { e.into() } };
    let cell = |xs: &[f64]| -> String { if xs.is_empty() { return "—".into(); } let n = xs.len() as f64; let m = xs.iter().sum::<f64>() / n;
        let se = (xs.iter().map(|x| (x - m).powi(2)).sum::<f64>() / n).sqrt() / n.sqrt();
        format!("{m:+.3} {}", profit_mark(xs.len(), m, se)) };
    for size in &cfg.sizes {
        for (title, f) in [("all launches", None), ("creation without a Jito bundle", Some(false)), ("creation in a Jito bundle", Some(true))] {
            let sel: Vec<&Value> = done.iter().filter(|d| f.map_or(true, |j| d["create_jito"].as_bool() == Some(j))).collect();
            if sel.is_empty() || sel.iter().all(|d| d["grid"].as_object().map_or(true, |o| !o.keys().any(|k| k.starts_with('D')))) {
                continue;
            }
            let mut head = String::new();
            for (e, _) in &cfg.exits {
                head += &format!(" | {:>10}", short(e));
            }
            eprintln!("\n=== PLACE IN BLOCK FROM THE CREATOR'S TRANSACTION: {title} (entry {size} SOL; {} launches) ===", sel.len());
            eprintln!("   {:>7} | {:>9} | {:>8} | {:>8}{head}", "land", "first k0", "k median", "k ≤ 2");
            for &dd in &cfg.deltas {
                let e0 = &cfg.exits[0].0;
                let ks: Vec<f64> = sel.iter().filter_map(|d| d["grid"][format!("D{dd}|{size}|{e0}")]["k"].as_f64()).collect();
                if ks.is_empty() {
                    continue;
                }
                let n = ks.len() as f64;
                let mut sk = ks.clone();
                sk.sort_by(|a, b| a.partial_cmp(b).unwrap());
                let mut line = format!("   {:>7} | {:>8.0}% | {:>8.0} | {:>7.0}%", format!("+{dd}"), ks.iter().filter(|x| **x == 0.0).count() as f64 / n * 100.0,
                    sk[sk.len() / 2], ks.iter().filter(|x| **x <= 2.0).count() as f64 / n * 100.0);
                for (e, _) in &cfg.exits {
                    let xs: Vec<f64> = sel.iter().filter_map(|d| d["grid"][format!("D{dd}|{size}|{e}")]["net"].as_f64()).collect();
                    line += &format!(" | {:>10}", cell(&xs));
                }
                eprintln!("{line}");
            }
        }
        eprintln!("   \"land +Δ\": hypothetical landing in the creator's slot Δ transactions after it; block length and the real hit rate are not modelled.");
        eprintln!("   k: how many other trades of the token execute before us. Real money needs a separate measurement of the actual Δ.");
    }
}

/// Slot places for the positions table: +Δ transactions in the creator's slot (from --deltas: 1, 20, 40, 60, 100) and the next slots.
fn rule_places(cfg: &Cfg) -> Vec<(String, String)> {
    let mut v: Vec<(String, String)> = cfg.deltas.iter().filter(|d| [1, 20, 40, 60, 100].contains(*d)).map(|d| (format!("D{d}"), format!("+{d} in creator slot"))).collect();
    for (k, l) in [("N1a", "slot +1, first"), ("N1m", "slot +1, middle"), ("N2a", "slot +2, first")] {
        v.push((k.into(), l.into()));
    }
    v
}

/// Conditions visible in the creation transaction: a Jito bundle at creation and the creator buy.
fn rule_conditions() -> Vec<(&'static str, &'static str, Box<dyn Fn(&Value) -> bool>)> {
    let dev = |d: &Value| d["dev"].as_f64().unwrap_or(0.0);
    let nj = |d: &Value| d["create_jito"].as_bool() == Some(false);
    vec![
        ("all", "all", Box::new(|_: &Value| true)),
        ("nojito_dev05_15", "no Jito, dev 0.5–1.5", Box::new(move |d: &Value| nj(d) && dev(d) >= 0.5 && dev(d) < 1.5)),
        ("nojito_dev15", "no Jito, dev ≥ 1.5", Box::new(move |d: &Value| nj(d) && dev(d) >= 1.5)),
        ("jito", "creation in Jito bundle", Box::new(|d: &Value| d["create_jito"].as_bool() == Some(true))),
    ]
}

/// POSITIONS TABLE: condition × slot place × position k × exit, one table.
/// Slot place: where our transaction stands (+Δ transactions after the creator or the next slot); k: how many other trades
/// of the token executed before us at that place (each launch has its own). The "all k" row is the place overall; rows k0…k3+
/// split the same launches by how many buyers ended up ahead of us. A cell is the mean net result per trade.
fn positions_table(done: &[Value], cfg: &Cfg, print: bool) -> Value {
    let stat = |xs: &[f64]| -> (f64, f64) { let n = xs.len() as f64; let m = xs.iter().sum::<f64>() / n;
        (m, (xs.iter().map(|x| (x - m).powi(2)).sum::<f64>() / n).sqrt() / n.sqrt()) };
    let mark = |n: usize, m: f64, se: f64| profit_mark(n, m, se);
    let short = |e: &str| -> String { if let Some(x) = e.strip_prefix("time:") { format!("exit {x} sl") } else if e.starts_with("trail") { "trailing".into() } else if e.starts_with("ladder") { "ladder".into() } else { e.into() } };
    let kb: [(&str, usize, usize); 5] = [("all k", 0, usize::MAX), ("k0", 0, 0), ("k1", 1, 1), ("k2", 2, 2), ("k3+", 3, usize::MAX)];
    let mut out = Vec::new();
    for size in &cfg.sizes {
        let e0 = cfg.exits[0].0.clone();
        if print {
            let mut head = String::new();
            for (e, _) in &cfg.exits {
                head += &format!(" | {:>11}", short(e));
            }
            eprintln!("\n=== POSITIONS: CONDITION × SLOT PLACE × k × EXIT (entry {size} SOL; net SOL per trade) ===");
            eprintln!("   {:<22} | {:<21} | {:<5} | {:>4} | {:>5}{head}", "condition", "slot place", "k", "n", "share");
        }
        for (ckey, ctitle, f) in rule_conditions() {
            let sel: Vec<&Value> = done.iter().filter(|d| f(d)).collect();
            if sel.len() < 10 {
                continue;
            }
            for (pk, plabel) in rule_places(cfg) {
                let total = sel.iter().filter(|d| d["grid"][format!("{pk}|{size}|{e0}")]["k"].is_number()).count();
                if total == 0 {
                    continue;
                }
                for (kname, lo, hi) in kb {
                    let sub: Vec<&&Value> = sel.iter().filter(|d| d["grid"][format!("{pk}|{size}|{e0}")]["k"].as_u64().map_or(false, |k| (k as usize) >= lo && (k as usize) <= hi)).collect();
                    if sub.len() < 5 {
                        continue;
                    }
                    let mut line = String::new();
                    let mut ex = serde_json::Map::new();
                    let mut best: Option<(String, f64, f64)> = None;
                    for (e, _) in &cfg.exits {
                        let xs: Vec<f64> = sub.iter().filter_map(|d| d["grid"][format!("{pk}|{size}|{e}")]["net"].as_f64()).collect();
                        if xs.is_empty() {
                            line += &format!(" | {:>11}", "—");
                            continue;
                        }
                        let (m, se) = stat(&xs);
                        line += &format!(" | {:>+9.3} {}", m, mark(xs.len(), m, se));
                        ex.insert(e.clone(), stats_json(&xs));
                        if best.as_ref().map_or(true, |b| m > b.1) {
                            best = Some((e.clone(), m, se));
                        }
                    }
                    if print {
                        eprintln!("   {:<22} | {:<21} | {:<5} | {:>4} | {:>4.0}%{line}", ctitle, plabel, kname, sub.len(), sub.len() as f64 / total as f64 * 100.0);
                    }
                    let (be, bm, bse) = best.unwrap_or_default();
                    out.push(json!({"size_sol": size, "condition": ckey, "condition_title": ctitle, "place": pk, "place_label": plabel, "k": kname,
                        "n": sub.len(), "share": sub.len() as f64 / total as f64, "exits": ex, "best_exit": be, "best_mean": bm, "best_verdict": mark(sub.len(), bm, bse)}));
                }
            }
        }
    }
    if print {
        eprintln!("   Slot place: where our transaction is: \"+Δ in creator slot\" = Δ transactions after it; \"slot +1, first\" = among the first trades");
        eprintln!("   of the token in the next slot. k: other trades of the token before us at this place; \"all k\": the place overall, \"share\": share of launches with this k.");
        eprintln!("   ✓: lower 90% bound > 0; ?: mean > 0, not proven; ✗: loss. Rows with n < 5 are hidden.");
    }
    json!(out)
}

fn cluster_of(d: &Value) -> String {
    for funder in [d["funder_creator"].as_str(), d["funder_signer"].as_str()] {
        if let Some(f) = funder.filter(|x| !x.is_empty()) {
            return format!("funder {f}");
        }
    }
    for wallet in [d["event_creator"].as_str(), d["signer"].as_str(), d["creator"].as_str()] {
        if let Some(w) = wallet.filter(|x| !x.is_empty()) {
            return format!("wallet {w}");
        }
    }
    "unknown".into()
}

fn cluster_ci90(obs: &[(f64, String)]) -> (usize, f64, f64) {
    let mut by_team = std::collections::BTreeMap::<String, (f64, usize)>::new();
    for (x, team) in obs {
        let e = by_team.entry(team.clone()).or_default();
        e.0 += *x;
        e.1 += 1;
    }
    let groups: Vec<(f64, usize)> = by_team.into_values().collect();
    if groups.is_empty() {
        return (0, f64::NAN, f64::NAN);
    }
    let g = groups.len();
    let mut seed = 0x9E3779B97F4A7C15u64 ^ (obs.len() as u64) ^ ((g as u64) << 32);
    let mut rnd = || { seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17; (seed >> 11) as f64 / (1u64 << 53) as f64 };
    let mut means = Vec::with_capacity(2000);
    for _ in 0..2000 {
        let (mut sum, mut n) = (0.0, 0usize);
        for _ in 0..g {
            let &(s, k) = &groups[(rnd() * g as f64) as usize % g];
            sum += s;
            n += k;
        }
        means.push(sum / n as f64);
    }
    means.sort_by(|a, b| a.partial_cmp(b).unwrap());
    (g, means[((means.len() - 1) as f64 * 0.05) as usize], means[((means.len() - 1) as f64 * 0.95) as usize])
}

fn cluster_profit(obs: &[(f64, String)], mean: f64) -> (usize, f64, f64, bool) {
    let (groups, lo, hi) = cluster_ci90(obs);
    (groups, lo, hi, obs.len() >= 30 && groups >= 10 && lo > 0.0 && mean > 0.0)
}

fn profit_mark(n: usize, mean: f64, se: f64) -> &'static str {
    if n >= 30 && mean - 1.645 * se > 0.0 { "✓" } else if mean > 0.0 { "?" } else { "✗" }
}

fn stats_json(xs: &[f64]) -> Value {
    if xs.is_empty() {
        return Value::Null;
    }
    let n = xs.len() as f64;
    let m = xs.iter().sum::<f64>() / n;
    let se = (xs.iter().map(|x| (x - m).powi(2)).sum::<f64>() / n).sqrt() / n.sqrt();
    json!({"n": xs.len(), "mean": m, "ci90": [m - 1.645 * se, m + 1.645 * se], "win": xs.iter().filter(|x| **x > 0.0).count() as f64 / n,
           "verdict": match profit_mark(xs.len(), m, se) { "✓" => "profit", "?" => "unproven", _ => "loss" }})
}

/// Table rows as JSON: for a set of keys "{prefix}|{size}|{exit}": results per exit, the best exit and a forecast.
fn exits_json(done: &[&Value], cfg: &Cfg, key: &dyn Fn(&str) -> String, lam: f64, rsd: f64, salt: u64) -> (Value, Value, Value) {
    let mut ex = serde_json::Map::new();
    let mut best: Option<(String, f64, Vec<f64>)> = None;
    for (e, _) in &cfg.exits {
        let xs: Vec<f64> = done.iter().filter_map(|d| d["grid"][key(e)]["net"].as_f64()).collect();
        if !xs.is_empty() {
            let m = xs.iter().sum::<f64>() / xs.len() as f64;
            if best.as_ref().map_or(true, |b| m > b.1) {
                best = Some((e.clone(), m, xs.clone()));
            }
        }
        ex.insert(e.clone(), stats_json(&xs));
    }
    let fc = match &best {
        Some((_, _, xs)) if xs.len() >= 3 => {
            let (md, d5, d95, mm, m5, m95, loss) = month_mc(xs, lam, rsd, salt);
            json!({"trades_per_day": lam, "day": {"mean": md, "p5": d5, "p95": d95}, "month": {"mean": mm, "p5": m5, "p95": m95}, "loss_days": loss / 100.0})
        }
        _ => Value::Null,
    };
    (Value::Object(ex), best.map_or(Value::Null, |b| json!(b.0)), fc)
}

/// All tables as JSON (--summary-out): positions k, place in block (all / without Jito / with Jito), latencies.
fn summary(done: &[Value], cfg: &Cfg, pace: f64, mode: &str, coverage: f64) -> Value {
    let lam = cfg.paces.first().copied().unwrap_or(pace);
    let all: Vec<&Value> = done.iter().collect();
    let q = |mut v: Vec<f64>, p: f64| -> Value { if v.is_empty() { return Value::Null; } v.sort_by(|a, b| a.partial_cmp(b).unwrap()); json!(v[((v.len() - 1) as f64 * p) as usize]) };
    let mut sizes = Vec::new();
    for size in &cfg.sizes {
        let rsd = serde_json::from_str::<Value>(&std::fs::read_to_string(root().join("data/g2/econ_model.json")).unwrap_or_default())
            .ok().and_then(|v| v["regime_sd"].as_f64()).unwrap_or(0.07) * size / 2.33;
        let e0 = cfg.exits[0].0.clone();
        let ks: Vec<usize> = if cfg.latency_ms.is_some() { (0..7).collect() } else { cfg.positions.clone() };
        let mut pos = Vec::new();
        for &k in &ks {
            let rows: Vec<&Value> = all.iter().filter_map(|d| { let v = &d["grid"][format!("k{k}|{size}|{e0}")]; v.get("net").map(|_| v) }).collect();
            if rows.is_empty() {
                continue;
            }
            let n = rows.len() as f64;
            let ms: Vec<f64> = rows.iter().filter_map(|v| match (v["next_dslot"].as_i64(), v["next_didx"].as_f64()) {
                (Some(0), Some(i)) => Some(i / 1.5), (Some(d), _) if d > 0 => v["slot_ms"].as_f64().map(|ms| d as f64 * ms), _ => None }).collect();
            let jt: Vec<f64> = rows.iter().filter_map(|v| v["next_jito"].as_f64()).collect();
            let jpos: Vec<f64> = jt.iter().filter(|x| **x > 0.0).map(|x| x / 1e9).collect();
            let (ex, best, fc) = exits_json(&all, cfg, &|e| format!("k{k}|{size}|{e}"), lam, rsd, k as u64 + 1);
            pos.push(json!({"k": k,
                "after_create_tx_median": q(rows.iter().filter_map(|v| v["didx"].as_f64()).collect(), 0.5),
                "same_slot_share": rows.iter().filter(|v| v["dslot"].as_i64() == Some(0)).count() as f64 / n,
                "team_share": if k == 0 { 0.0 } else { rows.iter().filter(|v| v["dslot"].as_i64() == Some(0) && v["didx"].as_i64().map_or(false, |x| x <= 3)).count() as f64 / n },
                "beat_ms": {"p25": q(ms.clone(), 0.25), "p50": q(ms.clone(), 0.5), "p75": q(ms.clone(), 0.75)},
                "jito_share": if jt.is_empty() { Value::Null } else { json!(jpos.len() as f64 / jt.len() as f64) }, "jito_tip_p50": q(jpos, 0.5),
                "exits": ex, "best_exit": best, "forecast": fc}));
        }
        let mut block = serde_json::Map::new();
        for (name, f) in [("all", None), ("create_no_jito", Some(false)), ("create_jito", Some(true))] {
            let sel: Vec<&Value> = all.iter().copied().filter(|d| f.map_or(true, |j| d["create_jito"].as_bool() == Some(j))).collect();
            let mut rows = Vec::new();
            for &dd in &cfg.deltas {
                let kk: Vec<f64> = sel.iter().filter_map(|d| d["grid"][format!("D{dd}|{size}|{e0}")]["k"].as_f64()).collect();
                if kk.is_empty() {
                    continue;
                }
                let n = kk.len() as f64;
                // pace of a subgroup: its share of launches in the total pace
                let lam_g = lam * sel.len() as f64 / all.len().max(1) as f64;
                let (ex, best, fc) = exits_json(&sel, cfg, &|e| format!("D{dd}|{size}|{e}"), lam_g, rsd, 1000 + dd as u64);
                rows.push(json!({"delta_tx": dd, "launches": kk.len(), "k0_share": kk.iter().filter(|x| **x == 0.0).count() as f64 / n,
                    "k_median": q(kk.clone(), 0.5), "k_le2_share": kk.iter().filter(|x| **x <= 2.0).count() as f64 / n, "exits": ex, "best_exit": best, "forecast": fc}));
            }
            block.insert(name.into(), json!(rows));
        }
        let mut lat = Vec::new();
        for &l in &cfg.latencies {
            let kk: Vec<f64> = all.iter().filter_map(|d| d["grid"][format!("L{l}|{size}|{e0}")]["k"].as_f64()).collect();
            if kk.is_empty() {
                continue;
            }
            let (ex, best, fc) = exits_json(&all, cfg, &|e| format!("L{l}|{size}|{e}"), lam, rsd, 2000 + l);
            lat.push(json!({"latency_ms": l, "k_median": q(kk.clone(), 0.5), "k0_share": kk.iter().filter(|x| **x == 0.0).count() as f64 / kk.len() as f64,
                "exits": ex, "best_exit": best, "forecast": fc}));
        }
        sizes.push(json!({"size_sol": size, "positions": pos, "block": block, "latency": lat}));
    }
    json!({"tool": "msim", "mode": mode, "from": cfg.from, "to": cfg.to, "launches": done.len(), "coverage": coverage, "acceptance_blocked": coverage < 0.95, "trades_per_day": lam,
           "team_only": cfg.team_only, "dev_min": cfg.dev_min, "entry_delta": cfg.entry_delta, "entry_fee": cfg.entry_fee, "entry_tx_fee": cfg.entry_tx_fee,
           "entry_assumed": cfg.entry_delta.is_some(), "realization": [cfg.realization, cfg.realization_per_sol], "exits": cfg.exits.iter().map(|e| e.0.clone()).collect::<Vec<_>>(),
           "deltas": cfg.deltas, "latencies": cfg.latencies, "sizes": sizes, "positions_table": positions_table(done, cfg, false)})
}

/// Live: a tape for every caught token: where we would land (+Δ transactions after the creator), which position k and the result,
/// then a running table over all caught tokens with a day and month forecast at the observed pace.
fn feed(rec: &Value, sel: &[&Value], cfg: &Cfg, pace: f64) {
    let size = cfg.sizes.iter().cloned().fold(0.0, f64::max);
    let e0 = &cfg.exits[0].0;
    let t = chrono_now();
    let ci = rec["create_index"].as_i64();
    eprintln!("\n▶ {t} UTC token {} {} · creator {:.2} SOL · creation {} · {} · trades {} · tape {}",
        &rec["mint"].as_str().unwrap_or("")[..8.min(rec["mint"].as_str().unwrap_or("").len())],
        if rec["team"] == true { "TEAM" } else { "candidate" }, rec["dev"].as_f64().unwrap_or(0.0),
        ci.map_or("# —".to_string(), |x| format!("#{x} in block")),
        match rec["create_jito"].as_bool() { Some(true) => "Jito bundle", Some(false) => "no Jito", None => "Jito —" },
        rec["trades"], rec["tape"].as_str().unwrap_or(""));
    if ci.is_none() {
        eprintln!("  no index in block (needs --rpc-tape and a team from the list): place in block is not computed");
    }
    let mut parts = Vec::new();
    for &dd in &cfg.feed_deltas {
        let v = &rec["grid"][format!("D{dd}|{size}|{e0}")];
        if let Some(x) = v["net"].as_f64() {
            parts.push(format!("+{dd} → k{} {:+.2}", v["k"], x));
        }
    }
    if !parts.is_empty() {
        eprintln!("  this trade ({size} SOL, {e0}): {}", parts.join(" · "));
    }
    {
        let p = &rec["grid"][format!("P|{size}|{e0}")];
        let t = &rec["grid"][format!("k2t|{size}|{e0}")];
        let line = if rec["team"] == true && t["net"].is_f64() {
            format!("ENTER k2 (team) → {:+.3}", t["net"].as_f64().unwrap_or(0.0))
        } else if p["net"].is_f64() {
            format!("ENTER k{} (signal: {:.2} SOL ahead of us) → {:+.3}", p["k"], p["ahead_sol"].as_f64().unwrap_or(0.0), p["net"].as_f64().unwrap_or(0.0))
        } else {
            "no entry: no demand signal up to k5 in the creation slot (or the team missed it)".to_string()
        };
        eprintln!("  policy: {line}");
    }
    // running table
    let lam = cfg.paces.first().copied().unwrap_or(pace);
    let rsd = 0.07 * size / 2.33;
    let mut lines = Vec::new();
    for &dd in &cfg.feed_deltas {
        let xs: Vec<f64> = sel.iter().filter_map(|d| d["grid"][format!("D{dd}|{size}|{e0}")]["net"].as_f64()).collect();
        if xs.is_empty() {
            continue;
        }
        let n = xs.len() as f64;
        let m = xs.iter().sum::<f64>() / n;
        let se = (xs.iter().map(|x| (x - m).powi(2)).sum::<f64>() / n).sqrt() / n.sqrt();
        let mark = format!(" {}", profit_mark(xs.len(), m, se));
        let fc = if xs.len() >= 10 { let r = month_mc_n(&xs, lam, rsd, dd as u64, 300); format!(" · month {:+.0} [{:+.0}; {:+.0}]", r.3, r.4, r.5) } else { String::new() };
        lines.push(format!("+{dd}: {m:+.3}{mark} (n={}{}){fc}", xs.len(), if xs.len() < 30 { ", little data" } else { "" }));
    }
    if !lines.is_empty() {
        eprintln!("  total over caught tokens, pace {lam:.0}/day: {}", lines.join(" | "));
    }
}

/// How many slots after creation until the result can be computed: the longest exit + a margin for tape confirmation (live).
fn close_after(cfg: &Cfg) -> u64 {
    let h = cfg.exits.iter().map(|(_, r)| match r { Rule::Time { hold } | Rule::TimeAt { hold, .. } => *hold, Rule::Ladder { deadline, .. } => *deadline, Rule::Trail { deadline, .. } => *deadline, Rule::G2 { deadline, .. } => *deadline }).max().unwrap_or(3);
    (h + 6).min(cfg.tape_slots + 8)
}

fn chrono_now() -> String {
    let s = (now_ms() / 1000) as i64;
    format!("{:02}:{:02}:{:02}", (s / 3600) % 24, (s / 60) % 60, s % 60)
}

/// Entry policy: team from the list → k2; otherwise the first k in 2..=max_k with a demand signal (mean SOL per other trade
/// ahead of us ≥ signal_sol); exit by the --exit rule. Prints the result per branch and a forecast; returns JSON for the summary.
fn policy_table(done: &[Value], cfg: &Cfg, per_day: f64) -> Value {
    let mut out = Vec::new();
    for size in &cfg.sizes {
        for (e, _) in &cfg.exits {
            let pick = |d: &Value| -> Option<(f64, i64, &'static str)> {
                let t = &d["grid"][format!("k2t|{size}|{e}")];
                let p = &d["grid"][format!("P|{size}|{e}")];
                if d["team"] == true && t["net"].is_f64() {
                    return Some((t["net"].as_f64()?, 2, "team → k2"));
                }
                if p["net"].is_f64() {
                    return Some((p["net"].as_f64()?, p["k"].as_i64().unwrap_or(0), "demand signal"));
                }
                None
            };
            let all: Vec<(f64, i64, &str)> = done.iter().filter_map(|d| pick(d)).collect();
            if all.is_empty() {
                continue;
            }
            let st = |xs: &[f64]| -> (f64, f64, f64) {
                let n = xs.len() as f64;
                let m = xs.iter().sum::<f64>() / n;
                let se = (xs.iter().map(|x| (x - m).powi(2)).sum::<f64>() / n).sqrt() / n.sqrt();
                (m, m - 1.645 * se, m + 1.645 * se)
            };
            let mark = |m: f64, lo: f64| if lo > 0.0 { " ✓" } else if m > 0.0 { " ?" } else { " ✗" };
            let share = all.len() as f64 / done.len().max(1) as f64;
            let lam = cfg.paces.first().copied().unwrap_or(per_day) * share;
            eprintln!("\n=== ENTRY POLICY (entry {size} SOL, exit {e}; signal ≥ {} SOL per trade ahead of us, k ≤ {}, creation slot + {}{}) ===", cfg.signal_sol, cfg.max_k, cfg.slot_window,
                cfg.max_t2_idx.map_or(String::new(), |m| format!(", Ф8: t2 ≤ {m} tx after creation")));
            let mut branches = serde_json::Map::new();
            for br in ["team → k2", "demand signal"] {
                let xs: Vec<f64> = all.iter().filter(|x| x.2 == br).map(|x| x.0).collect();
                if xs.is_empty() {
                    continue;
                }
                let (m, lo, hi) = st(&xs);
                eprintln!("   {br:16} trades {:5}  {m:+.3} [{lo:+.3}; {hi:+.3}]{}", xs.len(), mark(m, lo));
                branches.insert(br.into(), json!({"n": xs.len(), "mean": m, "ci90": [lo, hi]}));
            }
            let xs: Vec<f64> = all.iter().map(|x| x.0).collect();
            let (m, lo, hi) = st(&xs);
            let mut kd = std::collections::BTreeMap::new();
            for x in &all {
                *kd.entry(x.1).or_insert(0usize) += 1;
            }
            let kds: Vec<String> = kd.iter().map(|(k, n)| format!("k{k} {:.0}%", *n as f64 / all.len() as f64 * 100.0)).collect();
            eprintln!("   WHOLE POLICY     trades {:5}  {m:+.3} [{lo:+.3}; {hi:+.3}]{} · share of launches {:.0}% · positions: {}", xs.len(), mark(m, lo), share * 100.0, kds.join(" "));
            let rsd = 0.07 * size / 2.33;
            let fc = if xs.len() >= 10 {
                let r = month_mc(&xs, lam, rsd, 4242);
                eprintln!("   forecast at {lam:.0} trades a day: day {:+.0} [{:+.0}; {:+.0}], month {:+.0} [{:+.0}; {:+.0}], losing days {:.0}%", r.0, r.1, r.2, r.3, r.4, r.5, r.6);
                json!({"trades_per_day": lam, "day": {"mean": r.0, "p5": r.1, "p95": r.2}, "month": {"mean": r.3, "p5": r.4, "p95": r.5}, "loss_days": r.6 / 100.0})
            } else {
                Value::Null
            };
            let kdj: serde_json::Map<String, Value> = kd.iter().map(|(k, n)| (format!("k{k}"), json!(*n as f64 / all.len() as f64))).collect();
            out.push(json!({"size": size, "exit": e, "signal_sol": cfg.signal_sol, "max_k": cfg.max_k, "slot_window": cfg.slot_window, "max_t2_idx": cfg.max_t2_idx, "n": xs.len(), "share": share,
                "mean": m, "ci90": [lo, hi], "k_dist": kdj, "branches": branches, "forecast": fc}));
        }
    }
    json!(out)
}

/// Monthly Monte-Carlo forecast: trades a day are Poisson around `lam`, each week has a market shift `rsd`.
/// Returns (day mean, day 5%, day 95%, month mean, month 5%, month 95%, share of losing days %).
fn month_mc(xs: &[f64], lam: f64, rsd: f64, salt: u64) -> (f64, f64, f64, f64, f64, f64, f64) {
    month_mc_n(xs, lam, rsd, salt, 4000)
}

fn month_mc_n(xs: &[f64], lam: f64, rsd: f64, salt: u64, iters: usize) -> (f64, f64, f64, f64, f64, f64, f64) {
    fn rnd(seed: &mut u64) -> f64 { *seed ^= *seed << 13; *seed ^= *seed >> 7; *seed ^= *seed << 17; (*seed >> 11) as f64 / (1u64 << 53) as f64 }
    fn norm(seed: &mut u64) -> f64 { let (a, b) = (rnd(seed).max(1e-12), rnd(seed)); (-2.0 * a.ln()).sqrt() * (2.0 * std::f64::consts::PI * b).cos() }
    let mut seed = 0x9E3779B97F4A7C15u64 ^ salt.wrapping_mul(0x100000001B3) ^ (lam as u64);
    let (mut days, mut months) = (Vec::new(), Vec::new());
    for _ in 0..iters {
        let mut mon = 0.0;
        for _ in 0..4 {
            let shift = rsd * norm(&mut seed);
            for _ in 0..7 {
                let k = (lam + lam.sqrt() * norm(&mut seed)).round().max(0.0) as usize;
                let mut day = 0.0;
                for _ in 0..k {
                    day += xs[(rnd(&mut seed) * xs.len() as f64) as usize % xs.len()] + shift;
                }
                days.push(day);
                mon += day;
            }
        }
        months.push(mon);
    }
    let q = |v: &mut Vec<f64>, p: f64| { v.sort_by(|a, b| a.partial_cmp(b).unwrap()); v[((v.len() - 1) as f64 * p) as usize] };
    let md = days.iter().sum::<f64>() / days.len() as f64;
    let mm = months.iter().sum::<f64>() / months.len() as f64;
    let loss = days.iter().filter(|d| **d < 0.0).count() as f64 / days.len() as f64 * 100.0;
    (md, q(&mut days, 0.05), q(&mut days, 0.95), mm, q(&mut months, 0.05), q(&mut months, 0.95), loss)
}

/// Positions on the curve from the creator's transaction. k: how many other trades of the token execute between the creator's
/// transaction and our buy; the simulation inserts our buy exactly there and replays the others by the curve formula.
/// For each position: where it is in the block, how often team wallets take it, which channel reaches it, the result per exit,
/// a forecast up to a month. Below: where G2 actually stands and which position a latency gives.
fn by_position(done: &[Value], cfg: &Cfg, per_day: f64) {
    let stat = |xs: &[f64]| -> (f64, f64) { let n = xs.len() as f64; let m = xs.iter().sum::<f64>() / n;
        (m, (xs.iter().map(|x| (x - m).powi(2)).sum::<f64>() / n).sqrt() / n.sqrt()) };
    let cell = |xs: &[f64]| -> String { if xs.is_empty() { return "—".into(); } let (m, se) = stat(xs);
        format!("{m:+.3} {}", profit_mark(xs.len(), m, se)) };
    let short = |e: &str| -> String { if e.starts_with("time:") { format!("after {} sl", &e[5..]) } else if e.starts_with("ladder") { "ladder".into() } else if e.starts_with("trail") { "trailing".into() } else { e.into() } };
    let med = |mut v: Vec<f64>| -> f64 { if v.is_empty() { return f64::NAN; } v.sort_by(|a, b| a.partial_cmp(b).unwrap()); v[v.len() / 2] };
    let lam = cfg.paces.first().copied().unwrap_or(per_day);
    let ks: Vec<usize> = if cfg.latency_ms.is_some() { (0..7).collect() } else { cfg.positions.clone() };
    for size in &cfg.sizes {
        let rsd = serde_json::from_str::<Value>(&std::fs::read_to_string(root().join("data/g2/econ_model.json")).unwrap_or_default())
            .ok().and_then(|v| v["regime_sd"].as_f64()).unwrap_or(0.07) * size / 2.33;
        let mut head = String::new();
        for (e, _) in &cfg.exits {
            head += &format!(" | {:>10}", short(e));
        }
        eprintln!("\n=== POSITIONS ON THE CURVE FROM THE CREATOR'S TRANSACTION (entry {size} SOL; mean net SOL per trade; {} launches) ===", done.len());
        eprintln!("   k: other trades between the creator and us. \"where\": median tx index after the creator of the trade we stand behind,");
        eprintln!("   and the share of launches in the creation slot; \"team\": share of launches with only buys right next to creation ahead of us (≤ 3 tx)");
        eprintln!("   \"beat in\": ms from the creator's transaction to the other trade we must beat (median [25%; 75%]; in the creation slot");
        eprintln!("   +1.5 tx per 1 ms, later the slot duration at the trade date (now 200 ms); \"Jito\": share of such trades in a Jito bundle");
        eprintln!("   rows from the best position to the worst");
        eprintln!("   {:>3} | {:>18} | {:>7} | {:>20} | {:>17}{head} | best exit", "k", "where", "team", "beat in, ms", "Jito · tip");
        let mut fc: Vec<(usize, String, Vec<f64>)> = Vec::new();
        let mut lines: Vec<(f64, String)> = Vec::new();
        for &k in &ks {
            let e0 = &cfg.exits[0].0;
            let rows: Vec<&Value> = done.iter().filter_map(|d| { let v = &d["grid"][format!("k{k}|{size}|{e0}")]; v.get("net").map(|_| v) }).collect();
            if rows.is_empty() {
                continue;
            }
            let didx = med(rows.iter().filter_map(|v| v["didx"].as_f64()).collect());
            let same = rows.iter().filter(|v| v["dslot"].as_i64() == Some(0)).count() as f64 / rows.len() as f64 * 100.0;
            let team = if k == 0 { 0.0 } else { rows.iter().filter(|v| v["dslot"].as_i64() == Some(0) && v["didx"].as_i64().map_or(false, |x| x <= 3)).count() as f64 / rows.len() as f64 * 100.0 };
            let where_ = if k == 0 { "right after creator".to_string() } else { format!("+{} tx · {:.0}%", if didx.is_nan() { "—".into() } else { format!("{didx:.0}") }, same) };
            let ms: Vec<f64> = rows.iter().filter_map(|v| match (v["next_dslot"].as_i64(), v["next_didx"].as_f64()) {
                (Some(0), Some(i)) => Some(i / 1.5), (Some(d), _) if d > 0 => v["slot_ms"].as_f64().map(|ms| d as f64 * ms), _ => None }).collect();
            let q = |mut v: Vec<f64>, p: f64| -> f64 { if v.is_empty() { return f64::NAN; } v.sort_by(|a, b| a.partial_cmp(b).unwrap()); v[((v.len() - 1) as f64 * p) as usize] };
            let msc = if ms.is_empty() { "—".to_string() } else { format!("{:.0} [{:.0}; {:.0}]", q(ms.clone(), 0.5), q(ms.clone(), 0.25), q(ms.clone(), 0.75)) };
            let jt: Vec<f64> = rows.iter().filter_map(|v| v["next_jito"].as_f64()).collect();
            let jpos: Vec<f64> = jt.iter().filter(|x| **x > 0.0).map(|x| x / 1e9).collect();
            let jc = if jt.is_empty() { "—".to_string() } else { format!("{:.0}% · {}", jpos.len() as f64 / jt.len() as f64 * 100.0,
                if jpos.is_empty() { "—".into() } else { format!("{:.4}", q(jpos.clone(), 0.5)) }) };
            let mut line = format!("   {:>3} | {:>18} | {:>6.0}% | {:>20} | {:>17}", format!("k{k}"), where_, team, msc, jc);
            let mut best: Option<(String, String, f64, bool)> = None;
            for (e, _) in &cfg.exits {
                let xs: Vec<f64> = done.iter().filter_map(|d| d["grid"][format!("k{k}|{size}|{e}")]["net"].as_f64()).collect();
                line += &format!(" | {:>10}", cell(&xs));
                if !xs.is_empty() {
                    let (m, se) = stat(&xs);
                    if best.as_ref().map_or(true, |b| m > b.2) {
                        best = Some((e.clone(), short(e), m, profit_mark(xs.len(), m, se) == "✓"));
                    }
                }
            }
            let mut score = f64::NEG_INFINITY;
            if let Some((full, e, m, ok)) = best {
                line += &format!(" | {e} {m:+.3}{}", if ok { " ✓" } else { "" });
                let xs: Vec<f64> = done.iter().filter_map(|d| d["grid"][format!("k{k}|{size}|{full}")]["net"].as_f64()).collect();
                fc.push((k, e, xs));
                score = m;
            }
            lines.push((score, line));
        }
        lines.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap());
        for (_, l) in &lines {
            eprintln!("{l}");
        }
        fc.sort_by(|a, b| { let m = |x: &Vec<f64>| x.iter().sum::<f64>() / x.len().max(1) as f64; m(&b.2).partial_cmp(&m(&a.2)).unwrap() });
        eprintln!("   how to get there: k0 only in a bundle [creation, us]: the creator's transaction is visible before execution (Harmonic searcher stream in its slot,");
        eprintln!("   non-leader TPU stream) or our own launch. k1–k3 are usually team wallets right next to creation: getting ahead of them needs the same");
        eprintln!("   access as k0. Further: reaction to shreds + Jito bundle / TPU: the position depends on latency (table below).");
        eprintln!("\n   FORECAST BY POSITION (best exit; {lam:.0} trades a day: {}; Monte-Carlo 4000 months, weekly market shift):",
            if cfg.paces.is_empty() { "all eligible launches of the period" } else { "from --pace" });
        eprintln!("   {:>3} | {:>11} | {:>8} | {:>7} | {:>19} | {:>26} | {:>8}", "k", "exit", "SOL/tr", "tr/day", "day mean [5%; 95%]", "month mean [5%; 95%]", "loss days");
        for (k, e, xs) in &fc {
            if xs.len() < 3 {
                continue;
            }
            let (m, _) = stat(xs);
            let (md, d5, d95, mm, m5, m95, loss) = month_mc(xs, lam, rsd, *k as u64 + 1);
            eprintln!("   {:>3} | {:>11} | {:>+8.3} | {:>7.0} | {:>+5.0} [{:>+5.0};{:>+5.0}] | {:>+7.0} [{:>+7.0}; {:>+7.0}] | {:>7.0}%", format!("k{k}"), e, m, lam, md, d5, d95, mm, m5, m95, loss);
        }
        // where G2 actually stands (2,316 of its entries, decoded tapes)
        if let Ok(g) = read_jsonl(&root().join("data/g2/g2_positions.jsonl")) {
            if !g.is_empty() {
                let n = g.len() as f64;
                let parts: Vec<String> = (0..6).map(|k| format!("k{k} {:.0}%", g.iter().filter(|d| d["before"].as_u64() == Some(k)).count() as f64 / n * 100.0)).collect();
                eprintln!("\n   G2 actual ({} entries): {} · k6+ {:.0}%; in creation slot {:.0}%", g.len(), parts.join(" · "),
                    g.iter().filter(|d| d["before"].as_u64().map_or(false, |x| x >= 6)).count() as f64 / n * 100.0,
                    g.iter().filter(|d| d["offset"].as_u64() == Some(0)).count() as f64 / n * 100.0);
            }
        }
        // latency → which position we get and the result
        let mut lhead = String::new();
        for (e, _) in &cfg.exits {
            lhead += &format!(" | {:>10}", short(e));
        }
        eprintln!("\n   LATENCY → POSITION (reaction to shreds; +1.5 transactions per 1 ms: econ_model assumption):");
        eprintln!("   {:>9} | {:>28}{lhead}", "latency", "position k: median · k0 · ≤ k3");
        for &l in &cfg.latencies {
            let rows: Vec<&Value> = done.iter().filter_map(|d| { let v = &d["grid"][format!("L{l}|{size}|{}", cfg.exits[0].0)]; v.get("net").map(|_| v) }).collect();
            if rows.is_empty() {
                continue;
            }
            let kk: Vec<f64> = rows.iter().filter_map(|v| v["k"].as_f64()).collect();
            let n = kk.len() as f64;
            let w = format!("k{:.0} · {:.0}% · {:.0}%", med(kk.clone()), kk.iter().filter(|x| **x == 0.0).count() as f64 / n * 100.0, kk.iter().filter(|x| **x <= 3.0).count() as f64 / n * 100.0);
            let mut line = format!("   {:>9} | {:>28}", if l == 0 { "0 ms".to_string() } else { format!("{l} ms") }, w);
            for (e, _) in &cfg.exits {
                let xs: Vec<f64> = done.iter().filter_map(|d| d["grid"][format!("L{l}|{size}|{e}")]["net"].as_f64()).collect();
                line += &format!(" | {:>10}", cell(&xs));
            }
            eprintln!("{line}");
        }
        eprintln!("   Position by latency is not the k grid: with a real latency we end up first mostly where nobody buys right after the creator");
        eprintln!("   quickly. ✓: lower 90% bound > 0; ?: mean > 0, not proven; ✗: loss.");
    }
}

/// Income per day, week, month: Monte-Carlo over backtest trade results. Trades a day are Poisson at the given pace;
/// each week has its own market regime shift (spread of G2's weekly result per entry, econ_model.json → regime_sd).
fn earnings(done: &[Value], cfg: &Cfg, per_day: f64, coverage: f64) {
    let regime_sd = serde_json::from_str::<Value>(&std::fs::read_to_string(root().join("data/g2/econ_model.json")).unwrap_or_default())
        .ok().and_then(|v| v["regime_sd"].as_f64()).unwrap_or(0.07);
    let mut paces = cfg.paces.clone();
    if paces.is_empty() {
        paces.push(per_day);
    }
    let key = if cfg.latency_ms.is_some() || cfg.entry_delta.is_some() { "weighted" } else { "grid" };
    let mut names: Vec<String> = done.iter().flat_map(|d| d[key].as_object().map(|o| o.keys().filter(|k| !["lat_k", "entry_k", "entry_didx", "previous_token_didx", "entry_model"].contains(&k.as_str()) && !k.starts_with('L') && !k.starts_with('D') && !k.starts_with('P') && !k.starts_with("k2t")).cloned().collect::<Vec<_>>()).unwrap_or_default()).collect();
    names.sort();
    names.dedup();
    // table 1: single-trade result per variant
    eprintln!("\n=== RESULT: single trade (SOL, net of Pump.fun fee, entry fee, simulation haircut) ===");
    eprintln!("   {:31} {:>6} | {:>24} | {:>9} | {:>6} {:>7} {:>6} | {:>6} {:>6}", "variant", "trades", "mean [90% by team]", "profitable", "p10", "median", "p90", "worst", "best");
    let mut best: Option<(String, f64, f64)> = None;
    for name in &names {
        let mut pn: Vec<f64> = done.iter().filter_map(|d| { let v = &d[key][name]; v["net"].as_f64().or(v.as_f64()) }).collect();
        if pn.is_empty() {
            continue;
        }
        let n = pn.len() as f64;
        let m = pn.iter().sum::<f64>() / n;
        let obs: Vec<(f64, String)> = done.iter().filter_map(|d| {
            let v = &d[key][name];
            v["net"].as_f64().or(v.as_f64()).map(|x| (x, cluster_of(d)))
        }).collect();
        let (clusters, ci_lo, ci_hi, cluster_profitable) = cluster_profit(&obs, m);
        let profitable = cluster_profitable && coverage >= 0.95;
        let w = pn.iter().filter(|x| **x > 0.0).count() as f64 / n * 100.0;
        pn.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let qq = |p: f64| pn[((pn.len() - 1) as f64 * p) as usize];
        let mark = if profitable { "  ✓ profitable" } else if m > 0.0 { "  ? not proven" } else { "  ✗ loss" };
        eprintln!("   {:31} {:6} | {:+7.3} [{:+7.3}; {:+7.3}] | {:8.0}% | {:+6.2} {:+7.2} {:+6.2} | {:+6.2} {:+6.2}{} (teams {})", name, pn.len(), m, ci_lo, ci_hi, w, qq(0.1), qq(0.5), qq(0.9), pn[0], pn[pn.len() - 1], mark, clusters);
        if profitable && best.as_ref().map_or(true, |b| m > b.1) {
            best = Some((name.clone(), m, ci_lo));
        }
    }
    if coverage < 0.95 {
        eprintln!("   Tape coverage {:.1}% < 95%: economic conclusions and real money are blocked; re-download tapes with --tape-max-txs {}", coverage * 100.0, cfg.tape_max_txs);
    }
    match &best {
        Some((b, m, lo)) => eprintln!("   → best proven variant: {b} ({m:+.3} SOL/trade, lower 90% bound {lo:+.3})"),
        None => eprintln!("   → no variant is proven profitable (lower 90% bound ≤ 0): a larger sample or other conditions are needed"),
    }
    eprintln!("\n=== RESULT: possible income (Monte-Carlo 4000 months of 4 weeks; weekly regime shift, spread {regime_sd:.3} SOL per 2.33 SOL entry, proportional to size) ===");
    if paces.len() == 1 {
        eprintln!("   pace {:.0} trades/day from the observed rate of eligible launches; your own pace: --pace 771,1548", paces[0]);
    }
    eprintln!("   {:31} {:>7} | {:>22} | {:>24} | {:>26} | {:>8} | {:>9}", "variant", "tr/day", "day: mean [5%; 95%]", "week: mean [5%; 95%]", "month: mean [5%; 95%]", "loss days", "max drawdn");
    for name in names {
        let pn: Vec<f64> = done.iter().filter_map(|d| { let v = &d[key][&name]; v["net"].as_f64().or(v.as_f64()) }).collect();
        if pn.len() < 3 {
            continue;
        }
        if pn.len() < 30 {
            eprintln!("   ({name}: only {} trades; the income below is indicative)", pn.len());
        }
        // the regime shift was measured on G2 entries (2.33 SOL on average): scale by the variant size
        let size: f64 = name.split('|').find_map(|x| x.parse().ok()).unwrap_or(2.33);
        let rsd = regime_sd * size / 2.33;
        let mean_trade = pn.iter().sum::<f64>() / pn.len() as f64;
        for &lam in &paces {
            let mut seed = 0x9E3779B97F4A7C15u64 ^ (lam as u64) ^ (name.len() as u64 * 7919);
            let mut rnd = || { seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17; (seed >> 11) as f64 / (1u64 << 53) as f64 };
            let (mut days, mut weeks, mut months, mut dds) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
            for _ in 0..4000 {
                let (mut eq, mut peak, mut dd, mut m) = (0.0f64, 0.0f64, 0.0f64, 0.0f64);
                for _ in 0..4 {
                    let (u1, u2) = (rnd().max(1e-12), rnd());
                    let shift = rsd * (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos();
                    let mut w = 0.0;
                    for _ in 0..7 {
                        // Poisson via the normal approximation (hundreds a day)
                        let (a, b) = (rnd().max(1e-12), rnd());
                        let k = (lam + lam.sqrt() * (-2.0 * a.ln()).sqrt() * (2.0 * std::f64::consts::PI * b).cos()).round().max(0.0) as usize;
                        let day: f64 = (0..k).map(|_| pn[(rnd() * pn.len() as f64) as usize % pn.len()] + shift).sum();
                        days.push(day);
                        w += day;
                        eq += day;
                        peak = peak.max(eq);
                        dd = dd.min(eq - peak);
                    }
                    weeks.push(w);
                    m += w;
                }
                months.push(m);
                dds.push(dd);
            }
            let q = |v: &mut Vec<f64>, p: f64| { v.sort_by(|a, b| a.partial_cmp(b).unwrap()); v[((v.len() - 1) as f64 * p) as usize] };
            let mean = |v: &Vec<f64>| v.iter().sum::<f64>() / v.len() as f64;
            let loss = days.iter().filter(|d| **d < 0.0).count() as f64 / days.len() as f64 * 100.0;
            let (md, mw, mm) = (mean(&days), mean(&weeks), mean(&months));
            if let Some(path) = &cfg.earnings_out {
                let mut ps = pn.clone();
                let obs: Vec<(f64, String)> = done.iter().filter_map(|d| {
                    let v = &d[key][&name];
                    v["net"].as_f64().or(v.as_f64()).map(|x| (x, cluster_of(d)))
                }).collect();
                let (clusters, ci_lo, ci_hi, cluster_profitable) = cluster_profit(&obs, mean_trade);
                let profitable = cluster_profitable && coverage >= 0.95;
                let rec = json!({"label": cfg.label, "variant": name, "size": size, "entry_fee": cfg.entry_fee, "entry_tx_fee": cfg.entry_tx_fee, "pace": lam, "trades": pn.len(), "coverage": coverage,
                    "net_trade": mean_trade, "clusters": clusters, "ci90": [ci_lo, ci_hi], "verdict": if profitable { "profit" } else if mean_trade > 0.0 { "unproven" } else { "loss" }, "se": (pn.iter().map(|x| (x - mean_trade).powi(2)).sum::<f64>() / pn.len() as f64).sqrt() / (pn.len() as f64).sqrt(),
                    "win": pn.iter().filter(|x| **x > 0.0).count() as f64 / pn.len() as f64,
                    "trade_p10": q(&mut ps, 0.1), "trade_p50": q(&mut ps, 0.5), "trade_p90": q(&mut ps, 0.9), "trade_min": q(&mut ps, 0.0), "trade_max": q(&mut ps, 1.0),
                    "day": md, "day_p5": q(&mut days, 0.05), "day_p95": q(&mut days, 0.95), "week": mw, "week_p5": q(&mut weeks, 0.05), "week_p95": q(&mut weeks, 0.95),
                    "month": mm, "month_p5": q(&mut months, 0.05), "month_p95": q(&mut months, 0.95), "loss_day": loss / 100.0,
                    "loss_month": months.iter().filter(|m| **m < 0.0).count() as f64 / months.len() as f64, "dd_p5": q(&mut dds, 0.05)});
                if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open(path) {
                    let _ = writeln!(f, "{rec}");
                }
            }
            eprintln!("   {:22} {:+.3}/tr {:7.0} | {:+7.0} [{:+6.0}; {:+6.0}] | {:+8.0} [{:+6.0}; {:+6.0}] | {:+9.0} [{:+7.0}; {:+7.0}] | {:7.1}% | {:+9.0}",
                name, mean_trade, lam, md, q(&mut days, 0.05), q(&mut days, 0.95), mw, q(&mut weeks, 0.05), q(&mut weeks, 0.95), mm, q(&mut months, 0.05), q(&mut months, 0.95), loss, q(&mut dds, 0.05));
        }
    }
}

fn platform_of(programs: &[String]) -> &'static str {
    let p = |s: &str| programs.iter().any(|x| x.starts_with(s));
    if p("FLASHX8D") { "Axiom" } else if p("term9YPb") { "Padre" } else if p(SITE) { "Pump.fun site" } else if p("GMgnVFR8") || p("GMGNreQc") { "GMGN" } else { "other" }
}

/// Slot closest to a unix time: estimate accounting for SIMD-0525 stages and a getBlockTime correction.
fn slot_at(rpc: &Rpc, ts: i64, calls: &mut usize) -> Result<u64> {
    let cur = rpc.call("getSlot", json!([{"commitment": "finalized"}]))?.as_u64().unwrap_or(0);
    *calls += 1;
    let block_time = |s: u64, calls: &mut usize| -> Option<(u64, i64)> {
        for d in 0..6 {
            *calls += 1;
            if let Some(t) = rpc.call("getBlockTime", json!([s + d])).ok().and_then(|v| v.as_i64()) {
                return Some((s + d, t));
            }
        }
        None
    };
    let (mut s, mut t) = block_time(cur.saturating_sub(100), calls).unwrap_or((cur, now_ms() as i64 / 1000));
    for _ in 0..3 {
        let est = (s as i64 + ((ts - t) as f64 * 1000.0 / slot_ms(s)) as i64).clamp(0, cur as i64) as u64;
        match block_time(est, calls) {
            Some((s2, t2)) => { s = s2; t = t2; }
            None => { s = est; break; }
        }
        if (t - ts).abs() <= 2 { break; }
    }
    Ok(s)
}

/// Download a range via RPC: random windows → all creations (getTransactionsForAddress on the mint authority) →
/// first-SOL source of new creators (getSignaturesForAddress + getTransaction) → candidate tapes (create … +tape_slots).
fn fetch(cfg: &Cfg, team_creators: &HashSet<String>, team_funders: &HashSet<String>) -> Result<()> {
    use rayon::prelude::*;
    let (Some(from), Some(to)) = (cfg.from, cfg.to) else { anyhow::bail!("fetch: --from and --to are required (YYYY-MM-DD)") };
    let r = root();
    let dir = r.join("data/g2/fetched");
    std::fs::create_dir_all(&dir)?;
    let rpc = Rpc::from_env()?;
    let mut calls = 0usize;
    let (s0, s1) = (slot_at(&rpc, from, &mut calls)?, slot_at(&rpc, to.min(now_ms() as i64 / 1000 - 60), &mut calls)?);
    anyhow::ensure!(s1 > s0 + cfg.window_slots, "fetch: empty slot range {s0}…{s1}");
    let day = |t: i64| { let z = t / 86400 + 719468; let era = z / 146097; let doe = z - era * 146097; let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); let mp = (5 * doy + 2) / 153; let d = doy - (153 * mp + 2) / 5 + 1; let m = if mp < 10 { mp + 3 } else { mp - 9 };
        format!("{}-{:02}-{:02}", yoe + era * 400 + if m <= 2 { 1 } else { 0 }, m, d) };
    eprintln!("fetch: {} … {} → slots {s0} … {s1}; {} windows of {} slots; request limit {}",
        day(from), day(to), cfg.windows, cfg.window_slots, cfg.max_calls);
    // 1) windows and creations
    let mut seed = (from as u64) ^ 0x51F15EED;
    let mut starts: Vec<u64> = (0..cfg.windows).map(|_| { seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17; s0 + seed % (s1 - s0 - cfg.window_slots) }).collect();
    starts.sort();
    let calls_ctr = std::sync::atomic::AtomicUsize::new(calls);
    let rows: Vec<(Value, Vec<Value>)> = starts.par_iter().filter_map(|&st| {
        if calls_ctr.load(std::sync::atomic::Ordering::Relaxed) >= cfg.max_calls { return None; }
        let txs = rpc.txs_for_address(MINT_AUTHORITY, st, st + cfg.window_slots, 3000).ok()?;
        calls_ctr.fetch_add(txs.len() / 100 + 1, std::sync::atomic::Ordering::Relaxed);
        let mut ls = Vec::new();
        let mut t0 = 0i64;
        for tx in &txs {
            let (c, tr) = msim::pump::parse(tx);
            let Some(c) = c else { continue };
            t0 = if t0 == 0 { c.time } else { t0 };
            let dev = dev_buy_sol(&tr, &c.mint, &c.creator, &c.creator);
            ls.push(json!({"mint": c.mint, "creator": c.creator, "time": c.time, "slot": c.slot, "dev_buy": dev, "platform": platform_of(&c.programs), "source": "control", "fetched": true}));
        }
        Some((json!({"from_slot": st, "slots": cfg.window_slots, "creates": ls.len(), "time": t0}), ls))
    }).collect();
    calls = calls_ctr.load(std::sync::atomic::Ordering::Relaxed);
    let mut wins = read_jsonl(&dir.join("windows.jsonl")).unwrap_or_default();
    let mut launches = read_jsonl(&dir.join("launches.jsonl")).unwrap_or_default();
    // slot windows may overlap: each mint once (among both already downloaded and new ones)
    let mut known: HashSet<String> = launches.iter().filter_map(|l| l["mint"].as_str().map(String::from)).collect();
    let mut new_l: Vec<Value> = Vec::new();
    for (w, ls) in rows {
        wins.push(w);
        new_l.extend(ls.into_iter().filter(|l| known.insert(l["mint"].as_str().unwrap_or("").to_string())));
    }
    let n_all = new_l.len();
    // 2) candidates and creators' funders
    let cand: Vec<&Value> = new_l.iter().filter(|l| l["dev_buy"].as_f64().unwrap_or(0.0) >= cfg.dev_min && l["platform"] != "Pump.fun site").collect();
    let fpath = dir.join("funders.jsonl");
    let mut fr = read_jsonl(&fpath).unwrap_or_default();
    let mut have: HashSet<String> = fr.iter().filter_map(|f| f["creator"].as_str().map(String::from)).collect();
    have.extend(read_jsonl(&r.join("data/g2/creator_funders.jsonl")).unwrap_or_default().iter().filter_map(|f| f["creator"].as_str().map(String::from)));
    let mut need: Vec<String> = cand.iter().filter_map(|l| l["creator"].as_str().map(String::from)).filter(|c| !have.contains(c) && !team_creators.contains(c)).collect();
    need.sort();
    need.dedup();
    need.truncate(cfg.max_calls.saturating_sub(calls) / 2);
    let got: Vec<Value> = need.par_iter().map(|c| {
        let arr = rpc.call("getSignaturesForAddress", json!([c, {"limit": 1000}])).ok().and_then(|v| v.as_array().cloned()).unwrap_or_default();
        let Some(oldest) = arr.last().and_then(|x| x["signature"].as_str()) else { return json!({"creator": c, "funder": null}) };
        let tx = rpc.call("getTransaction", json!([oldest, {"encoding": "json", "maxSupportedTransactionVersion": 1}])).unwrap_or_default();
        let keys: Vec<String> = tx["transaction"]["message"]["accountKeys"].as_array().map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect()).unwrap_or_default();
        json!({"creator": c, "funder": keys.first(), "history_complete": arr.len() < 1000, "time": tx["blockTime"]})
    }).collect();
    calls += got.len() * 2;
    fr.extend(got);
    let fmap: HashMap<String, Option<String>> = fr.iter().map(|f| (f["creator"].as_str().unwrap_or("").to_string(), f["funder"].as_str().map(String::from))).collect();
    let in_team = |l: &Value| { let c = l["creator"].as_str().unwrap_or(""); team_creators.contains(c) || fmap.get(c).cloned().flatten().map_or(false, |f| team_funders.contains(&f)) };
    // 3) tapes: only teams with --team-only, otherwise all candidates; skip already downloaded
    let mut tape_for: Vec<&Value> = cand.iter().copied().filter(|l| !cfg.team_only || in_team(l))
        .filter(|l| {
            let p = r.join(format!("data/g2/tapes/{}.json.gz", l["mint"].as_str().unwrap_or("")));
            read_jsonl(&p).ok().and_then(|rows| rows.first().map(|row| row["complete"] == true)) != Some(true)
        }).collect();
    let budget = cfg.max_calls.saturating_sub(calls);
    let skipped = tape_for.len().saturating_sub(budget);
    tape_for.truncate(budget);
    let n_tape = std::sync::atomic::AtomicUsize::new(0);
    tape_for.par_iter().for_each(|l| {
        let mint = l["mint"].as_str().unwrap_or("");
        let cs = l["slot"].as_u64().unwrap_or(0);
        let Ok(txs) = rpc.txs_for_address(mint, cs, cs + cfg.tape_slots, cfg.tape_max_txs) else { return };
        let mut create = None;
        let mut trades: Vec<Trade> = Vec::new();
        for t in &txs {
            let (c, tr) = msim::pump::parse(t);
            if let Some(c) = c { if c.mint == mint { create = Some(c); } }
            trades.extend(tr.into_iter().filter(|x| x.mint == mint && x.slot <= cs + cfg.tape_slots));
        }
        trades.sort_by_key(|t| (t.slot, t.index));
        if create.is_some() {
            let row = json!({"mint": mint, "source": "control", "create": create, "trades": trades, "complete": txs.len() < cfg.tape_max_txs});
            if msim::io::write_jsonl(&r.join(format!("data/g2/tapes/{mint}.json.gz")), &[row]).is_ok() {
                n_tape.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
    });
    calls += tape_for.len();
    let (n_cand, n_team_c) = (cand.len(), cand.iter().filter(|l| in_team(l)).count());
    drop(tape_for);
    drop(cand);
    launches.extend(new_l);
    msim::io::write_jsonl(&dir.join("launches.jsonl"), &launches)?;
    msim::io::write_jsonl(&dir.join("windows.jsonl"), &wins)?;
    msim::io::write_jsonl(&fpath, &fr)?;
    let slots: f64 = cfg.windows as f64 * cfg.window_slots as f64;
    let mean_slots_per_day = starts.iter().map(|s| slots_per_day(*s)).sum::<f64>() / starts.len().max(1) as f64;
    eprintln!("fetch: launches {} (≈ {:.0} a day), candidates {}, of them teams {}; new funders {}; tapes downloaded {}{}; RPC requests ≈ {}",
        n_all, n_all as f64 / slots * mean_slots_per_day, n_cand, n_team_c, need.len(), n_tape.load(std::sync::atomic::Ordering::Relaxed),
        if skipped > 0 { format!(" ({skipped} more not downloaded: raise --max-calls)") } else { String::new() }, calls);
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn merge_launches_keeps_one_record_per_mint() {
        let base = vec![json!({"mint": "a", "v": 1}), json!({"mint": "a", "v": 2}), json!({"mint": "b"})];
        let extra = vec![json!({"mint": "c"}), json!({"mint": "a", "v": 3}), json!({"mint": "c"})];
        let m = super::merge_launches(base, extra);
        let mints: Vec<&str> = m.iter().map(|l| l["mint"].as_str().unwrap()).collect();
        assert_eq!(mints, ["a", "b", "c"]);
        assert_eq!(m[0]["v"], 1);
    }

    use super::*;
    use msim::sim::Curve;

    const X0: f64 = 30.0e9;
    const Y0: f64 = 1_073_000_000.0e6;

    fn cfg(extra: &[&str]) -> Cfg {
        let mut a: Vec<String> = ["--positions", "2", "--sizes", "3", "--exit", "time:1", "--signal-sol", "0.5", "--max-k", "5", "--slot-window", "0", "--entry-fee", "0.0006"]
            .iter().map(|x| x.to_string()).collect();
        a.extend(extra.iter().map(|x| x.to_string()));
        parse_cfg_from(a)
    }

    /// Tape: buys (slot, SOL) in order; the index in block grows within a slot. The first trade is the creator buy.
    fn tape(buys: &[(u64, f64)]) -> Vec<Trade> {
        let mut c = Curve { vsol: X0, vtok: Y0 };
        let mut out = Vec::new();
        let mut last = (0u64, 0i64);
        for &(slot, sol) in buys {
            let index = if slot == last.0 { last.1 + 1 } else { 10 };
            last = (slot, index);
            let (pv, pt) = (c.vsol, c.vtok);
            let tok = c.buy(sol * 1e9);
            out.push(Trade { mint: "m".into(), sig: format!("s{slot}-{index}"), slot, index, signer: "w".into(), wallet: "w".into(), is_buy: true,
                sol: (sol * 1e9) as u64, tokens: tok as u64, pre_vsol: pv as u64, pre_vtok: pt as u64, post_vsol: c.vsol as u64, post_vtok: c.vtok as u64,
                post_real_sol: 0, fee_bps: 95, creator_fee_bps: 30, in_create: out.is_empty(), tx_fee: 5000, jito_tip: 0, programs: vec![] });
        }
        out
    }

    fn grid(t: &[Trade], c: &Cfg) -> serde_json::Map<String, Value> {
        let base = t.iter().position(|x| !x.in_create).unwrap();
        evaluate_h(t, base, 100, Some(10), (0.0125, 0.0125), c, &[0.0; 7], 140).0
    }

    #[test]
    fn signal_enters_k2_when_two_buys_ahead_reach_one_sol() {
        // creator 1 SOL; ahead of us 0.6 + 0.5 = 1.1 SOL in the creation slot → signal entry at k2
        let t = tape(&[(100, 1.0), (100, 0.6), (100, 0.5), (100, 2.0), (101, 1.0), (102, 0.1)]);
        let g = grid(&t, &cfg(&[]));
        assert_eq!(g["P|3|time:1"]["k"], 2);
        assert!((g["P|3|time:1"]["ahead_sol"].as_f64().unwrap() - 1.1).abs() < 1e-6);
        assert!(g["k2t|3|time:1"]["net"].is_f64());
    }

    #[test]
    fn no_signal_entry_when_demand_is_small_but_team_branch_still_has_k2() {
        let t = tape(&[(100, 1.0), (100, 0.2), (100, 0.2), (100, 0.2), (100, 0.2), (100, 0.2), (101, 0.1)]);
        let g = grid(&t, &cfg(&[]));
        assert!(g.get("P|3|time:1").is_none(), "ahead/k < 0.5 at every k ≤ 5: no signal entry");
        assert!(g["k2t|3|time:1"]["net"].is_f64(), "the team branch enters k2 without a volume condition");
    }

    #[test]
    fn no_entry_when_tx_k_is_after_the_creation_slot() {
        // t2 executed in creation slot + 1 → --slot-window 0 forbids entry in both branches
        let t = tape(&[(100, 1.0), (100, 2.0), (101, 2.0), (101, 2.0), (102, 0.1)]);
        let g = grid(&t, &cfg(&[]));
        assert!(g.get("P|3|time:1").is_none());
        assert!(g.get("k2t|3|time:1").is_none());
    }

    #[test]
    fn dropping_same_slot_buys_removes_their_flow() {
        let t = tape(&[(100, 1.0), (100, 0.6), (100, 0.5), (100, 3.0), (100, 2.0), (101, 1.0), (102, 0.1)]);
        let full = grid(&t, &cfg(&[]));
        let drop = grid(&t, &cfg(&["--drop-same-slot-buys"]));
        let (nf, nd) = (full["P|3|time:1"]["net"].as_f64().unwrap(), drop["P|3|time:1"]["net"].as_f64().unwrap());
        // after us in slot 100: 5 SOL of buys; without them the inflow is only the 1 SOL of slot 101
        assert!(nf > nd + 0.5, "full {nf} drop {nd}");
        let (ff, fd) = (full["P|3|time:1"]["flow"].as_f64().unwrap(), drop["P|3|time:1"]["flow"].as_f64().unwrap());
        assert!((ff - fd - 5.0).abs() < 0.01, "flow {ff} vs {fd}");
    }

    #[test]
    fn fail_sigs_drop_only_listed_buys() {
        let t = tape(&[(100, 1.0), (100, 0.6), (100, 0.5), (100, 3.0), (100, 2.0), (101, 1.0), (102, 0.1)]);
        let dir = std::env::temp_dir().join(format!("msim_fail_{}", std::process::id()));
        std::fs::write(&dir, format!("{}\n", t[3].sig)).unwrap();
        let c = cfg(&["--fail-sigs", dir.to_str().unwrap()]);
        let g = grid(&t, &c);
        let full = grid(&t, &cfg(&[]));
        let fd = full["P|3|time:1"]["flow"].as_f64().unwrap() - g["P|3|time:1"]["flow"].as_f64().unwrap();
        assert!((fd - 3.0).abs() < 0.01, "only the 3 SOL buy is removed: {fd}");
        // a listed signature but in a slot after the exit: untouched (only the slot of tx_k)
        std::fs::write(&dir, format!("{}\n", t[5].sig)).unwrap();
        let g2 = grid(&t, &cfg(&["--fail-sigs", dir.to_str().unwrap()]));
        assert_eq!(g2["P|3|time:1"]["net"], full["P|3|time:1"]["net"]);
        let _ = std::fs::remove_file(&dir);
    }

    #[test]
    fn filter_f8_limits_t2_place_in_block() {
        // creation at index 10, t1 at 11, t2 at 12 → t2 is 2 block transactions after creation
        let mut t = tape(&[(100, 1.0), (100, 0.6), (100, 0.5), (100, 2.0), (101, 1.0), (102, 0.1)]);
        let g = grid(&t, &cfg(&["--max-t2-idx", "2"]));
        assert_eq!(g["P|3|time:1"]["t2_didx"], 2);
        assert!(g["k2t|3|time:1"]["net"].is_f64());
        let g = grid(&t, &cfg(&["--max-t2-idx", "1"]));
        assert!(g.get("P|3|time:1").is_none() && g.get("k2t|3|time:1").is_none(), "t2 too far: no entry, teams included");
        // t2 15 transactions after creation (other programs in between) → refused at 14
        t[2].index = 25;
        t[3].index = 26;
        assert!(grid(&t, &cfg(&["--max-t2-idx", "14"])).get("P|3|time:1").is_none());
        assert!(grid(&t, &cfg(&[]))["P|3|time:1"]["net"].is_f64(), "without the flag the filter is off");
        // unknown creation index: the filter cannot be checked → no entry
        let base = t.iter().position(|x| !x.in_create).unwrap();
        let g = evaluate_h(&t, base, 100, None, (0.0125, 0.0125), &cfg(&["--max-t2-idx", "14"]), &[0.0; 7], 140).0;
        assert!(g.get("P|3|time:1").is_none());
    }

    #[test]
    fn no_entry_inside_one_transaction() {
        // t1, t2, t3 are one multi-wallet buy transaction: k2 (between t2 and t3) does not exist
        let mut t = tape(&[(100, 1.0), (100, 0.6), (100, 0.5), (100, 2.0), (100, 1.0), (101, 1.0), (102, 0.1)]);
        for i in 2..=3 {
            t[i].sig = t[1].sig.clone();
            t[i].index = t[1].index;
        }
        let mut c = cfg(&[]);
        c.positions = vec![1, 2, 3];
        let g = grid(&t, &c);
        assert!(g.get("k1|3|time:1").is_none() && g.get("k2|3|time:1").is_none(), "inside the tx");
        assert!(g["k3|3|time:1"]["net"].is_f64(), "right after the whole tx");
        assert!(g.get("k2t|3|time:1").is_none(), "team k2 inside the tx: no entry");
        // the signal branch moves to the first place after the whole transaction (k3: ahead 3.1 SOL / 3 ≥ 0.5)
        assert_eq!(g["P|3|time:1"]["k"], 3);
    }
}
