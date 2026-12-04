//! Parsing Pump.fun transactions (encoding=json): token creation and trades from TradeEvent.
//! Constants checked against a verified Python parser.
use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const PROGRAM: &str = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P";
pub const MINT_AUTHORITY: &str = "TSLvdd1pWpHVjahSpsvCXUbgwsL3JAcvokwaKt1eokM";
/// Mayhem mode program: when a token is created in this mode Pump.fun calls it (InitializeMayhemState); after that it
/// trades the token itself (zero-fee trades in the event) and shifts the curve's virtual SOL reserve.
pub const MAYHEM_PROGRAM: &str = "MAyhSmzXzV1pTf7LsNkrNwkWKTo4ougAJ1PPg47MD4e";

/// Creation transaction logs: whether the token was created in Mayhem mode (works for the live log stream too).
pub fn mayhem_in_logs(logs: &[Value]) -> bool {
    logs.iter().filter_map(Value::as_str).any(|l| l.contains("InitializeMayhemState") || l.starts_with(&format!("Program {MAYHEM_PROGRAM} invoke")))
}
const TRADE_EVENT: [u8; 8] = [0xbd, 0xdb, 0x7f, 0xd3, 0x4e, 0xe6, 0x61, 0xee];
const EVENT_CPI: [u8; 8] = [0xe4, 0x45, 0xa5, 0x2e, 0x51, 0xcb, 0x9a, 0x1d];
const CREATES: [[u8; 8]; 3] = [
    [0x18, 0x1e, 0xc8, 0x28, 0x05, 0x1c, 0x07, 0x77],
    [0xd6, 0x90, 0x4c, 0xec, 0x5f, 0x8b, 0x31, 0xb4],
    [0xbb, 0x8d, 0x32, 0x73, 0x35, 0xd4, 0x24, 0x28],
];
const SOL_QUOTES: [&str; 2] = ["11111111111111111111111111111111", "So11111111111111111111111111111111111111112"];
pub const JITO_TIPS: [&str; 8] = [
    "96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5", "HFqU5x63VTqvQss8hp11i4wVV8bD44PvwucfZ2bU7gRe",
    "Cw8CFyM9FkoMi7K7Crf6HNQqf4uEMzpKw6QNghXLvLkY", "ADaUMid9yfUytqMBgopwjb2DTLSokTSzL1zt6iGPaS49",
    "DfXygSm4jCyNCybVYYK6DwvWqjKee8pbDmJGcLWNDXjh", "ADuUkR4vqLUMWXxW9gh6D6L8pMSawimctcNZ5pGwDcEt",
    "DttWaMuVvTiduZRnguLF7jNxTgiMBZ1hyAumKUiL2KRL", "3AVi9Tg9Uo68tJfuvoKvqKNWKkC5wPdSSdeBnizKZ6jT",
];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Trade {
    pub mint: String,
    pub sig: String,
    pub slot: u64,
    pub index: i64,
    pub signer: String,
    pub wallet: String,
    pub is_buy: bool,
    pub sol: u64,
    pub tokens: u64,
    pub pre_vsol: u64,
    pub pre_vtok: u64,
    pub post_vsol: u64,
    pub post_vtok: u64,
    pub post_real_sol: u64,
    pub fee_bps: u64,
    pub creator_fee_bps: u64,
    pub in_create: bool,
    pub tx_fee: u64,
    pub jito_tip: u64,
    pub programs: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Create {
    pub mint: String,
    pub creator: String,
    pub slot: u64,
    pub index: i64,
    pub sig: String,
    pub time: i64,
    pub signers: Vec<String>,
    pub jito_tip: u64,
    pub tx_fee: u64,
    pub programs: Vec<String>,
    /// the token was created in Mayhem mode (Mayhem program call in the creation transaction)
    #[serde(default)]
    pub mayhem: bool,
}

fn keys(tx: &Value) -> Vec<String> {
    let mut k: Vec<String> = tx["transaction"]["message"]["accountKeys"]
        .as_array()
        .map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect())
        .unwrap_or_default();
    for part in ["writable", "readonly"] {
        if let Some(a) = tx["meta"]["loadedAddresses"][part].as_array() {
            k.extend(a.iter().filter_map(|x| x.as_str().map(String::from)));
        }
    }
    k
}

struct Reader<'a> {
    d: &'a [u8],
    o: usize,
}
impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        if self.o + n > self.d.len() {
            return None;
        }
        let s = &self.d[self.o..self.o + n];
        self.o += n;
        Some(s)
    }
    fn u64(&mut self) -> Option<u64> {
        self.take(8).map(|b| u64::from_le_bytes(b.try_into().unwrap()))
    }
    fn key(&mut self) -> Option<String> {
        self.take(32).map(|b| bs58::encode(b).into_string())
    }
}

struct Ev {
    mint: String,
    sol: u64,
    tokens: u64,
    is_buy: bool,
    wallet: String,
    vsol: u64,
    vtok: u64,
    real_sol: u64,
    fee_bps: u64,
    creator_fee_bps: u64,
    sol_quote: bool,
}

fn decode_event(body: &[u8]) -> Option<Ev> {
    let mut r = Reader { d: body, o: 0 };
    let mint = r.key()?;
    let sol = r.u64()?;
    let tokens = r.u64()?;
    let is_buy = r.take(1)?[0] != 0;
    let wallet = r.key()?;
    r.take(8)?; // timestamp
    let vsol = r.u64()?;
    let vtok = r.u64()?;
    let real_sol = r.u64()?;
    r.u64()?; // real token
    r.take(32)?;
    let fee_bps = r.u64()?;
    r.u64()?;
    r.take(32)?;
    let creator_fee_bps = r.u64()?;
    r.u64()?;
    // tail of newer versions: check the quote currency if present
    let mut sol_quote = true;
    let tail = (|| -> Option<String> {
        r.take(1)?;
        r.take(24)?;
        r.take(8)?;
        let n = u32::from_le_bytes(r.take(4)?.try_into().ok()?) as usize;
        r.take(n)?;
        r.take(1)?;
        for _ in 0..4 {
            r.u64()?;
        }
        let m = u32::from_le_bytes(r.take(4)?.try_into().ok()?) as usize;
        r.take(34 * m)?;
        r.key()
    })();
    if let Some(q) = tail {
        sol_quote = SOL_QUOTES.contains(&q.as_str());
    }
    Some(Ev { mint, sol, tokens, is_buy, wallet, vsol, vtok, real_sol, fee_bps, creator_fee_bps, sol_quote })
}

fn b58(s: &str) -> Vec<u8> {
    bs58::decode(s).into_vec().unwrap_or_default()
}

/// All Pump.fun trades of a transaction and, if it is a token creation, the creation details.
pub fn parse(tx: &Value) -> (Option<Create>, Vec<Trade>) {
    let meta = &tx["meta"];
    if meta.is_null() || !meta["err"].is_null() {
        return (None, vec![]);
    }
    let k = keys(tx);
    let msg = &tx["transaction"]["message"];
    let nsig = msg["header"]["numRequiredSignatures"].as_u64().unwrap_or(1) as usize;
    let signers: Vec<String> = k.iter().take(nsig).cloned().collect();
    let slot = tx["slot"].as_u64().unwrap_or(0);
    let index = tx["transactionIndex"].as_i64().unwrap_or(-1);
    let sig = tx["transaction"]["signatures"][0].as_str().unwrap_or("").to_string();
    let tx_fee = meta["fee"].as_u64().unwrap_or(0);
    let pre = meta["preBalances"].as_array().cloned().unwrap_or_default();
    let post = meta["postBalances"].as_array().cloned().unwrap_or_default();
    let mut jito_tip = 0u64;
    for (i, a) in k.iter().enumerate().take(post.len()) {
        if JITO_TIPS.contains(&a.as_str()) {
            let d = post[i].as_i64().unwrap_or(0) - pre[i].as_i64().unwrap_or(0);
            if d > 0 {
                jito_tip += d as u64;
            }
        }
    }
    let mut programs: Vec<String> = Vec::new();
    let mut seq: Vec<&Value> = Vec::new();
    let inner = meta["innerInstructions"].as_array();
    if let Some(ixs) = msg["instructions"].as_array() {
        for (i, ix) in ixs.iter().enumerate() {
            seq.push(ix);
            if let Some(p) = k.get(ix["programIdIndex"].as_u64().unwrap_or(0) as usize) {
                if !programs.contains(p) {
                    programs.push(p.clone());
                }
            }
            if let Some(groups) = inner {
                for g in groups {
                    if g["index"].as_u64() == Some(i as u64) {
                        if let Some(a) = g["instructions"].as_array() {
                            seq.extend(a.iter());
                        }
                    }
                }
            }
        }
    }
    let mut create: Option<Create> = None;
    let mut events: Vec<Ev> = Vec::new();
    for ix in &seq {
        let prog = k.get(ix["programIdIndex"].as_u64().unwrap_or(0) as usize).map(String::as_str).unwrap_or("");
        if prog != PROGRAM {
            continue;
        }
        let d = b58(ix["data"].as_str().unwrap_or(""));
        if d.len() < 8 {
            continue;
        }
        if CREATES.iter().any(|c| d[..8] == c[..]) && create.is_none() {
            let accs: Vec<String> = ix["accounts"]
                .as_array()
                .map(|a| a.iter().filter_map(|x| k.get(x.as_u64().unwrap_or(0) as usize).cloned()).collect())
                .unwrap_or_default();
            create = Some(Create {
                mint: accs.first().cloned().unwrap_or_default(),
                creator: signers.first().cloned().unwrap_or_default(),
                slot,
                index,
                sig: sig.clone(),
                time: tx["blockTime"].as_i64().unwrap_or(0),
                signers: signers.clone(),
                jito_tip,
                tx_fee,
                programs: programs.clone(),
                mayhem: false,
            });
        } else if d[..8] == EVENT_CPI && d.len() > 16 && d[8..16] == TRADE_EVENT {
            if let Some(e) = decode_event(&d[16..]) {
                events.push(e);
            }
        }
    }
    if let Some(c) = create.as_mut() {
        let inner_mayhem = seq.iter().any(|ix| k.get(ix["programIdIndex"].as_u64().unwrap_or(0) as usize).map(String::as_str) == Some(MAYHEM_PROGRAM));
        c.mayhem = inner_mayhem || meta["logMessages"].as_array().map_or(false, |l| mayhem_in_logs(l));
    }
    if events.is_empty() {
        if let Some(logs) = meta["logMessages"].as_array() {
            for l in logs.iter().filter_map(Value::as_str) {
                if let Some(b) = l.strip_prefix("Program data: ") {
                    if let Ok(v) = base64::engine::general_purpose::STANDARD.decode(b) {
                        if v.len() > 8 && v[..8] == TRADE_EVENT {
                            if let Some(e) = decode_event(&v[8..]) {
                                events.push(e);
                            }
                        }
                    }
                }
            }
        }
    }
    let trades = events
        .into_iter()
        .filter(|e| e.sol_quote)
        .map(|e| {
            let sign: i128 = if e.is_buy { 1 } else { -1 };
            let pre_vsol = (e.vsol as i128 - sign * e.sol as i128).max(0) as u64;
            let pre_vtok = (e.vtok as i128 + sign * e.tokens as i128).max(0) as u64;
            Trade {
                mint: e.mint.clone(),
                sig: sig.clone(),
                slot,
                index,
                signer: signers.first().cloned().unwrap_or_default(),
                wallet: e.wallet,
                is_buy: e.is_buy,
                sol: e.sol,
                tokens: e.tokens,
                pre_vsol,
                pre_vtok,
                post_vsol: e.vsol,
                post_vtok: e.vtok,
                post_real_sol: e.real_sol,
                fee_bps: e.fee_bps,
                creator_fee_bps: e.creator_fee_bps,
                in_create: create.is_some(),
                tx_fee,
                jito_tip,
                programs: programs.clone(),
            }
        })
        .collect::<Vec<_>>();
    (create, trades)
}


/// Trade from a TradeEvent body (without the 8-byte discriminator): for the live log stream.
pub fn trade_from_event(body: &[u8], sig: &str, slot: u64, index: i64) -> Option<Trade> {
    let e = decode_event(body)?;
    if !e.sol_quote {
        return None;
    }
    let sign: i128 = if e.is_buy { 1 } else { -1 };
    Some(Trade {
        mint: e.mint,
        sig: sig.to_string(),
        slot,
        index,
        signer: String::new(),
        wallet: e.wallet,
        is_buy: e.is_buy,
        sol: e.sol,
        tokens: e.tokens,
        pre_vsol: (e.vsol as i128 - sign * e.sol as i128).max(0) as u64,
        pre_vtok: (e.vtok as i128 + sign * e.tokens as i128).max(0) as u64,
        post_vsol: e.vsol,
        post_vtok: e.vtok,
        post_real_sol: e.real_sol,
        fee_bps: e.fee_bps,
        creator_fee_bps: e.creator_fee_bps,
        in_create: false,
        tx_fee: 0,
        jito_tip: 0,
        programs: vec![],
    })
}

/// Creator buy in the creation transaction: only their wallet or the signer, not buys of other bundle participants.
pub fn dev_buy_sol(trades: &[Trade], mint: &str, signer: &str, creator: &str) -> f64 {
    trades.iter()
        .filter(|t| t.mint == mint && t.is_buy && (t.wallet == signer || t.wallet == creator || t.signer == signer || (!creator.is_empty() && t.signer == creator)))
        .map(|t| t.sol as f64 / 1e9)
        .sum()
}

pub const CREATE_EVENT: [u8; 8] = [0x1b, 0x72, 0xa9, 0x4d, 0xde, 0xeb, 0x63, 0x76];
pub const TRADE_EVENT_DISC: [u8; 8] = TRADE_EVENT;

/// Full CreateEvent: (mint, user = creation signer, creator = token creator, receiver of the creator fee).
/// In ~40% of launches these are different wallets: a "deployer" launches, another wallet is recorded as creator.
pub fn create_event_full(body: &[u8]) -> Option<(String, String, String)> {
    let mut r = Reader { d: body, o: 0 };
    for _ in 0..3 {
        let n = u32::from_le_bytes(r.take(4)?.try_into().ok()?) as usize;
        r.take(n)?;
    }
    let mint = r.key()?;
    r.take(32)?;
    let user = r.key()?;
    let creator = r.key().filter(|c| !c.is_empty()).unwrap_or_else(|| user.clone());
    Some((mint, user, creator))
}

/// CreateEvent: name, symbol, uri (strings), mint, bonding_curve, user, creator.
pub fn create_from_event(body: &[u8]) -> Option<(String, String)> {
    let mut r = Reader { d: body, o: 0 };
    for _ in 0..3 {
        let n = u32::from_le_bytes(r.take(4)?.try_into().ok()?) as usize;
        r.take(n)?;
    }
    let mint = r.key()?;
    r.take(32)?;
    let user = r.key()?;
    let creator = r.key().unwrap_or_else(|| user.clone());
    Some((mint, if creator.is_empty() { user } else { creator }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn mayhem_flag_from_create_logs() {
        // log lines of real creation transactions (create_v2): a Mayhem token and a normal one
        let mayhem = vec![json!("Program log: Instruction: CreateV2"), json!("Program MAyhSmzXzV1pTf7LsNkrNwkWKTo4ougAJ1PPg47MD4e invoke [2]"),
            json!("Program log: Instruction: InitializeMayhemState"), json!("Program log: Instruction: MintTo"), json!("Program log: Instruction: MintTo")];
        let normal = vec![json!("Program log: Instruction: CreateV2"), json!("Program log: Instruction: MintTo"), json!("Program log: Instruction: SetAuthority"),
            json!("Program log: Instruction: BuyExactSolIn")];
        assert!(mayhem_in_logs(&mayhem));
        assert!(!mayhem_in_logs(&normal));
    }
}
