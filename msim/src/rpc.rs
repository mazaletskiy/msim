//! Клиент Solana JSON-RPC. Адрес — из окружения: RPC_URL (любой узел; msim --rpc-url кладёт его туда)
//! или HELIUS_API_KEY (Helius). Если заданы оба — RPC_URL. Ключи и адреса в файлы не пишутся.
use anyhow::{anyhow, bail, Result};
use rayon::prelude::*;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

pub struct Rpc {
    url: String,
    agent: ureq::Agent,
    retries: u32,
    /// узел не знает getTransactionsForAddress (метод Helius) — ленты собираются через getSignaturesForAddress + getTransaction
    no_gtfa: AtomicBool,
}

/// HTTP-адрес RPC из окружения: RPC_URL, иначе Helius по HELIUS_API_KEY.
pub fn rpc_url_from_env() -> Result<String> {
    if let Ok(u) = std::env::var("RPC_URL") {
        if !u.trim().is_empty() {
            return Ok(u.trim().to_string());
        }
    }
    let key = std::env::var("HELIUS_API_KEY").map_err(|_| anyhow!("нет RPC: задайте RPC_URL (или --rpc-url) либо HELIUS_API_KEY"))?;
    Ok(format!("https://mainnet.helius-rpc.com/?api-key={key}"))
}

/// WebSocket-адрес: WS_URL, иначе из RPC_URL (https → wss, http → ws), иначе Helius по HELIUS_API_KEY.
pub fn ws_url_from_env() -> Result<String> {
    if let Ok(u) = std::env::var("WS_URL") {
        if !u.trim().is_empty() {
            return Ok(u.trim().to_string());
        }
    }
    Ok(ws_from_http(&rpc_url_from_env()?))
}

pub fn ws_from_http(url: &str) -> String {
    if let Some(rest) = url.strip_prefix("https://") {
        format!("wss://{rest}")
    } else if let Some(rest) = url.strip_prefix("http://") {
        format!("ws://{rest}")
    } else {
        url.to_string()
    }
}

impl Rpc {
    pub fn from_env() -> Result<Self> {
        Ok(Self::new(&rpc_url_from_env()?))
    }

    pub fn new(url: &str) -> Self {
        let agent = ureq::AgentBuilder::new().timeout(Duration::from_secs(120)).build();
        // getTransactionsForAddress — метод Helius; на другом узле его нет (публичный RPC отвечает на него 429, а не
        // «method not found»), поэтому пробуем его только на Helius или по RPC_GTFA=1 (узел, который его поддерживает)
        let gtfa = url.contains("helius-rpc.com") || std::env::var("RPC_GTFA").map_or(false, |v| v == "1");
        Self { url: url.to_string(), agent, retries: 8, no_gtfa: AtomicBool::new(!gtfa) }
    }

    pub fn call(&self, method: &str, params: Value) -> Result<Value> {
        let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
        let mut last = anyhow!("нет попыток");
        for attempt in 0..self.retries {
            match self.agent.post(&self.url).send_json(body.clone()) {
                Ok(resp) => {
                    let v: Value = resp.into_json()?;
                    if let Some(err) = v.get("error") {
                        let code = err.get("code").and_then(Value::as_i64).unwrap_or(0);
                        // пропущенный или недоступный слот, неизвестный метод — не повторяем
                        if code == -32007 || code == -32009 || code == -32004 || code == -32601 {
                            bail!("rpc {method}: {err}");
                        }
                        last = anyhow!("rpc {method}: {err}");
                    } else {
                        return Ok(v["result"].clone());
                    }
                }
                // текст ошибки ureq содержит адрес (в нём может быть ключ) — берём только код или вид ошибки
                Err(ureq::Error::Status(code, _)) => last = anyhow!("http {method}: status {code}"),
                Err(ureq::Error::Transport(t)) => last = anyhow!("http {method}: {:?}", t.kind()),
            }
            std::thread::sleep(Duration::from_millis(500 * (1 << attempt.min(5))));
        }
        Err(last)
    }

    /// Полные транзакции по адресу в диапазоне слотов, по возрастанию (слот, место в блоке).
    /// Helius (или RPC_GTFA=1) — одним методом getTransactionsForAddress; другой узел — запасной путь txs_by_signatures.
    /// Если узел ответил «method not found», дальше — запасной путь.
    pub fn txs_for_address(&self, address: &str, slot_from: u64, slot_to: u64, max_txs: usize) -> Result<Vec<Value>> {
        if !self.no_gtfa.load(Ordering::Relaxed) {
            match self.txs_gtfa(address, slot_from, slot_to, max_txs) {
                Ok(v) => return Ok(v),
                Err(e) if is_unknown_method(&e) => self.no_gtfa.store(true, Ordering::Relaxed),
                Err(e) => return Err(e),
            }
        }
        self.txs_by_signatures(address, slot_from, slot_to, max_txs)
    }

    /// Запасной путь для любого узла: getSignaturesForAddress страницами от новых к старым до slot_from, затем
    /// getTransaction по каждой успешной подписи. Место в блоке (transactionIndex) стандартный RPC не отдаёт — оно
    /// ставится порядком подписей адреса внутри слота (порядок сделок токена тот же, абсолютный номер в блоке — нет).
    /// Подходит для адресов с короткой историей (лента одного токена); для длинной истории (mint authority, --mode fetch
    /// за прошлые дни) нужен узел с getTransactionsForAddress — иначе страниц слишком много.
    pub fn txs_by_signatures(&self, address: &str, slot_from: u64, slot_to: u64, max_txs: usize) -> Result<Vec<Value>> {
        const MAX_PAGES: usize = 50;
        let mut sigs: Vec<(String, u64)> = Vec::new();
        let mut before: Option<String> = None;
        for page in 0.. {
            if page >= MAX_PAGES {
                bail!("{address}: история длиннее {MAX_PAGES} страниц getSignaturesForAddress — нужен узел с getTransactionsForAddress (Helius)");
            }
            let mut cfg = json!({"limit": 1000});
            if let Some(b) = &before {
                cfg["before"] = json!(b);
            }
            let r = self.call("getSignaturesForAddress", json!([address, cfg]))?;
            let arr = r.as_array().cloned().unwrap_or_default();
            let mut reached_start = false;
            for x in &arr {
                let slot = x["slot"].as_u64().unwrap_or(0);
                if slot < slot_from {
                    reached_start = true;
                    break;
                }
                if slot <= slot_to && x["err"].is_null() {
                    if let Some(sg) = x["signature"].as_str() {
                        sigs.push((sg.to_string(), slot));
                    }
                }
            }
            before = arr.last().and_then(|x| x["signature"].as_str()).map(String::from);
            if reached_start || arr.len() < 1000 || before.is_none() {
                break;
            }
        }
        sigs.reverse(); // от старых к новым
        sigs.truncate(max_txs);
        // место в блоке — порядок подписей адреса внутри слота
        let mut idx = Vec::with_capacity(sigs.len());
        for (i, (_, slot)) in sigs.iter().enumerate() {
            let n = if i > 0 && sigs[i - 1].1 == *slot { idx[i - 1] + 1 } else { 0i64 };
            idx.push(n);
        }
        let txs: Vec<Result<Value>> = sigs.par_iter().zip(idx.par_iter()).with_max_len(1).map(|((sg, slot), &n)| {
            let mut t = self.call("getTransaction", json!([sg, {"encoding": "json", "maxSupportedTransactionVersion": 1, "commitment": "confirmed"}]))?;
            if t.is_null() {
                bail!("getTransaction {sg}: нет транзакции");
            }
            if t.get("slot").map_or(true, Value::is_null) {
                t["slot"] = json!(slot);
            }
            if t.get("transactionIndex").map_or(true, Value::is_null) {
                t["transactionIndex"] = json!(n);
            }
            Ok(t)
        }).collect();
        txs.into_iter().collect()
    }

    fn txs_gtfa(&self, address: &str, slot_from: u64, slot_to: u64, max_txs: usize) -> Result<Vec<Value>> {
        let mut out = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut cfg = json!({
                "transactionDetails": "full", "sortOrder": "asc", "limit": 100, "encoding": "json",
                "maxSupportedTransactionVersion": 1,
                "filters": {"slot": {"gte": slot_from, "lte": slot_to}}
            });
            if let Some(t) = &token {
                cfg["paginationToken"] = json!(t);
            }
            let r = self.call("getTransactionsForAddress", json!([address, cfg]))?;
            if let Some(arr) = r["data"].as_array() {
                out.extend(arr.iter().cloned());
            }
            token = r["paginationToken"].as_str().map(String::from);
            if token.is_none() || out.len() >= max_txs {
                break;
            }
        }
        Ok(out)
    }
}

fn is_unknown_method(e: &anyhow::Error) -> bool {
    let m = e.to_string();
    m.contains("-32601") || m.to_lowercase().contains("method not found")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ws_url_follows_http_url() {
        assert_eq!(ws_from_http("https://rpc.example.org/?k=1"), "wss://rpc.example.org/?k=1");
        assert_eq!(ws_from_http("http://127.0.0.1:8899"), "ws://127.0.0.1:8899");
    }

    #[test]
    fn unknown_method_is_detected() {
        assert!(is_unknown_method(&anyhow!("rpc getTransactionsForAddress: {{\"code\":-32601,\"message\":\"Method not found\"}}")));
        assert!(!is_unknown_method(&anyhow!("http getTransactionsForAddress: status 429")));
    }
}
