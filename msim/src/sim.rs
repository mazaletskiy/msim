//! Симулятор кривой Pump.fun: вставка нашей покупки в ленту сделок и выход по правилу.
//! Чужие покупки переигрываются по сумме SOL (получают меньше токенов, если мы подняли цену),
//! чужие продажи — по числу токенов. Продаём на границе слота, до сделок следующего слота.
use crate::pump::Trade;
use serde::Serialize;

#[derive(Debug, Clone, Copy)]
pub struct Curve {
    pub vsol: f64,
    pub vtok: f64,
}

impl Curve {
    pub fn price(&self) -> f64 {
        self.vsol / self.vtok
    }
    /// Покупка на sol_in (уже без комиссии): возвращает токены.
    pub fn buy(&mut self, sol_in: f64) -> f64 {
        let k = self.vsol * self.vtok;
        let nv = self.vsol + sol_in;
        let out = self.vtok - k / nv;
        self.vsol = nv;
        self.vtok -= out;
        out
    }
    /// Продажа токенов: возвращает SOL до комиссии.
    pub fn sell(&mut self, tok: f64) -> f64 {
        let k = self.vsol * self.vtok;
        let nt = self.vtok + tok;
        let out = self.vsol - k / nt;
        self.vtok = nt;
        self.vsol -= out;
        out
    }
}

#[derive(Debug, Clone, Copy, Serialize)]
pub enum Rule {
    /// Продать всё через `hold` слотов после входа.
    Time { hold: u64 },
    /// Продать всё в слоте «вход + hold» после `pos` чужих сделок токена в нём (0 — первыми в слоте;
    /// если сделок в слоте меньше `pos` — в конце слота). `time:1` = `time:2@0`.
    TimeAt { hold: u64, pos: u64 },
    /// После `wait` слотов продавать долю `frac` от остатка при откате `pullback` от пика, не чаще раза в `gap` слотов;
    /// стоп — всё при падении ниже входа на `stop`; дедлайн — всё на `deadline`.
    Ladder { wait: u64, frac: f64, pullback: f64, gap: u64, stop: f64, deadline: u64 },
    /// Всё — при откате `trail` от пика после `wait` слотов, или на `deadline`.
    Trail { wait: u64, trail: f64, deadline: u64 },
}

#[derive(Debug, Clone, Copy)]
pub struct Costs {
    /// комиссия Pump.fun + создателю, доли
    pub pump_fee: f64,
    /// сетевая комиссия и чаевые за вход, SOL
    pub entry_tx: f64,
    /// сетевая комиссия за каждую продажу, SOL
    pub exit_tx: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct SimResult {
    pub pnl: f64,
    pub spend: f64,
    pub proceeds: f64,
    pub entry_price: f64,
    pub exit_slot: u64,
    pub sells: u32,
    pub hold_slots: u64,
    /// SOL в кривой до нашей покупки (реальные, без виртуальных 30 SOL) — место на кривой
    pub sol_before: f64,
    /// чистый чужой приток SOL в кривую от нашей покупки до выхода (покупки минус продажи)
    pub flow: f64,
    /// сколько чистого чужого притока нужно, чтобы выйти в ноль (после комиссий), SOL
    pub be_flow: f64,
}

/// `tape` — сделки токена по порядку исполнения; `insert` — сколько сделок исполнится до нашей покупки;
/// `skip` — чьи сделки убрать из ленты (например, сам G2 при калибровке).
/// Без известного горизонта наблюдения лента должна содержать сделку слота выхода, иначе результат не считается завершённым.
pub fn simulate(tape: &[Trade], insert: usize, entry_sol: f64, rule: Rule, costs: Costs, skip: &dyn Fn(&Trade) -> bool) -> Option<SimResult> {
    if tape.is_empty() || insert > tape.len() {
        return None;
    }
    let entry_slot = if insert == 0 {
        tape[0].slot
    } else if insert < tape.len() {
        tape[insert].slot.max(tape[insert - 1].slot)
    } else {
        tape[insert - 1].slot
    };
    simulate_at(tape, insert, entry_slot, entry_sol, rule, costs, skip)
}

/// Вариант `simulate` с известным горизонтом наблюдения ленты `observed_through` (последний слот, который лента видела целиком):
/// у полной ленты — слот создания + число слотов сбора, у обрезанной по числу транзакций — слот перед последней полученной сделкой.
pub fn simulate_until(tape: &[Trade], observed_through: u64, insert: usize, entry_sol: f64, rule: Rule, costs: Costs, skip: &dyn Fn(&Trade) -> bool) -> Option<SimResult> {
    if tape.is_empty() || insert > tape.len() {
        return None;
    }
    let entry_slot = if insert == 0 {
        tape[0].slot
    } else if insert < tape.len() {
        tape[insert].slot.max(tape[insert - 1].slot)
    } else {
        tape[insert - 1].slot
    };
    simulate_at_until(tape, insert, entry_slot, observed_through, entry_sol, rule, costs, skip)
}

/// Горизонт наблюдения ленты: полная — слот создания + `tape_slots`; обрезанная — слот перед последней сделкой
/// (последний слот мог попасть в ленту не целиком).
pub fn tape_horizon(tape: &[Trade], create_slot: u64, tape_slots: u64, complete: bool) -> u64 {
    if complete {
        create_slot + tape_slots
    } else {
        tape.iter().map(|t| t.slot).max().unwrap_or(create_slot).saturating_sub(1).max(create_slot)
    }
}

/// Вариант `simulate` с явным слотом нашей транзакции и горизонтом последней сделки ленты.
pub fn simulate_at(tape: &[Trade], insert: usize, entry_slot: u64, entry_sol: f64, rule: Rule, costs: Costs, skip: &dyn Fn(&Trade) -> bool) -> Option<SimResult> {
    let observed_through = tape.last().map_or(entry_slot, |t| t.slot);
    simulate_at_until(tape, insert, entry_slot, observed_through, entry_sol, rule, costs, skip)
}

/// `observed_through` — последний слот, который лента наблюдала, включая слоты без сделок.
/// Если правило не закрыло позицию до этого горизонта, возвращается `None`, а не выдуманная продажа по последней цене.
pub fn simulate_at_until(tape: &[Trade], insert: usize, entry_slot: u64, observed_through: u64, entry_sol: f64, rule: Rule, costs: Costs, skip: &dyn Fn(&Trade) -> bool) -> Option<SimResult> {
    let trades: Vec<&Trade> = tape.iter().collect();
    if trades.is_empty() || insert > trades.len() || observed_through < entry_slot {
        return None;
    }
    // состояние кривой после `insert` сделок — по их фактическим резервам
    let mut c = if insert == 0 {
        Curve { vsol: trades[0].pre_vsol as f64, vtok: trades[0].pre_vtok as f64 }
    } else {
        let last = trades[insert - 1];
        Curve { vsol: last.post_vsol as f64, vtok: last.post_vtok as f64 }
    };
    let spend = entry_sol;
    let sol_in = entry_sol * (1.0 - costs.pump_fee);
    let sol_before = c.vsol / 1e9 - 30.0;
    let c_pre = c;
    let mut held = c.buy(sol_in * 1e9);
    let be_flow = breakeven_flow(c_pre, sol_in, spend, costs);
    let mut flow = 0.0f64;
    let bought = held;
    let entry_price = c.price();
    let mut peak = entry_price;
    let mut proceeds = 0.0;
    let mut sells = 0u32;
    let mut last_sell = entry_slot;
    let mut tx_cost = costs.entry_tx;
    let mut i = insert;
    let mut cur_slot = entry_slot;
    loop {
        // сделки текущего слота
        let mut in_slot = 0u64;
        let mut time_at_ready = false;
        while i < trades.len() && trades[i].slot == cur_slot {
            if let Rule::TimeAt { hold, pos } = rule {
                if cur_slot.saturating_sub(entry_slot) >= hold && in_slot >= pos {
                    time_at_ready = true;
                    break;
                }
            }
            in_slot += 1;
            let t = trades[i];
            i += 1;
            if skip(t) {
                continue;
            }
            let v0 = c.vsol;
            if t.is_buy {
                c.buy(t.sol as f64);
            } else {
                c.sell(t.tokens as f64);
            }
            flow += (c.vsol - v0) / 1e9;
            // Сделки программы Mayhem: после сделки по формуле программа сдвигает виртуальный резерв SOL
            // (вирт. SOL − реальный SOL ≠ 30). Сдвиг берём из ленты как есть — он не зависит от нашей покупки.
            c.vsol = (c.vsol + vsol_shift(&trades, i - 1)).max(1.0);
        }
        let p = c.price();
        if p > peak {
            peak = p;
        }
        let age = cur_slot.saturating_sub(entry_slot);
        // решение на границе слота
        let mut sell_frac = 0.0;
        match rule {
            Rule::Time { hold } => {
                if age >= hold {
                    sell_frac = 1.0;
                }
            }
            Rule::TimeAt { hold, .. } => {
                // после `pos` сделок слота или, если их меньше, в конце слота
                if age >= hold {
                    let _ = time_at_ready;
                    sell_frac = 1.0;
                }
            }
            Rule::Ladder { wait, frac, pullback, gap, stop, deadline } => {
                if age >= deadline || p < entry_price * (1.0 - stop) {
                    sell_frac = 1.0;
                } else if age >= wait && p < peak * (1.0 - pullback) && cur_slot >= last_sell + gap {
                    sell_frac = frac;
                }
            }
            Rule::Trail { wait, trail, deadline } => {
                if age >= deadline || (age >= wait && p < peak * (1.0 - trail)) {
                    sell_frac = 1.0;
                }
            }
        }
        if sell_frac > 0.0 {
            let tok = if sell_frac >= 1.0 || held < bought * 0.02 { held } else { held * sell_frac };
            let out = c.sell(tok);
            proceeds += out / 1e9 * (1.0 - costs.pump_fee);
            held -= tok;
            sells += 1;
            last_sell = cur_slot;
            tx_cost += costs.exit_tx;
            if held <= 0.0 || held < bought * 1e-6 {
                return Some(SimResult {
                    pnl: proceeds - spend - tx_cost,
                    spend,
                    proceeds,
                    entry_price,
                    exit_slot: cur_slot,
                    sells,
                    hold_slots: cur_slot - entry_slot,
                    sol_before,
                    flow,
                    be_flow,
                });
            }
        }
        if cur_slot >= observed_through {
            return None;
        }
        // Пустые слоты тоже проходят: отсутствие сделок не означает конец наблюдения.
        cur_slot += 1;
    }
}

/// Виртуальная надбавка кривой: виртуальный SOL − реальный SOL (30 SOL у обычной кривой).
pub fn virtual_offset(t: &Trade) -> f64 {
    t.post_vsol as f64 - t.post_real_sol as f64
}

/// Сдвиг виртуального резерва SOL сделкой `j` ленты, сверх её суммы: у обычных сделок 0, у сделок Mayhem — изменение надбавки.
/// Резервы «после» в событии — истина программы; сумма сделки считается по формуле от резервов «после» предыдущей сделки.
pub fn vsol_shift(trades: &[&Trade], j: usize) -> f64 {
    if j == 0 || trades[j].post_real_sol == 0 || trades[j - 1].post_real_sol == 0 {
        return 0.0;
    }
    virtual_offset(trades[j]) - virtual_offset(trades[j - 1])
}

/// Безубыточный чистый чужой приток: сколько SOL должны занести другие после нашей покупки, чтобы продажа всех
/// наших токенов вернула вход и комиссии. `c` — кривая до нашей покупки, `sol_in` — наш вход без комиссии.
pub fn breakeven_flow(c: Curve, sol_in: f64, spend: f64, costs: Costs) -> f64 {
    let mut c1 = c;
    let held = c1.buy(sol_in * 1e9);
    let back = |f: f64| -> f64 {
        let mut c2 = c1;
        c2.buy(f * 1e9);
        c2.sell(held) / 1e9 * (1.0 - costs.pump_fee) - spend - costs.entry_tx - costs.exit_tx
    };
    let (mut lo, mut hi) = (0.0f64, 200.0f64);
    if back(lo) >= 0.0 {
        return 0.0;
    }
    for _ in 0..60 {
        let mid = (lo + hi) / 2.0;
        if back(mid) >= 0.0 { hi = mid } else { lo = mid }
    }
    hi
}

#[cfg(test)]
mod tests {
    use super::*;

    const X0: f64 = 30.0e9; // виртуальные SOL на старте кривой, lamports
    const Y0: f64 = 1_073_000_000.0e6; // виртуальные токены на старте кривой
    const F: f64 = 0.0125;

    fn costs(c: f64) -> Costs {
        Costs { pump_fee: F, entry_tx: c, exit_tx: 0.0 }
    }

    /// Кривая с `x` виртуальными SOL (в SOL).
    fn curve_at(x: f64) -> Curve {
        let k = X0 * Y0;
        Curve { vsol: x * 1e9, vtok: k / (x * 1e9) }
    }

    /// Закрытая формула ТЗ: выручка от продажи после притока F.
    fn closed_out(x: f64, s_in: f64, flow: f64) -> f64 {
        let a = x + s_in;
        let b = a + flow;
        (1.0 - F) * b * b * s_in / (x * a + b * s_in)
    }

    /// Закрытая формула ТЗ для точки безубыточности F*.
    fn closed_breakeven(x: f64, size: f64, c: f64) -> f64 {
        let s = size * (1.0 - F);
        let a = x + s;
        let sc = size + c;
        let b = (sc * s + ((sc * s).powi(2) + 4.0 * s * (1.0 - F) * sc * x * a).sqrt()) / (2.0 * s * (1.0 - F));
        b - a
    }

    fn trade(slot: u64, index: i64, c: &mut Curve, is_buy: bool, amount: f64) -> Trade {
        let (pv, pt) = (c.vsol, c.vtok);
        let (sol, tokens) = if is_buy {
            let t = c.buy(amount * 1e9);
            (amount * 1e9, t)
        } else {
            let out = c.sell(amount);
            (out, amount)
        };
        Trade {
            mint: "m".into(), sig: format!("s{slot}-{index}"), slot, index, signer: "w".into(), wallet: "w".into(), is_buy,
            sol: sol as u64, tokens: tokens as u64, pre_vsol: pv as u64, pre_vtok: pt as u64, post_vsol: c.vsol as u64,
            post_vtok: c.vtok as u64, post_real_sol: 0, fee_bps: 95, creator_fee_bps: 30, in_create: false, tx_fee: 5000,
            jito_tip: 0, programs: vec![],
        }
    }

    #[test]
    fn constant_product_holds() {
        let mut c = curve_at(40.0);
        let k = c.vsol * c.vtok;
        let t = c.buy(3.0e9);
        assert!(((c.vsol * c.vtok) / k - 1.0).abs() < 1e-12);
        c.sell(t);
        assert!(((c.vsol * c.vtok) / k - 1.0).abs() < 1e-12);
    }

    #[test]
    fn round_trip_without_flow_returns_the_sol() {
        let mut c = curve_at(40.0);
        let t = c.buy(3.0e9);
        let back = c.sell(t);
        assert!((back - 3.0e9).abs() < 1.0, "back={back}");
        assert!((c.vsol - 40.0e9).abs() < 1.0);
    }

    #[test]
    fn sell_after_flow_matches_closed_formula() {
        for (x, flow) in [(35.0, 0.0), (40.0, 1.0), (41.0, 6.0), (60.0, 0.3)] {
            let s_in = 3.0 * (1.0 - F);
            let mut c = curve_at(x);
            let q = c.buy(s_in * 1e9);
            c.buy(flow * 1e9);
            let out = c.sell(q) / 1e9 * (1.0 - F);
            let want = closed_out(x, s_in, flow);
            assert!((out - want).abs() < 1e-9, "x={x} flow={flow}: {out} vs {want}");
        }
    }

    #[test]
    fn breakeven_bisection_matches_closed_formula() {
        for (x, size, c) in [(34.8, 3.0, 0.067), (40.2, 3.0, 0.067), (41.0, 5.0, 0.1), (40.0, 3.0, 0.0)] {
            let s_in = size * (1.0 - F);
            let got = breakeven_flow(curve_at(x), s_in, size, costs(c));
            let want = closed_breakeven(x, size, c);
            assert!((got - want).abs() < 1e-6, "x={x} size={size} c={c}: {got} vs {want}");
        }
    }

    #[test]
    fn breakeven_at_tz_parameters_is_about_one_sol() {
        // A ≈ 40 SOL, S = 3, c ≈ 0,067 → F* ≈ 0,95–1,0 SOL (таблица k раздела 2 ТЗ).
        let fstar = closed_breakeven(40.0 - 3.0 * (1.0 - F), 3.0, 0.067);
        assert!(fstar > 0.9 && fstar < 1.05, "F*={fstar}");
    }

    #[test]
    fn linear_approximation_is_close_for_small_flow() {
        // PnL ≈ S·(2F/A − 2f) − c
        let (x, size, c) = (38.0, 3.0, 0.067);
        let s_in = size * (1.0 - F);
        let a = x + s_in;
        for flow in [0.0, 0.5, 1.0, 2.0] {
            let exact = closed_out(x, s_in, flow) - size - c;
            let approx = size * (2.0 * flow / a - 2.0 * F) - c;
            assert!((exact - approx).abs() < 0.02, "flow={flow}: exact {exact} approx {approx}");
        }
    }

    #[test]
    fn time1_exit_sells_after_one_full_slot_and_counts_flow() {
        let mut c = curve_at(30.0);
        let tape = vec![
            trade(100, 0, &mut c, true, 2.0),
            trade(100, 1, &mut c, true, 1.0),
            trade(101, 0, &mut c, true, 1.5), // приток после нас — до выхода
            trade(102, 0, &mut c, true, 4.0), // после нашей продажи на границе слота 101 — не наш приток
        ];
        // вход в слоте 100 сразу за k1 (вторая сделка слота), выход на границе слота 101
        let r = simulate_at_until(&tape, 2, 100, 103, 3.0, Rule::Time { hold: 1 }, costs(0.0), &|_| false).unwrap();
        assert_eq!(r.exit_slot, 101);
        assert_eq!(r.hold_slots, 1);
        assert!((r.flow - 1.5).abs() < 1e-6, "flow={}", r.flow);
        assert!(r.pnl > 0.0, "1,5 SOL притока при F* < 1 должно дать плюс: {}", r.pnl);
    }

    #[test]
    fn simulate_until_enters_in_slot_of_next_trade() {
        // без явного слота вход ставится в слот следующей сделки ленты (наша tx — прямо перед ней)
        let mut c = curve_at(30.0);
        let tape = vec![trade(100, 0, &mut c, true, 2.0), trade(100, 1, &mut c, true, 1.0), trade(101, 0, &mut c, true, 1.5), trade(102, 0, &mut c, true, 4.0)];
        let r = simulate_until(&tape, 103, 2, 3.0, Rule::Time { hold: 1 }, costs(0.0), &|_| false).unwrap();
        assert_eq!(r.exit_slot, 102);
        assert!((r.flow - 5.5).abs() < 1e-6);
    }

    #[test]
    fn no_result_when_exit_is_beyond_horizon() {
        let mut c = curve_at(30.0);
        let tape = vec![trade(100, 0, &mut c, true, 2.0), trade(100, 1, &mut c, true, 1.0)];
        assert!(simulate_until(&tape, 100, 2, 3.0, Rule::Time { hold: 1 }, costs(0.0), &|_| false).is_none());
        assert!(simulate_until(&tape, 101, 2, 3.0, Rule::Time { hold: 1 }, costs(0.0), &|_| false).is_some());
    }

    #[test]
    fn time_at_sells_after_pos_trades_or_at_slot_end() {
        let mut c = curve_at(30.0);
        let tape = vec![
            trade(100, 0, &mut c, true, 2.0),
            trade(100, 1, &mut c, true, 1.0),
            trade(101, 0, &mut c, true, 1.5),
            trade(102, 0, &mut c, true, 2.0),
            trade(102, 1, &mut c, true, 2.0),
        ];
        let run = |r| simulate_at_until(&tape, 2, 100, 103, 3.0, r, costs(0.0), &|_| false).unwrap();
        let first = run(Rule::Time { hold: 1 });
        assert!((run(Rule::TimeAt { hold: 2, pos: 0 }).pnl - first.pnl).abs() < 1e-9);
        assert!((run(Rule::TimeAt { hold: 2, pos: 1 }).flow - 3.5).abs() < 1e-6);
        let last = run(Rule::TimeAt { hold: 2, pos: 999 });
        assert_eq!(last.exit_slot, 102);
        assert!((last.flow - 5.5).abs() < 1e-6);
    }

    #[test]
    fn mayhem_shift_of_virtual_sol_is_carried_through_replay() {
        // обычная покупка, затем сделка Mayhem: по формуле, после неё виртуальный SOL сдвинут на −2,3 SOL, затем обычная покупка
        let mut c = curve_at(30.0);
        let real = |c: &Curve| (c.vsol - 30e9) as u64;
        let mut a = trade(100, 0, &mut c, true, 2.0);
        a.post_real_sol = real(&c);
        let mut m = trade(101, 0, &mut c, false, 5e12);
        let real_m = (a.post_real_sol as f64 - m.sol as f64) as u64;
        c.vsol -= 2.3e9;
        m.post_vsol = c.vsol as u64;
        m.post_real_sol = real_m;
        m.fee_bps = 0;
        m.creator_fee_bps = 0;
        let mut b = trade(101, 1, &mut c, true, 1.0);
        b.post_real_sol = real_m + b.sol;
        let tape = vec![a.clone(), m.clone(), b.clone()];
        let refs: Vec<&Trade> = tape.iter().collect();
        assert!((vsol_shift(&refs, 1) + 2.3e9).abs() < 2.0);
        assert_eq!(vsol_shift(&refs, 2), 0.0);
        // ничтожная покупка сразу за первой сделкой, продажа после слота 101: кривая перед продажей = резервы цепи после b
        let r = simulate_at_until(&tape, 1, 100, 102, 1e-4, Rule::Time { hold: 1 }, costs(0.0), &|_| false).unwrap();
        let flow_formula = (m.post_vsol as f64 + 2.3e9 - a.post_vsol as f64) / 1e9 + b.sol as f64 / 1e9;
        assert!((r.flow - flow_formula).abs() < 1e-6, "приток считается без сдвига надбавки: {} против {}", r.flow, flow_formula);
        // цена выхода — по сдвинутой кривой (резервы цепи после b), а не по кривой без сдвига
        let px_entry = a.post_vsol as f64 / a.post_vtok as f64;
        let px_chain = b.post_vsol as f64 / b.post_vtok as f64;
        let px_noshift = (b.post_vsol as f64 + 2.3e9) / b.post_vtok as f64;
        let ratio = r.proceeds / r.spend / ((1.0 - F) * (1.0 - F)); // комиссия Pump.fun на входе и выходе
        assert!((ratio - px_chain / px_entry).abs() < 1e-3, "выход {} против цепи {}", ratio, px_chain / px_entry);
        assert!((ratio - px_noshift / px_entry).abs() > 0.05);
    }

    #[test]
    fn tape_horizon_rules() {
        let mut c = curve_at(30.0);
        let tape = vec![trade(100, 0, &mut c, true, 1.0), trade(107, 0, &mut c, true, 1.0)];
        assert_eq!(tape_horizon(&tape, 100, 50, true), 150);
        assert_eq!(tape_horizon(&tape, 100, 50, false), 106);
    }
}
