//! Pump.fun curve simulator: our buy inserted into the trade tape, exit by a rule.
//! Other buys are replayed by SOL amount (they get fewer tokens if we raised the price),
//! other sells by token amount. We sell at a slot boundary, before the next slot's trades.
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
    /// Buy for sol_in (fee already removed): returns tokens.
    pub fn buy(&mut self, sol_in: f64) -> f64 {
        let k = self.vsol * self.vtok;
        let nv = self.vsol + sol_in;
        let out = self.vtok - k / nv;
        self.vsol = nv;
        self.vtok -= out;
        out
    }
    /// Sell tokens: returns SOL before fee.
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
    /// Sell everything `hold` slots after entry.
    Time { hold: u64 },
    /// Sell everything in slot "entry + hold" after `pos` other trades of the token in it (0 = first in the slot;
    /// if the slot has fewer than `pos` trades, at the end of the slot). `time:1` = `time:2@0`.
    TimeAt { hold: u64, pos: u64 },
    /// After `wait` slots sell `frac` of the rest on a `pullback` from the peak, at most once per `gap` slots;
    /// stop: everything when price falls `stop` below entry; deadline: everything at `deadline`.
    Ladder { wait: u64, frac: f64, pullback: f64, gap: u64, stop: f64, deadline: u64 },
    /// Everything on a `trail` pullback from the peak after `wait` slots, or at `deadline`.
    Trail { wait: u64, trail: f64, deadline: u64 },
}

#[derive(Debug, Clone, Copy)]
pub struct Costs {
    /// Pump.fun + creator fee on our buy, fraction
    pub pump_fee: f64,
    /// Pump.fun + creator fee on our sells, fraction. Since early December 2026 some tokens charge a higher
    /// protocol fee (1.95% instead of 0.95%) on buys in the creation slot only, so the two sides can differ.
    pub sell_fee: f64,
    /// network fee and tip for the entry, SOL
    pub entry_tx: f64,
    /// network fee for each sell, SOL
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
    /// real SOL in the curve before our buy (without the virtual 30 SOL): position on the curve
    pub sol_before: f64,
    /// net other SOL inflow into the curve from our buy to the exit (buys minus sells)
    pub flow: f64,
    /// net other inflow needed to break even (after fees), SOL
    pub be_flow: f64,
}

/// `tape`: token trades in execution order; `insert`: how many trades execute before our buy;
/// `skip`: whose trades to remove from the tape (e.g. G2 itself during calibration).
/// Without a known observation horizon the tape must contain a trade in the exit slot, otherwise the result is not complete.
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

/// `simulate` with a known observation horizon `observed_through` (the last slot the tape saw in full):
/// for a full tape: creation slot + number of collected slots; for a tape truncated by tx count: the slot before the last trade received.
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

/// Observation horizon of a tape: full: creation slot + `tape_slots`; truncated: the slot before the last trade
/// (the last slot may be only partly in the tape).
pub fn tape_horizon(tape: &[Trade], create_slot: u64, tape_slots: u64, complete: bool) -> u64 {
    if complete {
        create_slot + tape_slots
    } else {
        tape.iter().map(|t| t.slot).max().unwrap_or(create_slot).saturating_sub(1).max(create_slot)
    }
}

/// `simulate` with an explicit slot of our transaction and the horizon of the tape's last trade.
pub fn simulate_at(tape: &[Trade], insert: usize, entry_slot: u64, entry_sol: f64, rule: Rule, costs: Costs, skip: &dyn Fn(&Trade) -> bool) -> Option<SimResult> {
    let observed_through = tape.last().map_or(entry_slot, |t| t.slot);
    simulate_at_until(tape, insert, entry_slot, observed_through, entry_sol, rule, costs, skip)
}

/// `observed_through`: the last slot the tape observed, including slots without trades.
/// If the rule did not close the position by this horizon, `None` is returned, not an invented sell at the last price.
pub fn simulate_at_until(tape: &[Trade], insert: usize, entry_slot: u64, observed_through: u64, entry_sol: f64, rule: Rule, costs: Costs, skip: &dyn Fn(&Trade) -> bool) -> Option<SimResult> {
    let trades: Vec<&Trade> = tape.iter().collect();
    if trades.is_empty() || insert > trades.len() || observed_through < entry_slot {
        return None;
    }
    // curve state after `insert` trades, from their actual reserves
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
        // trades of the current slot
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
            // Mayhem program trades: after a formula trade the program shifts the virtual SOL reserve
            // (virtual SOL - real SOL != 30). The shift is taken from the tape as is; it does not depend on our buy.
            c.vsol = (c.vsol + vsol_shift(&trades, i - 1)).max(1.0);
        }
        let p = c.price();
        if p > peak {
            peak = p;
        }
        let age = cur_slot.saturating_sub(entry_slot);
        // decision at the slot boundary
        let mut sell_frac = 0.0;
        match rule {
            Rule::Time { hold } => {
                if age >= hold {
                    sell_frac = 1.0;
                }
            }
            Rule::TimeAt { hold, .. } => {
                // after `pos` trades of the slot or, if there are fewer, at the end of the slot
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
            proceeds += out / 1e9 * (1.0 - costs.sell_fee);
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
        // Empty slots pass too: no trades does not mean the end of observation.
        cur_slot += 1;
    }
}

/// Virtual curve premium: virtual SOL - real SOL (30 SOL for a normal curve).
pub fn virtual_offset(t: &Trade) -> f64 {
    t.post_vsol as f64 - t.post_real_sol as f64
}

/// Shift of the virtual SOL reserve by tape trade `j` beyond its amount: 0 for normal trades, the premium change for Mayhem trades.
/// The "after" reserves in the event are the program's truth; a trade amount is computed by the formula from the previous trade's "after" reserves.
pub fn vsol_shift(trades: &[&Trade], j: usize) -> f64 {
    if j == 0 || trades[j].post_real_sol == 0 || trades[j - 1].post_real_sol == 0 {
        return 0.0;
    }
    virtual_offset(trades[j]) - virtual_offset(trades[j - 1])
}

/// Break-even net other inflow: how much SOL others must bring after our buy so that selling all
/// our tokens returns the entry and fees. `c`: curve before our buy, `sol_in`: our entry without fee.
pub fn breakeven_flow(c: Curve, sol_in: f64, spend: f64, costs: Costs) -> f64 {
    let mut c1 = c;
    let held = c1.buy(sol_in * 1e9);
    let back = |f: f64| -> f64 {
        let mut c2 = c1;
        c2.buy(f * 1e9);
        c2.sell(held) / 1e9 * (1.0 - costs.sell_fee) - spend - costs.entry_tx - costs.exit_tx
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

    const X0: f64 = 30.0e9; // virtual SOL at the curve start, lamports
    const Y0: f64 = 1_073_000_000.0e6; // virtual tokens at the curve start
    const F: f64 = 0.0125;

    fn costs(c: f64) -> Costs {
        Costs { pump_fee: F, sell_fee: F, entry_tx: c, exit_tx: 0.0 }
    }

    /// Curve with `x` virtual SOL (in SOL).
    fn curve_at(x: f64) -> Curve {
        let k = X0 * Y0;
        Curve { vsol: x * 1e9, vtok: k / (x * 1e9) }
    }

    /// Closed formula from the spec: sell proceeds after inflow F.
    fn closed_out(x: f64, s_in: f64, flow: f64) -> f64 {
        let a = x + s_in;
        let b = a + flow;
        (1.0 - F) * b * b * s_in / (x * a + b * s_in)
    }

    /// Closed formula from the spec for the break-even point F*.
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
        // A ≈ 40 SOL, S = 3, c ≈ 0.067 → F* ≈ 0.95–1.0 SOL (k table of the spec).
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
            trade(101, 0, &mut c, true, 1.5), // inflow after us, before the exit
            trade(102, 0, &mut c, true, 4.0), // after our sell at the slot 101 boundary: not our inflow
        ];
        // entry in slot 100 right after k1 (second trade of the slot), exit at the slot 101 boundary
        let r = simulate_at_until(&tape, 2, 100, 103, 3.0, Rule::Time { hold: 1 }, costs(0.0), &|_| false).unwrap();
        assert_eq!(r.exit_slot, 101);
        assert_eq!(r.hold_slots, 1);
        assert!((r.flow - 1.5).abs() < 1e-6, "flow={}", r.flow);
        assert!(r.pnl > 0.0, "1.5 SOL inflow with F* < 1 must give a profit: {}", r.pnl);
    }

    #[test]
    fn simulate_until_enters_in_slot_of_next_trade() {
        // without an explicit slot the entry goes into the slot of the next tape trade (our tx right before it)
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
    fn buy_and_sell_fees_apply_to_their_own_side() {
        // a higher buy fee lowers what reaches the curve; a sell fee only scales the proceeds
        let mut c = curve_at(30.0);
        let tape = vec![trade(100, 0, &mut c, true, 1.0), trade(100, 1, &mut c, true, 1.0), trade(102, 0, &mut c, true, 2.0)];
        let run = |b: f64, s: f64| simulate_at_until(&tape, 2, 100, 103, 1.0, Rule::Time { hold: 1 },
            Costs { pump_fee: b, sell_fee: s, entry_tx: 0.0, exit_tx: 0.0 }, &|_| false).unwrap();
        let same = run(0.0125, 0.0125);
        let high_buy = run(0.0225, 0.0125);
        let high_both = run(0.0225, 0.0225);
        assert!(high_buy.pnl < same.pnl);
        assert!(high_both.pnl < high_buy.pnl);
        assert!((high_both.proceeds / high_buy.proceeds - (1.0 - 0.0225) / (1.0 - 0.0125)).abs() < 1e-9);
    }

    #[test]
    fn mayhem_shift_of_virtual_sol_is_carried_through_replay() {
        // normal buy, then a Mayhem trade: by the formula, after it virtual SOL is shifted by -2.3 SOL, then a normal buy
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
        // tiny buy right after the first trade, sell after slot 101: the curve before the sell = chain reserves after b
        let r = simulate_at_until(&tape, 1, 100, 102, 1e-4, Rule::Time { hold: 1 }, costs(0.0), &|_| false).unwrap();
        let flow_formula = (m.post_vsol as f64 + 2.3e9 - a.post_vsol as f64) / 1e9 + b.sol as f64 / 1e9;
        assert!((r.flow - flow_formula).abs() < 1e-6, "inflow is counted without the premium shift: {} vs {}", r.flow, flow_formula);
        // exit price on the shifted curve (chain reserves after b), not on the curve without the shift
        let px_entry = a.post_vsol as f64 / a.post_vtok as f64;
        let px_chain = b.post_vsol as f64 / b.post_vtok as f64;
        let px_noshift = (b.post_vsol as f64 + 2.3e9) / b.post_vtok as f64;
        let ratio = r.proceeds / r.spend / ((1.0 - F) * (1.0 - F)); // Pump.fun fee on entry and exit
        assert!((ratio - px_chain / px_entry).abs() < 1e-3, "exit {} vs chain {}", ratio, px_chain / px_entry);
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
