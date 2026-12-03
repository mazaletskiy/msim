"""Независимая проверка симулятора msim: та же сделка политики, посчитанная отдельно на Python, и сверка модели кривой с цепью.

    python3 -I data/g2/policy/econ/sim_check.py --dir=<папка с nov.jsonl, week.jsonl[, *_lim.jsonl, *_drop.jsonl] msim>

1. Кривая против цепи (все сделки лент запусков политики): сумма каждой сделки, посчитанная по формуле x·y = K от резервов «после»
   предыдущей сделки (покупка — токены по SOL в кривую, продажа — SOL по числу токенов), против суммы из события программы;
   и виртуальная надбавка (виртуальный SOL − реальный SOL): у обычной кривой 30 SOL и не меняется, у сделок программы Mayhem
   (нулевая комиссия в событии) программа сдвигает её после сделки — симулятор переносит этот сдвиг из ленты.
2. Сделка политики: k2 для команды (k2t), иначе первая k из 2..5 с ahead/k ≥ 0,5 в слоте создания (P); вход 3 SOL сразу за tx_k,
   выход после всех сделок слота «вход + 1» (time:1) и «вход + 2» (time:2@999), комиссии и поправка 0,012 + 0,018 × 3 —
   сверка с net из jsonl msim (*_drop — без чужих покупок слота tx_k после нас; *_lim — без покупок из fail_sigs_3.txt).
Выход: data/g2/policy/econ/sim_check.json.
"""
import gzip
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))))
P = lambda *a: os.path.join(ROOT, *a)
SIZE, SIGNAL, MAX_K, TAPE_SLOTS = 3.0, 0.5, 5, 40
ENTRY_TX, EXIT_TX, REAL = 0.0006 + 0.0001, 0.000105, 0.012 + 0.018 * 3.0
EXITS = {'time:1': 1, 'time:2@999': 2}


def tape(mint):
    row = json.loads(gzip.open(P(f'data/g2/tapes/{mint}.json.gz')).readline())
    cs, cslot = row['create']['sig'], row['create']['slot']
    tr = [t for t in row['trades'] if t['slot'] <= cslot + TAPE_SLOTS]
    base = next((i for i, t in enumerate(tr) if t['sig'] != cs), len(tr))
    fee = max([(t.get('fee_bps', 0) + t.get('creator_fee_bps', 0)) / 1e4 for t in tr] + [0.0125])
    if row.get('complete') is False:
        horizon = max(cslot, max((t['slot'] for t in tr), default=cslot) - 1)
    else:
        horizon = cslot + TAPE_SLOTS
    return tr, base, cslot, fee, horizon


def offset(t):
    return t['post_vsol'] - t['post_real_sol']


def mayhem(t):
    return t.get('fee_bps', 0) == 0 and t.get('creator_fee_bps', 0) == 0


def trade_once(tr, ins, size, fee, horizon, skip, hold):
    """Наша покупка после tr[ins-1], продажа всего после всех сделок слота «вход + hold». Чистый итог, SOL."""
    entry_slot = tr[ins - 1]['slot']
    x, y = float(tr[ins - 1]['post_vsol']), float(tr[ins - 1]['post_vtok'])
    k = x * y
    x2 = x + size * (1 - fee) * 1e9
    mine = y - k / x2
    x, y = x2, k / x2
    exit_slot = entry_slot + hold
    if exit_slot > horizon:
        return None
    for j in range(ins, len(tr)):
        t = tr[j]
        if t['slot'] > exit_slot:
            break
        if skip(t):
            continue
        kk = x * y
        if t['is_buy']:
            x = x + t['sol']
            y = kk / x
        else:
            y = y + t['tokens']
            x = kk / y
        x = max(x + offset(t) - offset(tr[j - 1]), 1.0)  # сдвиг надбавки сделкой Mayhem (у обычных 0)
    out = x - x * y / (y + mine)
    return out / 1e9 * (1 - fee) - size - ENTRY_TX - EXIT_TX - REAL


def policy(tr, base, cslot, fee, horizon, team, skip_mode, fail, hold):
    """(ветка, k, net) — как в ТЗ, раздел 4."""
    def skip_for(tk):
        def s(t):
            same = t['is_buy'] and t['slot'] == tk['slot'] and t['index'] > tk['index']
            return same and (skip_mode == 'drop' or (skip_mode == 'lim' and t['sig'] in fail))
        return s
    if team:
        if base + 2 <= len(tr) and tr[base + 1]['slot'] <= cslot:
            return 'k2t', 2, trade_once(tr, base + 2, SIZE, fee, horizon, skip_for(tr[base + 1]), hold)
        return None
    for k in range(2, MAX_K + 1):
        ins = base + k
        if ins > len(tr) or tr[ins - 1]['slot'] > cslot:
            break
        ahead = sum(t['sol'] if t['is_buy'] else -t['sol'] for t in tr[base:ins]) / 1e9
        if ahead / k >= SIGNAL:
            return 'P', k, trade_once(tr, ins, SIZE, fee, horizon, skip_for(tr[ins - 1]), hold)
    return None


def chain_check(tr, ch):
    for i in range(1, len(tr)):
        t, p = tr[i], tr[i - 1]
        x, y = float(p['post_vsol']), float(p['post_vtok'])
        if t['is_buy']:
            e = abs((y - x * y / (x + t['sol'])) - t['tokens']) / max(t['tokens'], 1)
        else:
            e = abs((x - x * y / (y + t['tokens'])) - t['sol']) / max(t['sol'], 1)
        key = 'mayhem' if mayhem(t) else 'normal'
        ch[key] += 1
        ch[key + '_amount_ok'] += e < 1e-3
        ch[key + '_offset_shift'] += offset(t) != offset(p)
        ch[key + '_vtok_ok'] += t['post_vtok'] == p['post_vtok'] + (-t['tokens'] if t['is_buy'] else t['tokens'])
        ch[key + '_real_ok'] += abs(t['post_real_sol'] - p['post_real_sol'] - (t['sol'] if t['is_buy'] else -t['sol'])) <= 1


def main():
    d = next((a[6:] for a in sys.argv[1:] if a.startswith('--dir=')), '.')
    fail = set(l.strip() for l in open(P('data/g2/policy/econ/fail_sigs_3.txt')) if l.strip())
    out = {}
    ch = {k: 0 for k in ['tapes', 'normal', 'normal_amount_ok', 'normal_offset_shift', 'normal_vtok_ok', 'normal_real_ok',
                         'mayhem', 'mayhem_amount_ok', 'mayhem_offset_shift', 'mayhem_vtok_ok', 'mayhem_real_ok']}
    seen = set()
    hold_mayhem = {}
    for w in ['nov', 'week']:
        for var, mode in [('', 'all'), ('_drop', 'drop'), ('_lim', 'lim')]:
            path = os.path.join(d, f'{w}{var}.jsonl')
            if not os.path.exists(path):
                continue
            for e, hold in EXITS.items():
                n = same = 0
                diffs = []
                for l in open(path):
                    r = json.loads(l)
                    g = r['grid']
                    t, p = g.get(f'k2t|3|{e}'), g.get(f'P|3|{e}')
                    if t is None and p is None and e != 'time:1':
                        continue  # этот выход в прогоне не считался
                    if r.get('team') and t:
                        ref = ('k2t', 2, t['net'])
                    elif p:
                        ref = ('P', p['k'], p['net'])
                    else:
                        ref = None
                    tr, base, cslot, fee, horizon = tape(r['mint'])
                    if r['mint'] not in seen:
                        seen.add(r['mint'])
                        ch['tapes'] += 1
                        chain_check(tr, ch)
                    mine = policy(tr, base, cslot, fee, horizon, bool(r.get('team') and t), mode, fail, hold)
                    if mine and mine[2] is None:
                        mine = None
                    if ref is None and mine is None:
                        continue
                    n += 1
                    if ref and mine and ref[:2] == mine[:2]:
                        same += 1
                        diffs.append(abs(ref[2] - mine[2]))
                    if var == '' and ref:
                        ins = base + ref[1]
                        es = tr[ins - 1]['slot']
                        hm = hold_mayhem.setdefault(f'{w}|{e}', {'n': 0, 'with_mayhem': 0})
                        hm['n'] += 1
                        hm['with_mayhem'] += any(mayhem(x) for x in tr[ins:] if x['slot'] <= es + hold)
                if n == 0:
                    continue
                rec = {'trades': n, 'same_choice': same, 'max_abs_diff_sol': max(diffs) if diffs else None}
                out[f'{w}{var}|{e}'] = rec
                print(f"{w}{var:6} {e:10}: сделок {n}, тот же выбор (ветка и k) {same}, наибольшее расхождение net {rec['max_abs_diff_sol']:.1e} SOL")
    out['chain'] = ch
    out['mayhem_in_hold'] = hold_mayhem
    for k, v in hold_mayhem.items():
        print(f"{k}: сделки Mayhem между входом и выходом — в {v['with_mayhem']} из {v['n']}")
    for key, name in [('normal', 'обычные'), ('mayhem', 'Mayhem')]:
        n = max(ch[key], 1)
        print(f"{name}: {ch[key]} сделок; сумма по формуле от предыдущего состояния {ch[key + '_amount_ok'] / n:.2%}, "
              f"токены {ch[key + '_vtok_ok'] / n:.2%}, реальный SOL {ch[key + '_real_ok'] / n:.2%}, сдвиг надбавки {ch[key + '_offset_shift'] / n:.2%}")
    json.dump(out, open(P('data/g2/policy/econ/sim_check.json'), 'w'), ensure_ascii=False, indent=1)


if __name__ == '__main__':
    main()
