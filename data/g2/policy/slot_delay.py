"""Итог позиции k в зависимости от того, в каком слоте исполнилась сделка tx_k, за которой мы встаём.

    msim --mode backtest --config g2/configs/all_candidates.conf --positions 2,3,4,5 --sizes 3 --exit time:1 \
         --from 2026-10-01 --to 2026-12-04 --out BT.jsonl
    python3 -I data/g2/policy/slot_delay.py BT.jsonl
Только случайные запуски (control), покупка создателя ≥ 0,5 SOL. Ключ сетки — k{k}|3|time:1 (вход сразу за tx_k в её слоте).
«Сигнал» — средний SOL на чужую сделку перед нами ≥ 1,0. Выход: data/g2/policy/slot_delay.json
"""
import calendar, collections, gzip, json, os, statistics as st, sys, time

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
ts = lambda d: calendar.timegm(time.strptime(d, '%Y-%m-%d'))
WIN = {'1.10–31.10': (ts('2026-10-01'), ts('2026-11-01')), '1.11–28.11': (ts('2026-11-01'), ts('2026-11-28')), '28.11–03.12': (ts('2026-11-28'), ts('2026-12-04'))}
BUCKET = lambda d: 'слот создания' if d <= 0 else '+1 слот' if d == 1 else '+2…5' if d <= 5 else '+6…15' if d <= 15 else '+16 и позже'


def stat(v):
    m = st.mean(v); se = st.pstdev(v) / len(v) ** .5
    return {'n': len(v), 'mean': m, 'ci90': [m - 1.645 * se, m + 1.645 * se], 'sum': sum(v)}


by_k = collections.defaultdict(list)       # (k, корзина, все/сигнал)
pol = collections.defaultdict(list)        # (окно, вариант)
share = collections.defaultdict(collections.Counter)
for line in open(sys.argv[1]):
    b = json.loads(line)
    if b.get('source') != 'control' or (b.get('dev') or 0) < 0.5:
        continue
    p = os.path.join(ROOT, f"data/g2/tapes/{b['mint']}.json.gz")
    if not os.path.exists(p):
        continue
    t = json.load(gzip.open(p)); cr = t.get('create')
    if not cr:
        continue
    tr = sorted([x for x in t['trades'] if x['sig'] != cr['sig']], key=lambda x: (x['slot'], x['index']))
    w = next((n for n, (a, z) in WIN.items() if a <= b['time'] < z), None)
    for k in (2, 3, 4, 5):
        g = b['grid'].get(f'k{k}|3|time:1')
        if not g or len(tr) < k:
            continue
        ahead = sum((x['sol'] if x['is_buy'] else -x['sol']) for x in tr[:k]) / 1e9
        d = tr[k - 1]['slot'] - cr['slot']
        share[f'k{k}'][BUCKET(d)] += 1
        by_k[(k, BUCKET(d), 'все')].append(g['net'])
        if ahead / k >= 1.0:
            by_k[(k, BUCKET(d), 'сигнал')].append(g['net'])
    if w and len(tr) >= 2 and f'k2|3|time:1' in b['grid']:
        same = tr[1]['slot'] == cr['slot']
        pol[(w, 'k2 в слоте создания' if same else 'k2 позже слота создания')].append(b['grid']['k2|3|time:1']['net'])

out = {'by_k': {f'k{k}|{bk}|{br}': stat(v) for (k, bk, br), v in sorted(by_k.items())},
       'slot_share': {k: {bk: n / sum(c.values()) for bk, n in c.items()} for k, c in share.items()},
       'k2_by_window': {f'{w}|{n}': stat(v) for (w, n), v in sorted(pol.items())}}
json.dump(out, open(os.path.join(ROOT, 'data/g2/policy/slot_delay.json'), 'w'), ensure_ascii=False, indent=1)
for k, s in out['by_k'].items():
    print(f"{k:32} {s['mean']:+.3f} [{s['ci90'][0]:+.3f}; {s['ci90'][1]:+.3f}] n={s['n']}")
for k, s in out['k2_by_window'].items():
    print(f"{k:40} {s['mean']:+.3f} n={s['n']}")
print(json.dumps(out['slot_share'], ensure_ascii=False))
