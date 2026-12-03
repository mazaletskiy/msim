"""Честная экономика политики входа: выход, падение чужих покупок, конкуренция за k2, покрытие лентами.

    python3 -I data/g2/policy/econ/econ.py --dir=<папка с jsonl msim>

Ожидает в папке jsonl прогонов `msim --mode backtest --config g2/configs/all_candidates.conf --exit "time:1;time:2@2;time:2@5;time:2@999"`
(файлы nov, week), те же с `--drop-same-slot-buys` (nov_drop, week_drop) и с `--fail-sigs fail_sigs_3[_unk].txt`
(nov_lim, week_lim, nov_limu, week_limu — падают только покупки, нарушившие свой лимит цены, см. buy_limits.py); для выбора параметров по октябрю —
oct_s{сигнал}_w{окно}.jsonl (пустой список команд). Политика как в msim: команда из списка → k2t, иначе P (сигнал спроса).

Сценарии:
- выход: time:1 (первыми в слоте entry+2), time:2@P — после P чужих сделок в слоте entry+2 (@999 — в конце слота);
- чужие покупки слота tx_k после нас все проходят / все падают (--drop-same-slot-buys);
- конкуренция: доля q кругов, где k2 занята другим — встаём на k+1, если tx_{k+1} ещё в слоте создания, иначе пропуск (0);
- покрытие недели: среднее по дням с весом «подходящих запусков за день» (ленты есть не у всех дней одинаково).
90% интервал — по командам (кластер: источник денег создателя, иначе создатель). Выход: data/g2/policy/econ/econ.json.
"""
import collections
import datetime as dt
import json
import os
import random
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))))
P = lambda *a: os.path.join(ROOT, *a)
EXITS = ['time:1', 'time:2@2', 'time:2@5', 'time:2@999']
SIZE = '3'


def load(path):
    return [json.loads(l) for l in open(path)] if os.path.exists(path) else []


def team_id(d):
    return d.get('funder_creator') or d.get('funder_signer') or d.get('event_creator') or d.get('creator')


def pick(d, e):
    """Политика msim: (net, k, ветка, запись сетки) или None."""
    t = d['grid'].get(f'k2t|{SIZE}|{e}')
    p = d['grid'].get(f'P|{SIZE}|{e}')
    if d.get('team') and t and t.get('net') is not None:
        return t['net'], 2, 'team'
    if p and p.get('net') is not None:
        return p['net'], p.get('k', 2), 'signal'
    return None


def ci(xs, groups, it=2000, seed=7):
    """Среднее и 90% интервал бутстрепом по командам."""
    n = len(xs)
    if n == 0:
        return None
    m = sum(xs) / n
    by = collections.defaultdict(list)
    for x, g in zip(xs, groups):
        by[g].append(x)
    cl = list(by.values())
    rnd = random.Random(seed)
    bs = []
    for _ in range(it):
        s = c = 0
        for _ in range(len(cl)):
            v = cl[rnd.randrange(len(cl))]
            s += sum(v)
            c += len(v)
        bs.append(s / c)
    bs.sort()
    return {'n': n, 'mean': m, 'ci90': [bs[int(.05 * it)], bs[int(.95 * it)]], 'win': sum(x > 0 for x in xs) / n}


def fmt(c):
    return '—' if not c else f"{c['mean']:+.3f} [{c['ci90'][0]:+.3f}; {c['ci90'][1]:+.3f}] n={c['n']}"


def policy(rows, e):
    xs, gs, ks = [], [], collections.Counter()
    for d in rows:
        r = pick(d, e)
        if r:
            xs.append(r[0])
            gs.append(team_id(d))
            ks[r[1]] += 1
    c = ci(xs, gs)
    if c:
        c['k_dist'] = {f'k{k}': v / len(xs) for k, v in sorted(ks.items())}
        c['share_of_launches'] = len(xs) / max(len(rows), 1)
    return c


def competition(rows, e, q, seed=11, alt=None):
    """Доля q кругов теряет k2 (или выбранную k) — встаём на k+1 в слоте создания, иначе пропуск.
    alt — прогон, из которого брать итог на k+1 (по mint): для сценария лимитов — с лимитами цены для входа на k+1."""
    rnd = random.Random(seed)
    xs, gs = [], []
    for d in rows:
        r = pick(d, e)
        if not r:
            continue
        net, k, _ = r
        if rnd.random() < q:
            src = alt.get(d['mint'], d) if alt is not None else d
            nx = src['grid'].get(f'k{k + 1}|{SIZE}|time:1') if e == 'time:1' else None
            net = nx['net'] if nx and nx.get('dslot') == 0 and nx.get('net') is not None else 0.0
        xs.append(net)
        gs.append(team_id(d))
    return ci(xs, gs)


def day_weighted(rows, e, frm, to):
    """Среднее по дням с весом числа подходящих запусков дня (как в msim: контроль, dev ≥ 0,5, не сайт)."""
    seen, L = set(), []
    for f in ['data/g2/launches.jsonl', 'data/g2/fetched/launches.jsonl']:
        for l in open(P(f)):
            x = json.loads(l)
            if x['mint'] not in seen:
                seen.add(x['mint'])
                L.append(x)
    day = lambda t: dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime('%Y-%m-%d')
    elig = collections.Counter(day(l['time']) for l in L if l.get('source') == 'control' and frm <= l['time'] < to
                               and (l.get('dev_buy') or 0) >= 0.5 and l.get('platform') != 'Pump.fun сайт')
    per = collections.defaultdict(list)
    tested = collections.Counter(day(d['time']) for d in rows)
    for d in rows:
        r = pick(d, e)
        if r:
            per[day(d['time'])].append(r[0])
    out = {}
    for k in sorted(elig):
        xs = per.get(k, [])
        out[k] = {'eligible': elig[k], 'with_tape': tested.get(k, 0), 'trades': len(xs), 'mean': sum(xs) / len(xs) if xs else None}
    # вес дня — подходящие запуски × доля сделок среди запусков с лентой (оценка числа сделок дня при полном покрытии)
    num = den = 0.0
    for k, v in out.items():
        if v['mean'] is None or not v['with_tape']:
            continue
        w = v['eligible'] * v['trades'] / v['with_tape']
        num += w * v['mean']
        den += w
    return {'by_day': out, 'weighted_mean': num / den if den else None}


def main():
    d = next((a[6:] for a in sys.argv[1:] if a.startswith('--dir=')), '.')
    out = {'windows': {}, 'october_selection': {}}
    win_ts = {'nov': ('2026-11-01', '2026-11-28'), 'week': ('2026-11-28', '2026-12-03')}
    ts = lambda s: int(dt.datetime.strptime(s, '%Y-%m-%d').replace(tzinfo=dt.timezone.utc).timestamp())
    for w in ['nov', 'week']:
        rows, drop = load(os.path.join(d, f'{w}.jsonl')), load(os.path.join(d, f'{w}_drop.jsonl'))
        if not rows:
            continue
        rec = {'launches': len(rows), 'exits': {}, 'exits_drop': {}, 'competition': {}}
        print(f'\n=== {w}: {len(rows)} запусков с лентой; политика (команда → k2, иначе сигнал), 3 SOL ===')
        for e in EXITS:
            rec['exits'][e] = policy(rows, e)
            rec['exits_drop'][e] = policy(drop, e) if drop else None
            print(f"   выход {e:11} все чужие покупки проходят: {fmt(rec['exits'][e])} · падают: {fmt(rec['exits_drop'][e])}")
        for tag, title in [('lim', 'по реальным лимитам цены (без лимита — проходят)'), ('limu', 'по лимитам, без лимита — падают')]:
            lr = load(os.path.join(d, f'{w}_{tag}.jsonl'))
            # вход на k+1 при занятой k: свой прогон с лимитами цены для этой позиции (fail_sigs_3[_unk]_next.txt)
            nx = {x['mint']: x for x in load(os.path.join(d, f'{w}_{tag}n.jsonl'))} or None
            if lr:
                rec[f'limits_{tag}'] = policy(lr, 'time:1')
                rec[f'limits_{tag}_competition_0.5'] = competition(lr, 'time:1', 0.5, alt=nx)
                rec[f'limits_{tag}_competition_next_limits'] = nx is not None
                print(f"   чужие покупки слота после нас падают {title}: {fmt(rec[f'limits_{tag}'])} · и k2 занята в 50%: {fmt(rec[f'limits_{tag}_competition_0.5'])}")
        for q in [0.0, 0.25, 0.5, 1.0]:
            rec['competition'][str(q)] = competition(rows, 'time:1', q)
            print(f"   k занята другим в {q:.0%} кругов (→ k+1 в слоте создания или пропуск): {fmt(rec['competition'][str(q)])}")
        a, b = win_ts[w]
        rec['day_weighted'] = day_weighted(rows, 'time:1', ts(a), ts(b))
        print(f"   по дням с весом подходящих запусков: {rec['day_weighted']['weighted_mean']:+.3f}")
        for k, v in rec['day_weighted']['by_day'].items():
            print(f"      {k}: подходящих {v['eligible']:5}, с лентой {v['with_tape']:5}, сделок {v['trades']:4}, "
                  f"среднее {('%+.3f' % v['mean']) if v['mean'] is not None else '—'}")
        out['windows'][w] = rec
    print('\n=== Выбор параметров только по октябрю (пустой список команд: все входы — по сигналу), 3 SOL, time:1 ===')
    for s in ['0', '0.5', '1.0', '1.5']:
        for sw in ['0', '1000']:
            rows = load(os.path.join(d, f'oct_s{s}_w{sw}.jsonl'))
            if not rows:
                continue
            c = policy(rows, 'time:1')
            tot = c['mean'] * c['n'] if c else None
            out['october_selection'][f's{s}_w{sw}'] = dict(c or {}, total=tot)
            print(f"   сигнал {s:>3}, {'только слот создания' if sw == '0' else 'любой слот          '}: {fmt(c)} · Σ {tot:+.1f}" if c else f'   {s} {sw}: —')
    json.dump(out, open(P('data/g2/policy/econ/econ.json'), 'w'), ensure_ascii=False, indent=1)


if __name__ == '__main__':
    main()
