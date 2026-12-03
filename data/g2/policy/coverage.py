"""Покрытие лентами: отличаются ли подходящие запуски с лентой от запусков без ленты по наблюдаемым признакам.

    python3 -I data/g2/policy/coverage.py

Подходящий запуск — как в msim backtest: контрольная выборка, покупка создателя ≥ 0,5 SOL, не сайт Pump.fun.
Признаки: покупка создателя, время суток (UTC), платформа. Если доли и медианы близки — выпадение похоже на случайное
по этим признакам (по ненаблюдаемым — не проверить). Выход: data/g2/policy/coverage.json.
"""
import collections
import datetime as dt
import gzip
import json
import os

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
P = lambda *a: os.path.join(ROOT, *a)
WINDOWS = [('окт', '2026-10-01', '2026-11-01'), ('ноя', '2026-11-01', '2026-11-28'), ('неделя', '2026-11-28', '2026-12-03')]


def ts(d):
    return int(dt.datetime.strptime(d, '%Y-%m-%d').replace(tzinfo=dt.timezone.utc).timestamp())


def q(xs, p):
    xs = sorted(xs)
    return xs[int((len(xs) - 1) * p)] if xs else None


def has_tape(mint):
    p = P(f'data/g2/tapes/{mint}.json.gz')
    if not os.path.exists(p):
        return False
    try:
        with gzip.open(p, 'rt') as f:
            row = json.loads(f.readline())
        return bool(row.get('trades'))
    except Exception:
        return False


def main():
    launches, seen = [], set()
    for f in ['data/g2/launches.jsonl', 'data/g2/fetched/launches.jsonl']:
        for l in open(P(f)):
            x = json.loads(l)
            if x['mint'] not in seen:
                seen.add(x['mint'])
                launches.append(x)
    out = {}
    for name, a, b in WINDOWS:
        lo, hi = ts(a), ts(b)
        el = [l for l in launches if l.get('source') == 'control' and lo <= (l.get('time') or 0) < hi
              and (l.get('dev_buy') or 0) >= 0.5 and l.get('platform') != 'Pump.fun сайт']
        if not el:
            continue
        for l in el:
            l['_tape'] = has_tape(l['mint'])
        rec = {'eligible': len(el), 'with_tape': sum(l['_tape'] for l in el)}
        rec['coverage'] = rec['with_tape'] / len(el)
        for tag, sub in [('с лентой', [l for l in el if l['_tape']]), ('без ленты', [l for l in el if not l['_tape']])]:
            dev = [l['dev_buy'] for l in sub]
            hours = collections.Counter(dt.datetime.fromtimestamp(l['time'], dt.timezone.utc).hour // 6 for l in sub)
            plat = collections.Counter(l.get('platform') for l in sub)
            rec[tag] = {'n': len(sub), 'dev_p25_p50_p75': [q(dev, p) for p in (.25, .5, .75)],
                        'dev_ge_1_5': sum(d >= 1.5 for d in dev) / max(len(sub), 1),
                        'hours_utc_6h': {f'{h * 6:02d}–{h * 6 + 6:02d}': hours[h] / max(len(sub), 1) for h in range(4)},
                        'platform': {k: v / max(len(sub), 1) for k, v in plat.most_common(4)}}
        out[name] = rec
        w, wo = rec['с лентой'], rec['без ленты']
        print(f"\n=== {name}: подходящих {rec['eligible']}, с лентой {rec['with_tape']} ({rec['coverage']:.0%}) ===")
        print(f"   покупка создателя, медиана: с лентой {w['dev_p25_p50_p75'][1]:.2f}, без {wo['dev_p25_p50_p75'][1] if wo['n'] else float('nan'):.2f}; "
              f"доля ≥ 1,5 SOL: {w['dev_ge_1_5']:.0%} / {wo['dev_ge_1_5']:.0%}")
        print('   время UTC: ' + ' · '.join(f"{k} {w['hours_utc_6h'][k]:.0%}/{wo['hours_utc_6h'][k]:.0%}" for k in w['hours_utc_6h']))
        print('   платформа (с лентой): ' + ', '.join(f'{k} {v:.0%}' for k, v in w['platform'].items()) +
              '; без ленты: ' + ', '.join(f'{k} {v:.0%}' for k, v in wo['platform'].items()))
    json.dump(out, open(P('data/g2/policy/coverage.json'), 'w'), ensure_ascii=False, indent=1)


if __name__ == '__main__':
    main()
