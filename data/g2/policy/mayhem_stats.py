"""Режим Mayhem: сколько таких токенов, берёт ли их G2 и что на них даёт наша политика.

    python3 -I data/g2/policy/mayhem_stats.py --dir=<папка с nov.jsonl, week.jsonl[, *_lim.jsonl] msim БЕЗ --no-mayhem>

Признак — из транзакции создания (data/g2/mayhem.jsonl, mayhem_flags.py); где его нет — по сделкам программы Mayhem в ленте.
Сверка двух признаков на запусках, у которых есть оба. Итог политики (3 SOL, time:1; команда → k2t, иначе P) — отдельно
на токенах Mayhem и обычных; 90% — бутстреп по командам (как в econ.py). Выход: data/g2/policy/mayhem.json.
"""
import collections
import gzip
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), 'econ'))
from econ import ci, pick, team_id  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
P = lambda *a: os.path.join(ROOT, *a)


def tape_flag(tr):
    return any(t.get('fee_bps', 0) == 0 and t.get('creator_fee_bps', 0) == 0 for t in tr)


def main():
    d = next((a[6:] for a in sys.argv[1:] if a.startswith('--dir=')), '.')
    flags = {}
    for l in open(P('data/g2/mayhem.jsonl')):
        x = json.loads(l)
        flags[x['mint']] = x['mayhem']
    g2 = {json.loads(l)['mint'] for l in open(P('data/g2/entries.jsonl'))}
    c = collections.Counter()
    tapeflag = {}
    for f in os.listdir(P('data/g2/tapes')):
        r = json.loads(gzip.open(P('data/g2/tapes', f)).readline())
        if not r['trades']:
            continue
        tf = tape_flag(r['trades'])
        tapeflag[r['mint']] = tf
        if r['mint'] in g2:
            c['g2_n'] += 1
            c['g2_mayhem'] += tf
        elif r.get('source') == 'control':
            c['control_n'] += 1
            fl = flags.get(r['mint'])
            if fl is None:
                continue
            c['control_flagged'] += 1
            c['control_mayhem'] += fl
            c['agree'] += fl == tf
            c['create_yes_tape_no'] += fl and not tf
            c['create_no_tape_yes'] += (not fl) and tf
    out = {'g2_n': c['g2_n'], 'g2_mayhem': c['g2_mayhem'], 'control_n': c['control_n'], 'control_flagged': c['control_flagged'],
           'control_share': c['control_mayhem'] / max(c['control_flagged'], 1),
           'check': {'agree': c['agree'], 'create_yes_tape_no': c['create_yes_tape_no'], 'create_no_tape_yes': c['create_no_tape_yes']}}
    print(f"G2: {c['g2_mayhem']} из {c['g2_n']} токенов с Mayhem (по ленте); случайные запуски: {c['control_mayhem']} из {c['control_flagged']} "
          f"({out['control_share']:.1%}) по транзакции создания")
    print(f"признак создания против ленты: совпал {c['agree']}, Mayhem без сделок агента в ленте {c['create_yes_tape_no']}, "
          f"сделки агента без признака {c['create_no_tape_yes']}")
    split = {}
    for w in ['nov', 'week', 'nov_lim', 'week_lim']:
        p = os.path.join(d, f'{w}.jsonl')
        if not os.path.exists(p):
            continue
        xs = collections.defaultdict(lambda: ([], []))
        for l in open(p):
            r = json.loads(l)
            z = pick(r, 'time:1')
            if not z:
                continue
            m = flags.get(r['mint'], tapeflag.get(r['mint'], False))
            for key in ['all', 'mayhem' if m else 'normal']:
                xs[key][0].append(z[0])
                xs[key][1].append(team_id(r))
        split[w] = {k: ci(v[0], v[1]) for k, v in xs.items()}
        print(w, {k: (v['n'], round(v['mean'], 3)) for k, v in split[w].items() if v})
    out['policy'] = split

    def cell(w, k):
        x = split.get(w, {}).get(k)
        return f"{x['n']} сделок, {x['mean']:+.3f}".replace('.', ',') if x else '0 сделок'
    out['policy_split_text'] = (f"ноябрь — Mayhem {cell('nov', 'mayhem')} против {cell('nov', 'normal')} на обычных; "
                                f"неделя — {cell('week', 'mayhem')} против {cell('week', 'normal')} SOL на сделку "
                                f"(по реальным лимитам цены: {cell('week_lim', 'mayhem')} против {cell('week_lim', 'normal')})")
    json.dump(out, open(P('data/g2/policy/mayhem.json'), 'w'), ensure_ascii=False, indent=1)


if __name__ == '__main__':
    main()
