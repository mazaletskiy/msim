"""Лимиты цены чужих покупок того же слота после нашего входа — и какие из них упали бы из-за нашей покупки.

    HELIUS_API_KEY=… (или RPC_URL=https://… — любой узел Solana) python3 -I data/g2/policy/econ/buy_limits.py fetch --dir=<папка с nov.jsonl, week.jsonl msim>
    python3 -I data/g2/policy/econ/buy_limits.py fail --dir=<папка> [--size=3]
    … fetch|fail --next  — то же для входа на следующую позицию (k2 занята → k3 в слоте создания; сценарий конкуренции)

fetch: для каждого запуска, куда вошла политика (команда → k2t, иначе P), берёт чужие покупки слота tx_k после неё,
скачивает их транзакции (getTransaction, ~1 кредит) и читает инструкцию Pump.fun по этому mint (в том числе вложенную):
  buy(amount, max_sol_cost) — купить ровно amount токенов, заплатив не больше max_sol_cost;
  buy_exact_sol_in(spendable_sol_in, min_tokens_out) — потратить SOL, получить не меньше min_tokens_out.
→ data/g2/policy/econ/buy_limits.jsonl (кэш: уже скачанные подписи не запрашиваются).

fail: переигрывает слот tx_k с нашей покупкой (size SOL) сразу за tx_k: чужие сделки по порядку, покупка падает,
если при новом состоянии кривой нарушает свой лимит; упавшие не двигают кривую. Покупки без найденного лимита
считаются прошедшими (их доля печатается); с --unknown-fail — упавшими (граница). → data/g2/policy/econ/fail_sigs_<size>.txt для `msim --fail-sigs`.
"""
import concurrent.futures as cf
import gzip
import hashlib
import json
import os
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))))
P = lambda *a: os.path.join(ROOT, *a)
PROGRAM = '6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P'
DISC = {hashlib.sha256(f'global:{n}'.encode()).digest()[:8]: n for n in ['buy', 'buy_exact_sol_in']}
# новые инструкции покупки Pump.fun (ноябрь 2026), mint — второй счёт; смысл аргументов сверен с лентой сделок:
# buy_v3 (07051dc4…): a = ровно токенов, b = максимум SOL — как buy; e1f7501e…: a = SOL на вход, b = минимум токенов — как buy_exact_sol_in
DISC[bytes.fromhex('07051dc4f5176550')] = 'buy'
DISC[bytes.fromhex('e1f7501ed5b38488')] = 'buy_exact_sol_in'
OUT = P('data/g2/policy/econ/buy_limits.jsonl')
B58 = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'


def b58(s):
    n = 0
    for ch in s:
        n = n * 58 + B58.index(ch)
    raw = n.to_bytes((n.bit_length() + 7) // 8, 'big') if n else b''
    return b'\0' * (len(s) - len(s.lstrip('1'))) + raw


def entries(d, shift=0):
    """(mint, tx_k, сделки слота tx_k после неё, fee) по запускам, куда вошла политика; shift = 1 — вход на k+1,
    если tx_{k+1} ещё в слоте создания (конкуренция за k)."""
    out = []
    for w in ['nov', 'week']:
        p = os.path.join(d, f'{w}.jsonl')
        if not os.path.exists(p):
            continue
        for l in open(p):
            r = json.loads(l)
            g = r['grid']
            t, pp = g.get('k2t|3|time:1'), g.get('P|3|time:1')
            if r.get('team') and t:
                k = 2
            elif pp:
                k = pp['k']
            else:
                continue
            row = json.loads(gzip.open(P(f"data/g2/tapes/{r['mint']}.json.gz")).readline())
            cs, tr = row['create']['sig'], row['trades']
            base = next((i for i, x in enumerate(tr) if x['sig'] != cs), len(tr))
            k += shift
            if base + k > len(tr):
                continue
            tk = tr[base + k - 1]
            if shift and tk['slot'] != row['create']['slot']:
                continue
            rest = [x for x in tr[base + k:] if x['slot'] == tk['slot']]
            fee = max([(x.get('fee_bps', 0) + x.get('creator_fee_bps', 0)) / 1e4 for x in tr] + [0.0125])
            out.append((w, r['mint'], tk, rest, fee))
    return out


def rpc_url():
    """Адрес RPC: RPC_URL (любой узел), иначе Helius по HELIUS_API_KEY."""
    if os.environ.get('RPC_URL', '').strip():
        return os.environ['RPC_URL'].strip()
    key = os.environ.get('HELIUS_API_KEY')
    return f'https://mainnet.helius-rpc.com/?api-key={key}' if key else None


def rpc(method, params, url):
    """JSON-RPC через curl (у python.org-сборки на macOS нет корневых сертификатов); адрес с ключом — через stdin, не в argv."""
    body = json.dumps({'jsonrpc': '2.0', 'id': 1, 'method': method, 'params': params})
    cfg = f'url = "{url}"\nheader = "Content-Type: application/json"\ndata = {json.dumps(body)}\n'
    for _ in range(6):
        r = subprocess.run(['curl', '-s', '-m', '60', '-K', '-'], input=cfg, capture_output=True, text=True)
        try:
            v = json.loads(r.stdout)
        except ValueError:
            continue
        if 'error' not in v:
            return v['result']
    return None


def limits(tx, mint):
    """Инструкции Pump.fun по mint в транзакции (внешние и вложенные)."""
    if not tx:
        return []
    msg = tx['transaction']['message']
    keys = list(msg['accountKeys'])
    la = (tx.get('meta') or {}).get('loadedAddresses') or {}
    keys += la.get('writable', []) + la.get('readonly', [])
    ixs = list(msg['instructions'])
    for inner in (tx.get('meta') or {}).get('innerInstructions') or []:
        ixs += inner['instructions']
    out = []
    for ix in ixs:
        if keys[ix['programIdIndex']] != PROGRAM:
            continue
        data = b58(ix['data'])
        kind = DISC.get(data[:8])
        if not kind or len(data) < 24:
            continue
        acc = [keys[i] for i in ix['accounts']]
        if mint not in acc[:4]:
            continue
        a, b = int.from_bytes(data[8:16], 'little'), int.from_bytes(data[16:24], 'little')
        out.append({'kind': kind, 'a': a, 'b': b})
    return out


def fetch(d, shift=0):
    key = rpc_url()
    if not key:
        sys.exit('нет RPC: задайте RPC_URL или HELIUS_API_KEY')
    have = set()
    if os.path.exists(OUT):
        rows = [json.loads(l) for l in open(OUT)]
        rows = [r for r in rows if r['ok'] and r['limits']]  # неудачные запросы и без найденного лимита — повторить
        open(OUT, 'w').write(''.join(json.dumps(r) + '\n' for r in rows))
        have = {r['sig'] for r in rows}
    todo = {}
    for _, mint, _, rest, _ in entries(d, shift):
        for x in rest:
            if x['is_buy'] and x['sig'] not in have:
                todo[x['sig']] = mint
    print(f'запросов: {len(todo)} (в кэше {len(have)})')

    def one(item):
        sig, mint = item
        tx = rpc('getTransaction', [sig, {'encoding': 'json', 'maxSupportedTransactionVersion': 1}], key)
        return {'sig': sig, 'mint': mint, 'ok': tx is not None, 'limits': limits(tx, mint)}

    with open(OUT, 'a') as f, cf.ThreadPoolExecutor(2) as ex:
        for i, r in enumerate(ex.map(one, todo.items())):
            f.write(json.dumps(r) + '\n')
            if i % 250 == 0:
                print(f'  {i}/{len(todo)}', flush=True)


def match(ls, t, fee):
    """Инструкция покупки, соответствующая сделке ленты t (в одной транзакции бывает несколько покупок одного mint)."""
    for z in ls:
        if z['kind'] == 'buy' and z['a'] == t['tokens']:
            return z
    best = None
    for z in ls:
        if z['kind'] == 'buy_exact_sol_in' and t['sol'] > 0:
            e = abs(z['a'] / (1 + fee) - t['sol']) / t['sol']
            if e < 0.01 and (best is None or e < best[0]):
                best = (e, z)
    return best[1] if best else None


def fail(d, size, unknown_fail=False, shift=0):
    lim = {}
    for l in open(OUT):
        r = json.loads(l)
        lim[(r['sig'], r['mint'])] = r['limits']
    fails, stat = [], {'buys': 0, 'known': 0, 'fail': 0, 'fail_sol': 0.0, 'buy_sol': 0.0}
    per_window = {}
    for w, mint, tk, rest, fee in entries(d, shift):
        x, y = float(tk['post_vsol']), float(tk['post_vtok'])
        s_in = size * 1e9 / (1 + fee)
        nx = x + s_in
        y, x = x * y / nx, nx
        pw = per_window.setdefault(w, {'buys': 0, 'fail': 0, 'known': 0})
        for t in rest:
            if not t['is_buy']:
                tok = float(t['tokens'])
                nk = y + tok
                x, y = x * y / nk, nk
                continue
            stat['buys'] += 1
            pw['buys'] += 1
            stat['buy_sol'] += t['sol'] / 1e9
            ls = lim.get((t['sig'], mint)) or []
            # инструкция этой сделки: «ровно токенов» — a равно токенам сделки; «SOL на вход» — a / (1 + fee) ≈ SOL сделки (±1%)
            ok = True
            l0 = match(ls, t, fee)
            if not l0 and unknown_fail:
                ok = False
            if l0:
                stat['known'] += 1
                pw['known'] += 1
                if l0['kind'] == 'buy':
                    amount = float(l0['a'])
                    cost = x * amount / (y - amount) if amount < y else float('inf')
                    ok = cost * (1 + fee) <= l0['b']
                else:
                    sol_net = l0['a'] / (1 + fee)
                    out = y - x * y / (x + sol_net)
                    ok = out >= l0['b']
            if not ok:
                fails.append(t['sig'])
                stat['fail'] += 1
                pw['fail'] += 1
                stat['fail_sol'] += t['sol'] / 1e9
                continue
            sol = float(t['sol'])
            nx = x + sol
            y, x = x * y / nx, nx
    tag = f'{size:g}' + ('_unk' if unknown_fail else '') + ('_next' if shift else '')
    path = P(f'data/g2/policy/econ/fail_sigs_{tag}.txt')
    open(path, 'w').write('\n'.join(sorted(set(fails))) + '\n')
    stat['known_share'] = stat['known'] / max(stat['buys'], 1)
    stat['fail_share'] = stat['fail'] / max(stat['buys'], 1)
    stat['fail_sol_share'] = stat['fail_sol'] / max(stat['buy_sol'], 1e-9)
    stat['by_window'] = per_window
    json.dump(stat, open(P(f'data/g2/policy/econ/fail_stat_{tag}.json'), 'w'), indent=1)
    print(f"вход {size:g} SOL: покупок слота после нас {stat['buys']}, лимит найден у {stat['known_share']:.0%}; "
          f"упали бы {stat['fail']} ({stat['fail_share']:.0%} покупок, {stat['fail_sol_share']:.0%} их SOL) → {path}")


if __name__ == '__main__':
    d = next((a[6:] for a in sys.argv[2:] if a.startswith('--dir=')), '.')
    size = float(next((a[7:] for a in sys.argv[2:] if a.startswith('--size=')), '3'))
    shift = 1 if '--next' in sys.argv else 0
    {'fetch': lambda: fetch(d, shift), 'fail': lambda: fail(d, size, '--unknown-fail' in sys.argv, shift)}[sys.argv[1]]()
