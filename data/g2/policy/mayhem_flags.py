"""Признак режима Mayhem для старых лент — из транзакции создания токена.

    [HELIUS_API_KEY=… | RPC_URL=https://…] python3 -I data/g2/policy/mayhem_flags.py [--threads=3]

Токен создан в режиме Mayhem, если в транзакции создания Pump.fun вызывает программу MAyhSm… (в логах — InitializeMayhemState).
Новые ленты (`msim --mode fetch`) пишут признак сами (`create.mayhem`); для лент, скачанных раньше, его нет — этот скрипт
дозапрашивает транзакции создания случайных запусков (source = control) и пишет data/g2/mayhem.jsonl (mint, sig, mayhem).
Запросы — на RPC_URL, если задан (любой узел Solana); иначе Helius, если задан HELIUS_API_KEY (ключ передаётся curl через stdin, не в argv; ~1 кредит на транзакцию), иначе
публичный RPC Solana (без ключа, медленнее); отправляются только публичные подписи; уже записанные mint не запрашиваются.
msim --mode backtest берёт признак отсюда; если его нет — по сделкам программы Mayhem в ленте (находит ~94%, ложных нет).
"""
import concurrent.futures as cf
import gzip
import json
import os
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
P = lambda *a: os.path.join(ROOT, *a)
OUT = P('data/g2/mayhem.jsonl')
RPC = 'https://api.mainnet-beta.solana.com'


def get_tx(sig):
    body = json.dumps({'jsonrpc': '2.0', 'id': 1, 'method': 'getTransaction',
                       'params': [sig, {'encoding': 'json', 'maxSupportedTransactionVersion': 1}]})
    key = os.environ.get('HELIUS_API_KEY')
    url = os.environ.get('RPC_URL', '').strip() or (f'https://mainnet.helius-rpc.com/?api-key={key}' if key else RPC)
    cfg = f'url = "{url}"\nheader = "Content-Type: application/json"\ndata = {json.dumps(body)}\n'
    for i in range(8):
        r = subprocess.run(['curl', '-s', '-m', '30', '-K', '-'], input=cfg, capture_output=True, text=True)
        try:
            v = json.loads(r.stdout)
        except ValueError:
            time.sleep(2 + 2 * i)
            continue
        if 'result' in v and v['result']:
            return v['result']
        time.sleep(2 + 2 * i)  # 429 / временная ошибка — пауза и повтор
    return None


def flag(tx):
    logs = (tx.get('meta') or {}).get('logMessages') or []
    return any('InitializeMayhemState' in l or l.startswith('Program MAyhSmzXzV1pTf7LsNkrNwkWKTo4ougAJ1PPg47MD4e invoke') for l in logs)


def main():
    threads = int(next((a[10:] for a in sys.argv[1:] if a.startswith('--threads=')), '3'))
    have = set()
    if os.path.exists(OUT):
        have = {json.loads(l)['mint'] for l in open(OUT)}
    todo = []
    for f in sorted(os.listdir(P('data/g2/tapes'))):
        r = json.loads(gzip.open(P('data/g2/tapes', f)).readline())
        if r.get('source') == 'control' and r['trades'] and r['mint'] not in have:
            todo.append((r['mint'], r['create']['sig']))
    print(f'запросов: {len(todo)} (уже есть {len(have)})', flush=True)

    def one(item):
        mint, sig = item
        tx = get_tx(sig)
        return None if tx is None else {'mint': mint, 'sig': sig, 'mayhem': flag(tx)}

    done = bad = 0
    with open(OUT, 'a') as out, cf.ThreadPoolExecutor(threads) as ex:
        for rec in ex.map(one, todo):
            if rec is None:
                bad += 1
                continue
            out.write(json.dumps(rec) + '\n')
            out.flush()
            done += 1
            if done % 250 == 0:
                print(f'  {done}/{len(todo)}, не получено {bad}', flush=True)
    print(f'записано {done}, не получено {bad} (повторный запуск дозапросит их)')


if __name__ == '__main__':
    main()
