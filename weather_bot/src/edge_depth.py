#!/usr/bin/env python3
"""
edge_depth.py — сколько денег реально стоит в стаканах по ценам стратегий REACH и CEIL (см. edge_lab.py).

Раз в --every минут берёт города, где сейчас день (12:00-18:00 местного времени), находит лидера (самый дорогой Yes) и
корзину на ступень горячее и записывает цену ask и сколько контрактов можно купить по ней и не дороже +1 и +2 центов: Yes
лидера и No корзины над ним. Сделок не совершает, ключей не читает. Пишет в <out>/depth_<дата UTC>.jsonl, в конце (или с
--report по уже записанному) печатает таблицу латиницей.

Запуск из папки weather_bot:  python -m src.edge_depth --hours 24
"""
import argparse
import glob
import json
import logging
import os
import time
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import numpy as np
import requests

from .cities import CITIES
from .edge_lab import order_buckets
from .polymarket_clob_miner import CLOB_BASE, PolymarketClobMiner

CHUNK = 200


class Probe(PolymarketClobMiner):
    """Только поиск события города через Gamma -- тем же кодом, что и у бота."""
    def __init__(self):
        self.cities, self.logger, self.events = CITIES, logging.getLogger("edge_depth"), {}

    def _report_connection_down(self, resource):
        pass

    def markets(self, icao, now):
        key = (icao, now.strftime("%Y-%m-%d"))
        if not self.events.get(key):
            m = self._fetch_event_markets(icao, now)
            order = order_buckets([x["label"] for x in m]) if m else None
            self.events[key] = [m[o[0]] for o in order] if order else None
        return self.events[key]


def books(tokens):
    out = {}
    for i in range(0, len(tokens), CHUNK):
        try:
            r = requests.post(f"{CLOB_BASE}/books", json=[{"token_id": t} for t in tokens[i:i + CHUNK]], timeout=20)
            r.raise_for_status()
            out.update({b["asset_id"]: b for b in r.json() if isinstance(b, dict) and b.get("asset_id")})
        except (requests.RequestException, ValueError) as e:
            print(f"books: {type(e).__name__}", flush=True)
    return out


def side(book, name):
    """[(цена в центах, размер)] от лучшей цены к худшей."""
    q = [(round(float(x["price"]) * 100, 2), float(x["size"])) for x in ((book or {}).get(name) or [])]
    return sorted(q, reverse=name == "bids")


def depth(asks):
    """[лучшая цена, контрактов по ней, не дороже +1 цента, не дороже +2 центов]."""
    return [asks[0][0]] + [round(sum(s for p, s in asks if p <= asks[0][0] + d + 1e-6), 1) for d in (0, 1, 2)]


def one_pass(pr, out):
    now, jobs = datetime.now(timezone.utc), []
    for ic, info in CITIES.items():
        loc = now.astimezone(ZoneInfo(info["tz"]))
        if 12 <= loc.hour < 18:
            m = pr.markets(ic, loc)
            if m:
                jobs.append((ic, loc, m))
    bk, n = books([t for _, _, m in jobs for x in m for t in (x["yes_token"], x["no_token"])]), 0
    with open(os.path.join(out, f"depth_{now:%Y_%m_%d}.jsonl"), "a", encoding="utf-8") as f:
        for ic, loc, m in jobs:
            yes = [side(bk.get(x["yes_token"]), "asks") for x in m]
            bid = [side(bk.get(x["yes_token"]), "bids") for x in m]
            no = [side(bk.get(x["no_token"]), "asks") for x in m]
            # у решённой корзины продавцов Yes нет: тогда лидер -- она, и покупать уже нечего
            top = [y[0][0] if y else (100.0 if b and b[0][0] >= 50 else -1.0) for y, b in zip(yes, bid)]
            i = int(np.argmax(top))
            if top[i] < 0 or not yes[i]:
                continue
            r = {"utc": f"{now:%Y-%m-%dT%H:%M}", "icao": ic, "min": loc.hour * 60 + loc.minute, "leader": m[i]["label"],
                 "yes": depth(yes[i]), "bid": bid[i][0][0] if bid[i] else None}
            if i + 1 < len(m) and yes[i + 1] and no[i + 1]:
                r.update(above=m[i + 1]["label"], above_ask=yes[i + 1][0][0], no=depth(no[i + 1]))
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
            n += 1
    return len(jobs), n


def report(out):
    rows = []
    for p in sorted(glob.glob(os.path.join(out, "depth_????_??_??.jsonl"))):
        with open(p, encoding="utf-8") as f:
            rows += [json.loads(x) for x in f if x.strip()]
    print(f"depth: {len(rows)} snapshots, {len({(r['icao'], r['utc'][:10]) for r in rows})} city-days")
    lead = [r for r in rows if r["min"] >= 780 and 50 <= r["yes"][0] < 96 and r["bid"] is not None]
    above = [r for r in rows if r["min"] >= 780 and r.get("no") and 8 <= r["above_ask"] < 30]
    groups = [(f"leader Yes 50-96, spread<={s}", [r["yes"] for r in lead if r["yes"][0] - r["bid"] <= s + .05]) for s in (3, 5, 8)]
    groups += [(f"No above leader, spread<={s}", [r["no"] for r in above if r["above_ask"] + r["no"][0] - 100 <= s + .05]) for s in (3, 4, 6)]
    print("contracts available at the best ask / up to +1c / up to +2c (25% of snapshots have less than the first number)")
    for name, q in groups:
        if len(q) < 5:
            print(f"{name:32s} n {len(q)}")
            continue
        a = np.array(q)
        print(f"{name:32s} n {len(q):5d}  price {a[:, 0].mean():5.1f}  " + "  |  ".join(f"q25 {np.percentile(a[:, k], 25):6.0f}  median {np.median(a[:, k]):6.0f}" for k in (1, 2, 3)))


def main():
    ap = argparse.ArgumentParser(description="Глубина стаканов по ценам стратегий")
    ap.add_argument("--out", default=os.path.join("data_mining", "edge_lab"))
    ap.add_argument("--hours", type=float, default=24)
    ap.add_argument("--every", type=float, default=10, help="минут между снимками")
    ap.add_argument("--report", action="store_true", help="только таблица по уже записанному")
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    if not a.report:
        pr, end = Probe(), time.time() + a.hours * 3600
        while True:
            t0 = time.time()
            try:
                jobs, n = one_pass(pr, a.out)
                print(f"{datetime.now(timezone.utc):%m-%d %H:%M} cities {jobs} saved {n}", flush=True)
            except Exception as e:      # разовый сбой сети или ответа не должен обрывать суточную запись
                print(f"pass failed: {type(e).__name__}: {str(e)[:120]}", flush=True)
            if t0 + a.every * 60 >= end:
                break
            time.sleep(max(1.0, t0 + a.every * 60 - time.time()))
    report(a.out)


if __name__ == "__main__":
    main()
