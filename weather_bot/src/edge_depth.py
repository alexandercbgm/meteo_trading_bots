#!/usr/bin/env python3
"""
edge_depth.py — проверка правила «теплее уже не станет» (см. edge_lab.py) вживую и без денег.

Раз в --every минут берёт города, где сейчас день (12:00-18:00 местного времени), и делает два дела:
1. Глубина. Находит лидера (самый дорогой Yes) и корзину на ступень горячее и записывает цену ask и сколько контрактов
   можно купить по ней и не дороже +1 и +2 центов: Yes лидера и No корзины над ним -> <out>/depth_<дата UTC>.jsonl.
2. Бумажные сделки. В окне 12:30-15:30 по солнцу смотрит METAR: если корзина лидера совпала с уже достигнутым максимумом
   дня, термометр всё ещё у максимума и спред не шире 5 центов, записывает вход -> <out>/paper.jsonl. Два правила, каждое --
   один раз на город в день: MAIN -- Yes лидера; BEST -- что дешевле, Yes лидера или No корзины над ним.
   Цена входа -- средняя по стакану для 5, 20 и 50 контрактов, а не просто лучшая.
С --telegram входы по правилу BEST приходят сообщением: "--telegram Asia" -- только по Азии, "--telegram" -- по Азии и США
(токен -- из config/config.yaml).

Сделок не совершает, ключей кошелька не читает. --report печатает таблицы по уже записанному (латиницей, для ssh).
Запуск из папки weather_bot:  python -m src.edge_depth --hours 720 --telegram Asia
"""
import argparse
import glob
import json
import logging
import os
import re
import time
from datetime import datetime, timedelta, timezone

import numpy as np
import requests

from .cities import CITIES
from .edge_lab import IEM, NOT_BY_METAR, REACH_ASK, Book, bucket_of, city_tz, fee, load_facts, order_buckets, region, sig, solar_window
from .polymarket_clob_miner import CLOB_BASE, PolymarketClobMiner

CHUNK = 200
AWC = "https://aviationweather.gov/api/data/metar"
AGENT = {"User-Agent": "weather-rule-check/1.0"}
SPREAD = 5.05                       # центов, вместе с погрешностью округления
STALE_MIN = 80                      # последнее измерение старше -- станция молчит, входа нет
SIZES = (5, 20, 50)


class Probe(PolymarketClobMiner):
    """Только поиск события города через Gamma -- тем же кодом, что и у бота."""
    def __init__(self):
        self.cities, self.logger, self.events = CITIES, logging.getLogger("edge_depth"), {}

    def _report_connection_down(self, resource):
        pass

    def markets(self, icao, now):
        """Рынки события от холодной корзины к горячей, у каждого границы lo и hi; None -- события нет."""
        key = (icao, now.strftime("%Y-%m-%d"))
        if not self.events.get(key):
            m = self._fetch_event_markets(icao, now)
            order = order_buckets([x["label"] for x in m]) if m else None
            self.events[key] = [dict(m[i], lo=lo, hi=hi) for i, lo, hi in order] if order else None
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


def average(asks, n):
    """Средняя цена покупки n контрактов по стакану; None -- столько не продают."""
    left, cost = n, 0.0
    for p, s in asks:
        k = min(left, s)
        cost, left = cost + k * p, left - k
        if left <= 1e-9:
            return round(cost / n, 2)
    return None


# ───────────────────────── погода ─────────────────────────
def raw_temp(raw, t):
    """Температура °C из строки METAR: десятые из группы T (США), иначе целые из TT/DD, иначе готовое поле."""
    m = re.search(r"\bT([01])(\d{3})[01]\d{3}\b", raw or "")
    if m:
        return (-1 if m.group(1) == "1" else 1) * int(m.group(2)) / 10
    m = re.search(r" (M?\d{2})/(?:M?\d{2}|//)?(?= |$)", raw or "")
    if m:
        return float(m.group(1).replace("M", "-"))
    return None if t is None else float(t)


def metar_awc(icaos):
    """{icao: {epoch: °C}} за последние 18 часов из aviationweather.gov."""
    out, name = {}, {"KDEN" if x == "KBKF" else x: x for x in icaos}      # Денвер с декабря считается по KDEN
    ids = sorted(name)
    for i in range(0, len(ids), 7):       # ответ ограничен 400 строками, на станцию приходится до 50
        try:
            r = requests.get(AWC, params={"ids": ",".join(ids[i:i + 7]), "format": "json", "hours": 18}, headers=AGENT, timeout=25)
            r.raise_for_status()
            rows = r.json() if r.status_code == 200 else []
            for x in rows:
                t = raw_temp(x.get("rawOb"), x.get("temp"))
                if t is not None and x.get("icaoId") in name and x.get("obsTime"):
                    out.setdefault(name[x["icaoId"]], {})[int(x["obsTime"])] = t
        except (requests.RequestException, ValueError, TypeError) as e:
            print(f"metar: {type(e).__name__} {str(e)[:80]}", flush=True)
    return out


def metar_iem(icao, now):
    """Запасной источник -- архив IEM, одна станция за запрос."""
    a, b = now - timedelta(days=1), now + timedelta(days=1)
    st = "DEN" if icao == "KBKF" else icao[1:] if icao.startswith("K") else icao
    q = [("station", st), ("data", "tmpc"), ("year1", a.year), ("month1", a.month), ("day1", a.day), ("year2", b.year), ("month2", b.month),
         ("day2", b.day), ("tz", "Etc/UTC"), ("format", "onlycomma"), ("latlon", "no"), ("missing", "empty"), ("trace", "empty"),
         ("direct", "no"), ("report_type", 3), ("report_type", 4)]
    out = {}
    try:
        r = requests.get(IEM, params=q, headers=AGENT, timeout=30)
        r.raise_for_status()
        for line in r.text.splitlines()[1:]:
            p = line.split(",")
            if len(p) > 2 and p[2]:
                out[int(datetime.strptime(p[1], "%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc).timestamp())] = float(p[2])
    except (requests.RequestException, ValueError) as e:
        print(f"metar {icao}: {type(e).__name__} {str(e)[:80]}", flush=True)
    return out


def reached(ic, loc, obs, markets):
    """(номер корзины уже достигнутого максимума, максимум, когда, последняя температура) -- пока термометр у максимума;
    None -- данных нет, они устарели или воздух уже остывает."""
    tz = city_tz(ic)
    day = [(x, t) for x, t in ((datetime.fromtimestamp(e, tz), t) for e, t in sorted(obs.items())) if x.date() == loc.date() and x <= loc]
    if len(day) < 4 or (loc - day[-1][0]).total_seconds() > STALE_MIN * 60:
        return None
    top = max(t for _, t in day)
    if top - day[-1][1] >= .9:
        return None
    b = int(bucket_of({"ic": ic, "val": np.array([(x["lo"], x["hi"]) for x in markets], dtype=float)}, top))
    return (b, top, next(x for x, t in day if t == top), day[-1][1]) if b >= 0 else None


def shown(ic, t):
    return f"{int(np.floor(t * 1.8 + 32.5))}°F" if ic.startswith("K") else f"{t:g}°C"


# ───────────────────────── один проход ─────────────────────────
def quote(asks, bid):
    """Подходит ли корзина правилу: цена 50-96 и спред не шире 5 центов."""
    return bool(asks) and bid is not None and REACH_ASK[0] <= asks[0][0] < REACH_ASK[1] and asks[0][0] - bid <= SPREAD


def paper_entries(ic, loc, m, i, yes, no, bids, state):
    """[(правило, Yes/No, подпись корзины, заявки продавцов, спред)] -- входы, которые правило допускает прямо сейчас."""
    if state is None or state[0] != i:
        return []
    out = []
    a = (yes[i], bids[i][0][0] if bids[i] else None)
    # спред No соседа такой же, как у его Yes: bid No = 100 - ask Yes
    b = (no[i + 1], 100 - yes[i + 1][0][0]) if i + 1 < len(m) and yes[i + 1] and no[i + 1] else ([], None)
    ok_a, ok_b = quote(*a), quote(*b)
    if ok_a:
        out.append(("MAIN", "Yes", m[i]["label"], a[0], a[0][0][0] - a[1]))
    if ok_a or ok_b:
        take_no = ok_b and (not ok_a or b[0][0][0] <= a[0][0][0])
        x, lab = (b, m[i + 1]["label"]) if take_no else (a, m[i]["label"])
        out.append(("BEST", "No" if take_no else "Yes", lab, x[0], x[0][0][0] - x[1]))
    return out


def message(ic, r, loc):
    url = f"https://polymarket.com/event/highest-temperature-in-{CITIES[ic]['slug']}-on-{loc.strftime('%B').lower()}-{loc.day}-{loc.year}"
    return (f"📌 <b>Теплее уже не станет: {CITIES[ic]['name']}</b>\n"
            f"Максимум {shown(ic, r['max'])} был в {r['max_at']}, сейчас {shown(ic, r['last'])}, местное время {loc:%H:%M}\n"
            f"Купить <b>{r['side']} {r['bucket']}</b> по <b>{r['price']:.1f}¢</b>, спред {r['spread']:.1f}¢, "
            f"не дороже +1¢ продают {r['size1']:.0f} шт. | <a href='{url}'>Polymarket</a>\n"
            f"Правило ещё проверяется: не больше 5 контрактов.")


def one_pass(pr, out, done, telegram=None, regions=("Asia", "US")):
    now, jobs, need = datetime.now(timezone.utc), [], []
    for ic in CITIES:
        loc = now.astimezone(city_tz(ic))
        if 12 <= loc.hour < 18:
            m = pr.markets(ic, loc)
            if m:
                jobs.append((ic, loc, m))
                w, mi = solar_window({"ic": ic, "d": f"{loc:%Y-%m-%d}"}, 750, 930), loc.hour * 60 + loc.minute
                if w and w[0] <= mi < w[1] and ic not in NOT_BY_METAR and (f"{loc:%Y-%m-%d}", ic, "MAIN") not in done:
                    need.append(ic)
    obs = metar_awc(need) if need else {}
    for ic in need:
        if not obs.get(ic):
            obs[ic] = metar_iem(ic, now)
            time.sleep(.3)
    bk, n, new = books([t for _, _, m in jobs for x in m for t in (x["yes_token"], x["no_token"])]), 0, 0
    with open(os.path.join(out, f"depth_{now:%Y_%m_%d}.jsonl"), "a", encoding="utf-8") as f, \
            open(os.path.join(out, "paper.jsonl"), "a", encoding="utf-8") as g:
        for ic, loc, m in jobs:
            yes = [side(bk.get(x["yes_token"]), "asks") for x in m]
            bids = [side(bk.get(x["yes_token"]), "bids") for x in m]
            no = [side(bk.get(x["no_token"]), "asks") for x in m]
            # у решённой корзины продавцов Yes нет: тогда лидер -- она, и покупать уже нечего
            top = [y[0][0] if y else (100.0 if b and b[0][0] >= 50 else -1.0) for y, b in zip(yes, bids)]
            i = int(np.argmax(top))
            if top[i] < 0 or not yes[i]:
                continue
            r = {"utc": f"{now:%Y-%m-%dT%H:%M}", "icao": ic, "min": loc.hour * 60 + loc.minute, "leader": m[i]["label"],
                 "yes": depth(yes[i]), "bid": bids[i][0][0] if bids[i] else None}
            if i + 1 < len(m) and yes[i + 1] and no[i + 1]:
                r.update(above=m[i + 1]["label"], above_ask=yes[i + 1][0][0], no=depth(no[i + 1]))
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
            n += 1
            if ic not in need:
                continue
            state = reached(ic, loc, obs.get(ic) or {}, m)
            for rule, sd, lab, asks, spr in paper_entries(ic, loc, m, i, yes, no, bids, state):
                key = (f"{loc:%Y-%m-%d}", ic, rule)
                if key in done:
                    continue
                done.add(key)
                p = {"date": key[0], "icao": ic, "rule": rule, "utc": r["utc"], "min": r["min"], "side": sd, "bucket": lab,
                     "price": asks[0][0], "spread": round(spr, 1), "size1": depth(asks)[2], "avg": {str(k): average(asks, k) for k in SIZES},
                     "max": state[1], "max_at": f"{state[2]:%H:%M}", "last": state[3]}
                g.write(json.dumps(p, ensure_ascii=False) + "\n")
                new += 1
                if telegram and rule == "BEST" and region(ic) in regions:
                    telegram.send_message(message(ic, p, loc))
    return len(jobs), n, len(need), sum(1 for x in need if obs.get(x)), new


# ───────────────────────── таблицы ─────────────────────────
def read_jsonl(path):
    out = []
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            for x in f:
                try:
                    out.append(json.loads(x))
                except ValueError:      # строка оборвана выключением сервера
                    continue
    return out


def report(out, data):
    rows = [r for p in sorted(glob.glob(os.path.join(out, "depth_????_??_??.jsonl"))) for r in read_jsonl(p)]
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

    facts, trades = load_facts(data), read_jsonl(os.path.join(out, "paper.jsonl"))
    print(f"\npaper trades: {len(trades)}, settled {sum(('max', r['date'], r['icao']) in facts for r in trades)}")
    for rule in ("MAIN", "BEST"):
        for name, reg in (("Asia+US", ("Asia", "US")), ("rest", ("EMEA", "Americas"))):
            q = [r for r in trades if r["rule"] == rule and region(r["icao"]) in reg]
            for k in SIZES:
                res = []
                for r in q:
                    fact, p = facts.get(("max", r["date"], r["icao"])), r["avg"].get(str(k))
                    if fact is None or p is None:
                        continue
                    won = (sig(r["bucket"]) == fact) == (r["side"] == "Yes")
                    res.append((r["date"], r["icao"], r["min"], p, int(won), 100.0 * won - p - fee(p), ""))
                print(Book().line(f"{rule} {name}, {k} contracts", res))
    for r in trades[-6:]:
        print(f"  {r['date']} {r['icao']} {r['rule']} {r['min'] // 60:02d}:{r['min'] % 60:02d} {r['side']} {sig(r['bucket'])[1]} at {r['price']}  spread {r['spread']}")


def main():
    ap = argparse.ArgumentParser(description="Глубина стаканов и бумажные сделки по правилу «теплее уже не станет»")
    ap.add_argument("--data", default="data_mining")
    ap.add_argument("--out", default="", help="по умолчанию <data>/edge_lab")
    ap.add_argument("--hours", type=float, default=24)
    ap.add_argument("--every", type=float, default=5, help="минут между снимками")
    ap.add_argument("--telegram", nargs="?", const="Asia,US", default="", help="регионы, по которым присылать входы в Telegram")
    ap.add_argument("--report", action="store_true", help="только таблицы по уже записанному")
    a = ap.parse_args()
    out = a.out or os.path.join(a.data, "edge_lab")
    os.makedirs(out, exist_ok=True)
    if not a.report:
        telegram = None
        if a.telegram:
            from .config import Config
            from .telegram_client import TelegramClient
            cfg = Config("config/config.yaml")
            telegram = TelegramClient(cfg.telegram.token, cfg.telegram.chat_id)
        done = {(r["date"], r["icao"], r["rule"]) for r in read_jsonl(os.path.join(out, "paper.jsonl"))}
        pr, end = Probe(), time.time() + a.hours * 3600
        while True:
            t0 = time.time()
            try:
                jobs, n, need, got, new = one_pass(pr, out, done, telegram, a.telegram.split(","))
                print(f"{datetime.now(timezone.utc):%m-%d %H:%M} cities {jobs} saved {n} | in window {need} with metar {got} new paper trades {new}", flush=True)
            except Exception as e:      # разовый сбой сети или ответа не должен обрывать запись
                print(f"pass failed: {type(e).__name__}: {str(e)[:120]}", flush=True)
            if t0 + a.every * 60 >= end:
                break
            time.sleep(max(1.0, t0 + a.every * 60 - time.time()))
    report(out, a.data)


if __name__ == "__main__":
    main()
