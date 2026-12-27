#!/usr/bin/env python3
"""
edge_tape.py — те же правила, что в edge_lab, на архиве настоящих сделок Polymarket: для дней, за которые бот цен не
записывал.

Правило «теплее уже не станет» найдено на осени и декабре 2026 года. Честная проверка -- дни, которых при подборе никто не
видел. Стаканов за них нет, но есть архив сделок: каждая сделка показывает, по какой цене в ту минуту покупали или
продавали. Из неё восстанавливаются ask (последняя сделка покупателя) и bid (последняя сделка продавца) не старше 30 минут,
дальше работают те же функции правил, что и в edge_lab.

ПРАВИЛО, ПОРЯДОК И КРИТЕРИЙ записаны 27.12.2026, до первого просмотра этих данных:
  правило   -- NOON spread<=5, только Азия и США (как в edge_lab);
  цена      -- "next": первая сделка покупателя после сигнала, не позже чем через 15 минут и не дороже 97 центов: по такой
               цене кто-то действительно купил. Для сравнения -- цена в момент сигнала ("signal") и худшая из двух ("worst");
  GO        -- не меньше 100 сделок, в среднем не меньше +1.5 цента с контракта и нижняя 90%-я граница выше нуля;
  NO-GO     -- не меньше 100 сделок и средний результат не выше нуля;
  UNCLEAR   -- всё остальное.
  порядок   -- 1) осень 18.09-23.10, где правило подбирали: сверка со стаканами ("METHOD CHECK"). Если по сделкам правило там
               не в плюсе, архив его искажает и остальное не доказательство; 2) 24.10-05.12; 3) январь-август.
  решение   -- торговать, только если MAIN RULE в edge_lab -- GO, а здесь за январь-август не NO-GO.

Только чтение открытых адресов, ключи не нужны: gamma-api.polymarket.com (список рынков и итог), data-api.polymarket.com
(сделки), mesonet.agron.iastate.edu (METAR). Скачанное хранится в <out>/tape и второй раз не запрашивается.

Запуск из папки weather_bot, после edge_lab:  nice -n 15 python -m src.edge_tape --from 2026-01-01 --to 2026-08-31
"""
import argparse
import csv
import json
import os
import shutil
import sys
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta

import numpy as np
import requests

from .cities import CITIES
from .edge_lab import (IEM, NOT_BY_METAR, SEEN_CITIES, STATION_OK, Book, add_metar_csv, best_rules, ceil_rules, city_tz, fetch_metar, is_new,
                       lead_rules, load_metar, order_buckets, reach_rules, region, solar_window, station_check)

GAMMA, DATA = "https://gamma-api.polymarket.com", "https://data-api.polymarket.com"
MONTHS = "january february march april may june july august september october november december".split()
AGENT = {"User-Agent": "weather-rule-check/1.0"}
STEP, FRESH, LEAD_FRESH, WAIT = 5, 30, 120, 15      # минуты: шаг сетки, срок годности цены, то же для выбора лидера, ожидание сделки
MIN_SIZE = 5                                        # сделки мельче минимальной заявки биржи не смотрим
GONE = 12                                           # столько дней подряд рынка нет -- раньше его и не было (идём от новых дней к старым)
MAIN = "NOON spread<=5"
RULES = (MAIN, "NOON spread<=8", "REACH spread<=5", "REACH spread<=8", "BEST-NOON spread<=5", "BEST spread<=5", "NOON beyond spread<=5",
         "CEIL spread<=4", "LEAD US from 13h spread<=5", "BOT first touch 73-80")


# ───────────────────────── сеть ─────────────────────────
class Net:
    """GET с общим ограничением частоты. None -- такого адреса нет (404/400); сеть не ответила -- исключение OSError."""
    def __init__(self, rps):
        self.gap, self.next, self.lock, self.local = 1 / rps, 0.0, threading.Lock(), threading.local()
        self.n, self.err = 0, defaultdict(int)

    def get(self, url, params=None):
        s = getattr(self.local, "s", None)
        if s is None:
            s = self.local.s = requests.Session()
            s.headers.update(AGENT)
        for k in range(7):
            with self.lock:
                now = time.monotonic()
                self.next = max(self.next + self.gap, now)
                pause = self.next - now
                self.n += 1
            time.sleep(pause)
            wait = 2.0 * (k + 1)
            try:
                r = s.get(url, params=params, timeout=40)
                if r.status_code == 200:
                    return r.json()
                if r.status_code in (400, 404):
                    return None
                self.err[r.status_code] += 1
                if r.status_code in (401, 403, 407, 451):
                    raise PermissionError(f"{url.split('/')[2]}: {r.status_code}")
                wait = min(float(r.headers.get("Retry-After") or wait), 60)
            except (requests.RequestException, ValueError) as e:
                self.err[type(e).__name__] += 1
            time.sleep(wait)
        raise OSError(f"no answer: {url}")


def as_list(v):
    return json.loads(v) if isinstance(v, str) else (v or [])


def find_event(net, ic, d, form):
    """Событие города за день. Адреса старых событий были без года; form помнит вид, который подошёл в прошлый раз."""
    base = f"{GAMMA}/events/slug/highest-temperature-in-{CITIES[ic]['slug']}-on-{MONTHS[d.month - 1]}-{d.day}"
    for with_year in ((form.get(ic, True), not form.get(ic, True)) if d < date(2026, 8, 1) else (True,)):
        e = net.get(f"{base}-{d.year}" if with_year else base)
        if e and e.get("markets") and (with_year or str(e.get("endDate") or "")[:4] == str(d.year)):
            form[ic] = with_year
            return e
    return None


def load_event(net, ic, d, form):
    """dict(ic, labs, win, tr): tr -- сделки [секунды от местной полуночи, корзина, сторона, цена Yes, размер]; сторона 1 --
    купили Yes или продали No (цена ask), 0 -- наоборот (цена bid). None -- события нет."""
    e = find_event(net, ic, d, form)
    if e is None:
        return None
    ms = e["markets"]
    labs = [m.get("groupItemTitle") or m.get("question") or "" for m in ms]
    won = [i for i, m in enumerate(ms) if as_list(m.get("outcomePrices")) and float(as_list(m["outcomePrices"])[0]) > .98]
    tok = {str(t): (i, k) for i, m in enumerate(ms) for k, t in enumerate(as_list(m.get("clobTokenIds"))[:2])}
    t0 = datetime(d.year, d.month, d.day, tzinfo=city_tz(ic)).timestamp()
    rows, cur, base = [], None, dict(event_id=e["id"], filter_type="TOKENS", filter_amount=MIN_SIZE)
    while True:
        j = net.get(f"{DATA}/v2/trades", dict(base, cursor=cur) if cur else dict(base, limit=1000))
        data = (j or {}).get("data") or []
        for x in data:
            k = tok.get(str(x["token_id"]))
            sec = int(x["timestamp"]) - t0
            if k and 0 <= sec < 86400:
                p, buy = float(x["price"]), x["side"] == "BUY"
                rows.append((sec, k[0], int(buy == (k[1] == 0)), p if k[1] == 0 else 1 - p, float(x["size"])))
        cur = ((j or {}).get("pagination") or {}).get("next_cursor")
        if not cur or (data and int(data[-1]["timestamp"]) < t0):
            break
    return dict(ic=ic, labs=labs, win=won[0] if len(won) == 1 else -1, tr=np.array(rows, dtype=np.float64).reshape(-1, 5))


def load_day(net, d, cities, form, folder, pool, save):
    """События дня из сохранённого файла или из сети; второй элемент -- города, которые не удалось скачать."""
    path = os.path.join(folder, f"{d}.npz")
    if os.path.exists(path):
        z = np.load(path)
        meta, tr = json.loads(str(z["meta"])), np.column_stack([z[k].astype(np.float64) for k in ("sec", "k", "side", "p", "size")])
        cut = np.cumsum([0] + [m[3] for m in meta])
        return [dict(ic=m[0], labs=m[1], win=m[2], tr=tr[a:b]) for m, a, b in zip(meta, cut, cut[1:])], []

    def one(ic):
        try:
            return load_event(net, ic, d, form)
        except PermissionError:
            raise
        except (OSError, KeyError, ValueError, TypeError) as e:
            return f"{ic}: {type(e).__name__} {e}"[:100]
    res = list(pool.map(one, cities))
    ev, bad = [x for x in res if isinstance(x, dict)], [x for x in res if isinstance(x, str)]
    if save and ev and not bad:
        a = np.concatenate([e["tr"] for e in ev])
        np.savez_compressed(path + ".tmp.npz", meta=json.dumps([[e["ic"], e["labs"], e["win"], len(e["tr"])] for e in ev], ensure_ascii=False),
                            sec=a[:, 0].astype(np.int32), k=a[:, 1].astype(np.uint8), side=a[:, 2].astype(np.uint8),
                            p=a[:, 3].astype(np.float32), size=a[:, 4].astype(np.float32))
        os.replace(path + ".tmp.npz", path)
    return ev, bad


# ───────────────────────── стакан из сделок ─────────────────────────
def last_price(t, m, p, fresh):
    """Цена и минута последней сделки к каждой минуте t; цена NaN, если сделка старше fresh минут."""
    if not len(m):
        return np.full(len(t), np.nan), np.full(len(t), -1.0)
    j = np.searchsorted(m, t, side="right") - 1
    x = np.where(j >= 0, m[np.maximum(j, 0)], -1.0)
    return np.where((j >= 0) & (t - x <= fresh), p[np.maximum(j, 0)], np.nan), x


def make_book(x, d, stat):
    """Событие в том же виде, что у edge_lab.events, плюс buys: {(Yes|No, корзина): (минуты, цены) сделок покупателей}."""
    order = order_buckets(x["labs"])
    if order is None or x["win"] < 0 or not len(x["tr"]):
        stat["no order" if order is None else "no result" if x["win"] < 0 else "no trades"] += 1
        return None
    tr = x["tr"][np.argsort(x["tr"][:, 0], kind="stable")]
    t, n = np.arange(0, 1440, STEP), len(order)
    pos = {i: k for k, (i, _, _) in enumerate(order)}
    e = dict(ic=x["ic"], d=str(d), k=0, t=t, win=pos[x["win"]], lab=[x["labs"][i] for i, _, _ in order], val=np.array([o[1:] for o in order]), buys={})
    ay, an, y = (np.full((n, len(t)), np.nan) for _ in range(3))
    for i, k in pos.items():
        q = tr[tr[:, 1] == i]
        m, p, up = q[:, 0] / 60, 100 * q[:, 3], q[:, 2] == 1
        e["buys"][("Yes", e["lab"][k])], e["buys"][("No", e["lab"][k])] = (m[up], p[up]), (m[~up], 100 - p[~up])
        (ask, ta), (bid, tb) = last_price(t, m[up], p[up], FRESH), last_price(t, m[~up], p[~up], FRESH)
        # цена ушла, а с другой стороны ещё не торговали: старая цена не может быть лучше новой
        ay[k], an[k] = np.where((tb > ta) & (ask < bid + 1), bid + 1, ask), 100 - np.where((ta > tb) & (bid > ask - 1), ask - 1, bid)
        y[k] = last_price(t, m, p, LEAD_FRESH)[0]
    e.update(ay=ay, an=an, by=100 - an, bn=100 - ay, y=y)
    stat["used"] += 1
    return e


class TapeBook(Book):
    """К каждой сделке правила добавляет вход по следующей настоящей сделке покупателя ("next") и по худшей из двух цен ("worst")."""
    def add(self, rule, e, price, won, t, maker=False, extra=""):
        if maker:
            return
        super().add(rule, e, price, won, t, extra=extra)
        side, lab = extra.split(" ", 1) if extra.startswith(("Yes ", "No ")) else ("No" if rule.startswith("CEIL") else "Yes", extra)
        m, p = e["buys"].get((side, lab), ((), ()))
        i = int(np.searchsorted(m, t, side="right"))
        if i < len(m) and m[i] <= t + WAIT and p[i] <= 97:
            super().add(rule + " next", e, p[i], won, m[i], extra=extra)
            super().add(rule + " worst", e, max(float(price), p[i]), won, m[i], extra=extra)


# ───────────────────────── отчёт ─────────────────────────
def short(rows):
    if len(rows) < 8:
        return f"n{len(rows)}"
    m, a, b, _, _ = Book.stats(rows)
    return f"n{len(rows)} {m:+.1f} [{a:+.1f};{b:+.1f}]"


def verdict(rows):
    if len(rows) < 8:
        return "UNCLEAR", 0.0, 0.0
    m, low = Book.stats(rows)[0], Book.stats(rows, reps=4000, q=10)[1]
    return ("UNCLEAR" if len(rows) < 100 else "GO" if m >= 1.5 and low > 0 else "NO-GO" if m <= 0 else "UNCLEAR"), m, low


def method_check(bk, a, b, path, say):
    """Те же дни по стаканам (сделки edge_lab из trades.csv) и по архиву сделок: насколько архив искажает правило."""
    if not os.path.exists(path):
        return
    books = {}
    with open(path, encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if r["data"] == "all" and r["rule"] == MAIN and str(a) <= r["date"] <= str(b):
                books[(r["date"], r["icao"])] = (float(r["price"]), float(r["pnl_cents"]))
    tape = {(r[0], r[1]): (r[3], r[5]) for r in bk.tr.get(MAIN + " next", [])}
    if len(books) < 8 or len(tape) < 8:
        return
    say(f"\n== METHOD CHECK {a} .. {b}: {MAIN} on order books recorded by the bot vs on real trades")
    for nm, reg in (("Asia + US", ("Asia", "US")), ("rest", ("EMEA", "Americas"))):
        x, y = ({k: v for k, v in q.items() if region(k[1]) in reg} for q in (books, tape))
        both = sorted(set(x) & set(y))
        if x and y:
            say(f"{nm:10s} books n{len(x)} {np.mean([v[1] for v in x.values()]):+.1f}c   trades n{len(y)} {np.mean([v[1] for v in y.values()]):+.1f}c   same city-days {len(both)}"
                + (f": entry {np.mean([x[k][0] for k in both]):.1f} / {np.mean([y[k][0] for k in both]):.1f}, pnl {np.mean([x[k][1] for k in both]):+.1f} / {np.mean([y[k][1] for k in both]):+.1f}" if both else ""))


def report(bk, a, b, say):
    say(f"\nRULES on real trades {a} .. {b}, cents per contract after fee, 95% interval by days")
    say("next = first buyer trade within 15 min after the signal, signal = price when the rule fires, worst = the worse of the two")
    for rule in RULES:
        nx = bk.tr.get(rule + " next", [])
        if len(nx) < 8:
            say(f"{rule:26s} n{len(nx)}")
            continue
        say(f"{rule:26s} entry {np.mean([r[3] for r in nx]):4.1f} win {100 * np.mean([r[4] for r in nx]):4.1f}%  next {short(nx)}  "
            f"signal {short(bk.tr.get(rule, []))}  worst {short(bk.tr.get(rule + ' worst', []))}")
        parts = [f"{g} {short(q)}" for g in ("Asia", "US", "EMEA", "Americas") if len(q := [r for r in nx if region(r[1]) == g]) >= 8]
        say("      next: " + " | ".join(parts))
    rows = [r for r in bk.tr.get(MAIN + " next", []) if region(r[1]) in ("Asia", "US")]
    if len(rows) >= 40:
        by = defaultdict(list)
        for r in rows:
            by[r[0][:7]].append(r)
        say("main rule by month (Asia + US, next): " + " | ".join(f"{k} n{len(v)} {np.mean([r[5] for r in v]):+.1f}" for k, v in sorted(by.items())))
    say(f"\n== VERDICT on trades {a} .. {b}, days and cities not used to find the rule, Asia + US")
    say("GO = 100+ trades, mean at least +1.5c and the lower 90% bound above zero; NO-GO = 100+ trades and mean not above zero")
    for rule in (MAIN, "NOON spread<=8", "REACH spread<=5", "BEST-NOON spread<=5"):
        for how in (" next", "", " worst"):
            q = [r for r in bk.tr.get(rule + how, []) if is_new(r) and region(r[1]) in ("Asia", "US")]
            word, m, low = verdict(q)
            head = "MAIN RULE" if rule == MAIN and how == " next" else ""
            say(f"{head:10s}{rule:20s} {how.strip() or 'signal':6s} {word:7s}  trades {len(q):4d}  mean {m:+.2f}c  lower 90% bound {low:+.2f}c")
    q = bk.tr.get("BOT first touch 73-80", [])
    if len(q) >= 100:
        m, lo, hi, _, _ = Book.stats(q)
        say(f"CURRENT BOT ENTRY 73-80, all cities: {'LOSES' if hi < 0 else 'EARNS' if lo > 0 else 'UNCLEAR'}  trades {len(q)}  mean {m:+.2f}c  95% [{lo:+.2f};{hi:+.2f}]")


def main():
    global GAMMA, DATA
    ap = argparse.ArgumentParser(description="Проверка правил на архиве сделок Polymarket")
    ap.add_argument("--from", dest="a", required=True)
    ap.add_argument("--to", dest="b", required=True)
    ap.add_argument("--out", default="data_mining/edge_lab")
    ap.add_argument("--rps", type=float, default=12, help="запросов в секунду (предел биржи -- 30)")
    ap.add_argument("--par", type=int, default=8)
    ap.add_argument("--gamma", default=GAMMA)
    ap.add_argument("--data-api", default=DATA)
    ap.add_argument("--metar-url", default=IEM)
    o = ap.parse_args()
    GAMMA, DATA = o.gamma, o.data_api
    a, b = date.fromisoformat(o.a), min(date.fromisoformat(o.b), date.today() - timedelta(days=1))
    folder = os.path.join(o.out, "tape")
    os.makedirs(folder, exist_ok=True)
    save = shutil.disk_usage(folder).free > 1.5e9
    lines, t0 = [], time.time()

    def say(s=""):
        lines.append(s)
        print(s, flush=True)

    mf = os.path.join(o.out, f"metar_{a}_{b}")
    fetch_metar(mf, o.metar_url, since=str(a - timedelta(days=1)), until=str(b))
    metar = load_metar()
    SEEN_CITIES.update(k[0] for k in metar)
    denver = {k: v for k, v in metar.items() if k[0] == "KBKF"}           # с 1 декабря там уже показания KDEN, по которым считает рынок
    metar = {k: v for k, v in {**add_metar_csv(metar, mf), **denver}.items() if str(a) <= k[1] <= str(b)}
    say(f"metar station-days {len(metar)}, stations {len({k[0] for k in metar})}")
    if not metar:
        sys.exit("no METAR for these days -- the rules cannot be checked")

    net, bk, form, miss = Net(o.rps), TapeBook(), {}, defaultdict(int)
    stat, chk, bad, nd = defaultdict(int), defaultdict(lambda: [0, 0]), [], (b - a).days + 1
    with ThreadPoolExecutor(o.par) as pool:
        for i in range(nd):
            d = b - timedelta(days=i)               # от новых дней к старым: виден день, раньше которого рынка не было
            cities = [ic for ic in CITIES if miss[ic] < GONE]
            ev, err = load_day(net, d, cities, form, folder, pool, save)
            bad += [f"{d} {x}" for x in err]
            here = {x["ic"] for x in ev} | {x.split(":")[0] for x in err}
            for ic in cities:
                miss[ic] = 0 if ic in here else miss[ic] + 1
            for x in ev:
                stat["events"] += 1
                e = make_book(x, d, stat)
                if e is None:
                    continue
                noon = solar_window(e, 750, 930)
                if e["ic"] not in NOT_BY_METAR:
                    station_check(e, metar, chk)
                    reach_rules(e, bk, metar, (780, 1080))
                    reach_rules(e, bk, metar, noon, tag="NOON")
                    best_rules(e, bk, metar, (780, 1080))
                    best_rules(e, bk, metar, noon, tag="BEST-NOON")
                ceil_rules(e, bk, defaultdict(list), defaultdict(int))
                lead_rules(e, bk)
            if i % 10 == 9 or i == nd - 1:
                print(f"  {d}: days {i + 1}/{nd}  events {stat['events']}  main rule trades {len(bk.tr.get(MAIN, []))}  requests {net.n}  {time.time() - t0:.0f}s", flush=True)

    wrong = {k[1] for k, (x, n) in chk.items() if n >= 5 and x < STATION_OK * n}
    x, n = (sum(v[i] for v in chk.values()) for i in (0, 1))
    say(f"events {stat['events']}: used {stat['used']}, no result {stat['no result']}, no order {stat['no order']}, no trades {stat['no trades']}; "
        f"not downloaded {len(bad)}; requests {net.n}, errors {dict(net.err)}")
    for q in bad[:5]:
        say("  " + q)
    say(f"station check: METAR max is in the winning bucket on {100 * x / max(n, 1):.1f}% of {n} city-days; dropped: "
        + (", ".join(f"{k} {chk[('max', k)][0]}/{chk[('max', k)][1]}" for k in sorted(wrong)) or "none"))
    for rule, rows in bk.tr.items():
        if rule.startswith(("REACH", "NOON", "BEST")):
            bk.tr[rule] = [r for r in rows if r[1] not in wrong]
    report(bk, a, b, say)
    method_check(bk, a, b, os.path.join(o.out, "trades.csv"), say)
    base = os.path.join(o.out, f"tape_{a}_{b}")
    with open(base + ".txt", "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    with open(base + ".csv", "w", encoding="utf-8") as f:
        f.write("rule,date,icao,minute,price,won,pnl_cents,bucket\n")
        for rule, rows in bk.tr.items():
            for d, ic, t, p, w, x, extra in rows:
                f.write(f"{rule},{d},{ic},{t},{p},{w},{x:.3f},{extra}\n")
    print(f"saved {base}.txt and .csv  {time.time() - t0:.0f}s", flush=True)


if __name__ == "__main__":
    main()
