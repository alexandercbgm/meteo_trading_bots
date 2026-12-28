"""
lp_scan.py — выплаты за лимитные заявки (liquidity rewards) на погодных рынках: где сейчас мало конкурентов,
какую пару заявок поставить и что из этого вышло бы на бумаге.

Правила площадки (docs.polymarket.com/programs/liquidity-rewards): у каждого рынка есть дневная сумма, раз в минуту она
делится между теми, чьи заявки от rewardsMinSize контрактов стоят не дальше rewardsMaxSpread центов от середины. Вес
заявки ((v - s) / v)^2 * размер, полный вес только у пары с двух сторон. Если в зачёте больше никого нет, вся сумма
достаётся одному. Начисление за сутки UTC, выплата после полуночи UTC, меньше $1 в сутки не платят.

Пара -- это купить Yes по цене bid и купить No по цене 100 - ask. В пустом рынке середину задаёт сама пара, поэтому её
центр -- не середина чужого стакана, а честная цена: в первые часы стаканы широкие и сумма середин по корзинам 120-200
вместо 100. Рынки берутся только на завтра и послезавтра: в день события заявки исполняют те, кто раньше видит термометр.
Кроме максимальной температуры выплаты есть и на рынках минимальной (восемь городов).

Только чтение открытых адресов, ключи не нужны, заявок скрипт не ставит. Запуск из папки weather_bot:
    python -m src.lp_scan --bank 100              список лучших пар сейчас на такой банк
    python -m src.lp_scan --bank 100 --telegram   то же и сообщением в Telegram
    python -m src.lp_scan --bank 100 --paper 24   24 часа на бумаге: доля в зачёте каждые 20 с, исполнения по настоящим
                                                  сделкам; итог раз в 10 минут в data_mining/lp/paper_<начало>.txt
    python -m src.lp_scan --report                пересчитать бумажные записи по исходам событий
"""
import argparse
import csv
import glob
import html
import json
import os
import re
import sys
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import requests

from .cities import CITIES

GAMMA, CLOB, DATA = "https://gamma-api.polymarket.com", "https://clob.polymarket.com", "https://data-api.polymarket.com"
MONTHS = "january february march april may june july august september october november december".split()
STEP, PICK, CONF = 20, 300, 600         # секунды: опрос стаканов, пересмотр набора пар, обновление ставок
STOP_H, MIN_H = 1, 4                    # часов до начала дня события: когда снимаем пару и позже чего не ставим новую
HALF = {4: 7, 3: 10, 2: 14, 1: 25}      # расстояние заявки от центра, центы: во что обходятся исполнения пары по 20 за сутки, $
LOWEST = "EGLC KLGA KMIA LFPG RJTT RKSI VHHH ZSPD".split()      # города, где есть выплаты и на рынках минимальной температуры
TIGHT, POWER = 5, 1.25                  # стакан не шире -- верим его середине; степень для корзин с широким стаканом
PER_EVENT = 3                           # корзин одного события в наборе
KEEP = 1.3                              # новая пара должна быть настолько выгоднее, чтобы вытеснить стоящую
FIELDS = "time city date bucket side size price fair token".split()


class Net:
    """Запросы с общим ограничением частоты; None -- адрес не найден или сеть не ответила."""
    def __init__(self, rps):
        self.gap, self.next, self.lock, self.local, self.err = 1 / rps, 0.0, threading.Lock(), threading.local(), defaultdict(int)

    def ask(self, url, params=None, body=None):
        s = getattr(self.local, "s", None)
        if s is None:
            s = self.local.s = requests.Session()
            s.headers["User-Agent"] = "weather-rule-check/1.0"
        for k in range(4):
            with self.lock:
                now = time.monotonic()
                self.next = max(self.next + self.gap, now)
                pause = self.next - now
            time.sleep(pause)
            try:
                r = s.post(url, json=body, timeout=20) if body is not None else s.get(url, params=params, timeout=20)
                if r.status_code == 200:
                    return r.json()
                if r.status_code in (400, 404):
                    return None
                self.err[r.status_code] += 1
            except (requests.RequestException, ValueError) as e:
                self.err[type(e).__name__] += 1
            time.sleep(1.5 * (k + 1))
        return None


def as_list(v):
    return json.loads(v) if isinstance(v, str) else (v or [])


def short(label):
    """"62°F to 63°F" -> 62-63F, "5°C or below" -> <=5C: подписи для терминала без градусов и пробелов."""
    n = re.findall(r"(?<!\d)-?\d+", label)
    u = "F" if "F" in label else "C"
    return ("<=" if "below" in label else ">=" if "higher" in label or "above" in label else "") + "-".join(n[:2]) + u


# ───────────────────────── рынки и стаканы ─────────────────────────
def load_markets(net, pool, now):
    """{токен Yes: корзина}: все города, события с выплатами, до начала которых больше STOP_H часов."""
    def one(a):
        kind, ic, d = a
        t0 = datetime(d.year, d.month, d.day, tzinfo=ZoneInfo(CITIES[ic]["tz"])).timestamp()
        if t0 - now < STOP_H * 3600:
            return {}
        slug = f"{kind}-temperature-in-{CITIES[ic]['slug']}-on-{MONTHS[d.month - 1]}-{d.day}-{d.year}"
        e, out = net.ask(f"{GAMMA}/events/slug/{slug}"), {}
        for m in (e or {}).get("markets") or []:
            t = as_list(m.get("clobTokenIds"))
            rate = sum(float(r.get("rewardsDailyRate") or 0) for r in m.get("clobRewards") or [])
            if len(t) == 2 and not m.get("closed"):
                out[t[0]] = dict(yes=t[0], no=t[1], ic=ic, city=CITIES[ic]["name"], date=str(d), label=("min " if kind == "lowest" else "") + short(m.get("groupItemTitle") or ""),
                                 rate=rate, kind=kind, cond=m.get("conditionId"),
                                 size=float(m.get("rewardsMinSize") or 20), zone=float(m.get("rewardsMaxSpread") or 0),
                                 tick=100 * float(m.get("orderPriceMinTickSize") or .01), event=e["id"], slug=slug, start=t0)
        return out if any(m["rate"] for m in out.values()) else {}
    today = datetime.fromtimestamp(now, timezone.utc).date()
    res = {}
    for x in pool.map(one, [(kind, ic, today + timedelta(days=k)) for kind, cities in (("highest", CITIES), ("lowest", LOWEST)) for ic in cities for k in (0, 1, 2, 3)]):
        res.update(x)
    return res


TICK = {}                                       # {токен: шаг цены в центах}, как его в последний раз назвала биржа
KIND = {}                                       # {токен: через какой контракт биржи торгуется}: v2 -- новый, neg и std -- старые


def load_books(net, pool, tokens):
    """{токен: (заявки на покупку от лучшей, заявки на продажу от лучшей)}, цены в центах."""
    parts = [tokens[i:i + 90] for i in range(0, len(tokens), 90)]
    res = {}
    for ans in pool.map(lambda q: net.ask(f"{CLOB}/books", body=[{"token_id": t} for t in q]), parts):
        for b in ans if isinstance(ans, list) else []:
            side = [sorted(((round(100 * float(x["price"]), 2), float(x["size"])) for x in b[k]), reverse=k == "bids") for k in ("bids", "asks")]
            res[b["asset_id"]] = side
            TICK[b["asset_id"]] = 100 * float(b.get("tick_size") or .01)
            KIND[b["asset_id"]] = "v2" if b.get("version") == "v2" else "neg" if b.get("neg_risk") else "std"
    return res


def fair_prices(marks, books):
    """{токен: честная цена Yes, центы}. Узким стаканам верим, остаток до 100 делим между широкими по середине в степени POWER."""
    events, res = defaultdict(list), {}
    for k, m in marks.items():
        if k in books:
            bids, asks = books[k]
            b, a = bids[0][0] if bids else 0, asks[0][0] if asks else 100
            events[m["event"]].append((k, (a + b) / 2, a - b <= TIGHT))
    for x in events.values():
        rest = max(100 - sum(mid for _, mid, tight in x if tight), 3)
        total = sum(mid ** POWER for _, mid, tight in x if not tight)
        for k, mid, tight in x:
            res[k] = mid if tight else min(mid, rest * mid ** POWER / total)
    return res


def score(m, book, bid, ask):
    """(свой вес, вес чужих, середина) с учётом того, что свои заявки сами двигают середину; None -- заявки нет."""
    bids = [x for x in book[0] if x[1] >= m["size"]]
    asks = [x for x in book[1] if x[1] >= m["size"]]
    b = max([p for p, _ in bids[:1]] + ([bid] if bid is not None else []), default=None)
    a = min([p for p, _ in asks[:1]] + ([ask] if ask is not None else []), default=None)
    if b is None or a is None or a <= b:
        return 0, 0, None
    mid, z = (a + b) / 2, m["zone"]

    def points(levels):
        return sum(((z - abs(p - mid)) / z) ** 2 * q for p, q in levels if abs(p - mid) <= z)
    sides = [points([(p, m["size"])]) if p is not None else 0 for p in (bid, ask)]
    mine, (less, more) = min(sides), sorted((points(bids), points(asks)))
    if 10 <= mid <= 90:                                  # заявка только с одной стороны весит втрое меньше, у чужих тоже
        return max(mine, max(sides) / 3), less + (more - less) / 3, mid
    return mine, less, mid


def offer(m, book, fair):
    """Своя пара заявок для рынка: цены, доля в зачёте, деньги, выплата в сутки. None -- ставить нечего."""
    if not book or not book[0] or not book[1] or not m["zone"] or not m["rate"] or fair is None:
        return None
    t, low, high, best = m["tick"], book[0][0][0], book[1][0][0], None
    center = min(max(fair, low + t), high - t)
    if not 10 <= center <= 90:                           # у краёв засчитывают только пару, а стоит она почти доллар
        return None
    for half, cost in HALF.items():
        bid, ask = round((center - half) / t) * t, round((center + half) / t) * t
        bid, ask = max(min(bid, high - t), t), min(max(ask, low + t), 100 - t)
        mine, others, mid = score(m, book, bid, ask)
        if not mine or not 10 <= mid <= 90:
            continue
        share = mine / (mine + others)
        if best is None or m["rate"] * share - cost > best["pay"] - best["cost"]:
            best = dict(bid=round(bid, 1), ask=round(ask, 1), mid=mid, others=others, share=share, pay=m["rate"] * share, cost=cost,
                        money=m["size"] * (bid + 100 - ask) / 100, size=m["size"])
    return best


def choose(marks, offers, bank, now, active=()):
    """Набор пар на банк: по выплате на доллар, не больше PER_EVENT корзин события, выплата хотя бы вдвое больше цены исполнений."""
    c = sorted(((o["pay"] / o["money"] * (KEEP if k in active else 1), k) for k, o in offers.items()
                if o and o["pay"] >= 2 * o["cost"] and marks[k]["start"] - now >= (STOP_H if k in active else MIN_H) * 3600), reverse=True)
    res, free, per = [], bank, defaultdict(int)
    for _, k in c:
        if offers[k]["money"] <= free and per[marks[k]["event"]] < PER_EVENT:
            res.append(k)
            free -= offers[k]["money"]
            per[marks[k]["event"]] += 1
    return res


# ───────────────────────── список ─────────────────────────
def scan(net, pool, bank, telegram):
    now = time.time()
    marks = load_markets(net, pool, now)
    books = load_books(net, pool, list(marks))
    fair = fair_prices(marks, books)
    offers = {k: offer(m, books.get(k), fair.get(k)) for k, m in marks.items()}
    empty = [k for k, o in offers.items() if o and o["others"] <= 0]
    print(f"{datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC: markets with rewards {sum(m['rate'] > 0 for m in marks.values())}, ${sum(m['rate'] for m in marks.values()):.0f} per day; "
          f"nobody in the zone: {len(empty)}, ${sum(marks[k]['rate'] for k in empty):.0f} per day")
    best = choose(marks, offers, bank, now)
    if not best:
        print("nothing to quote now")
        return
    print(f"{'city':14s}{'date':7s}{'bucket':>12s}{'rate':>6s}{'others':>8s}{'share':>7s}{'$/day':>7s}{'money':>7s}   orders")
    msg = []
    for k in best:
        m, o = marks[k], offers[k]
        yes, no = f"{o['bid']:g}", f"{round(100 - o['ask'], 1):g}"
        print(f"{m['city'][:13]:14s}{m['date'][5:]:7s}{m['label']:>12s}{m['rate']:6.0f}{o['others']:8.1f}{100 * o['share']:6.0f}%{o['pay']:7.1f}{o['money']:7.1f}   "
              f"{'BUY YES ' + yes + 'c + BUY NO ' + no + 'c':31s}polymarket.com/event/{m['slug']}")
        msg.append(f"{m['city']} {m['date'][5:]} {m['label']}: Yes по {yes}¢ и No по {no}¢, по {m['size']:.0f} шт. Ставка ${m['rate']:.0f}, доля сейчас {100 * o['share']:.0f}%")
    s = [sum(offers[k][f] for k in best) for f in ("money", "pay")]
    print(f"total: {len(best)} pairs, money ${s[0]:.0f}, reward if nothing changes ${s[1]:.0f} per day (it will: others join)")
    if telegram:
        telegram.send_message(html.escape(f"Пары заявок ради выплат, банк ${bank:.0f}:\n" + "\n".join(msg)))


# ───────────────────────── на бумаге ─────────────────────────
class Paper:
    """Пары стоят по PICK секунд на одних ценах. Исполнение -- настоящая сделка по нашей цене или хуже либо чужая заявка,
    дошедшая до нашей. Набрали полную заявку с одной стороны -- стоим только с другой. Выплата -- доля в зачёте при каждом
    опросе; площадка делит сумму суток только между теми, кто был в зачёте, так что на деле выходит не меньше."""
    def __init__(self, net, pool, bank, out):
        self.net, self.pool, self.bank = net, pool, bank
        self.start = time.time()
        name = os.path.join(out, f"paper_{datetime.now(timezone.utc):%Y-%m-%d_%H%M}")
        self.csv, self.txt = name + ".csv", name + ".txt"
        self.marks, self.known, self.fair, self.active, self.quotes = {}, {}, {}, {}, defaultdict(list)
        self.pos, self.cash, self.reward, self.seen, self.minutes, self.fills = defaultdict(float), 0.0, defaultdict(float), {}, 0.0, 0
        with open(self.csv, "w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow(FIELDS)

    def tied(self):
        """Деньги в открытых позициях по нынешней честной цене."""
        return sum(abs(p) * (self.fair[k] if p > 0 else 100 - self.fair[k]) / 100 for k, p in self.pos.items() if k in self.fair)

    def sides(self, k):
        """Заявки, которые сейчас стоят: сторона с набранной позицией снята."""
        bid, ask = self.active[k]
        return bid if self.pos[k] < self.known[k]["size"] else None, ask if self.pos[k] > -self.known[k]["size"] else None

    def fill(self, k, side, size, price, ts):
        m = self.known[k]
        size = min(size, m["size"] - side * self.pos[k])
        if size <= 0:
            return
        self.pos[k] += side * size
        self.cash -= side * size * price / 100
        self.fills += 1
        with open(self.csv, "a", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow([datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d %H:%M:%S"), m["city"], m["date"], m["label"],
                                    "YES" if side > 0 else "NO", f"{size:g}", f"{price if side > 0 else 100 - price:g}", f"{self.fair.get(k, 0):.1f}", k])

    def step(self, now, dt):
        books = load_books(self.net, self.pool, list(self.marks))
        self.fair.update(fair_prices(self.marks, books))
        for k in [k for k in self.active if k not in self.marks]:
            del self.active[k]
        for k in self.active:
            if k not in books:
                continue
            (bid, ask), (bids, asks) = self.sides(k), books[k]
            if bid is not None and asks and asks[0][0] <= bid:
                self.fill(k, 1, self.known[k]["size"], bid, now)
            if ask is not None and bids and bids[0][0] >= ask:
                self.fill(k, -1, self.known[k]["size"], ask, now)
            mine, others, _ = score(self.marks[k], books[k], *self.sides(k))
            if mine:
                self.reward[k] += self.marks[k]["rate"] * mine / (mine + others) * dt / 86400
        if now >= self.next_pick:
            offers = {k: offer(self.marks[k], b, self.fair.get(k)) for k, b in books.items() if k in self.marks}
            best = choose(self.marks, offers, max(self.bank - self.tied(), 0), now, self.active)
            self.active, self.next_pick = {k: (offers[k]["bid"], offers[k]["ask"]) for k in best}, now + PICK
        for k in set(self.quotes) | set(self.active):
            q = self.sides(k) if k in self.active else (None, None)
            if not self.quotes[k] or self.quotes[k][-1][1:] != q:
                self.quotes[k].append((now, *q))

    def trades(self, now):
        """Исполнения по настоящим сделкам: берущий продал не дороже нашей покупки или купил не дешевле нашей продажи."""
        busy = [k for k, q in self.quotes.items() if q[-1][1:] != (None, None) or now - q[-1][0] < 900]
        tok = {}
        for k in busy:
            tok[self.known[k]["yes"]], tok[self.known[k]["no"]] = (k, True), (k, False)
        ask = dict(limit=200, filter_type="TOKENS", filter_amount=1)
        for ans in self.pool.map(lambda e: self.net.ask(f"{DATA}/v2/trades", dict(ask, event_id=e)), {self.known[k]["event"] for k in busy}):
            for x in sorted((ans or {}).get("data") or [], key=lambda z: int(z["timestamp"])):
                ts, key = int(x["timestamp"]), (x["transaction_hash"], x["token_id"], x["size"], x["price"], x["proxy_wallet"])
                if ts < now - 900 or key in self.seen or str(x["token_id"]) not in tok:
                    continue
                self.seen[key] = ts
                k, yes = tok[str(x["token_id"])]
                q = next((q for q in reversed(self.quotes[k]) if q[0] <= ts), None)
                if q is None:
                    continue
                price, up = 100 * float(x["price"]), (x["side"] == "BUY") == yes
                price = price if yes else 100 - price
                if not up and q[1] is not None and price <= q[1] + .01:
                    self.fill(k, 1, float(x["size"]), q[1], ts)
                elif up and q[2] is not None and price >= q[2] - .01:
                    self.fill(k, -1, float(x["size"]), q[2], ts)
        self.seen = {k: t for k, t in self.seen.items() if t > now - 1800}
        for k in self.quotes:
            self.quotes[k] = self.quotes[k][-60:]

    def report(self, now, final=False):
        hours, pay = self.minutes / 60, sum(self.reward.values())
        value = self.cash + sum(p * self.fair[k] / 100 for k, p in self.pos.items() if k in self.fair)
        t = [f"PAPER bank ${self.bank:.0f}, {datetime.fromtimestamp(self.start, timezone.utc):%m-%d %H:%M} - {datetime.fromtimestamp(now, timezone.utc):%m-%d %H:%M} UTC, {hours:.1f} h" + (" FINISHED" if final else ""),
             f"rewards ${pay:.2f}, fills {self.fills}, result of fills at fair price ${value:+.2f}, total ${pay + value:+.2f}; per day ${(pay + value) / max(hours, .01) * 24:+.1f}",
             f"pairs now {len(self.active)}, money in open positions ${self.tied():.0f}, network errors {dict(self.net.err)}"]
        for k, r in sorted(self.reward.items(), key=lambda x: -x[1])[:12]:
            m = self.known[k]
            t.append(f"  {m['city'][:13]:14s}{m['date'][5:]} {m['label']:>12s} rate {m['rate']:.0f}: reward ${r:.2f}, position {self.pos[k]:+.0f}")
        with open(self.txt + ".tmp", "w", encoding="utf-8") as f:
            json.dump(dict(rewards=pay, hours=hours), f)
            f.write("\n" + "\n".join(t) + "\n")
        os.replace(self.txt + ".tmp", self.txt)
        print("\n".join(t[:3]), flush=True)

    def run(self, hours):
        end, last, conf, tr, rep = self.start + hours * 3600, None, 0.0, 0.0, self.start + 60
        self.next_pick = 0.0
        while (now := time.time()) < end:
            if now >= conf:
                got = load_markets(self.net, self.pool, now)
                if got or not self.marks:                # сеть пропала -- работаем по прежнему списку
                    self.marks = got
                    self.known.update(got)
                conf = now + CONF
            dt = min(now - last, 60) if last else 0
            last = now
            self.minutes += dt / 60
            self.step(now, dt)
            if now >= tr:
                self.trades(now)
                tr = now + 60
            if now >= rep:
                self.report(now)
                rep = now + 600
            time.sleep(max(0, STEP - (time.time() - now)))
        self.trades(time.time())
        self.report(time.time(), final=True)


def settle(net, out):
    """Бумажные исполнения по исходам событий: сколько принесли закрытые рынки."""
    for path in sorted(glob.glob(os.path.join(out, "paper_*.csv"))):
        with open(path, encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        with open(path[:-4] + ".txt", encoding="utf-8") as f:
            pay = json.loads(f.readline())
        won, done, wait, n = {}, 0.0, 0, 0
        for r in rows:
            k = r["token"]
            if k not in won:
                m = net.ask(f"{GAMMA}/markets", dict(clob_token_ids=k, closed="true"))
                p = as_list(m[0].get("outcomePrices")) if m else []
                won[k] = float(p[0]) if p and float(p[0]) in (0.0, 1.0) else None
            if won[k] is None:
                wait += 1
                continue
            n += 1
            win = won[k] if r["side"] == "YES" else 1 - won[k]
            done += float(r["size"]) * (win - float(r["price"]) / 100)
        print(f"{os.path.basename(path)}: {pay['hours']:.1f} h, rewards ${pay['rewards']:.2f}, settled fills {n}: ${done:+.2f}, waiting {wait}; total ${pay['rewards'] + done:+.2f}")


def main():
    ap = argparse.ArgumentParser(description="Выплаты за лимитные заявки на погодных рынках: список пар и проверка на бумаге")
    ap.add_argument("--bank", type=float, default=100)
    ap.add_argument("--paper", type=float, default=0, help="часов работы на бумаге")
    ap.add_argument("--report", action="store_true")
    ap.add_argument("--telegram", action="store_true")
    ap.add_argument("--out", default="data_mining/lp")
    a = ap.parse_args()
    net = Net(15)
    if a.report:
        return settle(net, a.out)
    telegram = None
    if a.telegram:
        from .config import Config
        from .telegram_client import TelegramClient
        cfg = Config("config/config.yaml")
        telegram = TelegramClient(cfg.telegram.token, cfg.telegram.chat_id)
    with ThreadPoolExecutor(8) as pool:
        if a.paper:
            os.makedirs(a.out, exist_ok=True)
            Paper(net, pool, a.bank, a.out).run(a.paper)
        else:
            scan(net, pool, a.bank, telegram)


if __name__ == "__main__":
    sys.exit(main())
