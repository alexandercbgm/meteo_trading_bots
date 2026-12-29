"""
lp_check.py — разовая проверка выплат за лимитные заявки на настоящем счёте.

Ставит до трёх пар (правило и расчёт доли -- lp_scan), раз в полминуты спрашивает у биржи свою долю выплаты, через --minutes
минут снимает заявки и сравнивает начисленное с расчётом. В конце на несколько секунд проверяет, можно ли держать заявок
больше, чем денег на счёте: две покупки по 1 центу, далеко от рынка.

Это проверка, а не бот: пары ставятся один раз, не переставляются, по рынку ничего не покупается и не продаётся. Пара
снимается раньше срока, если честная цена ушла на AWAY центов. Снимаются только свои заявки, заявки бота не затрагиваются.
Если скрипт оборвётся, биржа снимет заявки сама: у каждой есть срок. Ключ -- из ~/.weather_bot_env, как у бота.

    python -m src.lp_check                                  показать пары, ничего не ставить
    python -m src.lp_check --live --minutes 60 --telegram   поставить, проверить, снять, прислать итог
    python -m src.lp_check --other ...                      то же на рынках не о погоде: те же правила выплат, других участников меньше
"""
import argparse
import html
import json
import os
import signal
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

from . import lp_scan as lp

POLL, SHOW = 30, 300                    # секунды: опрос биржи, строка в журнал
AWAY = 3                                # центов: на столько ушла честная цена -- пара снимается
SPARE = 240                             # секунд: запас срока заявки после конца проверки
PROBE, PROBE_MAX = .7, 500              # доля баланса в каждой из двух пробных заявок; больше стольких $ на счёте -- не пробуем
MIN_PAY, MIN_H = 8, 4                   # $ в сутки и часов до начала дня события: меньше не берём
RICH, FAR, GAP = 30, 48, 6              # не погода: ставка от стольких $ в сутки, часов до конца рынка, на сколько центов чужой спред может быть шире зоны


def clock(t=None):
    return datetime.fromtimestamp(t or time.time(), timezone.utc).strftime("%H:%M")


def pick(marks, offers, n, now, limit=1e9):
    """До n пар не дороже limit $ из разных событий и для разных случаев: одни в зоне (максимум и минимум дня), делим зону с кем-то, остальное."""
    good = {k: o for k, o in offers.items() if o and o["pay"] >= MIN_PAY and marks[k]["start"] - now >= MIN_H * 3600 and o["money"] <= limit}
    if any(m["kind"] == "other" for m in marks.values()):
        good = {k: o for k, o in good.items() if o["share"] > .7}
        kinds = [lambda k: True] * n
    else:
        kinds = [lambda k: marks[k]["kind"] == "highest" and good[k]["share"] > .9, lambda k: marks[k]["kind"] == "lowest" and good[k]["share"] > .9,
                 lambda k: .35 < good[k]["share"] < .85] + [lambda k: True] * n
    res = []
    for fits in kinds:
        busy = {marks[k]["event"] for k in res}
        c = [k for k in good if marks[k]["event"] not in busy and fits(k)]
        if c and len(res) < n:
            res.append(max(c, key=lambda k: good[k]["pay"]))
    return res


def load_other(net, now):
    """Рынки не о погоде с большими ставками, в том же виде, что у lp_scan.load_markets."""
    res, cur = {}, None
    for _ in range(4):
        j = net.ask(f"{lp.CLOB}/rewards/markets/multi", dict(order_by="rate_per_day", position="DESC", page_size=500, **({"next_cursor": cur} if cur else {}))) or {}
        rows = [(sum(float(r.get("rate_per_day") or 0) for r in x.get("rewards_config") or []), x) for x in j.get("data") or []]
        for rate, x in rows:
            end = datetime.fromisoformat((x.get("end_date") or "2100-01-01 00:00:00+00").replace("+00", "+00:00").replace("+00:00:00", "+00:00")).timestamp()
            if rate >= RICH and len(x["tokens"]) == 2 and "temperature" not in x["event_slug"] and end - now > FAR * 3600:
                yes, no = (str(t["token_id"]) for t in x["tokens"])
                res[yes] = dict(yes=yes, no=no, ic="", city=x["event_slug"][:46], date="", label=x.get("group_item_title") or "", rate=rate, kind="other", cond=x["condition_id"],
                                size=float(x["rewards_min_size"]), zone=float(x["rewards_max_spread"]), tick=1.0, event=x["event_slug"], slug=x["event_slug"], start=end)
        cur = j.get("next_cursor")
        if not rows or rows[-1][0] < RICH or not cur or cur == "LTE=":
            break
    return res


def fair_prices(marks, books):
    """Погода -- по всем корзинам события, остальное -- середина стакана."""
    res = lp.fair_prices({k: m for k, m in marks.items() if m["kind"] != "other"}, books)
    for k, m in marks.items():
        if m["kind"] == "other" and k in books and books[k][0] and books[k][1]:
            res[k] = (books[k][0][0][0] + books[k][1][0][0]) / 2
    return res


def offer_other(m, book):
    """Стоим на лучших чужих ценах, если они в зоне выплат, иначе у края зоны. Слишком широкий стакан не берём: цена там неизвестна."""
    if not book or not book[0] or not book[1]:
        return None
    low, high = book[0][0][0], book[1][0][0]
    mid, half = (low + high) / 2, min(m["zone"] - .5, max((high - low) / 2, 1))
    bid, ask = float(-(-(mid - half) // 1)), float((mid + half) // 1)
    if high - low > 2 * m["zone"] + GAP or not 12 <= mid <= 88 or not low <= bid < ask <= high:
        return None
    mine, others, mid = lp.score(m, book, bid, ask)
    if not mine:
        return None
    share = mine / (mine + others)
    return dict(bid=bid, ask=ask, mid=mid, others=others, share=share, pay=m["rate"] * share, cost=0, money=m["size"] * (bid + 100 - ask) / 100, size=m["size"])


def without_own(book, pair):
    """Стакан без своих заявок."""
    sides = []
    for i, (levels, price) in enumerate(((book[0], pair["bid"]), (book[1], pair["ask"]))):
        own = pair["left"][i] if pair["live"][i] else 0
        sides.append([(p, q - own if abs(p - price) < .01 else q) for p, q in levels])
    return [[x for x in s if x[1] > .01] for s in sides]


class Exchange:
    """Клиент биржи: только то, что нужно проверке."""
    def __init__(self, client):
        self.c = client

    def balance(self):
        return self.c.get_balance_allowance(asset_type="COLLATERAL").balance / 1e6

    def buy(self, token, cents, size, until):
        """(номер заявки, None) или (None, причина отказа). Только в стакан: по рынку не исполнится."""
        try:
            r = self.c.place_limit_order(token_id=token, side="BUY", price=f"{cents / 100:.4f}".rstrip("0"), size=f"{size:.0f}", post_only=True, expiration=int(until))
            return (str(r.order_id), None) if r.ok else (None, f"{r.code}: {r.message}")
        except Exception as e:
            return None, f"{type(e).__name__}: {e}"

    def matched(self, oid):
        """(исполнено контрактов, стоит ли заявка)"""
        o = self.c.get_order(order_id=oid)
        return float(o.size_matched), str(o.status).upper().endswith("LIVE")

    def scoring(self, ids):
        """Сколько заявок биржа сейчас засчитывает для выплат."""
        return sum(self.c.get_orders_scoring(order_ids=ids).values())

    def shares(self):
        return {str(k).lower(): float(v) for k, v in self.c.get_reward_percentages().items()}

    def earned(self, day):
        res = {}
        for page in self.c.list_user_earnings_for_day(date=day):
            for x in page.items:
                res[str(x.condition_id).lower()] = res.get(str(x.condition_id).lower(), 0) + float(x.earnings) * float(x.asset_rate)
        return res

    def cancel(self, ids):
        """Снимает заявки и возвращает те, что ещё стоят."""
        left = list(ids)
        for k in range(6):
            if not left:
                break
            try:
                self.c.cancel_orders(order_ids=left)
            except Exception as e:
                print(f"  cancel: {type(e).__name__}: {e}", flush=True)
            time.sleep(1 + k)
            still = []
            for i in left:
                try:
                    if self.matched(i)[1]:
                        still.append(i)
                except Exception as e:
                    if getattr(e, "status", None) != 404:
                        still.append(i)
            left = still
        return left


SAID = {}                                        # текст ошибки: когда печатали


def soft(f, *a, default=None):
    """Справочный запрос: ошибка печатается (одинаковая -- раз в 5 минут), проверка идёт дальше."""
    try:
        return f(*a)
    except Exception as e:
        text = f"  {f.__name__}: {type(e).__name__}: {str(e)[:200]}"
        if time.time() - SAID.get(text, 0) > 300:
            SAID[text] = time.time()
            print(text, flush=True)
        return default


class Check:
    def __init__(self, net, pool, ex, minutes, raw):
        self.net, self.pool, self.ex, self.raw = net, pool, ex, raw
        self.start = time.time()
        midnight = (int(self.start // 86400) + 1) * 86400
        self.end = min(self.start + minutes * 60, midnight - 120)
        self.day = datetime.fromtimestamp(self.start, timezone.utc).strftime("%Y-%m-%d")
        self.pairs, self.ids, self.reuse, self.balance = [], [], None, 0.0

    def log(self, **x):
        self.raw.write(json.dumps(dict(t=round(time.time()), **x), default=str) + "\n")
        self.raw.flush()

    def place(self, marks, offers, keys, n):
        """Ставит до n пар. Если вторая заявка не принята, снимает первую: одна сторона не нужна."""
        until, locked = self.end + SPARE, 0.0
        for k in keys:
            if len(self.pairs) >= n:
                break
            m, o = marks[k], offers[k]
            a, why = self.ex.buy(m["yes"], o["bid"], m["size"], until)
            b = None
            if a:
                self.ids.append(a)
                b, why = self.ex.buy(m["no"], round(100 - o["ask"], 1), m["size"], until)
                if b:
                    self.ids.append(b)
                else:
                    self.ex.cancel([a])
            name = f"{m['city']} {m['date'][5:]} {m['label']}"
            self.log(event="place", name=name, offer=o, orders=[a, b], why=why)
            if not b:
                print(f"  NOT placed {name}: {why}", flush=True)
                if "balance" in str(why).lower() and locked:
                    self.reuse = (False, f"${locked:.0f} already in orders, ${self.balance:.0f} on the account: {why}")
                    break
                continue
            locked += o["money"]
            self.pairs.append(dict(k=k, m=m, name=name, bid=o["bid"], ask=o["ask"], ids=[a, b], left=[m["size"], m["size"]], live=[True, True], fair0=None, on=True, since=time.time(),
                                   calc=0.0, seen=[], sh=[], minutes=0.0, gone=None))
            print(f"  placed {name}: YES {o['bid']:g}c + NO {round(100 - o['ask'], 1):g}c x{m['size']:g}, ${o['money']:.1f}, rate {m['rate']:.0f}/day, my share by formula {100 * o['share']:.0f}%", flush=True)
        if self.reuse is None and self.pairs and locked > self.balance:
            self.reuse = (True, f"pairs for ${locked:.0f} accepted with ${self.balance:.0f} on the account")
        return locked

    def look(self, marks, dt):
        """Один опрос: исполнения, стаканы без своих заявок, доля по формуле и доля по данным биржи."""
        for p in self.pairs:
            for i, oid in enumerate(p["ids"]):
                r = soft(self.ex.matched, oid) if p["on"] else None
                if r:
                    p["left"][i], p["live"][i] = p["m"]["size"] - r[0], r[1]
        events = {p["m"]["event"] for p in self.pairs}
        near = {k: m for k, m in marks.items() if m["event"] in events}
        books = lp.load_books(self.net, self.pool, list(near))
        for p in self.pairs:
            if p["on"] and p["k"] in books:
                books[p["k"]] = without_own(books[p["k"]], p)
        fair, real = fair_prices(near, books), soft(self.ex.shares, default={})
        for p in self.pairs:
            m, book, f = p["m"], books.get(p["k"]), fair.get(p["k"])
            if not p["on"] or book is None or f is None:
                continue
            p["fair"] = f
            p["fair0"] = f if p["fair0"] is None else p["fair0"]
            sides = [x if live and q >= m["size"] else None for x, q, live in zip((p["bid"], p["ask"]), p["left"], p["live"])]    # остаток меньше минимума не засчитывают
            mine, others, mid = lp.score(m, book, *sides)
            share = mine / (mine + others) if mine else 0
            p["calc"] += m["rate"] * share * dt / 86400
            p["minutes"] += dt / 60
            p["sh"].append(share)
            if real is not None:
                p["seen"].append(real.get(str(m["cond"]).lower(), 0.0))
            self.log(event="look", name=p["name"], fair=round(f, 2), mid=mid, others=round(others, 1), share=round(share, 3), real=p["seen"][-1] if p["seen"] else None,
                     left=p["left"], bids=book[0][:4], asks=book[1][:4])
            if not any(p["live"]):
                self.stop(p, "both sides filled" if p["left"] == [0, 0] else "the exchange removed the orders")
            elif abs(f - p["fair0"]) >= AWAY:
                self.stop(p, f"fair price moved {p['fair0']:.1f} -> {f:.1f}")

    def stop(self, p, why):
        self.ex.cancel(p["ids"])
        p["on"], p["gone"] = False, why
        print(f"{clock()} removed {p['name']}: {why}", flush=True)

    def line(self):
        t = []
        for p in self.pairs:
            size, sc = p["m"]["size"], soft(self.ex.scoring, p["ids"]) if p["on"] else 0
            self.log(event="scoring", name=p["name"], n=sc)
            t.append(f"{p['name']}: orders counted {sc} of 2, share: exchange {p['seen'][-1] if p['seen'] else 0:.4g}%, formula {100 * (p['sh'][-1] if p['sh'] else 0):.0f}%, filled {size - p['left'][0]:g}/{size - p['left'][1]:g}" + ("" if p["on"] else " (removed)"))
        got = soft(self.ex.earned, self.day, default={}) or {}
        self.log(event="earned", got={p["name"]: got.get(str(p["m"]["cond"]).lower()) for p in self.pairs}, total=sum(got.values()))
        print(f"{clock()} " + " | ".join(t) + f" | accrued ${sum(got.get(str(p['m']['cond']).lower(), 0) for p in self.pairs):.2f}, formula ${sum(p['calc'] for p in self.pairs):.2f}", flush=True)

    def probe(self, marks, books, fair):
        """Две покупки Yes по 1 центу в разных событиях, каждая на PROBE баланса; через 10 секунд снимаются."""
        busy, ids, size = {p["m"]["event"] for p in self.pairs}, [], int(PROBE * self.balance / .01)
        c = sorted((-books[k][0][0][0], k) for k, m in marks.items() if m["event"] not in busy and books.get(k) and books[k][0] and books[k][0][0][0] >= 15 and 20 <= fair.get(k, 0) <= 60)
        if not c:
            return
        sums = sum(p["left"][0] * p["bid"] + p["left"][1] * (100 - p["ask"]) for p in self.pairs if p["on"]) / 100
        try:
            for _, k in c[:1] + [x for x in c if marks[x[1]]["event"] != marks[c[0][1]]["event"]][:1]:
                a, why = self.ex.buy(k, 1, size, time.time() + 300)
                if not a:
                    self.reuse = ("balance" not in why.lower() and None, f"${sums:.0f} in orders, one more for ${size / 100:.0f} with ${self.balance:.0f} on the account: {why}")
                    return
                ids.append(a)
                self.ids.append(a)
                sums += size / 100
            time.sleep(10)
            live = [self.ex.matched(i)[1] for i in ids] + [self.ex.matched(i)[1] for p in self.pairs if p["on"] for i, q in zip(p["ids"], p["left"]) if q > 0]
            if sums > self.balance:
                self.reuse = (all(live), f"orders for ${sums:.0f} accepted with ${self.balance:.0f} on the account, still standing after 10 s: {sum(live)} of {len(live)}")
        finally:
            left = self.ex.cancel(ids)
            self.log(event="probe", size=size, reuse=self.reuse, left=left)

    def run(self, marks):
        last, shown = time.time(), 0
        while time.time() < self.end and any(p["on"] for p in self.pairs):
            time.sleep(max(0, min(POLL - (time.time() - last), self.end - time.time())))
            now = time.time()
            soft(self.look, marks, now - last)
            last = now
            if now - shown >= SHOW:
                self.line()
                shown = now

    def finish(self):
        """Снимает всё своё и убеждается, что ничего не осталось."""
        left = self.ex.cancel([i for i in self.ids])
        for p in self.pairs:
            for i, oid in enumerate(p["ids"]):
                r = soft(self.ex.matched, oid)
                if r:
                    p["left"][i] = p["m"]["size"] - r[0]
            p["on"] = False
        return left

    def report(self, left, base):
        """Таблица для терминала и сообщение по-русски."""
        got = soft(self.ex.earned, self.day, default={}) or {}
        self.log(event="final", got=got, base=base, left=left)
        t, ru = [f"RESULT {self.day} {clock(self.start)}-{clock()} UTC"], [f"Проверка выплат, {(time.time() - self.start) / 60:.0f} мин"]
        paid = calc = value = 0.0
        for p in self.pairs:
            c, size, m = str(p["m"]["cond"]).lower(), p["m"]["size"], p["m"]
            e, yes, no = got.get(c, 0) - base.get(c, 0), size - p["left"][0], size - p["left"][1]
            f = p.get("fair", (p["bid"] + p["ask"]) / 2)
            v = (yes * (f - p["bid"]) + no * (p["ask"] - f)) / 100
            seen, sh = sum(p["seen"]) / max(len(p["seen"]), 1), 100 * sum(p["sh"]) / max(len(p["sh"]), 1)
            paid, calc, value = paid + e, calc + p["calc"], value + v
            t.append(f"{p['name']}: {p['minutes']:.0f} min, rate {m['rate']:.0f}; share: exchange {seen:.4g}%, formula {sh:.0f}%; accrued ${e:.2f}, formula ${p['calc']:.2f}; "
                     f"filled YES {yes:g} at {p['bid']:g}c, NO {no:g} at {round(100 - p['ask'], 1):g}c, fair {f:.0f}c, ${v:+.2f}" + (f"; removed early: {p['gone']}" if p["gone"] else ""))
            ru.append(f"{p['name']}: доля по бирже {seen:.0f}%, по расчёту {sh:.0f}%; начислено ${e:.2f}, по расчёту ${p['calc']:.2f}"
                      + (f"; исполнилось Yes {yes:g} по {p['bid']:g}¢, No {no:g} по {round(100 - p['ask'], 1):g}¢" if yes or no else "; исполнений нет"))
        t.append(f"TOTAL accrued ${paid:.2f}, formula ${calc:.2f}; fills at fair price ${value:+.2f}")
        ru.append(f"Всего начислено ${paid:.2f}, по расчёту ${calc:.2f}; исполнения по честной цене ${value:+.2f}")
        if self.reuse:
            t.append(f"SAME MONEY IN SEVERAL MARKETS: {'YES' if self.reuse[0] else 'NO' if self.reuse[0] is False else 'UNKNOWN'} ({self.reuse[1]})")
            ru.append("Заявок больше, чем денег на счёте: " + ("биржа принимает" if self.reuse[0] else "биржа не принимает" if self.reuse[0] is False else "неясно"))
        t.append(f"MY ORDERS LEFT: {len(left)}" + (f" -> REMOVE BY HAND: {left}" if left else ""))
        ru.append(f"НЕ СНЯЛИСЬ {len(left)} заявок, снимите их на сайте" if left else "Все заявки проверки сняты")
        print("\n".join(t), flush=True)
        return "\n".join(ru)


def load_env():
    """Кошелёк и ключ из ~/.weather_bot_env, как в start_bot.py; на экран они не выводятся."""
    path = Path.home() / ".weather_bot_env"
    for line in path.read_text(encoding="utf-8").splitlines() if path.exists() else []:
        k, sep, v = line.strip().removeprefix("export ").partition("=")
        if sep and not k.startswith("#"):
            os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))
    return os.environ.get("POLYMARKET_WALLET_ADDRESS"), os.environ.get("POLYMARKET_PRIVATE_KEY")


def connect():
    wallet, key = load_env()
    if not wallet or not key:
        sys.exit("no POLYMARKET_WALLET_ADDRESS / POLYMARKET_PRIVATE_KEY in ~/.weather_bot_env")
    from polymarket import SecureClient
    return SecureClient.create(private_key=key, wallet=wallet)


def quit_now(*_):
    """Первый сигнал останавливает проверку, повторные не должны сорвать снятие заявок."""
    on_signal(signal.SIG_IGN)
    raise SystemExit("stopped")


def on_signal(action):
    for s in (signal.SIGTERM, signal.SIGINT, getattr(signal, "SIGHUP", signal.SIGTERM)):
        if signal.getsignal(s) != signal.SIG_IGN:         # под nohup обрыв связи остаётся без последствий
            signal.signal(s, action)


def main():
    ap = argparse.ArgumentParser(description="Разовая проверка выплат за лимитные заявки")
    ap.add_argument("--live", action="store_true", help="поставить заявки на настоящем счёте")
    ap.add_argument("--minutes", type=float, default=60)
    ap.add_argument("--pairs", type=int, default=3)
    ap.add_argument("--other", action="store_true", help="рынки не о погоде")
    ap.add_argument("--telegram", action="store_true")
    ap.add_argument("--out", default="data_mining/lp")
    a = ap.parse_args()
    tell = lambda text: None
    if a.telegram:
        from .config import Config
        from .telegram_client import TelegramClient
        cfg = Config("config/config.yaml")
        tg = TelegramClient(cfg.telegram.token, cfg.telegram.chat_id)
        tell = lambda text: soft(tg.send_message, html.escape(text))
    os.makedirs(a.out, exist_ok=True)
    net = lp.Net(8)
    with ThreadPoolExecutor(6) as pool, open(os.path.join(a.out, f"check_{datetime.now(timezone.utc):%Y-%m-%d_%H%M}.jsonl"), "w", encoding="utf-8") as raw:
        marks = load_other(net, time.time()) if a.other else lp.load_markets(net, pool, time.time())

        def snap():
            books = lp.load_books(net, pool, list(marks))
            fair = fair_prices(marks, books)
            return books, fair, {k: offer_other(m, books.get(k)) if a.other else lp.offer(m, books.get(k), fair.get(k)) for k, m in marks.items()}
        fair0 = snap()[1]
        time.sleep(45)                                    # берём только рынки, где цена сейчас стоит на месте
        books, fair, offers = snap()
        offers = {k: o for k, o in offers.items() if o and abs(fair[k] - fair0.get(k, -99)) < 1}
        ex = Exchange(connect()) if a.live else None
        balance = ex.balance() if ex else 1e9
        keys = pick(marks, offers, a.pairs + 2, time.time(), balance)
        if not keys:
            print("no suitable markets now")
            return tell("Проверка выплат: сейчас нет подходящих рынков")
        if not ex:
            for k in keys[:a.pairs]:
                m, o = marks[k], offers[k]
                print(f"  {m['city']} {m['date'][5:]} {m['label']}: YES {o['bid']:g}c + NO {round(100 - o['ask'], 1):g}c x{m['size']:g}, ${o['money']:.1f}, rate {m['rate']:.0f}/day, my share by formula {100 * o['share']:.0f}%")
            print("DRY RUN: nothing placed; add --live to place")
            return None
        check = Check(net, pool, ex, a.minutes, raw)
        check.balance = balance
        print(f"{check.day} {clock()} UTC, on the account ${check.balance:.2f}, until {clock(check.end)} UTC", flush=True)
        base = soft(ex.earned, check.day, default={}) or {}
        on_signal(quit_now)
        left = []
        try:
            money = check.place(marks, offers, keys, a.pairs)
            if check.pairs:
                tell(f"Проверка выплат началась: пар {len(check.pairs)}, в заявках ${money:.0f}, сниму в {clock(check.end)} UTC")
                check.run(marks)
                if check.reuse is None and check.balance <= PROBE_MAX:
                    soft(check.probe, marks, books, fair)
        finally:
            on_signal(signal.SIG_IGN)
            left = check.finish()
            if left:
                tell(f"Проверка выплат: не снялись заявки ({len(left)}), снимите их на сайте")
        if check.pairs:
            time.sleep(60)                                # начисление может отставать на минуту
            tell(check.report(left, base))
        else:
            tell("Проверка выплат: биржа не приняла заявки, причина в журнале")


if __name__ == "__main__":
    sys.exit(main())
