"""
lp_net.py — сеть маленьких пар ради выплат за лимитные заявки (liquidity rewards) на спокойных рынках не о погоде.

Пара -- купить Yes и купить No минимального размера. Заявки встают по лучшим чужим ценам внутри зоны выплат: в очереди мы
позади чужих и середину стакана не двигаем. Каждую заявку биржа сверяет с балансом отдельно, поэтому одни и те же деньги
стоят сразу во многих рынках. Рынки берутся не самые щедрые, а те, где выплата больше ожидаемых потерь: сколько раз в сутки
там проходят сделки, видно по истории (Risk). Заявку исполнили -- пара снимается, купленное продаётся заявкой не дешевле,
чем куплено: сразу после рывка стакан пустой, а цена чаще возвращается. Через --wait часов продаём в чужие заявки.
Пара снимается и тогда, когда чужих перед ней не осталось: это проверяется каждые FAST секунд.

Режим --edge берёт рынки, где середина ближе 10¢ к нулю или к сотне. Там биржа засчитывает меньшую из двух сторон, поэтому обе
заявки стоят на одном расстоянии от середины: одна покупает за доли цента, другая -- за 90-99¢, глубже чужих. Исполняют такие
пары редко, а продать купленное обычно удаётся на шаг дороже. Темы, где всё решает одна новость (HOT), берутся только с --hot.
Маленькому счёту нужен --care 3: одно исполнение дорогой стороны запирает почти $20, и пока купленное не продано, выплат нет.

Режим --cheap берёт рынки 10-90¢ и ставит одну заявку -- на покупку дешёвой стороны ниже середины. Биржа засчитывает её за треть
пары, зато исполнение забирает $2-9, а не почти $20. С --care K исполнения считаются в K раз дороже, чем в среднем по истории.
Вместе --edge --cheap: у краёв пары, в середине одиночные заявки, деньги одни и те же.

Запуск из папки weather_bot; на счёте -- с polymarket-client в PYTHONPATH, ключ берётся из ~/.weather_bot_env:
    python -m src.lp_net                                                    показать пары, ничего не ставить
    python -m src.lp_net --paper 20 --hours 1                               на бумаге: банк $20, исполнения по настоящим сделкам
    python -m src.lp_net --edge --paper 20 --hours 8 --pairs 100 --wait 2   то же у краёв
    python -m src.lp_net --edge --cheap --care 3 --paper 20 --pairs 100 --wait 4 --hours 8    и у краёв, и одиночные заявки
    python -m src.lp_net --live --hours 8 --pairs 10 --stop 4 --telegram    на счёте; убыток $4 останавливает
    python -m src.lp_net --live --edge --part 0 --hours 19 --check 3        на счёте; через 3 часа сам сверит начисления и решит, работать ли дальше
"""
import argparse
import html
import json
import math
import os
import signal
import sys
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

from . import lp_scan as lp
from .lp_check import Exchange, clock, connect, on_signal, quit_now, soft

STEP, SCAN, CONF, SHOW = 30, 300, 120, 300      # секунд: опрос своих рынков, перевыбор пар, обновление списка рынков, строка в журнал
FAST = 3                                        # секунд: как часто смотрим, стоят ли чужие перед нашими парами
MIN_RATE, FAR = 3, 24                           # ставка рынка в $ в сутки не меньше; часов до его конца не меньше
# calm: оборот рынка за сутки не больше, $; pay: наша выплата не меньше, $ в сутки; event: рынков одного события; ban: пауза рынка после исполнения, с
MIDDLE = dict(calm=500, pay=.5, event=2, ban=6 * 3600)
EDGE = dict(calm=1e9, pay=.1, event=3, ban=3600)  # и у краёв, и для одной дешёвой заявки
SKIP = "temperature", "-say-"                   # погода и «что скажет такой-то»: там цена прыгает за секунды
# Темы, где одна новость решает всё: у краёв такое исполнение может забрать почти все $19 (7 касаний из 203 стоили больше $5, на остальных рынках 1 из 636)
HOT = tuple("war- -war strike military invade capture missile ceasefire russia ukrain israel iran lebanon gaza hamas houthi venezuela cuba taiwan "
            "-ai- model gemini gpt claude grok openai math die- death resign out-as arrest impeach law".split())
LOW, HIGH = 10, 90                              # центы: ближе к краям биржа засчитывает только пару, для них режим --edge
KEEP, WORTH, KEPT = 1.25, .7, .8                # запас стоящей паре; доля лучшей выплаты и лучшего итога, при которых заявки не двигаем
# Пока рынку меньше стольких часов, исполнения у краёв обходятся во столько раз дороже формулы toll: на новом рынке цену ещё ищут (45 дней сделок, 1300 рынков)
AGE = (2, 32), (6, 4), (24, 2), (168, .7), (1e9, .3)
AGED = (2, 33), (6, 14), (12, 6), (24, 3), (168, 1.7), (1e9, .9)    # то же для одиночных заявок в середине цен, формула toll_cheap
# И когда до конца рынка меньше стольких часов: исход проясняется, исполняют чаще. Из двух поправок берём большую
LEFT = (24, 2.1), (48, 1.2), (72, 1), (240, .5), (1e9, 0)
LEFTC = (24, 7.2), (48, 4), (120, 2.5), (240, 1.9), (720, 1.3), (1e9, 0)
LIFE, EXIT = 3600, 300                          # секунд: срок заявки, продажа лимитной заявкой
TICKET = 1                                      # центов: купленное не дороже не продаём, это билет за копейки, и пару ставим снова
QUICK = .5                                      # часов ждём возврата цены у краёв в режиме --edge --cheap: занятые $19 мешают всем остальным заявкам
SLACK = .6                                      # доля защиты, при которой уже стоящая пара остаётся
WIDE = 6                                        # центов ниже середины: дешевле купленное по рынку не продаём
BACK, BARE = 3, 5                               # у краёв за дорогой заявкой ближе BACK центов нет чужих: исполнение считаем в BARE раз дороже, купленное там продаётся часами
PAST = 14                                       # суток: по сделкам за этот срок судим, насколько рынок спокойный
SURE = 300                                      # секунд: столько должен держаться убыток, чтобы сработал --stop: сразу после исполнения стакан бывает пустым, и середина врёт
BATCH = 50                                      # заявок в одной отмене: пачку больше 120 биржа отклоняет целиком, а в секунду отменяет до 80
PAUSE = 600                                     # секунд: не трогаем рынок, заявку на котором биржа не приняла
PAUSED, BREAK = "EXCHANGE PAUSED ", 60          # биржа перезапускается или на технических работах; через сколько секунд пробуем снова
AWAY, AGAIN = 0, 30                             # секунд: сколько ждём чужих, ушедших из-под нашей пары, чтобы сразу вернуть её (0 -- не ждём, вернёт полный просмотр); возвращаем рынок не чаще
# Контракты биржи по видам рынков (lp.KIND): каждому счёт отдельно разрешает забирать доллары и отдавать купленное
CONTRACTS = dict(v2="0xe3333700ca9d93003f00f0f71f8515005f6c00aa", neg="0xe2222d279d744050d28e00520010520000310f59", std="0xe111180000d2663c0091e4f400237545b87b996b")
FORGET = 6 * 3600                              # секунд: столько помним снятые заявки, потом забываем, чтобы не росла память
TAPE, LAG = 60, 60                              # бумага, секунд: как часто берём сделки; на сколько счёт позади часов (сделки видны с опозданием до 35 с)


def day(t=None):
    return datetime.fromtimestamp(t or time.time(), timezone.utc).strftime("%Y-%m-%d")


# ───────────────────────── рынки и цены ─────────────────────────
def harder(now, born, end, young, late):
    """Во сколько раз исполнения дороже, чем по формуле: рынок новый или скоро закончится."""
    return max(next(k for h, k in young if now - born < 3600 * h), next(k for h, k in late if end - now < 3600 * h))


def load_marks(net, now, calm=MIDDLE["calm"], skip=SKIP, least=None):
    """{токен Yes: рынок}: рынки, где в зачёт идёт заявка от 20 контрактов; с оборотом до calm, со ставкой от least $ в сутки и без слов
    skip в названии."""
    res, cur, least = {}, None, MIN_RATE if least is None else least
    for _ in range(12):
        j = net.ask(f"{lp.CLOB}/rewards/markets/multi", dict(order_by="rate_per_day", position="DESC", page_size=500, **({"next_cursor": cur} if cur else {})))
        if not j:
            return {}                                    # страница не пришла: по неполному списку сняли бы хорошие пары
        rate = 0
        for x in j.get("data") or []:
            rate = sum(float(r.get("rate_per_day") or 0) for r in x.get("rewards_config") or [])
            end = datetime.fromisoformat((x.get("end_date") or "2100-01-01").replace(" ", "T")[:10] + "T00:00:00+00:00").timestamp()
            if rate >= least and len(x.get("tokens") or []) == 2 and not any(w in f"-{x['event_slug']}-" for w in skip) and end - now > FAR * 3600 \
                    and float(x.get("volume_24hr") or 0) <= calm and 0 < float(x["rewards_min_size"]) <= 20 and float(x["rewards_max_spread"]) > 0:
                yes, no = (str(t["token_id"]) for t in x["tokens"])
                born = datetime.fromisoformat((x.get("created_at") or "2020-01-01T00:00:00Z").replace("Z", "+00:00")).timestamp()
                res[yes] = dict(yes=yes, no=no, cond=x["condition_id"], event=x["event_slug"], name=f"{x['event_slug'][:40]} {x.get('group_item_title') or ''}".strip(),
                                rate=rate, size=float(x["rewards_min_size"]), zone=float(x["rewards_max_spread"]),
                                born=born, end=end, age=harder(now, born, end, AGE, LEFT), aged=harder(now, born, end, AGED, LEFTC))
        cur = j.get("next_cursor")
        if rate < least or not cur or cur == "LTE=":
            break
    return res


def pay_at(m, book, bid, ask):
    """Выплата $ в сутки паре на этих ценах; bid=0 или ask=100 -- заявка только с другой стороны."""
    mine, others, _ = lp.score(m, book, bid or None, ask if ask and ask < 100 else None)
    return m["rate"] * mine / (mine + others) if mine else 0.0


def front(book, bid, ask):
    """Сколько чужих контрактов стоит не хуже нас -- с той стороны, где их меньше."""
    return min(sum(q for p, q in book[0] if p > bid - .01), sum(q for p, q in book[1] if p < ask + .01))


def quote(m, book, deep=0, guard=0):
    """Пара на deep центов глубже лучших чужих цен. None -- в зоне нет чужих с обеих сторон, рынок у края или перед нами меньше guard чужих контрактов."""
    if not book:
        return None
    bids, asks = ([x for x in side if x[1] >= m["size"]] for side in book)
    if not bids or not asks:
        return None
    bid, ask = bids[0][0], asks[0][0]
    if not LOW <= bid < ask <= HIGH or ask - bid > 2 * m["zone"]:
        return None
    bid, ask = round(bid - deep, 1), round(ask + deep, 1)
    if front(book, bid, ask) < guard:
        return None
    pay = pay_at(m, book, bid, ask)
    return dict(bid=bid, ask=ask, pay=pay, need=m["size"] * max(bid, 100 - ask) / 100) if pay else None      # need: биржа сверяет с балансом каждую заявку отдельно


def toll(q, trades):
    """Во что обходятся за сутки исполнения пары у края, $: чем ближе к середине и чаще сделки, тем дороже. Подобрано по 14 дням
    сделок на 591 рынке, живых и закрывшихся. Где за нами пусто, дороже: деньги надолго заперты в купленном. На новых рынках и перед концом тоже (AGE, LEFT)."""
    return .065 * math.sqrt(trades) * q["near"] / q["far"] * (BARE if q.get("bare") else 1) * q.get("age", 1)


def quote_edge(m, book, part=.5, trades=1.0, old=None):
    """Пара у края: обе заявки на одном расстоянии от середины, но не ближе чужих. part -- расстояние в долях зоны; 0 -- то, где
    выплата минус цена исполнений больше всего, а стоящая пара old остаётся, пока почти не хуже. None -- не край или чужих в зоне нет."""
    if not book:
        return None
    bids, asks = ([x for x in side if x[1] >= m["size"]] for side in book)
    if not bids or not asks:
        return None
    top, low, tick = bids[0][0], asks[0][0], lp.TICK.get(m["yes"], 1.0)
    mid, half = (top + low) / 2, (low - top) / 2
    near = min(mid, 100 - mid)                           # до края
    if near >= LOW or half <= 0:
        return None

    def pair(bid, ask):
        pay = pay_at(m, book, bid, ask)
        behind = sum(n for p, n in book[1] if .01 < p - ask <= BACK) if mid < 50 else sum(n for p, n in book[0] if .01 < bid - p <= BACK)
        return dict(bid=bid, ask=ask, pay=pay, need=m["size"] * max(bid, 100 - ask) / 100, near=near, far=max(ask - mid if mid < 50 else mid - bid, .1), bare=behind < m["size"], age=m.get("age", 1)) if pay else None

    def at(far):
        far = max(half, min(far, near - tick))
        cheap = max(tick, math.floor((near - far) / tick + 1e-6) * tick)
        dear = math.ceil((near + max(far, near - cheap)) / tick - 1e-6) * tick
        bid, ask = (min(cheap, top), max(dear, low)) if mid < 50 else (min(100 - dear, top), max(100 - cheap, low))
        return pair(round(bid, 2), round(ask, 2))

    if part:
        return at(m["zone"] * part)
    net = lambda q: q["pay"] - toll(q, trades)
    best = at(0)
    if not best or best["pay"] < EDGE["pay"]:            # дальше от середины платят ещё меньше
        return best
    best = max((q for q in map(at, (half + .25 * i for i in range(1 + int(4 * max(0, m["zone"] - half))))) if q), key=net)
    if old and old["bid"] < top + .01 and old["ask"] > low - .01:
        q = pair(old["bid"], old["ask"])
        if q and net(q) > KEPT * net(best) > 0:
            return q
    return best


def toll_cheap(q, trades):
    """То же для одной дешёвой заявки в середине диапазона: исполняют только одну сторону, ждать продажи можно 4 часа. На новых рынках и перед концом дороже (AGED, LEFTC)."""
    return .015 * math.sqrt(trades) * q["near"] / q["far"] * q.get("age", 1)


def quote_cheap(m, book, trades=1.0, old=None):
    """Одна заявка: купить дешёвую сторону рынка 10-50¢ ниже середины. Биржа засчитывает её за треть пары, зато исполнение забирает
    $2-9, а не почти $20. Расстояние -- где выплата минус цена исполнений больше всего. bid=0 или ask=100 -- этой заявки нет."""
    if not book:
        return None
    bids, asks = ([x for x in side if x[1] >= m["size"]] for side in book)
    if not bids or not asks:
        return None
    top, low, tick = bids[0][0], asks[0][0], lp.TICK.get(m["yes"], 1.0)
    mid, half = (top + low) / 2, (low - top) / 2
    near, yes = min(mid, 100 - mid), mid <= 50
    if near < LOW or half <= 0:
        return None

    def order(x):
        bid, ask = (x, 100.0) if yes else (0.0, round(100 - x, 2))
        pay = pay_at(m, book, bid, ask)
        return dict(bid=bid, ask=ask, pay=pay, need=m["size"] * x / 100, near=near, far=near - x, mid=mid, age=m.get("aged", 1)) if pay else None

    net = lambda q: q["pay"] - toll_cheap(q, trades)
    lead = top if yes else 100 - low                     # лучшая чужая цена покупки дешёвой стороны
    steps = (round(lead - i * tick, 2) for i in range(int(m["zone"] / tick) + 1))
    best = max((q for q in map(order, (x for x in steps if x >= tick)) if q), key=net, default=None)
    if best and old and (old["bid"] > 0) == yes:
        x = old["bid"] if yes else round(100 - old["ask"], 2)
        q = order(x) if x <= lead + .01 and x < near else None
        if q and net(q) > KEPT * net(best) > 0:
            return q
    return best


class Risk:
    """Сколько раз в сутки на рынке бывают сделки (подряд идущие считаем за одну): столько раз и нас могут исполнить. Пока истории
    мало, считаем по одной в сутки. Ответы лежат в файле path и обновляются раз в сутки."""
    def __init__(self, net, pool, path):
        self.net, self.pool, self.path, self.mem = net, pool, path, {}

    def count(self, m, now):
        a = self.net.ask(f"{lp.DATA}/v2/trades", dict(condition=m["cond"], taker_only="true", limit=1000))
        if a is None:
            return None
        t = sorted(int(x["timestamp"]) for x in a.get("data") or [])
        begin = max(m["born"], now - PAST * 86400, t[0] if t and (a.get("pagination") or {}).get("next_cursor") else 0)
        n = last = 0
        for x in t:
            if x >= begin and x - last >= 300:
                n, last = n + 1, x
        return round((n + 1) / (max(0, now - begin) / 86400 + 1), 3)

    def learn(self, marks, now):
        """Узнаёт частоту сделок для рынков, про которые ещё не знает, до 60 за раз."""
        old = lambda m: now - self.mem.get(m["cond"], (0,))[0] > 86400
        if any(old(m) for m in marks) and os.path.exists(self.path):
            with open(self.path, encoding="utf-8") as f:
                self.mem.update(json.load(f))
        todo = [m for m in marks if old(m)][:60]
        for m, r in zip(todo, self.pool.map(lambda m: self.count(m, now), todo)):
            if r is not None:
                self.mem[m["cond"]] = round(now), r
        if todo:
            with open(f"{self.path}.{os.getpid()}", "w", encoding="utf-8") as f:
                json.dump(self.mem, f)
            os.replace(f.name, self.path)

    def of(self, m):
        """Сделок в сутки; None -- ещё не знаем."""
        return self.mem.get(m["cond"], (0, None))[1]


def worth(m, q, risk, cost, price=None):
    """Выплата за вычетом ожидаемых потерь, $ в сутки: cost -- во что обходится одно исполнение, price -- своя оценка вместо неё
    (toll или toll_cheap)."""
    if not cost:
        return q["pay"]
    r = risk.of(m)
    return -1.0 if r is None else q["pay"] - (price(q, r) if price else cost * r)


def choose(marks, want, active, n, cash, value, mode=MIDDLE):
    """До n рынков с самой большой ценностью value, не больше mode["event"] из одного события."""
    c = sorted(((value[k] * (KEEP if k in active else 1), k) for k, q in want.items() if q and value[k] >= mode["pay"] and q["need"] <= cash), reverse=True)
    res, per = [], defaultdict(int)
    for _, k in c:
        if len(res) < n and per[marks[k]["event"]] < mode["event"]:
            res.append(k)
            per[marks[k]["event"]] += 1
    return res


# ───────────────────────── биржа ─────────────────────────
class Hold:
    """Пока заявка отправляется, сигнал остановки ждёт: прерванная заявка осталась бы на бирже, а её номера мы бы не узнали."""
    busy = asked = False

    def __enter__(self):
        Hold.busy = True

    def __exit__(self, *_):
        Hold.busy = False
        if Hold.asked:
            quit_now()

    @staticmethod
    def stop(*_):
        if Hold.busy:
            Hold.asked = True
        else:
            quit_now()


def mark(token, side, price, size):
    """По этим четырём полям узнаём свою заявку, номер которой биржа нам не вернула."""
    return str(token), "SELL" if "SELL" in str(side).upper() else "BUY", round(float(price), 4), round(float(size), 2)


class Live(Exchange):
    """Настоящий счёт."""
    def __init__(self, client):
        super().__init__(client)
        self.lost, self.stray = set(), []                # отправили, а ответ не пришёл; какие из таких заявок всё-таки стоят

    def place(self, token, side, cents, size, until):
        try:
            r = self.c.place_limit_order(token_id=token, side=side, price=f"{cents / 100:.4f}".rstrip("0"), size=f"{size:g}", post_only=True, expiration=int(until))
            return (str(r.order_id), None) if r.ok else (None, f"{r.code}: {r.message}")
        except Exception as e:
            self.lost.add(mark(token, side, cents / 100, size))
            return None, (PAUSED if getattr(e, "status", None) in (425, 503) else "") + f"{type(e).__name__}: {str(e)[:200]}"

    def barred(self):
        """Виды рынков, где счёту не хватает разрешения купить или продать: купленное там было бы не продать."""
        lack = self.c.get_trading_approvals_state().missing
        lack = {str(x).lower() for x in [z.spender for z in lack.erc20] + [z.operator for z in lack.erc1155]}
        return {kind for kind, contract in CONTRACTS.items() if contract in lack}

    def open(self):
        """{номер: исполнено} по всем стоящим заявкам счёта."""
        orders = [o for page in self.c.list_open_orders() for o in page.items]
        self.stray = [str(o.id) for o in orders if mark(o.asset_id, o.side, o.price, o.original_size) in self.lost]
        return {str(o.id): float(o.size_matched) for o in orders}

    def cancel(self, ids):
        """Снимает заявки и возвращает те, что ещё стоят: их бот снимет на следующем шаге."""
        left = list(ids)
        for k in range(3):
            if not left:
                break
            for i in range(0, len(left), BATCH):
                time.sleep(.7 if i else 0)
                soft(lambda: self.c.cancel_orders(order_ids=left[i:i + BATCH]))
            time.sleep(.5 + k)
            own = soft(self.open)
            if own is not None:
                left = [i for i in left if i in own]
        return left

    def dump(self, token, size, floor):
        """Продаёт в чужие заявки не дешевле floor центов: (продано, получено $)."""
        r = self.c.place_market_order(token_id=token, side="SELL", shares=f"{size:g}", min_price=f"{max(int(floor), 1) / 100:.2f}", order_type="FAK")      # целые центы: шаг цены бывает 1¢
        if not r.ok:
            return 0.0, 0.0
        n, usd = float(r.making_amount), float(r.taking_amount)
        return (n / 1e6, usd / 1e6) if n > 2 * size else (n, usd)

    def see(self, books, now):
        """Настоящая биржа исполняет заявки сама."""

    tick = see

    def late(self):
        """Номера заявок, об исполнении которых узнали после снятия: здесь это видно сразу в drop."""
        return ()


class Paper:
    """Бумажный счёт: заявка встаёт в конец очереди настоящего стакана, исполняют её настоящие сделки. Счёт исполнений идёт
    на LAG секунд позади часов, поэтому исполнение снятой заявки тоже находится -- через late()."""
    def __init__(self, net, pool, bank):
        self.net, self.pool, self.cash, self.have = net, pool, bank, defaultdict(float)
        self.stray, self.n = (), 0                       # на бумаге ответ биржи не теряется; сколько заявок поставили
        self.o, self.on, self.where, self.books, self.missed, self.fed = {}, {}, {}, {}, [], time.time()

    def balance(self):
        return self.cash

    def know(self, marks):
        for m in marks.values():
            self.where[m["yes"]], self.where[m["no"]] = (m, True), (m, False)

    def place(self, token, side, cents, size, until):
        m, yes = self.where[token]
        if cents * size / 100 > self.cash + 1e-6 if side == "BUY" else self.have[token] < size - 1e-6:
            return None, "not enough balance / allowance"
        self.n += 1
        now, i = time.time(), f"p{self.n}"
        o = dict(token=token, side=side, cents=cents, size=size, got=0.0, live=True, until=until, m=m, t=now, end=None, done=now + 1, seen=[],
                 level=cents if yes else round(100 - cents, 2), low=(side == "BUY") == yes)      # low: стоим в стакане Yes на покупку
        o["ahead"] = self.level(self.books, o)
        self.o[i] = self.on[i] = o
        return i, None

    def open(self):
        return {i: o["got"] for i, o in self.on.items() if o["live"]}

    def matched(self, i):
        return self.o[i]["got"], self.o[i]["live"]

    def cancel(self, ids):
        for i in ids:
            if self.o[i]["live"]:
                self.o[i]["live"], self.o[i]["end"] = False, time.time()
        return []

    def scoring(self, ids):
        return sum(self.o[i]["live"] for i in ids)

    def earned(self, _):
        return {}

    def dump(self, token, size, floor):
        m, yes = self.where[token]
        bids, asks = self.books.get(m["yes"]) or ([], [])
        n = usd = 0.0
        for p, q in bids if yes else [(100 - p, q) for p, q in asks]:
            u = min(size - n, q)
            if u <= 0 or p < floor:
                break
            n, usd = n + u, usd + u * (p - .01 * p * (100 - p) / 100) / 100
        self.have[token] -= n
        self.cash += usd
        return n, usd

    def late(self):
        res, self.missed = self.missed, []
        return res

    @staticmethod
    def level(books, o):
        """Чужие контракты на цене заявки."""
        return next((q for p, q in (books.get(o["m"]["yes"]) or ([], []))[0 if o["low"] else 1] if abs(p - o["level"]) < .01), 0.0)

    def trades(self, cond):
        """Последние сделки рынка: [(время, покупали ли Yes, [(цена Yes, контрактов), ...])]; None -- биржа не ответила."""
        who = lambda x: (x["transaction_hash"], x["proxy_wallet"], x["side"], str(x["token_id"]))
        yes = lambda x: self.where[str(x["token_id"])][1]
        price = lambda x: round(100 * float(x["price"]) if yes(x) else 100 - 100 * float(x["price"]), 1)
        ans = [self.net.ask(f"{lp.DATA}/v2/trades", dict(condition=cond, taker_only=taker, limit=200)) for taker in ("true", "false")]
        if None in ans:
            return None
        taken, rows = (a.get("data") or [] for a in ans)
        tx, takers, levels = {x["transaction_hash"]: x for x in taken}, {who(x) for x in taken}, defaultdict(lambda: defaultdict(float))
        for x in rows:
            if x["transaction_hash"] in tx and who(x) not in takers:
                levels[x["transaction_hash"]][price(x)] += float(x["size"])
        for x in taken:
            if x["transaction_hash"] not in levels:
                levels[x["transaction_hash"]][price(x)] += float(x["size"])
        return sorted((int(x["timestamp"]), (x["side"] == "BUY") == yes(x), list(levels[h].items())) for h, x in tx.items())

    def fill(self, i, o, n):
        usd = n * o["cents"] / 100
        if o["side"] == "BUY":
            if usd > self.cash + 1e-6:
                return                                   # на неё уже не хватало денег
            self.cash, self.have[o["token"]] = self.cash - usd, self.have[o["token"]] + n
            self.missed.append(i)
        elif o["live"]:
            self.cash, self.have[o["token"]] = self.cash + usd, self.have[o["token"]] - n
        else:
            return
        o["got"] += n
        o["live"] = o["live"] and o["got"] < o["size"] - .01

    def play(self, i, o, tape, until):
        """Проводит по заявке всё до времени until: очередь перед нами тает по стаканам и сделкам, потом исполняют нас; сделка глубже
        нашей цены исполняет целиком. Если после сделки на нашей цене никого не осталось, считаем, что дошло и до нас: худший случай."""
        stop = min(until, o["end"] + 2 if o["end"] else until)
        for t, _, x in sorted([(t, 0, q) for t, q in o["seen"]] + [(t, 1, levels) for t, up, levels in tape if up != o["low"]], key=lambda z: z[:2]):
            if not o["done"] < t <= stop or o["got"] > o["size"] - .01:
                continue
            if not isinstance(x, list):
                o["ahead"] = min(o["ahead"], x)
                continue
            at = sum(q for p, q in x if abs(p - o["level"]) < .05)
            deeper = any(p < o["level"] - .05 if o["low"] else p > o["level"] + .05 for p, _ in x)
            empty = at and o["side"] == "BUY" and next((q for s, q in o["seen"] if s >= t), 1) < 1
            n = min(o["size"] - o["got"], 1e9 if deeper or empty else at - o["ahead"])
            o["ahead"] = max(0.0, o["ahead"] - at)
            if n > 0:
                self.fill(i, o, n)
        o["done"] = max(o["done"], stop)
        o["seen"] = [z for z in o["seen"] if z[0] > o["done"]]

    def see(self, books, now):
        """Запоминает стаканы и чужие контракты на ценах своих заявок."""
        self.books.update(books)
        for o in self.on.values():
            if o["live"] and o["m"]["yes"] in books:
                o["seen"].append((now, self.level(books, o)))

    def tick(self, books, now):
        self.see(books, now)
        if now - self.fed >= TAPE:
            self.fed = now
            conds = list({o["m"]["cond"] for o in self.on.values()})
            tape = dict(zip(conds, self.pool.map(self.trades, conds)))
            for i, o in sorted(self.on.items(), key=lambda z: z[1]["t"]):
                if tape[o["m"]["cond"]] is not None:     # иначе досчитаем в следующий раз
                    self.play(i, o, tape[o["m"]["cond"]], now - LAG)
            self.on = {i: o for i, o in self.on.items() if o["live"] or o["done"] < (o["end"] or 0) + 2}
            self.o = {i: o for i, o in self.o.items() if i in self.on or o["done"] > now - FORGET}
        for i, o in self.on.items():
            if o["live"] and (now > o["until"] - 60 or o["side"] == "BUY" and o["cents"] * (o["size"] - o["got"]) / 100 > self.cash + 1e-6):
                self.cancel([i])                         # биржа снимает заявку, на которую больше нет денег


# ───────────────────────── сеть ─────────────────────────
class Grid:
    def __init__(self, net, pool, ex, a, raw, tell, risk):
        self.net, self.pool, self.ex, self.a, self.raw, self.tell, self.risk = net, pool, ex, a, raw, tell, risk
        self.own = a.edge or a.cheap                     # расстояние до середины и цена исполнений считаются для каждого рынка
        self.mode, self.skip = (EDGE, SKIP if a.hot else SKIP + HOT) if self.own else (MIDDLE, SKIP)
        self.price, self.care = self.law if self.own else None, a.care ** 2     # потери растут как корень из частоты сделок: частота в K² раз выше -- потери в K раз
        self.start, self.marks, self.pairs, self.pos, self.ids, self.legs, self.ban, self.mid = time.time(), {}, {}, [], set(), {}, {}, {}
        self.loaded = self.scanned = self.shown = 0.0
        self.list = None                                 # новый список рынков, который сейчас загружается
        self.flow = self.value = self.pay = self.held = 0.0      # деньги за купленное и проданное, цена позиций, выплаты по формуле, пара-часы
        self.due = {}                                    # начислено с тех пор, как список подтвердил рынок: {токен Yes: [рынок, $]}
        self.by = defaultdict(lambda: [0.0, 0.0])        # то же по рынкам: выплаты по формуле, деньги за купленное и проданное
        self.fills, self.tickets, self.earn, self.base, self.why = 0, 0, {}, None, ""
        self.barred = set()                              # виды рынков, где у счёта нет разрешений
        self.begun = False                               # писали ли уже строку с парами
        self.shut = 0.0                                  # до какого времени новых заявок не шлём: у биржи перерыв
        self.away, self.again = {}, {}                   # рынок: когда сняли пару, оставшуюся без чужих впереди; когда последний раз вернули
        self.bad = 0                                     # с какого времени убыток больше --stop; новых заявок в это время не ставим
        self.done = False                                # проверка --check не прошла: новых заявок больше не ставим, только продаём купленное
        self.seen = 0                                    # после какого исполнения проверили, на что ещё хватает денег
        self.cond, self.real, self.before = {}, {}, {}   # рынок по имени; что начислила биржа по дням и рынкам, и что было начислено до запуска
        self.date, self.past = day(), (0.0, 0.0, 0)      # для суточного итога: выплаты, итог исполнений и их число на начало суток

    def rate(self, m):
        """Частота сделок с запасом --care."""
        return (self.risk.of(m) or 1.0) * self.care

    def law(self, q, r):
        """Во что обходятся исполнения за сутки, $."""
        return (toll if q["near"] < LOW else toll_cheap)(q, r * self.care)

    def log(self, **x):
        self.raw.write(json.dumps(dict(t=round(time.time()), **x), default=str) + "\n")
        self.raw.flush()

    def paid(self, m, usd):
        self.pay += usd
        self.by[m["name"]][0] += usd
        self.cond[m["name"]] = m["cond"].lower()
        self.due.setdefault(m["yes"], [m["name"], 0.0])[1] += usd

    def settle(self):
        """Пришёл новый список. Рынок в нём есть -- начисленное наше; нет -- он ушёл где-то между двумя списками, вычитаем половину."""
        for k, (name, usd) in self.due.items():
            if k not in self.marks:
                self.pay -= usd / 2
                self.by[name][0] -= usd / 2
        self.due = {}

    def spent(self, m, usd):
        self.flow += usd
        self.by[m["name"]][1] += usd

    def state(self, i, own):
        """(исполнено, стоит ли) -- из общего списка, а для пропавшей заявки отдельным запросом."""
        return (own[i], True) if i in own else soft(self.ex.matched, i)

    def bought(self, p, leg, got, now):
        n, leg["got"] = got - leg["got"], got
        self.spent(p["m"], -leg["cents"] * n / 100)
        self.log(event="fill", name=p["m"]["name"], side="YES" if leg["yes"] else "NO", n=n, cents=leg["cents"])
        if self.a.edge and leg["cents"] <= TICKET:
            self.tickets += 1
            return
        self.fills += 1
        self.value += leg["cents"] * n / 100             # до ближайшей оценки в sell -- по цене покупки, иначе сработает --stop
        self.ban[p["k"]] = now + self.mode["ban"]
        x = next((x for x in self.pos if x["token"] == leg["token"]), None)
        if x:
            x["cost"], x["n"] = (x["cost"] * x["n"] + leg["cents"] * n) / (x["n"] + n), x["n"] + n
        else:
            wait = QUICK if self.a.edge and self.a.cheap and p["bid"] and p["ask"] < 100 else self.a.wait
            self.pos.append(dict(k=p["k"], m=p["m"], token=leg["token"], yes=leg["yes"], n=n, cost=leg["cents"], t=now, id=None, sell=None, got=0.0, wait=wait))
        side = "YES" if leg["yes"] else "NO"
        print(f"{clock()} FILLED {side} {n:g} at {leg['cents']:g}c {p['m']['name']}", flush=True)
        if self.a.live:
            self.tell(f"Исполнили заявку: {side} {n:g} шт. по {leg['cents']:g}¢, {p['m']['name']}. Продаю")

    def collect(self, i, now):
        """Дозабирает исполнение снятой заявки."""
        p, leg = self.legs[i]
        r = soft(self.ex.matched, i)
        if r and r[0] > leg["got"]:
            self.bought(p, leg, r[0], now)

    def drop(self, pairs, now):
        """Снимает пары и дозабирает исполнения, случившиеся до снятия. Не дала биржа снять (перезапуск, технические работы) -- пара
        остаётся у нас с пометкой stuck: снимаем её на следующем шаге, иначе о её исполнении мы бы не узнали."""
        if not pairs:
            return
        left = self.ex.cancel([leg["id"] for p in pairs for leg in p["legs"]])
        for p in pairs:
            for leg in p["legs"]:
                self.collect(leg["id"], now)
            p["stuck"] = any(leg["id"] in left for leg in p["legs"])
            if p["stuck"]:
                self.pairs[p["k"]] = p
            else:
                self.pairs.pop(p["k"], None)

    def put(self, k, q, now):
        """Ставит пару или одну заявку; если вторая не принята, снимает первую."""
        m = self.marks[k]
        p = dict(k=k, m=m, bid=q["bid"], ask=q["ask"], legs=[], until=now + LIFE, t=now)
        for token, yes, cents in ((m["yes"], True, q["bid"]), (m["no"], False, round(100 - q["ask"], 2))):
            if not cents:
                continue
            with Hold():
                i, why = self.ex.place(token, "BUY", cents, m["size"], p["until"])
                if i:
                    self.ids.add(i)
            if not i:
                self.log(event="refused", name=m["name"], cents=cents, why=why)
                self.why = why
                if why.startswith(PAUSED):
                    self.shut = now + BREAK
                else:
                    self.ban[k] = now + PAUSE
                self.drop([p] if p["legs"] else [], now)
                return False
            p["legs"].append(dict(id=i, token=token, yes=yes, cents=cents, got=0.0))
            self.legs[i] = p, p["legs"][-1]
        self.pairs[k] = p
        self.log(event="put", name=m["name"], bid=q["bid"], ask=q["ask"], pay=round(q["pay"], 2))
        return True

    def clean(self, books, own):
        """Стаканы без своих заявок (на бумаге их там и нет)."""
        if not self.a.live:
            return books
        mine = [(p["k"], leg["yes"], leg["cents"] if leg["yes"] else 100 - leg["cents"], p["m"]["size"] - leg["got"]) for p in self.pairs.values() for leg in p["legs"] if leg["id"] in own]
        mine += [(x["k"], not x["yes"], x["sell"] if x["yes"] else 100 - x["sell"], x["size"] - x["got"]) for x in self.pos if x["id"] in own]
        for k, low, price, left in mine:
            if k in books:
                books[k][0 if low else 1] = [(p, q - left if abs(p - price) < .01 else q) for p, q in books[k][0 if low else 1] if abs(p - price) >= .01 or q - left > .01]
        return books

    def quote(self, k, m, book):
        if self.own:                                     # рынок либо у края, либо в середине: сработает только одно из двух
            q = quote_edge(m, book, self.a.part, self.rate(m), self.pairs.get(k)) if self.a.edge else None
            return q or (quote_cheap(m, book, self.rate(m), self.pairs.get(k)) if self.a.cheap else None)
        return quote(m, book, self.a.deep, self.a.guard * (SLACK if k in self.pairs else 1))

    def recall(self, x, own=None):
        """Забирает исполненное по заявке на продажу; own=None -- сначала снять её."""
        if x["id"] is None:
            return
        stuck = own is None and self.ex.cancel([x["id"]])
        r = self.state(x["id"], own or {})
        if r and r[0] > x["got"]:
            self.spent(x["m"], x["sell"] * (r[0] - x["got"]) / 100)
            x["n"], x["got"] = x["n"] - (r[0] - x["got"]), r[0]
        if not stuck and (own is None or r and not r[1]):
            x["id"] = None

    def sell(self, books, own, now, hurry=False):
        """Продаёт купленное: сначала заявкой на уровне лучшей чужой продажи, но не дешевле, чем куплено, а с --edge и --cheap -- на шаг дороже
        покупки, первыми в стакане; через EXIT секунд или --wait часов -- в чужие покупки."""
        for x in list(self.pos):
            self.recall(x, own)
            b = books.get(x["k"])
            if x["n"] >= .01 and b and b[0] and b[1]:
                low, high = (b[0][0][0], b[1][0][0]) if x["yes"] else (100 - b[1][0][0], 100 - b[0][0][0])
                x["fair"] = (low + high) / 2
                late, floor = hurry or now - x["t"] > max(EXIT, 3600 * x["wait"]) or x["n"] < 5, x["fair"] - WIDE
                if self.own:
                    tick = lp.TICK.get(x["k"], 1.0)
                    high = min(100 - tick, math.ceil(x["cost"] / tick - 1e-6) * tick + tick)
                    if not late and low >= high - .01:   # чужие уже дают больше, чем мы просим
                        late, floor = True, high
                elif self.a.wait and high < x["cost"] - .01:
                    high = math.ceil(x["cost"] - .01)
                if late and low >= floor - .01:
                    self.recall(x)
                    if x["n"] >= .01 and x["id"] is None:
                        with Hold():
                            n, usd = soft(self.ex.dump, x["token"], int(100 * x["n"]) / 100, floor, default=(0.0, 0.0))
                            self.spent(x["m"], usd)
                            x["n"] -= n
                elif not hurry and x["n"] >= 5 and (x["id"] is None or abs(x["sell"] - high) > .01 or now > x["until"] - 300):
                    self.recall(x)
                    if x["n"] >= 5 and x["id"] is None:
                        size, x["until"] = int(100 * x["n"]) / 100, now + LIFE
                        with Hold():
                            i, why = self.ex.place(x["token"], "SELL", round(high, 2), size, x["until"])
                            x["id"], x["sell"], x["size"], x["got"] = i, round(high, 2), size, 0.0
                            self.ids.add(i) if i else self.log(event="refused", name=x["m"]["name"], sell=high, why=why)
            if x["n"] < .01:
                self.pos.remove(x)
                print(f"{clock()} SOLD {'YES' if x['yes'] else 'NO'} bought at {x['cost']:g}c {x['m']['name']}; fills result so far ${self.flow + sum(z['n'] * z.get('fair', z['cost']) for z in self.pos) / 100:+.2f}", flush=True)
        self.value = sum(x["n"] * x.get("fair", x["cost"]) for x in self.pos) / 100

    def renew(self, now):
        """Список рынков обновляется в стороне, пока пары под присмотром: биржа пересчитывает ставки каждые 5 минут, и рынок со ставкой
        $40 через 5 минут может получать $3 или выйти из программы. Стоящим парам и купленному меняем ставку тоже."""
        if self.list is None and now - self.loaded > CONF:
            self.list, self.loaded = self.pool.submit(load_marks, self.net, now, self.mode["calm"], self.skip, self.a.rate), now
        if self.list and (self.list.done() or not self.marks):
            new, self.list = soft(self.list.result), None
            self.marks = new or self.marks
            if new:
                self.settle()
                self.legs = {i: x for i, x in self.legs.items() if x[0]["until"] > now - FORGET or self.pairs.get(x[0]["k"]) is x[0]}
            if isinstance(self.ex, Paper):
                self.ex.know(self.marks)
            for x in [*self.pairs.values(), *self.pos]:
                x["m"] = {**(self.marks.get(x["k"]) or {**x["m"], "rate": 0}), "size": x["m"]["size"]}

    def step(self, now, dt):
        self.renew(now)
        own = self.ex.open()
        kept = {leg["id"] for p in self.pairs.values() for leg in p["legs"]} | {x["id"] for x in self.pos}
        lost = [i for i in self.ex.stray if i not in self.ids] + [i for i in own if i in self.ids and i not in kept]
        if lost:                                         # встала заявка, ответа о которой мы не дождались, или снятая стоит снова
            self.ids.update(lost)
            self.ex.cancel(lost)
            for i in lost:
                if i in self.legs:
                    self.collect(i, now)
        gone = []
        for p in self.pairs.values():
            r = [self.state(leg["id"], own) for leg in p["legs"]]
            for leg, z in zip(p["legs"], r):
                if z and z[0] > leg["got"]:
                    self.bought(p, leg, z[0], now)
            if p.get("stuck") or any(leg["got"] for leg in p["legs"]) or not all(z and z[1] for z in r):
                gone.append(p)
        self.drop(gone, now)
        if self.fills > self.seen:                       # часть денег занята покупкой: заявки, на которые остатка не хватит, снимаем сами
            cash = soft(self.ex.balance)
            if cash is not None:
                self.seen = self.fills
                self.drop([p for p in self.pairs.values() if any(leg["cents"] * p["m"]["size"] / 100 > cash + .01 for leg in p["legs"])], now)
        full = now - self.scanned >= (SCAN if len(self.pairs) >= .7 * self.a.pairs else 60)
        known = {k: p["m"] for k, p in self.pairs.items()} | {x["k"]: x["m"] for x in self.pos}
        look = self.marks | known if full else known
        books = lp.load_books(self.net, self.pool, list(look))
        self.ex.tick(books, now)
        for i in self.ex.late():
            p, leg = self.legs[i]
            got = self.ex.matched(i)[0]
            if got > leg["got"]:
                self.bought(p, leg, got, now)
        books = self.clean(books, own)
        self.sell(books, own, now)
        want = {k: self.quote(k, m, books.get(k)) for k, m in look.items()}
        for x in self.pos:                               # заявка на продажу купленного тоже стоит в зоне выплат
            if x["id"] and books.get(x["k"]):
                self.paid(x["m"], pay_at(x["m"], books[x["k"]], *((None, x["sell"]) if x["yes"] else (100 - x["sell"], None))) * dt / 86400)
        move = []
        for k, p in self.pairs.items():
            if p.get("stuck"):
                continue
            q, pay = want[k], pay_at(p["m"], books[k], p["bid"], p["ask"]) if k in books else 0.0      # биржа не отдала стакан: выплату не считаем
            off = p["m"]["zone"] / 10 if self.own else .01         # на сколько центов можно стоять ближе к середине, чем нужно
            self.paid(p["m"], pay * dt / 86400)
            self.held += dt / 3600
            if not q or p["bid"] > q["bid"] + off or p["ask"] < q["ask"] - off or pay < WORTH * q["pay"] or now > p["until"] - 300:
                move.append(p)
        cash = soft(self.ex.balance, default=0.0) if full or move else 0.0
        if full:
            mid = {k: q.get("mid", (q["bid"] + q["ask"]) / 2) for k, q in want.items() if q}
            calm = {k: q for k, q in want.items() if q and k in self.marks and lp.KIND.get(k) not in self.barred and now > self.ban.get(k, 0) and (k in self.pairs or abs(mid[k] - self.mid.get(k, -99)) < 1.5)}
            if self.a.cost:
                self.risk.learn([self.marks[k] for k in sorted(calm, key=lambda k: -calm[k]["pay"])[:120]], now)
            keys = choose(self.marks, calm, self.pairs, self.a.pairs, cash, {k: worth(self.marks[k], q, self.risk, self.a.cost, self.price) for k, q in calm.items()}, self.mode)
            move += [p for k, p in self.pairs.items() if k not in keys and p not in move]
            self.mid, self.scanned = mid, now
        else:
            keys = [p["k"] for p in move if want[p["k"]] and p["k"] in self.marks and want[p["k"]]["pay"] >= self.mode["pay"]]
        self.drop(move, now)
        busy = {x["k"] for x in self.pos}
        for k in keys:
            if not self.bad and not self.done and k not in self.pairs and k not in busy and want[k]["need"] <= cash and now > self.ban.get(k, 0) and time.time() > self.shut:
                self.put(k, want[k], time.time())

    def watch(self):
        """Между шагами: снимает пары, перед которыми чужих почти не осталось, а вернулись чужие -- сразу ставит снова.
        True -- нашу заявку исполнили или сняли: пора делать шаг, денег на остальные пары могло не остаться."""
        now = time.time()
        own = {k: p for k, p in self.pairs.items() if now - p["t"] > 5}
        if self.a.live and own:
            got = soft(self.ex.open)
            if got is not None and any(got.get(leg["id"], 1e9) > leg["got"] for p in own.values() for leg in p["legs"]):
                return True
        self.away = {k: t for k, t in self.away.items() if now - t < AWAY and k in self.marks and k not in self.pairs}
        if own or self.away:
            books = lp.load_books(self.net, self.pool, list(own) + list(self.away))
            self.ex.see(books, now)
            books = self.clean(books, self.legs)
            bare = [p for k, p in own.items() if k in books and front(books[k], p["bid"], p["ask"]) < max(1, self.a.guard * SLACK)]
            for p in bare:
                self.log(event="bare", name=p["m"]["name"], bid=p["bid"], ask=p["ask"])
            self.drop(bare, time.time())
            self.back(books, now)
            self.away.update({p["k"]: now for p in bare})

    def back(self, books, now):
        """Возвращает пары, снятые в watch, если чужие снова стоят, а середина с последнего просмотра не ушла."""
        busy, cash = {x["k"] for x in self.pos}, None
        for k in list(self.away):
            m, q = self.marks[k], self.quote(k, self.marks[k], books.get(k)) if k in books else None
            if not q or self.bad or self.done or k in busy or now < max(self.ban.get(k, 0), self.again.get(k, 0) + AGAIN, self.shut) or len(self.pairs) >= self.a.pairs \
                    or sum(p["m"]["event"] == m["event"] for p in self.pairs.values()) >= self.mode["event"] or front(books[k], q["bid"], q["ask"]) < max(1, self.a.guard) \
                    or abs(q.get("mid", (q["bid"] + q["ask"]) / 2) - self.mid.get(k, -99)) >= 1.5 or worth(m, q, self.risk, self.a.cost, self.price) < self.mode["pay"]:
                continue
            cash = soft(self.ex.balance, default=0.0) if cash is None else cash
            if q["need"] <= cash and self.put(k, q, time.time()):
                self.again[k] = now
                self.away.pop(k)

    def line(self, now):
        """Строка в журнал и начисление по данным биржи."""
        for d in {day(now), day(now - 600)}:
            e = soft(self.ex.earned, d)
            if e is not None:
                self.earn[d], self.real[d] = sum(e.values()), e
                if self.base is None:
                    self.base, self.before = self.earn[d], e
        ids = [leg["id"] for p in self.pairs.values() for leg in p["legs"]]
        n = soft(self.ex.scoring, ids, default=0) if ids else 0
        got = sum(self.earn.values()) - (self.base or 0)
        top = sorted(([k, round(p, 3), round(r, 3)] for k, p, r in self.markets()), key=lambda r: -r[1] - r[2])
        self.log(event="line", top=top[:5], low=top[5:][-5:], pairs=len(self.pairs), counted=n, earned=got, formula=self.pay, fills=self.fills, flow=self.flow, value=self.value, held=self.held, errors=dict(self.net.err))
        print(f"{clock()} pairs {len(self.pairs)}, orders counted {n} of {len(ids)}, accrued ${got:.2f}, formula ${self.pay:.2f}, fills {self.fills}{f' and {self.tickets} tickets' if self.tickets else ''}, result of fills ${self.flow + self.value:+.2f}, holding ${self.value:.0f}"
              + (f", refused: {self.why[:90]}" if self.why else ""), flush=True)
        self.why = ""

    def markets(self):
        """Итог по рынкам: [название, выплаты по формуле, результат исполнений вместе с непроданным]."""
        held = defaultdict(float)
        for x in self.pos:
            held[x["m"]["name"]] += x["n"] * x.get("fair", x["cost"]) / 100
        return [[k, p, f + held[k]] for k, (p, f) in self.by.items()]

    def terms(self):
        """Прибыль с начала прогона: вся, без самого доходного рынка и с выплатами вдвое меньше формулы. Способ годится, если в плюсе все три."""
        res = self.flow + self.value
        return self.pay + res, self.pay + res - max([p + r for _, p, r in self.markets()] + [0]), self.pay / 2 + res

    def daily(self, now):
        """После полуночи UTC: итог суток в Telegram; на бумаге выплата приходит на счёт, как на бирже."""
        if day(now) == self.date:
            return
        new = self.pay, self.flow + self.value, self.fills
        pay, res, n = (x - y for x, y in zip(new, self.past))
        if self.a.paper and pay >= 1:                    # меньше $1 биржа не платит
            self.ex.cash += pay
        text = f"{self.date}: выплаты по формуле ${pay:.2f}, исполнений {n}, итог по ним ${res:+.2f}, вместе ${pay + res:+.2f}. Пар {len(self.pairs)}, купленного на ${self.value:.0f}"
        if self.a.live and self.date in self.earn:
            text += f". Биржа начислила ${self.earn[self.date]:.2f}"
        if self.a.paper:
            text += ". С начала прогона ${:+.2f}, без лучшего рынка ${:+.2f}, с половиной выплат ${:+.2f}".format(*self.terms())
        self.log(event="day", date=self.date, pay=pay, result=res, fills=n)
        self.date, self.past = day(now), new
        self.tell(text)

    def passed(self, now):
        """Проверка через --check часов: биржа начислила хотя бы половину обещанного формулой, и начисленное больше убытка по исполнениям."""
        self.line(now)
        got, res = sum(self.earn.values()) - (self.base or 0), self.flow + self.value
        good = got >= self.pay / 2 and got + res > 0
        self.log(event="check", earned=got, formula=self.pay, result=res, good=good)
        print(f"{clock()} CHECK after {self.a.check:g} h: accrued ${got:.2f}, formula ${self.pay:.2f}, result of fills ${res:+.2f}: {'OK, GOING ON' if good else 'NOT ENOUGH, STOP'}", flush=True)
        self.tell(f"Проверка через {self.a.check:g} ч: начислено ${got:.2f}, по формуле ${self.pay:.2f}, итог исполнений ${res:+.2f}. " + ("Сходится, работаю дальше" if good else "Не сходится: всё снимаю"))
        return good

    def close(self):
        """Снимает все пары и пробует сразу продать купленное. True -- продавать больше нечего."""
        now = time.time()
        soft(self.drop, list(self.pairs.values()), now)
        if self.pos:
            books = lp.load_books(self.net, self.pool, [x["k"] for x in self.pos])
            soft(self.sell, books, {}, now, True)
        return not self.pos

    def run(self):
        last, end, check, told = time.time(), self.start + self.a.hours * 3600, self.a.live and 3600 * self.a.check, False
        while time.time() < end:
            now = time.time()
            soft(self.step, now, now - last)
            last = now
            soft(self.daily, now)
            if now - self.shown >= SHOW or self.pairs and not self.begun:    # первые пары -- сразу строкой: видно, что бот работает
                self.line(now)
                self.shown, self.begun = now, self.begun or bool(self.pairs)
            self.bad = (self.bad or now) if self.flow + self.value < -self.a.stop else 0
            over = self.bad and now - self.bad >= SURE
            if check and now - self.start >= check * (2 if self.pos else 1):    # купленное ещё не продано: его цена пока догадка, ждём
                check, self.done = 0, not self.passed(now)
            if over or self.done:
                if soft(self.close):
                    if over:
                        print(f"{clock()} STOP: loss limit ${self.a.stop:g}", flush=True)
                    break
                if not told:                             # стакан пустой, купленное сейчас не продать: ждём покупателя, а не бросаем
                    print(f"{clock()} NO NEW ORDERS: only selling what was bought", flush=True)
                    self.tell("Новых заявок не ставлю, продаю купленное: сейчас его никто не покупает по нормальной цене")
            told = over or self.done
            while time.time() < now + STEP - FAST:
                time.sleep(FAST)
                if soft(self.watch):
                    break
            else:
                time.sleep(max(0, STEP - (time.time() - now)))

    def finish(self):
        """Снимает всё своё, продаёт купленное, возвращает оставшиеся заявки."""
        for _ in range(3):
            if soft(self.close):
                break
            time.sleep(5)
        own = soft(self.ex.open)
        if own is None:                                  # биржа не отвечает: считаем, что стоит всё, чего снять не удалось
            own = [leg["id"] for p in self.pairs.values() for leg in p["legs"]] + [x["id"] for x in self.pos if x["id"]]
        left = [i for i in own if i in self.ids or i in self.ex.stray]
        for k in range(4):
            time.sleep(10 if k else 0)
            left = self.ex.cancel(left)
            if not left:
                break
        return left

    def compare(self):
        """Рынки с самыми большими выплатами: сколько обещала формула и сколько начислила биржа."""
        real = lambda c: sum(e.get(c, 0) for e in self.real.values()) - self.before.get(c, 0)
        rows = sorted(((pay, real(self.cond[name]), name) for name, (pay, _) in self.by.items() if pay >= .005), reverse=True)
        return [f"  {name[:60]:60s} formula ${pay:.2f}, accrued ${got:.2f}" for pay, got, name in rows[:15]]

    def report(self, left, balance):
        self.line(time.time())
        got, hours, res = sum(self.earn.values()) - (self.base or 0), (time.time() - self.start) / 3600, self.flow + self.value
        t = [f"RESULT {hours:.1f} h, pairs on average {self.held / max(hours, .01):.1f}", f"accrued by the exchange ${got:.2f}, formula ${self.pay:.2f}; fills {self.fills}, result of fills ${res:+.2f}",
             f"on the account ${balance:.2f} -> ${soft(self.ex.balance, default=0.0):.2f} (rewards are paid after 00:00 UTC)", *(f"POSITION LEFT{'' if self.a.paper else ', SELL IT ON THE SITE'}: {'YES' if x['yes'] else 'NO'} {x['n']:g} bought at {x['cost']:g}c {x['m']['name']}" for x in self.pos),
             f"MY ORDERS LEFT: {len(left)}" + (f" -> REMOVE BY HAND: {left}" if left else "")]
        terms, fit, paid, left_over = self.terms(), "", f"Начислено ${got:.2f} (по формуле ${self.pay:.2f})", "Осталось купленное, продайте его на сайте"
        if self.a.paper:
            t.append("TERMS: total ${:+.2f}, without the best market ${:+.2f}, with half of the rewards ${:+.2f}: ".format(*terms) + ("ALL THREE" if min(terms) > 0 else "NO"))
            paid, left_over = f"Выплаты по формуле ${self.pay:.2f}", "Не продано"
            fit = "Вместе ${:+.2f}, без лучшего рынка ${:+.2f}, с половиной выплат ${:+.2f}: ".format(*terms) + ("все три условия выполнены. " if min(terms) > 0 else "условия не выполнены. ")
        print("\n".join(t + (self.compare() if self.a.live else [])), flush=True)
        return (f"Сеть пар: {hours:.1f} ч, пар в среднем {self.held / max(hours, .01):.0f}. {paid}, исполнений {self.fills}, итог по ним ${res:+.2f}. " + fit
                + "".join(f"{left_over}: {'Yes' if x['yes'] else 'No'} {x['n']:g} шт. по {x['cost']:g}¢, {x['m']['name']}. " for x in self.pos) + (f"НЕ СНЯЛИСЬ {len(left)} заявок, снимите их на сайте" if left else "Все заявки сняты"))


def main():
    ap = argparse.ArgumentParser(description="Сеть маленьких пар ради выплат за лимитные заявки")
    ap.add_argument("--live", action="store_true", help="ставить заявки на настоящем счёте")
    ap.add_argument("--paper", type=float, default=0, help="банк в $ для прогона на бумаге")
    ap.add_argument("--hours", type=float, default=1)
    ap.add_argument("--edge", action="store_true", help="рынки, где середина ближе 10¢ к нулю или к сотне; --deep и --guard для них не нужны")
    ap.add_argument("--cheap", action="store_true", help="рынки 10-90¢: только одна заявка, на покупку дешёвой стороны; --deep и --guard не нужны; можно вместе с --edge")
    ap.add_argument("--part", type=float, default=.5, help="у краёв: расстояние от середины до заявок в долях зоны выплат; 0 -- где выплата минус цена исполнений больше всего")
    ap.add_argument("--hot", action="store_true", help="с --edge и --cheap: брать и темы, где одна новость решает всё (война, ИИ, отставки, законы)")
    ap.add_argument("--pairs", type=int, default=20)
    ap.add_argument("--rate", type=float, default=MIN_RATE, help="ставка рынка, $ в сутки, не меньше; у краёв и на рынках по $1-3 почти нет соперников")
    ap.add_argument("--deep", type=float, default=0, help="на сколько центов глубже лучших чужих цен вставать")
    ap.add_argument("--guard", type=float, default=0, help="сколько чужих контрактов должно стоять перед нами с каждой стороны")
    ap.add_argument("--cost", type=float, default=2, help="во сколько $ обходится одно исполнение: выплата рынка должна быть больше ожидаемых исполнений; у краёв цена своя; 0 -- не учитывать")
    ap.add_argument("--care", type=float, default=1, help="с --edge и --cheap: во сколько раз считать исполнения дороже, чем в среднем по истории: больше -- дальше от середины и только тихие рынки; для счёта в $20 у краёв 3")
    ap.add_argument("--plain", action="store_true", help="с --edge и --cheap: без поправок на возраст рынка, его близкий конец и пустое место за дорогой заявкой")
    ap.add_argument("--wait", type=float, default=8, help="сколько часов ждать возврата цены, продавая купленное не дешевле, чем куплено; 0 -- продать через 5 минут")
    ap.add_argument("--stop", type=float, default=4, help="убыток по исполнениям в $, который держится 5 минут: после него всё снимается, а купленное продаётся; если стакан пустой, ждём покупателя")
    ap.add_argument("--check", type=float, default=0, help="на счёте: через сколько часов сверить начисленное с формулой и остановиться, если его меньше половины или исполнения съели всё; пока купленное не продано, ждём до двух таких сроков; 0 -- не сверять")
    ap.add_argument("--telegram", action="store_true")
    ap.add_argument("--out", default="data_mining/lp")
    a = ap.parse_args()
    if a.plain:
        global AGE, AGED, LEFT, LEFTC, BARE
        AGE = AGED = ((1e9, 1),)
        LEFT = LEFTC = ((1e9, 0),)
        BARE = 1
    tell = lambda text: None
    if a.telegram:
        from .config import Config
        from .telegram_client import TelegramClient
        cfg = Config("config/config.yaml")
        tg = TelegramClient(cfg.telegram.token, cfg.telegram.chat_id)
        tell = lambda text: soft(tg.send_message, html.escape(text if a.live else f"На бумаге. {text}"))
    os.makedirs(a.out, exist_ok=True)
    net = lp.Net(8)
    with ThreadPoolExecutor(6) as pool:
        risk = Risk(net, pool, os.path.join(a.out, "risk.json"))
        if not a.live and not a.paper:
            grid = Grid(net, pool, None, a, None, tell, risk)
            mode, marks = grid.mode, load_marks(net, time.time(), grid.mode["calm"], grid.skip, a.rate)
            books = lp.load_books(net, pool, list(marks))
            want = {k: grid.quote(k, m, books.get(k)) for k, m in marks.items()}
            if a.cost:
                best = sorted((k for k, q in want.items() if q), key=lambda k: -want[k]["pay"])[:120]
                for i in range(0, len(best), 60):
                    risk.learn([marks[k] for k in best[i:i + 60]], time.time())
                want = {k: grid.quote(k, m, books.get(k)) for k, m in marks.items()}      # с настоящей частотой сделок
            value = {k: worth(marks[k], q, risk, a.cost, grid.price) for k, q in want.items() if q}
            keys = choose(marks, want, (), a.pairs, 1e9, value, mode)
            for k in keys:
                m, q = marks[k], want[k]
                legs = " + ".join(f"{side} {c:g}c" for side, c in (("YES", q["bid"]), ("NO", round(100 - q["ask"], 1))) if c)
                print(f"  {m['name'][:64]:64s} {legs} x{m['size']:g}, rate {m['rate']:.0f}/day, pays ${q['pay']:.2f}/day, trades {risk.of(m) or 0:.1f}/day")
            return print(f"markets {len(marks)}, pairs {len(keys)}, by formula ${sum(want[k]['pay'] for k in keys):.0f} per day. DRY RUN: nothing placed; add --live to place")
        ex = Live(connect()) if a.live else Paper(net, pool, a.paper)
        balance = ex.balance()
        barred = soft(ex.barred, default={"neg", "std"}) if a.live else set()      # не узнали -- берём только новый контракт
        if "v2" in barred:
            return "the account has no permission to trade on the main exchange contract: enable trading on the site first"
        with open(os.path.join(a.out, f"net_{datetime.now(timezone.utc):%Y-%m-%d_%H%M%S}{'' if a.live else '_paper'}.jsonl"), "w", encoding="utf-8") as raw:
            grid = Grid(net, pool, ex, a, raw, tell, risk)
            grid.barred = barred
            print(f"{day()} {clock()} UTC, on the account ${balance:.2f}, until {clock(grid.start + a.hours * 3600)} UTC, up to {a.pairs} pairs, loss limit ${a.stop:g}" + (f", no permission for markets: {', '.join(sorted(barred))}" if barred else ""), flush=True)
            on_signal(Hold.stop)
            left = []
            try:
                tell(f"Сеть пар запущена: до {a.pairs} пар, на счёте ${balance:.2f}, сниму всё в {clock(grid.start + a.hours * 3600)} UTC")
                grid.run()
            finally:
                on_signal(signal.SIG_IGN)
                left = grid.finish()
                tell(grid.report(left, balance))
    return None


if __name__ == "__main__":
    sys.exit(main())
