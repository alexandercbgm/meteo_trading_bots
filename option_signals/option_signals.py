#!/usr/bin/env python3
"""
Сигналы по опционам BTC и ETH. Раз в день смотрит, дорогая ли волатильность, и если да,
присылает в Телеграм комбинацию с ограниченным риском. Сделки ведёт только на бумаге:
ключей биржи здесь нет, ордера не отправляются.

Правило (то же, что проверялось на истории, см. README.md):
  дорого = индекс волатильности DVOL на 00:00 UTC выше, чем в 75 % дней за прошлый год;
  продать стрэддл у денег на 5-9 дней и купить крылья в двух ожидаемых движениях от него;
  держать до экспирации, на монету не больше одной сделки.

Команды (вывод латиницей, чтобы читался в PowerShell):
  option_signals.py setup FILE [TZ]   создать config.json, токен Телеграма взять из config.yaml погодного бота
  option_signals.py check [--send]    посчитать без записи в журнал (--send: ещё и прислать в Телеграм)
  option_signals.py run               посчитать, записать в журнал и прислать (так запускает таймер)
  option_signals.py stats             сделки и итог
"""
import datetime as dt
import fcntl
import functools
import http.client
import json
import math
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

HOME = os.environ.get("OPTION_SIGNALS_HOME") or os.path.dirname(os.path.abspath(__file__))
DERIBIT = "https://www.deribit.com/api/v2/public/"
OKX = "https://www.okx.com/api/v5/"
TELEGRAM = os.environ.get("TELEGRAM_API", "https://api.telegram.org")

DAY = 86_400_000  # мс
COINS = ("BTC", "ETH")
THRESHOLD, WINDOW = 0.75, 365  # доля дней года, дешевле которых было
MIN_DAYS, TARGET_DAYS, MAX_DAYS = 5, 7, 9
WINGS = 2.0  # крылья: сколько ожидаемых движений от центра
MAX_SPREAD = 0.05  # спред съедает больше этой доли риска -> сделку пропускаем
# Комиссии: за сделку (доля индекса, предел от цены опциона) и за экспирацию (то же)
FEES = {"OKX": (0.0003, 0.07, 0.0002, 0.07), "Deribit": (0.0003, 0.125, 0.00015, 0.125)}
SIZE = {"BTC": 0.01, "ETH": 0.1}  # контракт OKX, в монетах; журнал ведётся в таких контрактах
PAUSE = 5  # с, растёт с каждой попыткой
RETRY, ATTEMPTS = 1200, 4  # биржа на обслуживании: повторить весь расчёт через 20 минут, до 4 раз
MONTHS = "января февраля марта апреля мая июня июля августа сентября октября ноября декабря".split()
WEEKDAYS = "в понедельник|во вторник|в среду|в четверг|в пятницу|в субботу|в воскресенье".split("|")


class NoData(Exception):
    """Источник не ответил или данных не хватает. Текст без адреса запроса: в нём может быть токен."""


# ---------- сеть ----------

def get(url, data=None, tries=3):
    host = urllib.parse.urlsplit(url).hostname
    for n in range(tries):
        try:
            req = urllib.request.Request(url, None if data is None else json.dumps(data).encode(), {
                "User-Agent": "Mozilla/5.0 (compatible; option-signals)", "Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=20) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            why = f"HTTP {e.code}"
            if e.code in (400, 401, 403, 404, 451):  # повтор не поможет
                break
        except (OSError, http.client.HTTPException, ValueError) as e:
            why = type(e).__name__
        if n + 1 < tries:
            time.sleep(PAUSE * 2 ** n)
    raise NoData(f"{host}: {why}")


def deribit(path):
    r = get(DERIBIT + path)
    if "result" not in r:
        raise NoData("www.deribit.com: ответ без данных")
    return r["result"]


def okx(path):
    r = get(OKX + path)
    if r.get("code") != "0" or not r.get("data"):
        raise NoData(f"www.okx.com: код {r.get('code')}, данных нет")
    return r["data"]


def source(f):
    """Непонятный ответ биржи = данных нет, а не падение скрипта."""
    @functools.wraps(f)
    def wrapped(*args):
        try:
            return f(*args)
        except (KeyError, IndexError, TypeError, ValueError) as e:
            raise NoData(f"{f.__name__}: непонятный ответ биржи ({type(e).__name__})") from e
    return wrapped


# ---------- волатильность ----------

@source
def volatility(coin, now, cache):
    """DVOL по дням {номер дня: значение на 00:00 UTC}. Биржа иногда отключает историю: тогда своя копия и текущий индекс."""
    today = now // DAY
    try:
        r = deribit(f"get_volatility_index_data?currency={coin}&start_timestamp={(today - 400) * DAY}"
                    f"&end_timestamp={now}&resolution=1D")
        days = {x[0] // DAY: x[1] for x in r["data"]}
    except NoData:
        days = {int(k): v for k, v in cache.get(coin, {}).items()}
    if today not in days:
        days[today] = deribit(f"get_index_price?index_name={coin.lower()}dvol_usdc")["index_price"]
    cache[coin] = {str(d): days[d] for d in sorted(days)[-401:]}
    return days


def rank(days, today):
    """Доля дней прошлого года, когда волатильность была ниже сегодняшней."""
    past = [days[d] for d in range(today - WINDOW, today) if d in days]
    if len(past) < 200:
        raise NoData("мало истории DVOL")
    return sum(v < days[today] for v in past) / len(past)


# ---------- котировки: {venue, index, size, exp: {срок в мс: {fwd, legs: {(страйк, C|P): нога}}}} ----------

def num(x):
    x = float(x or 0)
    return x if x > 0 else None


@source
def okx_chain(coin):
    family = f"{coin}-USD"
    index = float(okx(f"market/index-tickers?instId={family}")[0]["idxPx"])
    tick = {x["instId"]: x for x in okx(f"market/tickers?instType=OPTION&instFamily={family}")}
    vol = {x["instId"]: x for x in okx(f"public/opt-summary?instFamily={family}")}
    out = {}
    for i in okx(f"public/instruments?instType=OPTION&instFamily={family}"):
        t, v = tick.get(i["instId"]), vol.get(i["instId"])
        if i["state"] != "live" or not t or not v:
            continue
        if float(i["ctMult"]) * float(i["ctVal"]) != SIZE[coin]:
            raise NoData("www.okx.com: изменился размер контракта")
        e = out.setdefault(int(i["expTime"]), {"fwd": float(v["fwdPx"]), "legs": {}})
        e["legs"][float(i["stk"]), i["optType"]] = {
            "bid": num(t["bidPx"]), "ask": num(t["askPx"]), "iv": num(v["markVol"]),
            "bid_n": float(t["bidSz"] or 0), "ask_n": float(t["askSz"] or 0)}
    if not out:
        raise NoData("www.okx.com: пустой список опционов")
    return {"venue": "OKX", "index": index, "exp": out}


@source
def deribit_chain(coin):
    index = deribit(f"get_index_price?index_name={coin.lower()}_usd")["index_price"]
    book = {x["instrument_name"]: x for x in deribit(f"get_book_summary_by_currency?currency={coin}&kind=option")}
    out, least = {}, 0
    for i in deribit(f"get_instruments?currency={coin}&kind=option&expired=false"):
        b = book.get(i["instrument_name"])
        if not b:
            continue
        least = i["min_trade_amount"]
        e = out.setdefault(i["expiration_timestamp"], {"fwd": b["underlying_price"], "legs": {}})
        e["legs"][i["strike"], i["option_type"][0].upper()] = {
            "bid": num(b["bid_price"]), "ask": num(b["ask_price"]), "iv": num((b["mark_iv"] or 0) / 100),
            "bid_n": None, "ask_n": None}  # размера в этой сводке нет
    if not out:
        raise NoData("www.deribit.com: пустой список опционов")
    return {"venue": "Deribit", "index": index, "exp": out, "least": least}


CHAINS = {"OKX": okx_chain, "Deribit": deribit_chain}


@source
def okx_settlement(tr):
    for x in okx(f"public/delivery-exercise-history?instType=OPTION&instFamily={tr['coin']}-USD&after={tr['exp'] + 1}&limit=1"):
        if int(x["ts"]) == tr["exp"]:
            return float(x["details"][0]["px"])
    raise NoData("www.okx.com: экспирация ещё не рассчитана")


@source
def deribit_settlement(tr):
    day = dt.datetime.fromtimestamp(tr["exp"] / 1000, dt.timezone.utc).strftime("%Y-%m-%d")
    for x in deribit(f"get_delivery_prices?index_name={tr['coin'].lower()}_usd&offset=0&count=100")["data"]:
        if x["date"] == day:
            return float(x["delivery_price"])
    raise NoData("www.deribit.com: экспирация ещё не рассчитана")


def settlement(tr):
    """Расчётная цена экспирации: своя биржа, в запасе вторая (их цены расходятся на сотые доли процента)."""
    first, second = (okx_settlement, deribit_settlement) if tr["venue"] == "OKX" else (deribit_settlement, okx_settlement)
    try:
        return first(tr)
    except NoData:
        return second(tr)


# ---------- комбинация ----------

def fits(exp, today):
    return MIN_DAYS <= exp // DAY - today <= MAX_DAYS


def butterfly(ch, now):
    """Проданный стрэддл у денег с купленными крыльями. Суммы в долларах на 1 монету. NoData, если собрать нельзя."""
    today = now // DAY
    good = sorted(e for e in ch["exp"] if fits(e, today))
    if not good:
        raise NoData("нет срока 5-9 дней")
    exp = min(good, key=lambda e: abs(e // DAY - today - TARGET_DAYS))
    fwd, legs, index = ch["exp"][exp]["fwd"], ch["exp"][exp]["legs"], ch["index"]

    def quote(k, c, side):
        return (legs.get((k, c)) or {}).get(side)

    strikes = sorted({k for k, _ in legs})
    centre = [k for k in strikes if quote(k, "C", "bid") and quote(k, "P", "bid") and quote(k, "C", "iv")]
    if not centre:
        raise NoData("нет котировок у денег")
    k0 = min(centre, key=lambda k: abs(k - fwd))
    iv = (legs[k0, "C"]["iv"] + (legs[k0, "P"]["iv"] or legs[k0, "C"]["iv"])) / 2
    move = iv * math.sqrt((exp - now) / DAY / 365)  # ожидаемое движение до экспирации, доля цены
    above = [k for k in strikes if k > k0 and quote(k, "C", "ask")]
    below = [k for k in strikes if k < k0 and quote(k, "P", "ask")]
    if not above or not below:
        raise NoData("нет котировок для крыльев")
    # Крылья на равном расстоянии: иначе редкая сетка страйков раздувает риск с одной стороны без прибавки к доходу
    width = WINGS * move * fwd
    dn, up = min(((a, b) for a in below for b in above),
                 key=lambda p: abs(max(k0 - p[0], p[1] - k0) - width) + abs(p[0] + p[1] - 2 * k0))
    if abs(k0 - fwd) > 0.6 * move * fwd or not all(0.65 < w / width < 1.4 for w in (up - k0, k0 - dn)):
        raise NoData("страйки слишком редкие")

    legs_out, credit, middle, fee = [], 0, 0, 0
    rate, cap = FEES[ch["venue"]][:2]
    for sign, k, c in ((-1, k0, "C"), (-1, k0, "P"), (1, up, "C"), (1, dn, "P")):
        q = legs[k, c]
        price = q["bid"] if sign < 0 else q["ask"]
        credit -= sign * price * index
        middle -= sign * ((q["bid"] or 0) + (q["ask"] or q["bid"])) / 2 * index
        fee += min(rate, cap * price) * index
        legs_out.append({"side": sign, "strike": k, "type": c, "price": price,
                         "depth": q["bid_n"] if sign < 0 else q["ask_n"]})
    risk = max(up - k0, k0 - dn) - credit + fee
    if credit <= fee or risk <= 0:
        raise NoData("комбинация не окупает комиссию")
    if (middle - credit) / risk > MAX_SPREAD:
        raise NoData(f"спред съедает {(middle - credit) / risk:.0%} риска")
    # Залог по правилам биржи берётся с каждой проданной ноги отдельно, купленные крылья его не уменьшают
    deposit = sum(max(0.1, 0.15 - max(0, (x["strike"] - fwd) * (1 if x["type"] == "C" else -1)) / fwd) * index
                  if x["side"] < 0 else x["price"] * index for x in legs_out)
    return {"venue": ch["venue"], "exp": exp, "k": [dn, k0, up], "legs": legs_out, "index": index, "iv": iv,
            "move": move, "least": ch.get("least"), "credit": credit, "fee": fee, "risk": risk, "deposit": deposit}


def outcome(tr, price):
    """Результат сделки в долларах на 1 монету при расчётной цене price."""
    dn, k0, up = tr["k"]
    short, long = [max(0, price - k0), max(0, k0 - price)], [max(0, price - up), max(0, dn - price)]
    rate, cap = FEES[tr["venue"]][2:]
    fee = sum(min(rate * price, cap * v) for v in short + long)
    return tr["credit"] - tr["fee"] - sum(short) + sum(long) - fee


def mark(tr, ch):
    """Сколько принесло бы закрытие сейчас по середине рынка, на 1 монету."""
    if ch["venue"] != tr["venue"] or tr["exp"] not in ch["exp"]:
        return None
    legs, cost, (dn, k0, up) = ch["exp"][tr["exp"]]["legs"], 0, tr["k"]
    for sign, k, c in ((1, k0, "C"), (1, k0, "P"), (-1, up, "C"), (-1, dn, "P")):
        q = legs.get((k, c))
        if not q or not (q["bid"] or q["ask"]):
            return None
        cost += sign * ((q["bid"] or 0) + (q["ask"] or q["bid"])) / 2 * ch["index"]
    return tr["credit"] - tr["fee"] - cost


# ---------- сообщение ----------

def ru(x, n=0, sign=False):
    s = f"{abs(x):,.{n}f}"
    minus = x < 0 and float(s.replace(",", "")) > 0
    return ("−" if minus else "+" if sign else "") + s.replace(",", "\u00a0").replace(".", ",")


def usd(x, sign=False):
    s = ru(x, 0 if abs(x) >= 1000 else 1, sign)
    return s[0] + "$" + s[1:] if s[0] in "−+" else "$" + s


def pct(x, sign=False, n=0):
    return ru(x * 100, n, sign) + "\u00a0%"


def day_name(ms, tz=0):
    d = dt.datetime.fromtimestamp(ms / 1000, dt.timezone.utc) + dt.timedelta(hours=tz)
    return f"{d.day}\u00a0{MONTHS[d.month - 1]}"


def coins(x):
    return f"{x:g}".replace(".", ",")


def signal_text(coin, c, n, share, tz):
    m, kind = SIZE[coin] * n, {"C": "колл", "P": "пут"}
    at = dt.datetime.fromtimestamp(c["exp"] / 1000, dt.timezone.utc) + dt.timedelta(hours=tz)
    lots = f"по {coins(m)} {coin}" + (f" ({n}\u00a0контр.)" if c["venue"] == "OKX" else "")
    out = [f"Продать «бабочку» до {day_name(c['exp'], tz)}, {c['venue']}, каждая нога {lots}:"]
    out += [f"• {'продать' if x['side'] < 0 else 'купить'} {kind[x['type']]} {ru(x['strike'])} по {ru(x['price'], 4)} {coin}"
            for x in c["legs"]]
    gain = c["credit"] - c["fee"]
    out += [f"Получаете {usd(c['credit'] * m)}, комиссия {usd(c['fee'] * m)}.",
            f"Больше всего можно заработать {usd(gain * m)}, потерять {usd(c['risk'] * m)} ({pct(share)} счёта).",
            f"В плюсе, если {day_name(c['exp'], tz)} в {at:%H:%M} {coin} будет между {ru(c['k'][1] - gain)} и {ru(c['k'][1] + gain)}.",
            f"Биржа заблокирует в залог около ${ru(c['deposit'] * m)}."]
    if c["least"]:
        out.append(f"OKX не ответила, цены с Deribit. Там сделка от {coins(c['least'])} {coin}.")
    thin = [ru(x["strike"]) for x in c["legs"] if x["depth"] is not None and x["depth"] < n]
    if thin:
        out.append(f"В стакане мало заявок на страйках {', '.join(thin)}.")
    return out


def totals(cfg, trades):
    done = [t for t in trades if "result" in t]
    return done, cfg["account_usd"] + sum(t["result"] for t in done)


def daily(cfg, st, now):
    """Один проход: рассчитать экспирации, проверить сигнал, открыть сделку на бумаге. Меняет st, возвращает (текст, есть ли новость, все ли данные получены)."""
    today, tz, news, whole, blocks = now // DAY, cfg["tz_hours"], False, True, []
    for tr in st["trades"]:
        if "result" in tr or tr["exp"] > now:
            continue
        try:
            tr["settle"] = settlement(tr)
        except NoData as e:
            whole = False
            blocks.append(f"<b>{tr['coin']}</b>: сделка до {day_name(tr['exp'], tz)} закончилась, но расчётной цены пока нет ({e}). Проверю завтра.")
            continue
        value = outcome(tr, tr["settle"])
        tr["result"], tr["share"], news = value * tr["size"] * tr["n"], value / tr["risk"], True
        blocks.append(f"<b>{tr['coin']}: сделка до {day_name(tr['exp'], tz)} закрыта, {usd(tr['result'], True)}</b>\n"
                      f"Цена экспирации {ru(tr['settle'])}, результат {pct(tr['share'], True)} от риска.")

    for coin in COINS:
        held = next((t for t in st["trades"] if t["coin"] == coin and "result" not in t), None)
        try:
            days = volatility(coin, now, st["dvol"])
            r = rank(days, today)
        except NoData as e:
            whole = False
            blocks.append(f"<b>{coin}</b>: нет индекса волатильности ({e}), сигнала сегодня не будет.")
            continue
        level = f"DVOL {ru(days[today], 1)}, выше, чем в {pct(r, n=1)} дней года (порог {pct(THRESHOLD)})."
        dear = r > THRESHOLD
        if not dear and not held:
            blocks.append(f"<b>{coin}</b>: сигнала нет. {level}")
            continue
        ch, why = None, None
        for name in ([held["venue"]] if held else list(CHAINS)):
            try:
                ch = CHAINS[name](coin)
                break
            except NoData as e:
                why = why or e
        whole = whole and ch is not None
        if held:
            value = mark(held, ch) if ch else None
            state = f"сейчас {usd(value * held['size'] * held['n'], True)}" if value is not None else "текущей цены нет"
            blocks.append(f"<b>{coin}</b>: открыта сделка до {day_name(held['exp'], tz)}, {state}. {level}")
            continue
        try:
            if not ch:
                raise why
            c = butterfly(ch, now)
        except NoData as e:
            later = next((d for d in range(1, 8) if ch and any(fits(x, today + d) for x in ch["exp"])), None)
            tail = f"Подходящий срок появится {WEEKDAYS[(today + later + 3) % 7]}." if later and "срока" in str(e) else f"Сделку не собрать: {e}."
            blocks.append(f"<b>{coin}</b>: волатильность дорогая. {level} {tail}")
            continue
        account = totals(cfg, st["trades"])[1]
        n = max(1, int(account * cfg["risk_pct"] / 100 / (c["risk"] * SIZE[coin])))
        share = c["risk"] * SIZE[coin] * n / account if account > 0 else 1
        st["trades"].append(dict(c, coin=coin, size=SIZE[coin], n=n, opened=now, dvol=days[today], rank=r))
        news = True
        blocks.append("\n".join([f"<b>{coin}: сигнал, волатильность дорогая</b>", level, *signal_text(coin, c, n, share, tz)]))

    done, account = totals(cfg, st["trades"])
    if done:
        wins = sum(t["result"] > 0 for t in done)
        blocks.append(f"Журнал: закрыто сделок {len(done)}, в плюсе {wins}, в среднем {pct(sum(t['share'] for t in done) / len(done), True)} от риска. "
                      f"Счёт на бумаге ${ru(cfg['account_usd'])} → ${ru(account)}.")
    return "\n\n".join([f"<b>Опционы на бумаге, {day_name(now, tz)}</b>", *blocks]), news, whole


# ---------- файлы и команды ----------

def load(name, default=None):
    try:
        with open(os.path.join(HOME, name), encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        if default is None:
            raise SystemExit(f"net fayla {name}: snachala setup")
        return default


def save(name, value):
    path = os.path.join(HOME, name)
    fd = os.open(path + ".new", os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(value, f, ensure_ascii=False, indent=1)
        f.flush()
        os.fsync(f.fileno())
    os.replace(path + ".new", path)


def send(cfg, text, loud=True):
    url = f"{TELEGRAM}/bot{cfg['telegram_token']}/sendMessage"
    body = {"chat_id": cfg["telegram_chat_id"], "disable_web_page_preview": True, "disable_notification": not loud}
    try:
        get(url, dict(body, text=text, parse_mode="HTML"))
    except NoData as e:
        if "HTTP 400" not in str(e):
            raise
        get(url, dict(body, text=re.sub(r"<[^>]+>", "", text)[:4000]))  # разметка не понравилась: лучше без неё, чем никак


def cmd_setup(path, tz=0):
    """Токен и chat_id из блока telegram файла погодного бота. Значения на экран не выводятся."""
    if os.path.exists(os.path.join(HOME, "config.json")):
        return print("CONFIG UZHE EST, NE TROGAYU")
    found, inside = {}, False
    with open(path, encoding="utf-8") as f:
        for line in f:
            if re.match(r"\s*(#|$)", line):
                continue
            if re.match(r"\S", line):
                inside = bool(re.match(r"telegram:", line))
            m = inside and re.match(r"""\s+(token|chat_id):\s*["']?([^"'#\s]+)""", line)
            if m:
                found[m[1]] = m[2]
    if set(found) != {"token", "chat_id"} or found["token"].startswith("YOUR_"):
        raise SystemExit("NE NASHEL TOKEN TELEGRAMA V " + path)
    save("config.json", {"telegram_token": found["token"], "telegram_chat_id": found["chat_id"],
                         "tz_hours": float(tz), "account_usd": 500, "risk_pct": 10})
    print("CONFIG OK")


def cmd_check(cfg, now, to_telegram):
    """Проверка источников и пробный расчёт. Журнал не меняется."""
    st, bad = load("state.json", {"trades": [], "dvol": {}}), 0
    for name, probe in (("DVOL", lambda: volatility("BTC", now, {})), ("OKX", lambda: okx_chain("BTC")),
                        ("DERIBIT", lambda: deribit_chain("BTC"))):
        try:
            probe()
            print(name, "OK")
        except NoData as e:
            bad += 1
            print(name, "NET:", ascii(str(e)))
    text, _, _ = daily(cfg, st, now)
    new = [t for t in st["trades"] if t["opened"] == now]
    print("SIGNAL:", ", ".join(f"{t['coin']} {t['venue']} {'/'.join(f'{k:g}' for k in t['k'])}" for t in new) or "net")
    if to_telegram:
        send(cfg, "Проверка скрипта, в журнал это не записано.\n\n" + text)
        print("TELEGRAM OK")
    return 1 if bad == 3 else 0


def cmd_run(cfg):
    st = load("state.json", {"trades": [], "dvol": {}})
    for attempt in range(1, ATTEMPTS + 1):
        fresh = json.loads(json.dumps(st))
        text, news, whole = daily(cfg, fresh, int(time.time() * 1000))
        if whole or attempt == ATTEMPTS:
            break
        print(f"NET DANNYH, POVTOR CHEREZ {RETRY // 60} MIN", flush=True)
        time.sleep(RETRY)
    st = fresh
    # Сначала журнал, потом Телеграм: сбой связи не должен терять сделку. Старое без новостей не досылаем.
    st["unsent"] = [x for x in st.get("unsent", []) if x[1]] + [[text, news]]
    save("state.json", st)
    while st["unsent"]:
        send(cfg, *st["unsent"][0])
        st["unsent"].pop(0)
        save("state.json", st)
    print("SENT, open", sum("result" not in t for t in st["trades"]), "closed", sum("result" in t for t in st["trades"]))


def cmd_stats(cfg):
    st = load("state.json", {"trades": [], "dvol": {}})
    for t in st["trades"]:
        date = lambda ms: dt.datetime.fromtimestamp(ms / 1000, dt.timezone.utc).strftime("%Y-%m-%d")
        m = t["size"] * t["n"]
        print(f"{date(t['opened'])} {t['coin']} do {date(t['exp'])} {'/'.join(f'{k:g}' for k in t['k'])} x{t['n']} {t['venue']}",
              f"credit {t['credit'] * m:.2f} max loss {t['risk'] * m:.2f}",
              f"-> {t['settle']:.0f} result {t['result']:+.2f} USD ({t['share']:+.0%} of risk)" if "result" in t else "OPEN")
    done, account = totals(cfg, st["trades"])
    if done:
        print(f"closed {len(done)}, wins {sum(t['result'] > 0 for t in done)}, mean {sum(t['share'] for t in done) / len(done):+.1%} of risk,",
              f"paper account {cfg['account_usd']} -> {account:.2f} USD")
    else:
        print("closed 0")


def main(argv):
    if not argv or argv[0] not in ("setup", "check", "run", "stats"):
        raise SystemExit(__doc__)
    owner = os.stat(HOME)
    if os.geteuid() == 0 and owner.st_uid:  # запустили от root: файлы должны остаться у владельца папки, иначе служба их не откроет
        os.setgroups([])
        os.setgid(owner.st_gid)
        os.setuid(owner.st_uid)
    if argv[0] == "setup":
        return cmd_setup(*argv[1:3])
    cfg, now = load("config.json"), int(time.time() * 1000)
    if argv[0] == "stats":
        return cmd_stats(cfg)
    if argv[0] == "check":
        return cmd_check(cfg, now, "--send" in argv)
    with open(os.path.join(HOME, "lock"), "w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)  # таймер и ручной запуск не мешают друг другу
        except OSError:
            raise SystemExit("UZHE ZAPUSCHEN, podozhdite")
        return cmd_run(cfg)


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except NoData as e:
        sys.exit("OSHIBKA: " + ascii(str(e)))
