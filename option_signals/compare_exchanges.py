#!/usr/bin/env python3
"""
Где дешевле одна и та же «бабочка» на 5-9 дней: Bybit, OKX или Deribit. Только читает открытые котировки,
ключей и config.json не нужно, ничего не записывает. Рядом должен лежать option_signals.py.

  python3 compare_exchanges.py

Издержки считаются в долях наибольшего убытка: spread - половина разницы между покупкой и продажей
по всем четырём опционам, fee - комиссия за открытие. Вывод латиницей, чтобы читался в PowerShell.
"""
import datetime as dt
import os
import time

import option_signals as o

BYBIT = os.environ.get("BYBIT_API", "https://api.bybit.com") + "/v5/market/"
COINS = ("BTC", "ETH", "SOL", "XRP")
# Наименьшая сделка, в монетах
LEAST = {"Bybit": {"BTC": 0.01, "ETH": 0.1, "SOL": 1, "XRP": 10}, "OKX": {"BTC": 0.01, "ETH": 0.1, "SOL": 0.1},
         "Deribit": {"BTC": 0.1, "ETH": 1, "SOL": 10, "XRP": 1000}}
LATIN = dict(zip("абвгдеёжзийклмнопрстуфхцчшщъыьэюя",
                 "a,b,v,g,d,e,e,zh,z,i,j,k,l,m,n,o,p,r,s,t,u,f,h,c,ch,sh,sch,,y,,e,yu,ya".split(",")))


def latin(text):
    return "".join(LATIN.get(c.lower(), c) for c in str(text)).encode("ascii", "replace").decode()


def leg(bid, ask, iv, index):
    """Цены линейных опционов (в USDT и USDC) переводим в доли монеты: так считает option_signals.butterfly."""
    bid, ask = o.num(bid), o.num(ask)
    return {"bid": bid and bid / index, "ask": ask and ask / index, "iv": o.num(iv), "bid_n": None, "ask_n": None}


@o.source
def bybit(coin):
    r = o.get(f"{BYBIT}tickers?category=option&baseCoin={coin}")
    rows = (r.get("result") or {}).get("list")
    if r.get("retCode") != 0 or not rows:
        raise o.NoData(f"api.bybit.com: код {r.get('retCode')}, данных нет")
    out = {}
    for t in rows:
        # BTC-8JAN27-48000-C-USDT, а без последней части расчёт в USDC
        name, day, strike, kind, *money = t["symbol"].split("-")
        exp = int(dt.datetime.strptime(day + " 08+0000", "%d%b%y %H%z").timestamp() * 1000)
        index = o.num(t["indexPrice"])
        if not index:
            continue
        ch = out.setdefault("Bybit " + (money[0] if money else "USDC"), {"venue": "Bybit", "index": index, "exp": {}})
        e = ch["exp"].setdefault(exp, {"fwd": float(t["underlyingPrice"]), "legs": {}})
        e["legs"][float(strike), kind] = leg(t["bid1Price"], t["ask1Price"], t["markIv"], index)
    return out


@o.source
def okx(coin):
    if coin in o.SIZE:
        return {"OKX": o.okx_chain(coin)}
    family = f"{coin}-USD_UM"
    index = float(o.okx(f"market/index-tickers?instId={coin}-USD")[0]["idxPx"])
    quotes = {x["instId"]: x for x in o.okx(f"market/tickers?instType=OPTION&instFamily={family}")}
    out = {}
    for v in o.okx(f"public/opt-summary?instFamily={family}"):
        t = quotes.get(v["instId"])
        if t:
            day, strike, kind = v["instId"].split("-")[-3:]
            exp = int(dt.datetime.strptime(day + " 08+0000", "%y%m%d %H%z").timestamp() * 1000)
            e = out.setdefault(exp, {"fwd": float(v["fwdPx"]), "legs": {}})
            e["legs"][float(strike), kind] = leg(t["bidPx"], t["askPx"], v["markVol"], index)
    return {"OKX": {"venue": "OKX", "index": index, "exp": out}}


@o.source
def deribit(coin):
    if coin in o.SIZE:
        return {"Deribit": o.deribit_chain(coin)}
    index = o.deribit(f"get_index_price?index_name={coin.lower()}_usdc")["index_price"]
    book = {x["instrument_name"]: x for x in o.deribit("get_book_summary_by_currency?currency=USDC&kind=option")}
    out = {}
    for i in o.deribit("get_instruments?currency=USDC&kind=option&expired=false"):
        b = book.get(i["instrument_name"])
        if b and i["instrument_name"].startswith(coin + "_"):
            e = out.setdefault(i["expiration_timestamp"], {"fwd": b["underlying_price"], "legs": {}})
            e["legs"][i["strike"], i["option_type"][0].upper()] = leg(b["bid_price"], b["ask_price"], (b["mark_iv"] or 0) / 100, index)
    return {"Deribit": {"venue": "Deribit", "index": index, "exp": out}}


SOURCES = {"Bybit": bybit, "OKX": okx, "Deribit": deribit}


def row(name, coin, ch, now):
    c = o.butterfly(ch, now)
    legs, middle = ch["exp"][c["exp"]]["legs"], 0
    for x in c["legs"]:
        q = legs[x["strike"], x["type"]]
        middle -= x["side"] * ((q["bid"] or 0) + (q["ask"] or q["bid"])) / 2 * ch["index"]
    spread, fee = (middle - c["credit"]) / c["risk"], c["fee"] / c["risk"]
    day = dt.datetime.fromtimestamp(c["exp"] / 1000, dt.timezone.utc).strftime("%Y-%m-%d")
    least = LEAST[ch["venue"]][coin]
    return (f"{coin} {name:13s} {day} {'/'.join(f'{k:g}' for k in c['k']):18s} IV {c['iv']:4.0%} "
            f"spread {spread:5.1%} fee {fee:4.1%} total {spread + fee:5.1%} | min {least:g} {coin}: "
            f"get ${c['credit'] * least:.2f} max loss ${c['risk'] * least:.2f}")


def main():
    o.FEES["Bybit"] = (0.0003, 0.07, 0.00015, 0.125)
    o.MAX_SPREAD = 9  # здесь интересны и широкие
    now, silent = int(time.time() * 1000), set()
    for coin in COINS:
        for venue in SOURCES:
            if coin not in LEAST[venue] or venue in silent:
                continue
            try:
                chains = SOURCES[venue](coin)
            except o.NoData as e:
                print(f"{coin} {venue:13s} NET: {latin(e)}")
                if "HTTP" in str(e) or "Error" in str(e):  # биржа не отвечает: остальные монеты не спрашиваем
                    silent.add(venue)
                continue
            for name, ch in sorted(chains.items()):
                try:
                    print(row(name, coin, ch, now))
                except o.NoData as e:
                    print(f"{coin} {name:13s} opcionov {sum(len(x['legs']) for x in ch['exp'].values())}, srokov {len(ch['exp'])}: {latin(e)}")
    print("GOTOVO")


if __name__ == "__main__":
    main()
