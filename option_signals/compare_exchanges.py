#!/usr/bin/env python3
"""
Где дешевле одна и та же «бабочка» на 5-9 дней: Bybit, OKX или Deribit. Только читает открытые котировки,
ключей и config.json не нужно, ничего не записывает. Рядом должен лежать option_signals.py.

  python3 compare_exchanges.py

Издержки считаются в долях наибольшего убытка: spread - половина разницы между покупкой и продажей
по всем четырём опционам, fee - комиссия за открытие. Вывод латиницей, чтобы читался в PowerShell.
"""
import datetime as dt
import time

import option_signals as o

# Наименьшая сделка, в монетах
LEAST = {"Bybit": o.SIZE, "OKX": {"BTC": 0.01, "ETH": 0.1}, "Deribit": {"BTC": 0.1, "ETH": 1, "SOL": 10, "XRP": 1000}}


@o.source
def deribit(coin):
    """SOL и XRP на Deribit в долларах, поэтому цены переводим в доли монеты."""
    if coin in ("BTC", "ETH"):
        return o.deribit_chain(coin)
    index = o.deribit(f"get_index_price?index_name={coin.lower()}_usdc")["index_price"]
    book = {x["instrument_name"]: x for x in o.deribit("get_book_summary_by_currency?currency=USDC&kind=option")}
    share, out = lambda x: x and x / index, {}
    for i in o.deribit("get_instruments?currency=USDC&kind=option&expired=false"):
        b = book.get(i["instrument_name"])
        if b and i["instrument_name"].startswith(coin + "_"):
            e = out.setdefault(i["expiration_timestamp"], {"fwd": b["underlying_price"], "legs": {}})
            e["legs"][i["strike"], i["option_type"][0].upper()] = {
                "bid": share(o.num(b["bid_price"])), "ask": share(o.num(b["ask_price"])), "iv": o.num((b["mark_iv"] or 0) / 100),
                "mark": share(b["mark_price"]), "bid_n": None, "ask_n": None}
    return {"venue": "Deribit", "coin": coin, "index": index, "exp": out}


SOURCES = {"Bybit": o.bybit_chain, "OKX": o.okx_chain, "Deribit": deribit}
date = lambda ms: dt.datetime.fromtimestamp(ms / 1000, dt.timezone.utc).strftime("%Y-%m-%d")


def row(coin, ch, now):
    c, least = o.butterfly(ch, now), LEAST[ch["venue"]][coin]
    spread, fee = c["spread"] / c["risk"], c["fee"] / c["risk"]
    return (f"{coin} {ch['venue']:7s} {date(c['exp'])} {'/'.join(f'{k:g}' for k in c['k']):18s} IV {c['iv']:4.0%} "
            f"spread {spread:5.1%} fee {fee:4.1%} total {spread + fee:5.1%} | min {least:g} {coin}: "
            f"get ${c['credit'] * least:.2f} max loss ${c['risk'] * least:.2f}")


def quotes(ch, now):
    """Котировки ближайшего подходящего срока: видно, почему бабочка не собралась."""
    good = [e for e in ch["exp"] if o.fits(e, now // o.DAY)]
    if not good:
        return
    exp = min(good, key=lambda e: abs(e // o.DAY - now // o.DAY - o.TARGET_DAYS))
    legs, money = ch["exp"][exp]["legs"], lambda x: f"{x * ch['index']:.6g}" if x else "-"
    print(f"    {date(exp)}, cena {ch['exp'][exp]['fwd']:.6g}, strike: call pokupka/prodazha, put pokupka/prodazha")
    for k in sorted({k for k, _ in legs}):
        both = [legs.get((k, c)) or {"bid": None, "ask": None} for c in "CP"]
        print(f"    {k:g}: " + ", ".join(f"{money(q['bid'])}/{money(q['ask'])}" for q in both))


@o.source
def facts(coin, now):
    """То, что скрипт сигналов принимает на веру: наименьшая сделка и расчётная цена Bybit. Рядом та же пятница на Deribit."""
    day = (now - 8 * 3_600_000) // o.DAY
    tr = {"coin": coin, "exp": (day - (day + 6) % 7) * o.DAY + 8 * 3_600_000}
    least = o.bybit(f"instruments-info?category=option&baseCoin={coin}&limit=1")[0]["lotSizeFilter"]["minOrderQty"]
    return f"{coin} min {least} (v skripte {o.SIZE[coin]:g}), raschet {date(tr['exp'])}: Bybit {o.bybit_settlement(tr):.6g}, Deribit {o.deribit_settlement(tr):.6g}"


def main():
    o.MAX_SPREAD = 9  # здесь интересны и широкие
    now, silent = int(time.time() * 1000), set()
    for coin in o.SIZE:
        for venue in SOURCES:
            if coin not in LEAST[venue] or venue in silent:
                continue
            try:
                ch = SOURCES[venue](coin)
            except o.NoData as e:
                print(f"{coin} {venue:7s} NET: {o.latin(e)}")
                if "HTTP" in str(e) or "Error" in str(e):  # биржа не отвечает: остальные монеты не спрашиваем
                    silent.add(venue)
                continue
            try:
                print(row(coin, ch, now))
            except o.NoData as e:
                print(f"{coin} {venue:7s} NET: {o.latin(e)}")
                quotes(ch, now)
    for coin in o.SIZE if "Bybit" not in silent else ():
        try:
            print(facts(coin, now))
        except o.NoData as e:
            print(f"{coin} NET: {o.latin(e)}")
    print("GOTOVO")


if __name__ == "__main__":
    main()
