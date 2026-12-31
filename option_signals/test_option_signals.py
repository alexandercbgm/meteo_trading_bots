"""Тесты без сети: python3 -m unittest option_signals/test_option_signals.py"""
import contextlib
import io
import json
import math
import os
import re
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import compare_exchanges as cmp
import option_signals as o

DAY = o.DAY
FRIDAY = 20826 * DAY + 9 * 3_600_000 + 1_800_000  # пятница, 09:30 UTC
TOKEN = "123456:SECRET-token"


class Exchange:
    """Подставные биржи и Телеграм: отвечает на те же адреса, что зовёт скрипт."""

    def __init__(self):
        self.now, self.dvol = FRIDAY, {"BTC": 60.0, "ETH": 40.0}
        self.price, self.step = {"BTC": 50000.0, "ETH": 2000.0, "SOL": 60.0, "XRP": 0.75}, {"BTC": 1000, "ETH": 50, "SOL": 2, "XRP": 0.05}
        self.off, self.sent, self.spread, self.settle, self.off_html = set(), [], 0.01, {}, False
        self.junk = lambda venue, coin, e, k, c, b, a: (b, a)  # испортить котировку

    def expiries(self):
        day = self.now // DAY
        friday = day + (4 - (day + 3) % 7) % 7
        return [e for e in ((friday + 7 * w) * DAY + 8 * 3_600_000 for w in range(3)) if e > self.now]

    def legs(self, coin, venue=""):
        s, step = self.price[coin], self.step[coin]
        for e in self.expiries():
            w = 0.6 * math.sqrt((e - self.now) / DAY / 365)
            for i in range(-12, 13):
                k = round((round(s / step) + i) * step, 2)
                d = math.log(s / k) / w + w / 2
                n = lambda x: 0.5 * (1 + math.erf(x / math.sqrt(2)))
                for c, p in (("C", n(d) - k / s * n(d - w)), ("P", k / s * n(w - d) - n(-d))):
                    yield e, k, c, *self.junk(venue, coin, e, k, c, max(p * (1 - self.spread), 1e-5), p * (1 + self.spread))

    def get(self, url, data=None, tries=3):
        for word in self.off:
            if word in url:
                raise o.NoData("host: HTTP 503")
        if "sendMessage" in url:
            assert TOKEN in url
            if self.off_html and data.get("parse_mode"):
                raise o.NoData("host: HTTP 400")
            self.sent.append(data)
            return {"ok": True}
        coin = re.search(r"(?:currency|baseCoin|index_name|instFamily|instId)=(BTC|ETH|SOL|XRP)", url, re.I)[1].upper()
        q = lambda x: {"result": x}
        d = lambda x: {"code": "0", "data": x}
        if "bybit.com/v5/market/" in url:
            y = lambda x: {"retCode": 0, "result": {"category": "option", "list": x}}
            assert "category=option" in url
            if "new-delivery-price" in url:
                return y([{"deliveryPrice": str(p), "deliveryTime": str(e)} for (c, e), p in self.settle.items() if c == coin])
            if "instruments-info" in url:
                return y([{"symbol": "x", "lotSizeFilter": {"minOrderQty": str(o.SIZE[coin]), "qtyStep": str(o.SIZE[coin])}}])
            return y(self.bybit_tickers(coin))
        if "get_volatility_index_data" in url:
            t = self.now // DAY
            return q({"data": [[(t - i) * DAY, 50 - 0.01 * i if i else self.dvol[coin], 0, 0, 0] for i in range(400, -1, -1)]})
        if "dvol_usdc" in url:
            return q({"index_price": self.dvol[coin]})
        if "get_index_price" in url:
            return q({"index_price": self.price[coin]})
        if "get_delivery_prices" in url:
            assert ("_usdc" in url) == (coin in ("SOL", "XRP"))
            return q({"data": [{"date": o.dt.datetime.fromtimestamp(e / 1000, o.dt.timezone.utc).strftime("%Y-%m-%d"), "delivery_price": p}
                               for (c, e), p in self.settle.items() if c == coin]})
        if "delivery-exercise-history" in url:
            past = [e for c, e in self.settle if c == coin and e < int(re.search(r"after=(\d+)", url)[1])]  # как OKX: последняя до этого времени
            return d([{"ts": str(max(past)), "details": [{"px": str(self.settle[coin, max(past)])}]}] if past else [])
        name = lambda e, k, c: f"{coin}-{e}-{k}-{c}"
        if "index-tickers" in url:
            return d([{"idxPx": str(self.price[coin])}])
        if "okx.com" in url:
            legs = list(self.legs(coin, "OKX"))
            if "market/tickers" in url:
                return d([{"instId": name(e, k, c), "bidPx": f"{b}", "askPx": f"{a}", "bidSz": "50", "askSz": "50"} for e, k, c, b, a in legs])
            if "opt-summary" in url:
                return d([{"instId": name(e, k, c), "markVol": "0.6", "fwdPx": str(self.price[coin])} for e, k, c, b, a in legs])
            return d([{"instId": name(e, k, c), "expTime": str(e), "stk": str(k), "optType": c, "state": "live", "ctMult": str(o.SIZE[coin]), "ctVal": "1"}
                      for e, k, c, b, a in legs])
        legs = list(self.legs(coin, "Deribit"))
        if "get_book_summary" in url:
            return q([{"instrument_name": name(e, k, c), "bid_price": b, "ask_price": a, "mark_price": (a + b) / 2, "mark_iv": 60,
                       "underlying_price": self.price[coin]} for e, k, c, b, a in legs])
        if "get_instruments" in url:
            return q([{"instrument_name": name(e, k, c), "expiration_timestamp": e, "strike": float(k), "option_type": {"C": "call", "P": "put"}[c],
                       "min_trade_amount": 0.1 if coin == "BTC" else 1} for e, k, c, b, a in legs])
        raise AssertionError(url)

    def bybit_tickers(self, coin):
        """По образцу из документации: цены строками в долларах, у опционов с расчётом в USDT хвост -USDT."""
        s, out = self.price[coin], []
        for e, k, c, b, a in self.legs(coin, "Bybit"):
            day = o.dt.datetime.fromtimestamp(e / 1000, o.dt.timezone.utc).strftime("%d%b%y").lstrip("0").upper()
            out.append({"symbol": f"{coin}-{day}-{k:g}-{c}-USDT", "bid1Price": f"{b * s:.8f}" if b > 1e-5 else "0", "bid1Size": f"{50 * o.SIZE[coin]:g}",
                        "ask1Price": f"{a * s:.8f}", "ask1Size": f"{50 * o.SIZE[coin]:g}", "indexPrice": str(s), "underlyingPrice": str(s),
                        "markPrice": f"{(a + b) / 2 * s:.8f}", "markIv": "0.6"})
        return out


class Signals(unittest.TestCase):
    def setUp(self):
        self.x = Exchange()
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.pauses = []
        for p in (mock.patch.object(o, "HOME", self.dir.name), mock.patch.object(o, "get", self.x.get),
                  mock.patch.object(o.time, "time", lambda: self.x.now / 1000), mock.patch.object(o.time, "sleep", self.pauses.append)):
            p.start()
            self.addCleanup(p.stop)
        o.save("config.json", {"telegram_token": TOKEN, "telegram_chat_id": "1", "tz_hours": 3, "account_usd": 500})

    def run_script(self, *args):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            o.main(list(args) or ["run"])
        out.getvalue().encode("ascii")  # вывод читают через ssh в PowerShell
        return out.getvalue()

    def state(self):
        return o.load("state.json")

    def test_signal_opens_one_paper_trade(self):
        self.run_script()
        (t,), text = self.state()["trades"], self.x.sent[0]["text"]
        self.assertEqual((t["coin"], t["venue"], t["exp"] // DAY - FRIDAY // DAY), ("BTC", "Bybit", 7))
        self.assertEqual(t["k"], [42000, 50000, 58000])  # ожидаемое движение 8,3 %, крылья около 2 * 4136 $
        self.assertAlmostEqual(t["risk"], max(t["k"][2] - 50000, 50000 - t["k"][0]) - t["credit"] + t["fee"])
        self.assertFalse(self.x.sent[0]["disable_notification"])
        for part in ("BTC: сигнал", "продать колл 50\u00a0000 по 1633,04 USDT", "купить пут 42\u00a0000", "по 0,01 BTC", "ETH, SOL, XRP: сигнала нет", "в 11:00", "в залог около $101."):
            self.assertIn(part, text)
        self.assertNotIn("В стакане мало", text)
        self.assertLess(text.index("купить пут"), text.index("продать колл"))
        self.x.now += 3_600_000
        self.run_script()
        self.assertEqual(len(self.state()["trades"]), 1)
        self.assertIn("открыта сделка", self.x.sent[1]["text"])
        self.assertTrue(self.x.sent[1]["disable_notification"])

    def test_expiry_is_settled_and_next_trade_opened(self):
        self.run_script()
        t = self.state()["trades"][0]
        self.x.now += 7 * DAY
        self.x.settle["BTC", t["exp"]] = 51000.0
        self.run_script()
        first, second = self.state()["trades"]
        by_hand = t["credit"] - t["fee"] - 1000 - 0.0002 * 51000
        self.assertAlmostEqual(first["result"], by_hand * 0.01)
        self.assertAlmostEqual(first["share"], by_hand / t["risk"])
        self.assertNotIn("result", second)
        self.assertIn("закрыта, +$", self.x.sent[1]["text"])
        self.assertIn("закрыто сделок 1", self.x.sent[1]["text"])
        self.assertIn("closed 1, wins 1", self.run_script("stats"))

    def test_loss_is_limited_by_wings(self):
        self.run_script()
        t = self.state()["trades"][0]
        for price in (1000.0, 500000.0):
            self.assertGreater(o.outcome(t, price), -t["risk"] - 3 * 0.0002 * price)
            self.assertLess(o.outcome(t, price), -t["risk"] * 0.6)

    def test_rank_counts_cheaper_days_of_the_year(self):
        days = {i: float(i) for i in range(400)}
        days[400] = 1e9
        self.assertEqual(o.rank(days, 400), 1.0)
        days[400] = 35 + 100.0  # в окне 35...399 дешевле ровно 100 дней
        self.assertEqual(o.rank(days, 400), 100 / 365)
        with self.assertRaises(o.NoData):
            o.rank({i: 1.0 for i in range(150)}, 149)

    def test_threshold_itself_is_not_a_signal(self):
        with mock.patch.object(o, "rank", lambda *a: o.THRESHOLD):
            self.run_script()
        self.assertEqual(self.state()["trades"], [])

    def test_four_coins_share_the_risk(self):
        self.x.dvol["ETH"] = 60.0
        o.save("config.json", dict(o.load("config.json"), account_usd=1000))
        self.run_script()
        trades = {t["coin"]: t for t in self.state()["trades"]}
        self.assertEqual(sorted(trades), ["BTC", "ETH", "SOL", "XRP"])
        for coin, t in trades.items():
            self.assertEqual(t["n"], int(1000 * 0.20 / 4 / (t["risk"] * o.SIZE[coin])), coin)  # на монету четверть общего риска
        self.assertGreater(trades["XRP"]["n"], 10)
        self.assertEqual(trades["XRP"]["k"], [0.65, 0.75, 0.85])
        text = self.x.sent[0]["text"]
        for part in ("продать пут 0,75 по 0,0244957 USDT", "XRP будет между 0,7045 и 0,7955", "SOL будет между 56,21 и 63,79", "каждая нога по 8 SOL"):
            self.assertIn(part, text)
        o.save("config.json", dict(o.load("config.json"), total_risk_pct=40))
        os.remove(os.path.join(self.dir.name, "state.json"))
        self.run_script()
        self.assertEqual(self.state()["trades"][1]["n"], int(1000 * 0.40 / 4 / trades["SOL"]["risk"]))

    def test_small_account_never_exceeds_the_total_risk(self):
        """$500: после ETH, SOL и XRP на BTC места уже нет. $30: влезает только дешёвый XRP."""
        self.x.dvol["ETH"] = 60.0
        for account, coins, text in ((500, ["ETH", "SOL", "XRP"], "BTC</b>: сделку пропускаю. Даже наименьшая рискует $48,6, а до предела 20\u00a0% счёта на все сделки осталось $28,3."),
                                     (30, ["XRP"], "SOL</b>: сделку пропускаю. Даже наименьшая рискует $6,2")):
            o.save("config.json", dict(o.load("config.json"), account_usd=account))
            self.run_script()
            trades = self.state()["trades"]
            self.assertEqual([t["coin"] for t in trades], coins)
            self.assertLessEqual(sum(t["risk"] * t["size"] * t["n"] for t in trades), account * 0.2)
            self.assertIn(text, self.x.sent[-1]["text"])
            os.remove(os.path.join(self.dir.name, "state.json"))
        o.save("config.json", dict(o.load("config.json"), account_usd=0))
        self.run_script()
        self.assertEqual(self.state()["trades"], [])

    def test_next_exchange_when_the_first_is_down(self):
        self.x.off = {"bybit.com"}
        self.run_script()
        t = self.state()["trades"][0]
        self.assertEqual((t["venue"], t["size"]), ("OKX", 0.01))
        self.assertIn("Цены с OKX, потому что Bybit: host: HTTP 503.", self.x.sent[0]["text"])
        self.assertIn("продать колл 50\u00a0000 по 0,0327 BTC", self.x.sent[0]["text"])
        self.assertIn("в залог около $151.", self.x.sent[0]["text"])  # у Bybit доля меньше
        os.remove(os.path.join(self.dir.name, "state.json"))
        self.x.off = {"bybit.com", "okx.com"}
        self.run_script()
        t = self.state()["trades"][0]
        self.assertEqual((t["venue"], t["size"]), ("Deribit", 0.01))
        self.assertIn("Цены с Deribit, потому что Bybit, OKX: host: HTTP 503. Там сделка от 0,1 BTC.", self.x.sent[1]["text"])
        self.assertEqual(self.pauses, [])

    def test_coin_without_other_exchanges_waits_for_bybit(self):
        self.x.dvol["ETH"], self.x.off = 60.0, {"bybit.com"}
        self.run_script()
        self.assertEqual([t["coin"] for t in self.state()["trades"]], ["ETH", "BTC"])
        self.assertIn("<b>SOL</b>: сделку не собрать. Bybit: host: HTTP 503.", self.x.sent[0]["text"])
        self.assertEqual(self.pauses, [o.RETRY] * (o.ATTEMPTS - 1))

    def test_junk_quotes_are_passed_over(self):
        """Чужая заявка по 1 центу у денег и крыло втридорога: берём соседние страйки, где цены настоящие."""
        def junk(venue, coin, e, k, c, b, a):
            if (venue, coin) == ("Bybit", "SOL") and (k, c) == (60, "C"):
                return 0.01 / 60, a
            if (venue, coin) == ("Bybit", "SOL") and (k, c) == (72, "C"):
                return b, 20 / 60
            return b, a
        self.x.price["SOL"], self.x.dvol["ETH"], self.x.junk = 60.2, 60.0, junk
        self.run_script()
        t = next(t for t in self.state()["trades"] if t["coin"] == "SOL")
        self.assertEqual(t["k"], [54, 62, 70])  # без помех было бы 50/60/70
        self.x.junk = lambda venue, coin, e, k, c, b, a: (0, 0.1 / 60) if (venue, coin, k, c) == ("Bybit", "SOL", 60, "P") else (b, a)
        self.assertEqual(o.butterfly(o.bybit_chain("SOL"), self.x.now)["k"], [52, 62, 72])  # покупателей нет: продать нельзя
        self.assertLess(t["spread"] / t["risk"], 0.02)

    def test_series_are_not_mixed(self):
        """Расчёт в USDT и в USDC - разные опционы: берём ту серию, где котировок больше, целиком."""
        rows = self.x.bybit_tickers
        price = {r["symbol"]: float(r["bid1Price"]) for r in rows("BTC")}
        for order in (1, -1):
            def two(coin):
                good = rows(coin)
                return (good + [dict(r, symbol=r["symbol"].replace("-USDT", ""), bid1Price="0") for r in good])[::order]
            with mock.patch.object(self.x, "bybit_tickers", two):
                c = o.butterfly(o.bybit_chain("BTC"), self.x.now)
            self.assertAlmostEqual(c["legs"][2]["price"] * 50000, price["BTC-15JAN27-50000-C-USDT"])

    def test_open_trade_is_valued_by_the_exchange_mark(self):
        self.run_script()
        t = self.state()["trades"][0]
        rows = self.x.bybit_tickers
        self.x.bybit_tickers = lambda coin: [dict(r, bid1Price="0", ask1Price="9999") for r in rows(coin)]  # заявок почти нет
        value = o.mark(t, o.bybit_chain("BTC"))
        self.assertAlmostEqual(value, -t["fee"] - t["spread"], places=4)

    def test_worst_case_message_fits_telegram(self):
        self.x.dvol["ETH"] = 60.0
        o.save("config.json", dict(o.load("config.json"), account_usd=5000))
        self.run_script()
        self.x.now += 7 * DAY
        for t in self.state()["trades"]:
            self.x.settle[t["coin"], t["exp"]] = t["k"][0] * 0.9
        rows = self.x.bybit_tickers
        self.x.bybit_tickers = lambda coin: [dict(r, bid1Size="0.0001", ask1Size="0.0001") for r in rows(coin)]
        self.run_script()
        self.assertEqual(sum("result" in t for t in self.state()["trades"]), 4)
        self.assertIn("В стакане мало заявок", self.x.sent[1]["text"])
        self.assertLess(len(self.x.sent[1]["text"]), 3500)  # предел Телеграма 4096

    def test_settlement_missing_uses_another_exchange(self):
        self.x.dvol["ETH"] = 60.0
        self.run_script()
        self.x.now += 7 * DAY
        for t in self.state()["trades"]:
            self.x.settle[t["coin"], t["exp"]] = t["k"][1]
        self.x.off = {"new-delivery-price"}
        self.run_script()
        self.assertEqual([t.get("settle") for t in self.state()["trades"][:3]], [2000.0, 60.0, 0.75])

    def test_trade_opened_on_okx_is_settled_there(self):
        self.x.off = {"bybit.com"}
        self.run_script()
        t = self.state()["trades"][0]
        self.x.now += 7 * DAY
        self.x.settle["BTC", t["exp"]] = 50000.0
        self.x.off = {"new-delivery-price", "get_delivery_prices"}
        self.run_script()
        self.assertEqual((t["venue"], self.state()["trades"][0]["settle"]), ("OKX", 50000.0))

    def test_previous_expiry_price_is_not_used(self):
        for venue, off in (("Bybit", set()), ("OKX", {"bybit.com"}), ("Deribit", {"bybit.com", "okx.com"})):
            self.x.now, self.x.off, self.x.settle = FRIDAY, off, {}
            self.run_script()
            t = self.state()["trades"][0]
            self.assertEqual(t["venue"], venue)
            self.x.now, self.x.off = self.x.now + 7 * DAY, set()
            self.x.settle["BTC", t["exp"] - 7 * DAY] = 12345.0  # расчёт этой недели биржа ещё не выложила
            self.run_script()
            self.assertNotIn("result", self.state()["trades"][0])
            self.assertIn("расчётной цены пока нет", self.x.sent[-1]["text"])
            os.remove(os.path.join(self.dir.name, "state.json"))

    def test_dvol_history_switched_off(self):
        self.x.dvol["BTC"] = 30.0
        self.run_script()
        self.x.now, self.x.dvol["BTC"], self.x.off = self.x.now + DAY, 60.0, {"get_volatility_index_data"}
        self.run_script()
        t = self.state()["trades"][0]
        self.assertEqual((t["coin"], t["dvol"], round(t["rank"], 2)), ("BTC", 60.0, 1.0))

    def test_everything_down_keeps_trade_and_retries(self):
        self.run_script()
        before = self.state()["trades"]
        self.x.now += 7 * DAY
        self.x.off = {"okx.com", "deribit.com"}
        self.run_script()
        self.assertEqual(self.state()["trades"], before)
        self.assertEqual(self.pauses, [o.RETRY] * (o.ATTEMPTS - 1))
        self.assertIn("расчётной цены пока нет", self.x.sent[-1]["text"])
        self.assertEqual(len(self.x.sent), 2)

    def test_telegram_down_does_not_lose_trade_or_message(self):
        self.x.off = {"sendMessage"}
        with self.assertRaises(o.NoData) as e:
            self.run_script()
        self.assertNotIn(TOKEN, str(e.exception))
        self.assertEqual(len(self.state()["trades"]), 1)
        self.x.off, self.x.now = set(), self.x.now + DAY
        self.run_script()
        self.assertEqual([("BTC: сигнал" in m["text"]) for m in self.x.sent], [True, False])
        self.assertEqual(self.state()["unsent"], [])

    def test_old_message_without_news_is_not_resent(self):
        self.x.dvol["BTC"], self.x.off = 30.0, {"sendMessage"}
        with self.assertRaises(o.NoData):
            self.run_script()
        self.x.off, self.x.now = set(), self.x.now + DAY
        self.run_script()
        self.assertEqual(len(self.x.sent), 1)

    def test_sparse_grid_keeps_wings_level(self):
        legs = self.x.legs
        self.x.legs = lambda coin, venue="": (x for x in legs(coin, venue) if x[1] <= 55000 or x[1] % 4000 == 0)  # сверху только 56000 и 60000
        self.run_script()
        self.assertEqual(self.state()["trades"][0]["k"], [40000, 50000, 60000])

    def test_bad_markup_is_sent_plain(self):
        self.x.off_html = True
        self.run_script()
        self.assertNotIn("<b>", self.x.sent[0]["text"])
        self.assertIn("BTC: сигнал", self.x.sent[0]["text"])

    def test_no_suitable_expiry_names_the_day(self):
        self.x.now += 3 * DAY  # понедельник: пятницы через 4 и 11 дней
        self.run_script()
        self.assertEqual(self.state()["trades"], [])
        self.assertIn("Bybit, OKX, Deribit: нет срока 5-9 дней, подходящий появится в среду.", self.x.sent[0]["text"])

    def test_wide_spread_is_skipped(self):
        for wide, text in ((0.08, "спред съедает 5% риска"), (0.12, "у денег нет нормальных котировок")):
            self.x.spread = wide
            self.run_script()
            self.assertEqual(self.state()["trades"], [])
            self.assertIn("Bybit, OKX, Deribit: " + text, self.x.sent[-1]["text"])

    def test_strange_answer_is_not_a_crash(self):
        good = self.x.get
        strange = {"okx.com": {"code": "0", "data": [{}]}, "bybit.com": {"retCode": 0, "result": {"list": [{"symbol": "BTC"}]}}}
        with mock.patch.object(o, "get", lambda url, *a: next((v for k, v in strange.items() if k in url), None) or good(url, *a)):
            self.run_script()
        self.assertEqual(self.state()["trades"][0]["venue"], "Deribit")
        for answer in ({"retCode": 10001, "result": {}}, {"retCode": 0, "result": {"list": []}}, {}):
            with mock.patch.object(o, "get", lambda *a: answer), self.assertRaises(o.NoData):
                o.bybit_chain("BTC")

    def test_compare_shows_cost_and_reasons(self):
        rows = self.x.bybit_tickers
        self.x.bybit_tickers = lambda coin: [dict(r, bid1Price="0") for r in rows(coin)] if coin == "SOL" else rows(coin)
        out = io.StringIO()
        sources = dict(cmp.SOURCES, Deribit=mock.Mock(side_effect=o.NoData("www.deribit.com: HTTP 503")))
        with mock.patch.object(cmp, "SOURCES", sources), mock.patch.object(o, "MAX_SPREAD", 9), contextlib.redirect_stdout(out):
            cmp.main()
        out.getvalue().encode("ascii")
        text = out.getvalue()
        line = {tuple(x.split()[:2]): x for x in text.splitlines() if x[0] != " "}
        self.assertEqual(line["BTC", "Bybit"][11:], line["BTC", "OKX"][11:])
        self.assertIn("42000/50000/58000", line["BTC", "Bybit"])
        self.assertIn("min 10 XRP", line["XRP", "Bybit"])
        self.assertEqual(sources["Deribit"].call_count, 1)  # не отвечает: по остальным монетам не спрашиваем
        self.assertIn("SOL Bybit   NET: u deneg net normalnyh kotirovok", text)
        self.assertIn("    60: -/1.99924, -/1.99924", text)  # котировки, по которым видно причину
        self.x.settle["XRP", FRIDAY // DAY * DAY + 8 * 3_600_000] = 0.7512
        self.assertEqual(cmp.facts("XRP", self.x.now), "XRP min 10 (v skripte 10), raschet 2027-01-08: Bybit 0.7512, Deribit 0.7512")

    def test_check_changes_nothing(self):
        out = self.run_script("check", "--send")
        self.assertIn("SIGNAL: BTC\n", out)
        for part in ("BYBIT OK", "BTC Bybit 42000/50000/58000 cost 1.4% of risk", "XRP Bybit 0.65/0.75/0.85"):
            self.assertIn(part, out)
        self.assertFalse(os.path.exists(os.path.join(self.dir.name, "state.json")))
        self.assertTrue(self.x.sent[0]["text"].startswith("Проверка скрипта"))

    def test_setup_reads_token_and_hides_it(self):
        os.remove(os.path.join(self.dir.name, "config.json"))
        path = os.path.join(self.dir.name, "config.yaml")
        with open(path, "w", encoding="utf-8", newline="") as f:
            f.write('other:\r\n  token: "WRONG"\r\ntelegram:\r\n# заметка\r\n  token: "' + TOKEN + '"  # бот\r\n  chat_id: -100500\r\npaths:\r\n  chat_id: "7"\r\n')
        self.assertNotIn("SECRET", self.run_script("setup", path, "3"))
        c = o.load("config.json")
        self.assertEqual((c["telegram_token"], c["telegram_chat_id"], c["tz_hours"]), (TOKEN, "-100500", 3.0))
        self.assertEqual(os.stat(os.path.join(self.dir.name, "config.json")).st_mode & 0o777, 0o600)
        self.assertIn("NE TROGAYU", self.run_script("setup", path, "5"))
        os.remove(os.path.join(self.dir.name, "config.json"))
        with open(path, "w", encoding="utf-8") as f:
            f.write('telegram:\n  token: "YOUR_TELEGRAM_BOT_TOKEN"\n  chat_id: "1"\n')
        with self.assertRaises(SystemExit):
            self.run_script("setup", path)


class Network(unittest.TestCase):
    def test_errors_never_show_the_address(self):
        with mock.patch.object(o.time, "sleep"), mock.patch.object(o.urllib.request, "urlopen", side_effect=OSError("https://x/bot" + TOKEN)):
            with self.assertRaises(o.NoData) as e:
                o.get("https://api.telegram.org/bot" + TOKEN + "/sendMessage", {})
        self.assertEqual(str(e.exception), "api.telegram.org: OSError")


if __name__ == "__main__":
    unittest.main()
