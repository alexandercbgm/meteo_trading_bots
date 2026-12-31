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
        self.now, self.dvol, self.price = FRIDAY, {"BTC": 60.0, "ETH": 40.0}, {"BTC": 50000.0, "ETH": 2000.0}
        self.off, self.sent, self.spread, self.settle, self.off_html = set(), [], 0.01, {}, False

    def expiries(self):
        day = self.now // DAY
        friday = day + (4 - (day + 3) % 7) % 7
        return [e for e in ((friday + 7 * w) * DAY + 8 * 3_600_000 for w in range(3)) if e > self.now]

    def legs(self, coin):
        s, step = self.price[coin], {"BTC": 1000, "ETH": 50}[coin]
        for e in self.expiries():
            w = 0.6 * math.sqrt((e - self.now) / DAY / 365)
            for i in range(-12, 13):
                k = round(s / step) * step + i * step
                d = math.log(s / k) / w + w / 2
                n = lambda x: 0.5 * (1 + math.erf(x / math.sqrt(2)))
                for c, p in (("C", n(d) - k / s * n(d - w)), ("P", k / s * n(w - d) - n(-d))):
                    yield e, k, c, max(p * (1 - self.spread), 1e-5), p * (1 + self.spread)

    def get(self, url, data=None, tries=3):
        for word in self.off:
            if word in url:
                raise o.NoData("host: HTTP 503")
        coin = "BTC" if "btc" in url.lower().split("bot")[0] + url.lower()[-60:] else "ETH"
        if "sendMessage" in url:
            assert TOKEN in url
            if self.off_html and data.get("parse_mode"):
                raise o.NoData("host: HTTP 400")
            self.sent.append(data)
            return {"ok": True}
        q = lambda x: {"result": x}
        d = lambda x: {"code": "0", "data": x}
        if "get_volatility_index_data" in url:
            t = self.now // DAY
            return q({"data": [[(t - i) * DAY, 50 - 0.01 * i if i else self.dvol[coin], 0, 0, 0] for i in range(400, -1, -1)]})
        if "dvol_usdc" in url:
            return q({"index_price": self.dvol[coin]})
        if "get_index_price" in url:
            return q({"index_price": self.price[coin]})
        if "get_delivery_prices" in url:
            return q({"data": [{"date": o.dt.datetime.fromtimestamp(e / 1000, o.dt.timezone.utc).strftime("%Y-%m-%d"), "delivery_price": p}
                               for (c, e), p in self.settle.items() if c == coin]})
        if "delivery-exercise-history" in url:
            past = [e for c, e in self.settle if c == coin and e < int(re.search(r"after=(\d+)", url)[1])]  # как OKX: последняя до этого времени
            return d([{"ts": str(max(past)), "details": [{"px": str(self.settle[coin, max(past)])}]}] if past else [])
        name = lambda e, k, c: f"{coin}-{e}-{k}-{c}"
        if "index-tickers" in url:
            return d([{"idxPx": str(self.price[coin])}])
        if "market/tickers" in url:
            return d([{"instId": name(e, k, c), "bidPx": f"{b}", "askPx": f"{a}", "bidSz": "50", "askSz": "50"} for e, k, c, b, a in self.legs(coin)])
        if "opt-summary" in url:
            return d([{"instId": name(e, k, c), "markVol": "0.6", "fwdPx": str(self.price[coin])} for e, k, c, b, a in self.legs(coin)])
        if "public/instruments" in url:
            return d([{"instId": name(e, k, c), "expTime": str(e), "stk": str(k), "optType": c, "state": "live", "ctMult": str(o.SIZE[coin]), "ctVal": "1"}
                      for e, k, c, b, a in self.legs(coin)])
        if "get_book_summary" in url:
            return q([{"instrument_name": name(e, k, c), "bid_price": b, "ask_price": a, "mark_iv": 60, "underlying_price": self.price[coin]}
                      for e, k, c, b, a in self.legs(coin)])
        if "get_instruments" in url:
            return q([{"instrument_name": name(e, k, c), "expiration_timestamp": e, "strike": float(k), "option_type": {"C": "call", "P": "put"}[c],
                       "min_trade_amount": 0.1 if coin == "BTC" else 1} for e, k, c, b, a in self.legs(coin)])
        raise AssertionError(url)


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
        o.save("config.json", {"telegram_token": TOKEN, "telegram_chat_id": "1", "tz_hours": 3, "account_usd": 500, "risk_pct": 10})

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
        self.assertEqual((t["coin"], t["venue"], t["exp"] // DAY - FRIDAY // DAY), ("BTC", "OKX", 7))
        self.assertEqual(t["k"], [42000, 50000, 58000])  # ожидаемое движение 8,3 %, крылья около 2 * 4136 $
        self.assertAlmostEqual(t["risk"], max(t["k"][2] - 50000, 50000 - t["k"][0]) - t["credit"] + t["fee"])
        self.assertFalse(self.x.sent[0]["disable_notification"])
        for part in ("BTC: сигнал", "продать колл 50\u00a0000", "купить пут", "по 0,01 BTC", "ETH</b>: сигнала нет", "в 11:00"):
            self.assertIn(part, text)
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

    def test_okx_down_uses_deribit(self):
        self.x.off = {"okx.com"}
        self.run_script()
        t = self.state()["trades"][0]
        self.assertEqual((t["venue"], t["size"]), ("Deribit", 0.01))
        self.assertIn("цены с Deribit. Там сделка от 0,1 BTC", self.x.sent[0]["text"])
        self.assertEqual(self.pauses, [])

    def test_okx_settlement_missing_uses_deribit(self):
        self.run_script()
        t = self.state()["trades"][0]
        self.x.now += 7 * DAY
        self.x.settle["BTC", t["exp"]] = 50000.0
        self.x.off = {"delivery-exercise-history"}
        self.run_script()
        self.assertEqual(self.state()["trades"][0]["settle"], 50000.0)

    def test_previous_expiry_price_is_not_used(self):
        self.run_script()
        t = self.state()["trades"][0]
        self.x.now += 7 * DAY
        self.x.settle["BTC", t["exp"] - 7 * DAY] = 12345.0  # расчёт этой недели биржа ещё не выложила
        self.run_script()
        self.assertNotIn("result", self.state()["trades"][0])
        self.assertIn("расчётной цены пока нет", self.x.sent[-1]["text"])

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
        self.x.legs = lambda coin: (x for x in legs(coin) if x[1] <= 55000 or x[1] % 4000 == 0)  # сверху только 56000 и 60000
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
        self.assertIn("Подходящий срок появится в среду", self.x.sent[0]["text"])

    def test_wide_spread_is_skipped(self):
        self.x.spread = 0.12
        self.run_script()
        self.assertEqual(self.state()["trades"], [])
        self.assertIn("спред съедает", self.x.sent[0]["text"])

    def test_strange_answer_is_not_a_crash(self):
        good = self.x.get
        with mock.patch.object(o, "get", lambda url, *a: {"code": "0", "data": [{}]} if "okx.com" in url else good(url, *a)):
            self.run_script()
        self.assertEqual(self.state()["trades"][0]["venue"], "Deribit")

    def test_compare_reads_bybit(self):
        """Ответ Bybit по образцу из документации. Расчёт в USDT и в USDC - разные опционы, смешивать их нельзя."""
        rows = []
        for e, k, c, b, a in self.x.legs("BTC"):
            day = o.dt.datetime.fromtimestamp(e / 1000, o.dt.timezone.utc).strftime("%d%b%y").lstrip("0").upper()
            for tail, wide in (("", 1.2), ("-USDT", 1)):
                rows.append({"symbol": f"BTC-{day}-{k}-{c}{tail}", "bid1Price": f"{b * 50000 / wide}", "ask1Price": f"{a * 50000 * wide}" if a > 1e-5 else "0",
                             "indexPrice": "50000", "underlyingPrice": "50000", "markIv": "0.6"})
        good = self.x.get
        out = io.StringIO()
        with mock.patch.object(o, "get", lambda url, *a: {"retCode": 0, "result": {"list": rows}} if "bybit" in url and "BTC" in url
                               else {"retCode": 10001, "result": {}} if "bybit" in url else good(url, *a)), \
                mock.patch.object(cmp, "COINS", ("BTC", "ETH")), mock.patch.dict(o.FEES), mock.patch.object(o, "MAX_SPREAD", 9), contextlib.redirect_stdout(out):
            cmp.main()
        out.getvalue().encode("ascii")
        line = {x[4:17].strip(): x for x in out.getvalue().splitlines() if x.startswith("BTC")}
        self.assertEqual(list(line), ["Bybit USDC", "Bybit USDT", "OKX", "Deribit"])
        self.assertEqual(line["Bybit USDT"][17:], line["OKX"][17:])
        self.assertIn("42000/50000/58000", line["Bybit USDC"])
        share = {k: float(re.search(r"spread +([\d.]+)%", v)[1]) for k, v in line.items()}
        self.assertGreater(share["Bybit USDC"], 5 * share["Bybit USDT"])
        self.assertIn("ETH Bybit         NET: api.bybit.com: kod 10001, dannyh net", out.getvalue())

    def test_check_changes_nothing(self):
        out = self.run_script("check", "--send")
        self.assertIn("SIGNAL: BTC OKX", out)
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
