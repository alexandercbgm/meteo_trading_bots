"""
fav_bot.py

Бот «Фаворит» (FavBot) — заменяет старый Orchestrator (прогноз Wunderground + стратегии weather_forecast/max_bet).
Настройки — config/fav_bot.yaml (без секретов; токены и ключи по-прежнему в config/config.yaml).

Каждую минуту:
1. PolymarketClobMinuteMiner снимает bid/ask Yes и No по всем бакетам событий ВСЕХ городов (круглосуточно,
   отдельные файлы data_mining/polymarket_clob_1min/), проверяет ответы API и оповещает о проблемах.
2. FavSignalMonitor по ценам этой же минуты проверяет города стратегии (config/watched_icaos_fav.yaml): с начала
   суток по местному времени города ждёт, пока ask Yes какой-нибудь корзины станет >= low_price_cents. Первая такая
   корзина за день — сигнал: если её ask <= high_price_cents, позиция открывается через TradingEngine лимитной
   заявкой по high_price_cents на lot_size акций; если дороже — день пропускается (так же считает бэктест отчёта).
   Если корзина уже >= нижнего порога в первую минуту суток (или при запуске бота посреди дня), сделка та же, но
   в уведомлении есть пометка.
3. Частый мониторинг: если у города без сигнала за сегодня самая дорогая корзина уже >= fast_monitor_threshold_cents
   (по умолчанию 70¢, чуть ниже порога покупки), до следующей минуты цены по нему проверяются каждые
   fast_monitor_interval_sec секунд; минутные файлы при этом не трогаются, а в отдельный файл изменений
   (polymarket_clob_1min/changes/) пишется по строке на каждую цену (корзина × Yes/No × bid/ask), сдвинувшуюся на
   fast_save_change_cents (2.5¢) и больше от последнего записанного значения. После сигнала (или пропуска дня)
   город снова проверяется раз в минуту.

Рынки минимальной температуры (lowest-temperature-in-…, fav_bot.yaml: min_market) — всё то же отдельно: второй
майнер (у каких городов событие на дату есть, те и майнятся — в свою папку), второй монитор сигналов «Favorite min»
(только сигналы в Telegram, без сделок), свой факт, свои сводки и два своих отчёта. Сигналы по рынку максимальной
температуры подписаны «Favorite max».

Раз в сутки, сразу после полуночи по Сиэтлу (config.scheduler, как у старого бота): факт Polymarket за прошедший
день, разрешение открытых позиций, сводки (майнинг, сигналы, торговля) и два отчёта на минутных данных
(src/fav_minute_report.py, отдельным процессом — сбой или нехватка памяти при построении не трогают бота).
"""

import json
import os
import subprocess
import sys
import threading
import time
from types import SimpleNamespace
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from .accuracy_report import parse_bucket_range, polymarket_today
from .base_miner import build_logger
from .cities import CITIES
from .config import Config
from .polymarket_actuals_miner import PolymarketActualsMiner
from .polymarket_clob_minute_miner import PolymarketClobMinuteMiner
from .telegram_client import TelegramClient
from .trader import TradingEngine, _atomic_write_json, _city_tag, _load_json
from .watched_icaos import load_watched_icaos

STRATEGY_SET = "fav_threshold"


def _bucket_index(value, scale, bucket_width):
    return round(value) // bucket_width[scale]


def label_to_bucket(label, bucket_width):
    """(target_bucket, scale) по лейблу корзины — та же индексация, что _GammaResolver.resolve_token_for_bucket и
    разрешение позиций в TradingEngine; (None, None), если лейбл не разобрался."""
    scale = "F" if "°F" in label else "C" if "°C" in label else None
    low, high = parse_bucket_range(label)
    if scale is None or low is None:
        return None, None
    value = high if low == float("-inf") else low
    if value in (float("inf"), float("-inf")):
        return None, None
    return _bucket_index(value, scale, bucket_width), scale


class FavSignalMonitor:
    def __init__(self, fcfg, cities, watched, telegram, trading_engine, state_path, bucket_width, logger,
                 kind="max", has_event=None):
        self.kind = kind
        self.title = f"Favorite {kind}"
        self.has_event = has_event  # (date, icao) -> bool: было ли событие (для сводки min, где рынки не у всех)
        self.cities = cities
        self.watched = watched
        self.telegram = telegram
        self.trading_engine = trading_engine
        self.state_path = state_path
        self.bucket_width = bucket_width
        self.logger = logger
        self.low = float(fcfg.low_price_cents)
        self.high = float(fcfg.high_price_cents)
        self.auto_trading = bool(getattr(fcfg, "auto_trading", True))
        self.start_grace_min = int(getattr(fcfg, "start_grace_min", 5))
        self.fast_threshold = float(getattr(fcfg, "fast_monitor_threshold_cents", self.low))
        self.state = _load_json(state_path, {})  # {"YYYY-MM-DD|ICAO": {"status", "bucket", "price", "time", "note"}}
        self._seen = set()  # (date, icao), уже проверенные этим процессом хотя бы раз
        self._pending_note = {}  # key -> пометка "на начало суток/при запуске", пока ждём разрешения ничьей
        self._tie_logged = set()  # key, по которым ничья уже записана в лог

    def _save(self):
        cutoff = (datetime.utcnow() - timedelta(days=14)).strftime("%Y-%m-%d")
        self.state = {k: v for k, v in self.state.items() if k.split("|")[0] >= cutoff}
        _atomic_write_json(self.state_path, self.state)

    def check(self, snapshots):
        for icao in self.watched:
            snap = snapshots.get(icao)
            if snap:
                try:
                    self._check_city(icao, snap)
                except Exception as e:
                    self.logger.error(f"⚠️ [Fav {self.kind}] Ошибка проверки сигнала {icao}: {e}")

    def _check_city(self, icao, snap):
        date_str, now_local = snap["date"], snap["now_local"]
        tstr = now_local.strftime("%H:%M:%S")  # время проверки с секундами -- и для минутных, и для частых снимков
        key = f"{date_str}|{icao}"
        if key in self.state:
            return
        first_check = (date_str, icao) not in self._seen
        self._seen.add((date_str, icao))

        priced = []
        for b in snap["buckets"]:
            ask = b.get("ask_yes")
            if ask is None:
                continue
            cents = ask * 100 if ask <= 1 else ask
            priced.append((round(cents, 1), b))
        hot = [(c, b) for c, b in priced if c >= self.low]
        if not hot:
            return
        price, bucket = max(hot, key=lambda x: x[0])  # если сразу несколько — самая дорогая

        note = self._pending_note.pop(key, "")
        minutes_into_day = now_local.hour * 60 + now_local.minute
        if first_check and minutes_into_day < self.start_grace_min:
            note = f"ℹ️ Уже на начало суток ставка стоила ≥ {self.low:.0f}¢"
        elif first_check:
            note = f"ℹ️ Бот запущен посреди дня ({tstr}): ставка уже стоила ≥ {self.low:.0f}¢"

        # Ничья: самую высокую цену в диапазоне покупки делят две (или больше) корзины -- фаворит ещё не определился.
        # Ничего не покупаем и ждём следующих минут, пока одна из них не станет дороже остальных.
        ties = [b["label"] for c, b in hot if c == price]
        if len(ties) > 1 and price <= self.high:
            if note:
                self._pending_note[key] = note
            if key not in self._tie_logged:
                self._tie_logged.add(key)
                self.logger.info(f"⏳ [Fav {self.kind}] {icao} {date_str} {tstr}: ничья {', '.join(ties)} по {price}¢ — ждём, какая станет дороже")
            return

        name = self.cities[icao]["name"]
        poly_url, _ = polymarket_today(icao, self.cities)
        if poly_url and self.kind == "min":
            poly_url = poly_url.replace("/highest-temperature-in-", "/lowest-temperature-in-")
        poly_link = f"<a href='{poly_url}'>Polymarket</a>" if poly_url else "Polymarket"
        record = {"status": None, "bucket": bucket["label"], "price": price, "time": tstr, "note": note}

        if price > self.high:
            record["status"] = "skipped_above_high"
            self.state[key] = record
            self._save()
            self.logger.info(f"⏭️ [Fav {self.kind}] {icao} {date_str} {tstr}: {bucket['label']} {price}¢ > {self.high:.0f}¢ — день пропущен")
            self.telegram.send_message(
                f"⏭️ <b>{self.title}</b> {_city_tag(name)}\nСтавка <b>{bucket['label']}</b> по <b>{price:.1f}¢</b> не покупаем "
                f"| {poly_link}" + (f"\n{note}" if note else "")
            )
            return

        record["status"] = "signal"
        self.state[key] = record
        self._save()
        self.logger.info(f"🎯 [Fav {self.kind}] {icao} {date_str} {tstr}: СИГНАЛ — {bucket['label']} за {price}¢")
        self.telegram.send_message(
            f"🎯 <b>{self.title}</b> {_city_tag(name)}\nСтавка <b>{bucket['label']}</b> по <b>{price:.1f}¢</b> | {poly_link}"
            + (f"\n{note}" if note else "")
        )
        if not (self.auto_trading and self.trading_engine):
            return
        target_bucket, scale = label_to_bucket(bucket["label"], self.bucket_width)
        if target_bucket is None:
            self.logger.error(f"❌ [Fav {self.kind}] {icao}: не разобрал лейбл корзины '{bucket['label']}' — позиция НЕ открыта")
            return
        watch_cfg = dict(self.watched[icao])
        watch_cfg["strategy"] = "flat"
        watch_cfg["max_price_limit"] = self.high  # лимитная заявка — по верхнему порогу
        self.trading_engine.on_signal(
            STRATEGY_SET, icao, self.cities[icao], watch_cfg, target_bucket, scale,
            now_local=now_local, signal_price_cents=price,
        )

    def hot_cities(self, snapshots, previous=()):
        """Города, которые нужно проверять чаще: без сигнала (и без пропуска) за их сегодняшнюю дату и с самой
        дорогой корзиной >= fast_threshold. Город из previous, по которому в snapshots нет данных, остаётся."""
        hot = set()
        for icao in set(snapshots) | set(previous):
            if icao not in self.watched:
                continue
            snap = snapshots.get(icao)
            if snap is None:
                if icao in previous:
                    hot.add(icao)
                continue
            if f"{snap['date']}|{icao}" in self.state:
                continue
            asks = [b["ask_yes"] * 100 if b["ask_yes"] <= 1 else b["ask_yes"]
                    for b in snap["buckets"] if b.get("ask_yes") is not None]
            if asks and max(asks) >= self.fast_threshold:
                hot.add(icao)
        return hot

    def day_summary(self, date_str):
        tag = "#Signal_Summary"
        lines = [f"🎯 <b>Сводка сигналов {self.title}</b> за {date_str} {tag}"]
        for icao, cfg in self.watched.items():
            rec = self.state.get(f"{date_str}|{icao}")
            name = _city_tag(self.cities[icao]["name"])
            if rec is None and self.has_event is not None and not self.has_event(date_str, icao):
                continue  # у города нет рынка (min) -- в сводку не пишем
            elif rec is None:
                lines.append(f"{name}: нет сигнала (не дошла до {self.low:.0f}¢)")
            elif rec["status"] == "signal":
                lines.append(f"{name}: ✅ {rec['bucket']} по {rec['price']:.1f}¢ в {rec['time']}" + (" (на старте)" if rec.get("note") else ""))
            else:
                lines.append(f"{name}: ⏭️ {rec['bucket']} сразу по {rec['price']:.1f}¢ в {rec['time']}, выше порога")
        return "\n".join(lines)


class FavBot:
    def __init__(self, config, fav_config_path, cities=None):
        self.config = config
        fb = Config(fav_config_path)
        self.fb = fb
        self.cities = {k: v for k, v in (cities or CITIES).items()}
        self.logger = build_logger("FavBot", os.path.join(config.paths.log_dir, "fav_bot"), "fav_bot.log")
        self.telegram = TelegramClient(config.telegram.token, config.telegram.chat_id, self.logger)
        self.bucket_width = {"F": config.accuracy_report.bucket_width.F, "C": config.accuracy_report.bucket_width.C}

        fcfg = fb.strategy
        self.watched = load_watched_icaos(fb.resolve_config_path(fcfg.cities_file))
        unknown = [i for i in self.watched if i not in self.cities]
        for icao in unknown:
            self.logger.error(f"❌ {icao} из {fcfg.cities_file} нет в cities.py — пропускаю")
            del self.watched[icao]
        self.logger.info(f"📂 Города стратегии: {', '.join(v['city'] for v in self.watched.values())}")

        self.trading_engine = TradingEngine(
            config, self.cities, self.telegram,
            build_logger("Trader", os.path.join(config.paths.log_dir, "trader"), "trader.log"),
            actuals_fetcher=self._fetch_actuals_fact_now,
            extra_sets={STRATEGY_SET: (fcfg, self.watched)}, active_sets=[STRATEGY_SET],
        )
        summary_from = str(getattr(fcfg, "summary_from_date", "") or "").strip()
        if summary_from:
            self.trading_engine.daily_summary_from_date = summary_from

        self.miner = PolymarketClobMinuteMiner(config, self.cities, self.telegram, fb.minute_miner)
        self.actuals_miner = PolymarketActualsMiner(config, self.cities, self.telegram)
        trading_dir = getattr(config.paths, "trading_dir", os.path.join(config.paths.data_dir, "trading"))
        self.monitor = FavSignalMonitor(
            fcfg, self.cities, self.watched, self.telegram, self.trading_engine,
            os.path.join(trading_dir, "fav_signals.json"), self.bucket_width,
            build_logger("FavSignals", os.path.join(config.paths.log_dir, "fav_signals"), "fav_signals.log"),
        )

        # Рынки минимальной температуры (lowest-temperature-in-...): свой майнер, факт и монитор сигналов (без сделок)
        mm = getattr(fb, "min_market", None)
        self.min_enabled = bool(getattr(mm, "enabled", True)) if mm is not None else True
        self.miner_min = self.actuals_min = self.monitor_min = None
        if self.min_enabled:
            self.min_output_dir = getattr(mm, "output_dir", None) or "data_mining/polymarket_clob_1min_min"
            self.min_actuals_dir = getattr(mm, "actuals_dir", None) or os.path.join(
                os.path.dirname(config.paths.polymarket_gamma_dir.rstrip("/")), "polymarket_gamma_min")
            mcfg_min = SimpleNamespace(**{**vars(fb.minute_miner), "output_dir": self.min_output_dir})
            self.miner_min = PolymarketClobMinuteMiner(config, self.cities, self.telegram, mcfg_min, kind="min")
            self.actuals_min = PolymarketActualsMiner(
                config, self.cities, self.telegram, kind="min", data_dir=self.min_actuals_dir,
                logger=build_logger("PolymarketActualsMinerMin", os.path.join(config.paths.log_dir, "polymarket_actuals_miner_min"),
                                    "polymarket_actuals_miner_min.log"))
            self.monitor_min = FavSignalMonitor(
                fcfg, self.cities, self.watched, self.telegram, None,
                os.path.join(trading_dir, "fav_signals_min.json"), self.bucket_width,
                build_logger("FavSignalsMin", os.path.join(config.paths.log_dir, "fav_signals_min"), "fav_signals_min.log"),
                kind="min", has_event=lambda d, icao: icao in self.miner_min.events_seen.get(d, set()),
            )
        self._seattle_tz = ZoneInfo(config.scheduler.seattle_timezone)
        self._last_pipeline_date = None
        self.fast_interval_sec = float(getattr(fcfg, "fast_monitor_interval_sec", 15))
        save = getattr(fcfg, "fast_save_change_cents", None)
        self.fast_save_change_cents = float(save) if save not in (None, "") else None
        self._hot = set()  # города на частом мониторинге (рынок max)
        self._hot_min = set()  # ... рынок min

    # ------------------------------------------------------------------ #

    def _fetch_actuals_fact_now(self, icao, date_str):
        return self.actuals_miner.fetch_and_store_single(icao, date_str)

    def _should_run_pipeline_now(self):
        now = datetime.now(self._seattle_tz)
        if self._last_pipeline_date == now.date():
            return False
        return now.hour == self.config.scheduler.actuals_trigger_hour and \
            now.minute < self.config.scheduler.actuals_trigger_minute_window

    def _safe(self, title, fn, *args):
        try:
            return fn(*args)
        except Exception as e:
            self.logger.error(f"⚠️ {title}: {e}")
            self.telegram.send_message(f"🔴 <b>{title}</b>\n{e}")
            return None

    def _mining_summary(self, date_str, miner=None):
        miner = miner or self.miner
        cov = miner.day_coverage(date_str)
        tag = "#Mining_Summary"
        lines = [f"📋 <b>Сводка майнинга цен Polymarket {miner.kind}</b> за {date_str} {tag}",
                 "Минут снято из 1440 (по местной дате города):"]
        icaos = list(self.cities)
        if miner.kind == "min":
            # рынок минимальной температуры есть не у всех городов -- считаем только те, у кого событие было
            seen = miner.events_seen.get(date_str, set()) | {i for i, n in cov.items() if n}
            icaos = [i for i in self.cities if i in seen]
            lines.append(f"Городов с рынком min: {len(icaos)} из {len(self.cities)}"
                         + (f" ({', '.join(self.cities[i]['name'] for i in icaos)})" if icaos else ""))
        full = [self.cities[i]["name"] for i in icaos if cov.get(i, 0) >= 1435]
        partial = [(self.cities[i]["name"], cov.get(i, 0)) for i in icaos if cov.get(i, 0) < 1435]
        lines.append(f"✅ Полностью: {len(full)} городов")
        partial.sort(key=lambda x: x[1])
        for name, n in partial[:10]:
            lines.append(f"⚠️ {name}: {n}")
        if len(partial) > 10:
            lines.append(f"… и ещё {len(partial) - 10} городов с пропусками")
        stats = miner.stats.get(date_str, {})
        if stats:
            problems = [f"{k}: {v}" for k, v in stats.items() if k not in ("cycles", "requests", "books_missing", "fast_changes")]
            lines.append(f"Запросов CLOB: {stats.get('requests', 0)}, пропавших ордербуков: {stats.get('books_missing', 0)}, "
                         f"изменений цен из частых проверок: {stats.get('fast_changes', 0)}"
                         + (f"\nПроблемы API (UTC-сутки): {', '.join(problems)}" if problems else ""))
        return "\n".join(lines)

    def _compress_minute_data(self):
        """Старые дни минутных цен (max, min, changes, _ahead) -- в gzip, см. PolymarketClobMinuteMiner.compress_old."""
        for m in (self.miner, self.miner_min):
            if m is not None:
                try:
                    m.compress_old()
                except Exception as e:
                    self.logger.error(f"⚠️ Ошибка сжатия минутных цен: {e}")

    def _start_reports(self):
        """Оба отчёта на минутных данных — отдельными процессами по очереди (не одновременно: у сервера мало памяти),
        в фоновом потоке, чтобы майнинг не ждал их окончания."""
        rcfg = self.fb.reports
        if not getattr(rcfg, "enabled", True):
            threading.Thread(target=self._compress_minute_data, daemon=True, name="fav-compress").start()
            return
        log_dir = os.path.join(self.config.paths.log_dir, "reports")
        os.makedirs(log_dir, exist_ok=True)
        report_dir = self.config.paths.report_dir
        common = [sys.executable, "-m", "src.fav_minute_report", "--data", self.config.paths.data_dir,
                  "--since", str(rcfg.since),
                  "--start-hour", "0", "--bt-hours", str(getattr(rcfg, "bt_hours", None) or "0"),
                  "--lo", str(self.monitor.low), "--hi", str(self.monitor.high),
                  "--lot", str(getattr(rcfg, "lot", None) or 1), "--start-balance", str(self.trading_engine.account_balance)]
        base = common + ["--clob-dir", self.fb.minute_miner.output_dir, "--kind", "max"]
        jobs = [
            ("all", base + ["--out", os.path.join(report_dir, rcfg.all_cities_file)]),
            ("bot", base + ["--cities", ",".join(self.watched), "--only-backtest",
                            "--live-trades-dir", self.trading_engine.store.trading_dir, "--live-strategy", STRATEGY_SET,
                            "--out", os.path.join(report_dir, rcfg.bot_file)]),
        ]
        if getattr(rcfg, "min_reports", False) and self.min_enabled and os.path.isdir(self.min_output_dir) and any(
                f.endswith((".jsonl", ".jsonl.gz")) for f in os.listdir(self.min_output_dir)):
            base_min = common + ["--clob-dir", self.min_output_dir, "--facts-dir", self.min_actuals_dir, "--kind", "min"]
            jobs += [
                ("all_min", base_min + ["--out", os.path.join(report_dir, getattr(rcfg, "all_cities_file_min", None)
                                                              or "fav_minute_report_all_min.html")]),
                ("bot_min", base_min + ["--cities", ",".join(self.watched), "--only-backtest",
                                        "--out", os.path.join(report_dir, getattr(rcfg, "bot_file_min", None)
                                                              or "fav_minute_report_bot_min.html")]),
            ]
        if getattr(rcfg, "no_enabled", True):
            # стратегия No: в слот раздела (0, 6, 12 ч; в день события, за 1 или за 2 дня) покупаем No самой дорогой Yes,
            # если ask Yes и ask No в своих диапазонах (диапазоны -- значения по умолчанию, в отчёте они меняются)
            def num(name, default):
                v = getattr(rcfg, name, None)
                return str(default if v is None else v)
            base_no = common + ["--clob-dir", self.fb.minute_miner.output_dir, "--kind", "max", "--no-bets", "--no-slot",
                                "--no-lo", num("no_lo", 0), "--no-hi", num("no_hi", 100)]
            base_no[base_no.index("--lo") + 1] = num("no_yes_lo", 0)
            base_no[base_no.index("--bt-hours") + 1] = str(getattr(rcfg, "no_bt_hours", None) or "0")   # слоты отчёта No
            base_no[base_no.index("--hi") + 1] = num("no_yes_hi", 100)
            jobs += [
                ("no_all", base_no + ["--out", os.path.join(report_dir, getattr(rcfg, "no_all_cities_file", None)
                                                            or "fav_no_report_all_max.html")]),
                ("no_bot", base_no + ["--cities", ",".join(self.watched),
                                      "--out", os.path.join(report_dir, getattr(rcfg, "no_bot_file", None)
                                                            or "fav_no_report_bot_max.html")]),
            ]
        def run_jobs():
            t_all = time.time()
            self._compress_minute_data()   # до отчётов: они читают эти файлы
            done = []   # (файл, секунд, код возврата) -- для итогового сообщения
            for name, cmd in jobs:
                self.logger.info(f"📊 Строю отчёт ({name}): {' '.join(cmd)}")
                t0 = time.time()
                try:
                    with open(os.path.join(log_dir, f"fav_report_{name}.log"), "w", encoding="utf-8") as log:
                        code = subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT, cwd=os.getcwd()).returncode
                except Exception as e:
                    self.logger.error(f"⚠️ Отчёт ({name}) не запустился: {e}")
                    code = -1
                out = os.path.basename(cmd[cmd.index("--out") + 1]) if "--out" in cmd else name
                done.append((out, time.time() - t0, code))
                if code != 0:
                    self.logger.error(f"⚠️ Отчёт ({name}) не построен, код {code} -- см. logs/reports/fav_report_{name}.log")
                    self.telegram.send_message(f"🔴 <b>Отчёт ({name}) не построен</b>, код {code} -- см. logs/reports/fav_report_{name}.log")
                else:
                    self.logger.info(f"📊 Отчёт ({name}) готов")
            ok = sum(1 for _, _, c in done if c == 0)
            lines = [f"{'✅' if c == 0 else '🔴'} {f} ({sec / 60:.1f} мин)" for f, sec, c in done]
            head = "📊 <b>Отчёты готовы</b>" if ok == len(done) else f"📊 <b>Отчёты: готово {ok} из {len(done)}</b>"
            self._safe("Ошибка сообщения об отчётах", lambda: self.telegram.send_message(
                f"{head} #Report_Summary\n"
                f"Закончено {datetime.now(ZoneInfo('UTC')).strftime('%H:%M')} UTC, всего {(time.time() - t_all) / 60:.0f} мин\n"
                + "\n".join(lines)))

        threading.Thread(target=run_jobs, daemon=True, name="fav-reports").start()

    def _run_daily_pipeline(self):
        today_seattle = datetime.now(self._seattle_tz).date()
        target_date = today_seattle - timedelta(days=self.config.scheduler.target_date_offset_days)
        target = target_date.isoformat()
        self.logger.info(f"🌙 Ночной расчёт за {target}")
        self._safe("Ошибка майнера факта Polymarket", self.actuals_miner.run, target_date)
        if self.min_enabled:
            # факт min -- только по городам, у которых в этом месяце (до target включительно) было событие min
            month_dates = [target_date.replace(day=d).isoformat() for d in range(1, target_date.day + 1)]
            self._safe("Ошибка майнера факта Polymarket min", self.actuals_min.run, target_date,
                       self.miner_min.icaos_with_events(month_dates))
        self._safe("Ошибка разрешения позиций", self.trading_engine.resolve_positions)
        self._safe("Ошибка дневной сводки торговли", self.trading_engine.send_daily_summary, target)
        self._safe("Ошибка сводки сигналов", lambda: self.telegram.send_message(self.monitor.day_summary(target)))
        if self.min_enabled:
            self._safe("Ошибка сводки сигналов min", lambda: self.telegram.send_message(self.monitor_min.day_summary(target)))
        self._safe("Ошибка сводки майнинга", lambda: self.telegram.send_message(self._mining_summary(target)))
        if self.min_enabled:
            self._safe("Ошибка сводки майнинга min",
                       lambda: self.telegram.send_message(self._mining_summary(target, self.miner_min)))
        self._safe("Ошибка запуска отчётов", self._start_reports)
        keep = {(target_date + timedelta(days=d)).isoformat() for d in (0, 1, 2)}
        for m in (self.miner, self.miner_min):
            if m is not None:
                m.prune_written_keys(keep)
                m.stats = {k: v for k, v in m.stats.items() if k >= target}
        self._last_pipeline_date = today_seattle

    def _log_timing(self, minute_sec, minute_cities, fast_times, fast_cities, late):
        """Одна строка в лог за минуту: сколько длился минутный проход и частые проверки. Если частая проверка
        дольше интервала или проверки опаздывают -- предупреждение (тогда интервал или число городов не тянем)."""
        line = f"⏱️ Минутный проход: {minute_sec:.1f} с ({minute_cities} гор.)" if minute_sec is not None else "⏱️ Минутный проход: ошибка"
        if fast_times:
            line += (f"; частых проверок {len(fast_times)} по {fast_cities} гор., запрос в среднем "
                     f"{sum(fast_times) / len(fast_times):.2f} с, макс {max(fast_times):.2f} с, опозданий {late}")
        slow = fast_times and max(fast_times) > self.fast_interval_sec
        (self.logger.warning if (slow or late) else self.logger.info)(line + (" -- НЕ УСПЕВАЕМ" if (slow or late) else ""))

    def _set_hot(self, hot, kind="max"):
        old = self._hot if kind == "max" else self._hot_min
        if hot != old:
            added, removed = hot - old, old - hot
            if added:
                self.logger.info(f"⚡ Частый мониторинг {kind} (каждые {self.fast_interval_sec:g} сек): +{', '.join(sorted(added))}")
            if removed:
                self.logger.info(f"🐢 Снова раз в минуту ({kind}): {', '.join(sorted(removed))}")
        if kind == "max":
            self._hot = hot
        else:
            self._hot_min = hot

    def run(self):
        fcfg = self.fb.strategy
        self.logger.info(
            f"🚀 Бот Favorite запущен: города {', '.join(v['city'] for v in self.watched.values())}, "
            f"покупка Yes при {fcfg.low_price_cents}–{fcfg.high_price_cents}¢, лот {fcfg.lot_size}, "
            f"торговля {'включена' if getattr(fcfg, 'auto_trading', True) else 'ВЫКЛЮЧЕНА'}, "
            f"майнинг цен: {len(self.cities)} городов, каждую минуту"
            + (", рынки min -- у кого есть (только сигналы)" if self.min_enabled else "")
        )
        self.telegram.send_message("✅ <b>Бот Favorite запущен</b>")
        try:
            while True:
                try:
                    if self._should_run_pipeline_now():
                        self._run_daily_pipeline()
                    t0 = time.time()
                    snapshots = self.miner.run_cycle()
                    self.monitor.check(snapshots)
                    self._set_hot(self.monitor.hot_cities(snapshots, self._hot))
                    minute_cities = len(snapshots)
                    if self.min_enabled:
                        try:
                            snaps_min = self.miner_min.run_cycle()
                            self.monitor_min.check(snaps_min)
                            self._set_hot(self.monitor_min.hot_cities(snaps_min, self._hot_min), "min")
                            minute_cities += len(snaps_min)
                        except Exception as e:
                            self.logger.error(f"⚠️ Ошибка минутного прохода min: {e}")
                    minute_sec = time.time() - t0
                except Exception as e:
                    minute_sec, minute_cities = None, 0
                    self.logger.error(f"⚠️ Ошибка основного цикла: {e}")
                    self.telegram.send_message(f"🔴 <b>Ошибка бота Favorite</b>\n{e}")
                next_minute = (time.time() // 60 + 1) * 60 + 2  # следующий минутный проход — в начале минуты (+2 сек)
                # Частый мониторинг городов, у которых цена подошла к порогу покупки. Проверки идут по сетке
                # (каждые fast_interval_sec от предыдущего начала), а не "пауза + проверка", чтобы время самого
                # запроса не растягивало интервал; не успели к сроку -- считаем опоздание.
                fast_times, fast_cities, late = [], 0, 0
                next_fast = time.time() + self.fast_interval_sec
                while (self._hot or self._hot_min) and next_minute - next_fast > 1:
                    wait = next_fast - time.time()
                    if wait > 0:
                        time.sleep(wait)
                    else:
                        late += 1
                    t1 = time.time()
                    fast_cities = max(fast_cities, len(self._hot) + len(self._hot_min))
                    for kind, miner, monitor, hot in (("max", self.miner, self.monitor, self._hot),
                                                      ("min", self.miner_min, self.monitor_min, self._hot_min)):
                        if not hot:
                            continue
                        try:
                            snapshots = miner.fetch_live(hot, self.fast_save_change_cents)
                            monitor.check(snapshots)
                            self._set_hot(monitor.hot_cities(snapshots, hot), kind)
                        except Exception as e:
                            self.logger.error(f"⚠️ Ошибка частого мониторинга {kind}: {e}")
                    fast_times.append(time.time() - t1)
                    next_fast = max(next_fast + self.fast_interval_sec, time.time())
                self._log_timing(minute_sec, minute_cities, fast_times, fast_cities, late)
                time.sleep(max(1.0, next_minute - time.time()))
        except KeyboardInterrupt:
            self.logger.info("⛔ Бот Favorite остановлен вручную.")
            self.telegram.send_message("⛔ <b>Бот Favorite остановлен вручную</b>")
