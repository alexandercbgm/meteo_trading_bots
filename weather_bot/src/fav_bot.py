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
    def __init__(self, fcfg, cities, watched, telegram, trading_engine, state_path, bucket_width, logger):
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
                    self.logger.error(f"⚠️ [Fav] Ошибка проверки сигнала {icao}: {e}")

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
                self.logger.info(f"⏳ [Fav] {icao} {date_str} {tstr}: ничья {', '.join(ties)} по {price}¢ — ждём, какая станет дороже")
            return

        name = self.cities[icao]["name"]
        poly_url, _ = polymarket_today(icao, self.cities)
        poly_link = f"<a href='{poly_url}'>Polymarket</a>" if poly_url else "Polymarket"
        record = {"status": None, "bucket": bucket["label"], "price": price, "time": tstr, "note": note}

        if price > self.high:
            record["status"] = "skipped_above_high"
            self.state[key] = record
            self._save()
            self.logger.info(f"⏭️ [Fav] {icao} {date_str} {tstr}: {bucket['label']} {price}¢ > {self.high:.0f}¢ — день пропущен")
            self.telegram.send_message(
                f"⏭️ <b>Favorite</b> {_city_tag(name)}\nСтавка <b>{bucket['label']}</b> по <b>{price:.1f}¢</b> не покупаем "
                f"| {poly_link}" + (f"\n{note}" if note else "")
            )
            return

        record["status"] = "signal"
        self.state[key] = record
        self._save()
        self.logger.info(f"🎯 [Fav] {icao} {date_str} {tstr}: СИГНАЛ — {bucket['label']} за {price}¢")
        self.telegram.send_message(
            f"🎯 <b>Favorite</b> {_city_tag(name)}\nСтавка <b>{bucket['label']}</b> по <b>{price:.1f}¢</b> | {poly_link}"
            + (f"\n{note}" if note else "")
        )
        if not (self.auto_trading and self.trading_engine):
            return
        target_bucket, scale = label_to_bucket(bucket["label"], self.bucket_width)
        if target_bucket is None:
            self.logger.error(f"❌ [Fav] {icao}: не разобрал лейбл корзины '{bucket['label']}' — позиция НЕ открыта")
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
        lines = [f"🎯 <b>Сводка сигналов Favorite</b> за {date_str} #Signal_Summary"]
        for icao, cfg in self.watched.items():
            rec = self.state.get(f"{date_str}|{icao}")
            name = _city_tag(self.cities[icao]["name"])
            if rec is None:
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
        self._seattle_tz = ZoneInfo(config.scheduler.seattle_timezone)
        self._last_pipeline_date = None
        self.fast_interval_sec = float(getattr(fcfg, "fast_monitor_interval_sec", 15))
        save = getattr(fcfg, "fast_save_change_cents", None)
        self.fast_save_change_cents = float(save) if save not in (None, "") else None
        self._hot = set()  # города на частом мониторинге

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

    def _mining_summary(self, date_str):
        cov = self.miner.day_coverage(date_str)
        lines = [f"📋 <b>Сводка майнинга цен Polymarket</b> за {date_str} #Mining_Summary",
                 "Минут снято из 1440 (по местной дате города):"]
        full = [self.cities[i]["name"] for i in self.cities if cov.get(i, 0) >= 1435]
        partial = [(self.cities[i]["name"], cov.get(i, 0)) for i in self.cities if cov.get(i, 0) < 1435]
        lines.append(f"✅ Полностью: {len(full)} городов")
        partial.sort(key=lambda x: x[1])
        for name, n in partial[:10]:
            lines.append(f"⚠️ {name}: {n}")
        if len(partial) > 10:
            lines.append(f"… и ещё {len(partial) - 10} городов с пропусками")
        stats = self.miner.stats.get(date_str, {})
        if stats:
            problems = [f"{k}: {v}" for k, v in stats.items() if k not in ("cycles", "requests", "books_missing", "fast_changes")]
            lines.append(f"Запросов CLOB: {stats.get('requests', 0)}, пропавших ордербуков: {stats.get('books_missing', 0)}, "
                         f"изменений цен из частых проверок: {stats.get('fast_changes', 0)}"
                         + (f"\nПроблемы API (UTC-сутки): {', '.join(problems)}" if problems else ""))
        return "\n".join(lines)

    def _start_reports(self):
        """Оба отчёта на минутных данных — отдельными процессами по очереди (не одновременно: у сервера мало памяти),
        в фоновом потоке, чтобы майнинг не ждал их окончания."""
        rcfg = self.fb.reports
        if not getattr(rcfg, "enabled", True):
            return
        log_dir = os.path.join(self.config.paths.log_dir, "reports")
        os.makedirs(log_dir, exist_ok=True)
        report_dir = self.config.paths.report_dir
        base = [sys.executable, "-m", "src.fav_minute_report", "--data", self.config.paths.data_dir,
                "--clob-dir", self.fb.minute_miner.output_dir, "--since", str(rcfg.since),
                "--start-hour", "0", "--lo", str(self.monitor.low), "--hi", str(self.monitor.high),
                "--lot", str(self.fb.strategy.lot_size), "--start-balance", str(self.trading_engine.account_balance)]
        jobs = [
            ("all", base + ["--out", os.path.join(report_dir, rcfg.all_cities_file)]),
            ("bot", base + ["--cities", ",".join(self.watched), "--only-backtest",
                            "--live-trades-dir", self.trading_engine.store.trading_dir, "--live-strategy", STRATEGY_SET,
                            "--out", os.path.join(report_dir, rcfg.bot_file)]),
        ]
        def run_jobs():
            for name, cmd in jobs:
                self.logger.info(f"📊 Строю отчёт ({name}): {' '.join(cmd)}")
                with open(os.path.join(log_dir, f"fav_report_{name}.log"), "w", encoding="utf-8") as log:
                    code = subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT, cwd=os.getcwd()).returncode
                if code != 0:
                    self.logger.error(f"⚠️ Отчёт ({name}) не построен, код {code} -- см. logs/reports/fav_report_{name}.log")
                    self.telegram.send_message(f"🔴 <b>Отчёт ({name}) не построен</b>, код {code} -- см. logs/reports/fav_report_{name}.log")
                else:
                    self.logger.info(f"📊 Отчёт ({name}) готов")

        threading.Thread(target=run_jobs, daemon=True, name="fav-reports").start()

    def _run_daily_pipeline(self):
        today_seattle = datetime.now(self._seattle_tz).date()
        target_date = today_seattle - timedelta(days=self.config.scheduler.target_date_offset_days)
        target = target_date.isoformat()
        self.logger.info(f"🌙 Ночной расчёт за {target}")
        self._safe("Ошибка майнера факта Polymarket", self.actuals_miner.run, target_date)
        self._safe("Ошибка разрешения позиций", self.trading_engine.resolve_positions)
        self._safe("Ошибка дневной сводки торговли", self.trading_engine.send_daily_summary, target)
        self._safe("Ошибка сводки сигналов", lambda: self.telegram.send_message(self.monitor.day_summary(target)))
        self._safe("Ошибка сводки майнинга", lambda: self.telegram.send_message(self._mining_summary(target)))
        self._safe("Ошибка запуска отчётов", self._start_reports)
        keep = {(target_date + timedelta(days=d)).isoformat() for d in (0, 1, 2)}
        self.miner.prune_written_keys(keep)
        self.miner.stats = {k: v for k, v in self.miner.stats.items() if k >= target}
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

    def _set_hot(self, hot):
        if hot != self._hot:
            added, removed = hot - self._hot, self._hot - hot
            if added:
                self.logger.info(f"⚡ Частый мониторинг (каждые {self.fast_interval_sec:g} сек): +{', '.join(sorted(added))}")
            if removed:
                self.logger.info(f"🐢 Снова раз в минуту: {', '.join(sorted(removed))}")
        self._hot = hot

    def run(self):
        fcfg = self.fb.strategy
        self.logger.info(
            f"🚀 Бот Favorite запущен: города {', '.join(v['city'] for v in self.watched.values())}, "
            f"покупка Yes при {fcfg.low_price_cents}–{fcfg.high_price_cents}¢, лот {fcfg.lot_size}, "
            f"торговля {'включена' if getattr(fcfg, 'auto_trading', True) else 'ВЫКЛЮЧЕНА'}, "
            f"майнинг цен: {len(self.cities)} городов, каждую минуту"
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
                    minute_sec, minute_cities = time.time() - t0, len(snapshots)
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
                while self._hot and next_minute - next_fast > 1:
                    wait = next_fast - time.time()
                    if wait > 0:
                        time.sleep(wait)
                    else:
                        late += 1
                    t1 = time.time()
                    try:
                        fast_cities = max(fast_cities, len(self._hot))
                        snapshots = self.miner.fetch_live(self._hot, self.fast_save_change_cents)
                        self.monitor.check(snapshots)
                        self._set_hot(self.monitor.hot_cities(snapshots, self._hot))
                    except Exception as e:
                        self.logger.error(f"⚠️ Ошибка частого мониторинга: {e}")
                    fast_times.append(time.time() - t1)
                    next_fast = max(next_fast + self.fast_interval_sec, time.time())
                self._log_timing(minute_sec, minute_cities, fast_times, fast_cities, late)
                time.sleep(max(1.0, next_minute - time.time()))
        except KeyboardInterrupt:
            self.logger.info("⛔ Бот Favorite остановлен вручную.")
            self.telegram.send_message("⛔ <b>Бот Favorite остановлен вручную</b>")
