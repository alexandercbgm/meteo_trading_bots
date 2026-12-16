"""
polymarket_clob_minute_miner.py

Класс PolymarketClobMinuteMiner — тот же CLOB-майнинг, что PolymarketClobMiner (реальные bid/ask по КАЖДОМУ
бакету Yes и No события Polymarket через POST /books, бакеты события — через Gamma API), но:

* круглосуточно и раз в минуту: слот — минута по ЛОКАЛЬНОМУ времени города ("HH:MM"), без дневного окна;
* в отдельную папку (fav_bot.yaml: minute_miner.output_dir), по файлу на сутки (локальная дата города) —
  ночные отчёты по старым 15-минутным данным эти файлы не читают;
* каждый ответ API проверяется: ошибки HTTP (429 — лимит запросов, 403/451 — блокировка), сетевые сбои,
  пропавшие из ответа ордербуки и события без бакетов пишутся в лог, а в Telegram уходит оповещение
  (не чаще alert_cooldown_sec на каждый вид проблемы) и сообщение, когда проблема прошла;
* run_cycle() возвращает снятые снапшоты — по ним сигналы стратегии fav_threshold проверяются на тех же
  ценах, без лишнего запроса (см. fav_bot.py).

Два экземпляра (см. fav_bot.py): kind="max" — события highest-temperature-in-…, kind="min" — события
lowest-temperature-in-… (рынок минимальной температуры есть не у всех городов: у кого события на дату нет, тот
просто не майнится, а запрос Gamma повторяется не чаще gamma_retry_sec). Файлы — в разные папки.

Формат записи тот же, что у 15-минутного майнера:
{"date", "icao", "city", "snapshot_slot", "snapshot_timestamp", "bucket", "bid_yes", "ask_yes", "bid_no", "ask_no"}.

Заранее (minute_miner.ahead_days, по умолчанию [1, 2]): в той же минуте и тем же запросом /books снимаются и
события на завтра и послезавтра (по местной дате города) -- в папку <output_dir>_ahead, по файлу на сутки
съёмки (polymarket_clob_1min_ahead_<местная дата съёмки>.jsonl). В записи "date" -- дата события,
"snapshot_date" и "snapshot_slot" -- местные дата и минута съёмки, "days_ahead" -- за сколько дней до события.
Сигналы, отчёты и сводки эти файлы не читают.
"""

import gzip
import json
import os
import re
import shutil
import time
from datetime import datetime, timedelta

import pytz
import requests

from .base_miner import build_logger
from .polymarket_clob_miner import CLOB_BASE, PolymarketClobMiner, _CONNECTION_ERROR_TYPES

# Виды проблем API — у каждого свой интервал оповещений в Telegram (см. _alert).
PROBLEM_TEXT = {
    "rate_limit": "лимит запросов Polymarket (HTTP 429)",
    "blocked": "доступ к Polymarket заблокирован",
    "network": "нет соединения с Polymarket",
    "http": "ошибка API Polymarket",
    "missing_books": "в ответе CLOB не хватает ордербуков",
    "bad_response": "некорректный ответ API Polymarket",
    "no_event": "не найдены события Polymarket",
}


class PolymarketClobMinuteMiner(PolymarketClobMiner):
    def __init__(self, config, cities, telegram, mcfg, logger=None, kind="max"):
        # mcfg — секция minute_miner из config/fav_bot.yaml (см. fav_bot.py); для kind="min" output_dir -- свой
        self.kind = kind
        self.event_prefix = "lowest" if kind == "min" else "highest"
        self.title = f"Майнинг цен Polymarket {kind}"
        self.output_dir_minute = mcfg.output_dir
        self.alert_cooldown_sec = int(getattr(mcfg, "alert_cooldown_sec", 1800))
        self.min_books_ratio = float(getattr(mcfg, "min_books_ratio", 0.9))
        self.gamma_retry_sec = int(getattr(mcfg, "gamma_retry_sec", 600))
        ahead = getattr(mcfg, "ahead_days", [1, 2])
        self.ahead_days = sorted({int(x) for x in (ahead or []) if int(x) > 0})
        self.ahead_dir = getattr(mcfg, "ahead_dir", None) or f"{str(mcfg.output_dir).rstrip('/')}_ahead"
        self._ahead_written = set()    # {(местная дата съёмки, icao, минута)} -- уже записанные минуты «заранее»
        self.compress_after_days = int(getattr(mcfg, "compress_after_days", 3))
        name = "clob_minute_miner" if kind == "max" else "clob_minute_miner_min"
        logger = logger or build_logger(
            "ClobMinuteMiner" if kind == "max" else "ClobMinuteMinerMin", os.path.join(config.paths.log_dir, name), f"{name}.log"
        )
        super().__init__(config, cities, telegram, logger=logger)
        self.output_dir = self.output_dir_minute  # родитель уже загрузил written_keys через переопределённый _load_existing_keys

        self._gamma_failed_at = {}     # {(icao, date): time.time()} — событие не нашлось, повтор не раньше gamma_retry_sec
        self._alert_last_ts = {}       # {problem: time.time()} последнего оповещения
        self._active_problems = set()  # проблемы, о которых уже предупредили и которые ещё не прошли
        self.stats = {}                # {date_utc: {"cycles", "requests", "books_missing", problem: count}} — для сводки
        # icao -> {(label, side, price): value} -- последнее записанное значение каждой цены города: из минутного
        # снимка, а после него -- из записанного изменения (см. _write_changes)
        self._last_values = {}
        self._no_event_logged = None   # последний записанный в лог набор городов без события (пишем только изменения)
        # {date: [icao, ...]} -- города, у которых событие на эту (местную) дату нашлось; для kind="min" по нему
        # ночью майнится факт и строится сводка. Хранится в файле, чтобы пережить перезапуск.
        self._events_path = os.path.join(self.output_dir_minute, "events_seen.json")
        self.events_seen = self._load_events_seen()

    def _load_events_seen(self):
        try:
            with open(self._events_path, "r", encoding="utf-8") as f:
                return {d: set(v) for d, v in json.load(f).items()}
        except (OSError, ValueError):
            return {}

    def _mark_event_seen(self, icao, date_str):
        seen = self.events_seen.setdefault(date_str, set())
        if icao in seen:
            return
        seen.add(icao)
        cutoff = (datetime.now(pytz.utc).date() - timedelta(days=60)).isoformat()
        self.events_seen = {d: v for d, v in self.events_seen.items() if d >= cutoff}
        try:
            os.makedirs(self.output_dir_minute, exist_ok=True)
            tmp = self._events_path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump({d: sorted(v) for d, v in sorted(self.events_seen.items())}, f, ensure_ascii=False)
            os.replace(tmp, self._events_path)
        except OSError as e:
            self.logger.warning(f"⚠️ Не удалось сохранить {self._events_path}: {e}")

    def icaos_with_events(self, dates):
        """Города, у которых событие нашлось хотя бы на одну из дат."""
        return set().union(*(self.events_seen.get(d, set()) for d in dates)) if dates else set()

    # ------------------------------------------------------------------ #
    # Файлы
    # ------------------------------------------------------------------ #

    def _output_path(self, date_str):
        os.makedirs(self.output_dir, exist_ok=True)
        return os.path.join(self.output_dir, f"polymarket_clob_1min_{date_str.replace('-', '_')}.jsonl")

    def _load_existing_keys(self):
        """Уже снятые (date, icao, slot) — только за последние двое суток (старые файлы большие, а
        повторно снять прошедшую минуту всё равно нельзя)."""
        keys = set()
        out_dir = getattr(self, "output_dir_minute", None)
        if not out_dir or not os.path.isdir(out_dir):
            return keys
        today = datetime.now(pytz.utc).date()
        for d in (today - timedelta(days=1), today, today + timedelta(days=1)):
            path = os.path.join(out_dir, f"polymarket_clob_1min_{d.strftime('%Y_%m_%d')}.jsonl")
            if not os.path.exists(path):
                continue
            try:
                with open(path, "r", encoding="utf-8") as f:
                    for line in f:
                        line = line.strip()
                        if line:
                            rec = json.loads(line)
                            keys.add((rec["date"], rec["icao"], rec["snapshot_slot"]))
            except Exception as e:
                self.logger.warning(f"⚠️ Не удалось прочитать {path}: {e}")
        self.logger.info(f"📂 Загружено {len(keys)} уже снятых минут")
        return keys

    # ------------------------------------------------------------------ #
    # Оповещения о проблемах API
    # ------------------------------------------------------------------ #

    def _count(self, key, n=1):
        day = datetime.now(pytz.utc).strftime("%Y-%m-%d")
        s = self.stats.setdefault(day, {})
        s[key] = s.get(key, 0) + n

    def _alert(self, problem, detail):
        """Лог — всегда; Telegram — не чаще alert_cooldown_sec на один вид проблемы."""
        self._count(problem)
        self.logger.error(f"❌ [CLOB-1min {self.kind}] {PROBLEM_TEXT[problem]}: {detail}")
        self._active_problems.add(problem)
        now = time.time()
        last = self._alert_last_ts.get(problem)
        if last is not None and now - last < self.alert_cooldown_sec:
            return
        self._alert_last_ts[problem] = now
        if self.telegram is not None:
            self.telegram.send_message(f"🔴 <b>{self.title}</b>: {PROBLEM_TEXT[problem]}\n{detail}")

    def _resolve(self, problem):
        """Проблема больше не повторяется — одно сообщение, что всё снова в порядке."""
        if problem in self._active_problems:
            self._active_problems.discard(problem)
            self._alert_last_ts.pop(problem, None)
            self.logger.info(f"✅ [CLOB-1min {self.kind}] Снова в порядке: {PROBLEM_TEXT[problem]}")
            if self.telegram is not None:
                self.telegram.send_message(f"✅ <b>{self.title}</b>: снова в порядке ({PROBLEM_TEXT[problem]})")

    def _classify_http(self, exc):
        resp = getattr(exc, "response", None)
        code = getattr(resp, "status_code", None)
        if code == 429:
            return "rate_limit", code
        if code in (401, 403, 451):
            return "blocked", code
        return "http", code

    def _report_connection_down(self, resource):
        # родительский VPN-алерт заменён общими оповещениями _alert (сетевые сбои ловятся в местах запросов)
        pass

    # ------------------------------------------------------------------ #
    # Запросы с проверкой ответов
    # ------------------------------------------------------------------ #

    def _event_markets(self, icao, now_local, quiet=False):
        """Бакеты события города на его локальную дату. Пустой результат (событие ещё не создано или ошибка)
        не кэшируется на весь день, а повторяется не раньше чем через gamma_retry_sec."""
        date_str = now_local.strftime("%Y-%m-%d")
        key = (icao, date_str)
        if self._gamma_cache.get(key):
            return self._gamma_cache[key]
        failed_at = self._gamma_failed_at.get(key)
        if failed_at is not None and time.time() - failed_at < self.gamma_retry_sec:
            return []
        markets = self._fetch_event_markets(icao, now_local, quiet=quiet)
        if markets:
            self._gamma_cache[key] = markets
            self._gamma_failed_at.pop(key, None)
            self._mark_event_seen(icao, date_str)
        else:
            self._gamma_failed_at[key] = time.time()
        return markets

    def _fetch_order_books(self, token_ids):
        """{token_id: book} по батчам; ошибки классифицируются и уходят в _alert."""
        result = {}
        ok_problems = {"rate_limit", "blocked", "network", "http", "bad_response"}
        failed = set()
        for i in range(0, len(token_ids), self.batch_chunk_size):
            chunk = token_ids[i:i + self.batch_chunk_size]
            self._count("requests")
            try:
                resp = requests.post(f"{CLOB_BASE}/books", json=[{"token_id": t} for t in chunk], timeout=20)
                resp.raise_for_status()
                data = resp.json()
                if not isinstance(data, list):
                    raise ValueError(f"ожидался список ордербуков, получено: {str(data)[:200]}")
                for book in data:
                    if isinstance(book, dict) and book.get("asset_id"):
                        result[book["asset_id"]] = book
            except requests.exceptions.HTTPError as e:
                problem, code = self._classify_http(e)
                failed.add(problem)
                body = (getattr(e.response, "text", "") or "")[:200]
                self._alert(problem, f"/books HTTP {code}: {body}")
            except _CONNECTION_ERROR_TYPES as e:
                failed.add("network")
                self._alert("network", f"/books: {e}")
            except ValueError as e:
                failed.add("bad_response")
                self._alert("bad_response", f"/books: {e}")
        for problem in ok_problems - failed:
            self._resolve(problem)
        return result

    # ------------------------------------------------------------------ #
    # Один проход
    # ------------------------------------------------------------------ #

    def _current_minute_label(self, now_local):
        return now_local.strftime("%H:%M")

    def run_cycle(self):
        """
        Снимает текущую минуту по всем городам, у которых она ещё не снята. Возвращает
        {icao: {"now_local", "date", "slot", "buckets": [{"label", "yes_token", "no_token",
        "bid_yes", "ask_yes", "bid_no", "ask_no"}, ...]}} — только по городам, снятым на этом проходе.
        """
        self._count("cycles")
        due = []
        for icao, info in self.cities.items():
            try:
                now_local = datetime.now(pytz.timezone(info["tz"]))
                slot = self._current_minute_label(now_local)
                date_str = now_local.strftime("%Y-%m-%d")
                if (date_str, icao, slot) not in self.written_keys:
                    due.append((icao, now_local, slot, date_str))
            except Exception as e:
                self.logger.error(f"⚠️ Ошибка определения минуты {icao}: {e}")
        if not due:
            return {}

        city_markets, no_event = {}, []
        for icao, now_local, _, _ in due:
            markets = self._event_markets(icao, now_local)
            city_markets[icao] = markets
            if not markets:
                no_event.append(icao)
        # Рынок минимальной температуры есть не у всех городов -- для kind="min" отсутствие событий не проблема API.
        if self.kind == "max" and no_event and len(no_event) == len(due):
            self._alert("no_event", f"ни у одного из {len(due)} городов (например, {', '.join(no_event[:5])})")
        else:
            self._resolve("no_event")
        no_event_set = frozenset(no_event)
        if no_event_set != self._no_event_logged:
            self._no_event_logged = no_event_set
            if no_event:
                self.logger.info(f"ℹ️ [CLOB-1min {self.kind}] Нет события у {len(no_event)} городов: {', '.join(sorted(no_event))}")

        # события на завтра/послезавтра: (icao, now_local, slot, дата съёмки, дней вперёд, бакеты)
        ahead = []
        for icao, now_local, slot, date_str in due:
            if (date_str, icao, slot) in self._ahead_written:
                continue
            for k in self.ahead_days:
                mk = self._event_markets(icao, now_local + timedelta(days=k), quiet=True)
                if mk:
                    ahead.append((icao, now_local, slot, date_str, k, mk))

        token_ids = list(dict.fromkeys(
            [t for icao, _, _, _ in due for m in city_markets[icao] for t in (m["yes_token"], m["no_token"])] +
            [t for *_, mk in ahead for m in mk for t in (m["yes_token"], m["no_token"])]
        ))
        if not token_ids:
            return {}

        books = self._fetch_order_books(token_ids)
        missing = [t for t in token_ids if t not in books]
        if missing:
            self._count("books_missing", len(missing))
        if books and len(books) < self.min_books_ratio * len(token_ids):
            self._alert("missing_books", f"получено {len(books)} из {len(token_ids)} запрошенных токенов")
        elif books:
            self._resolve("missing_books")

        result = {}
        if not books:
            return result  # запрос не удался целиком — минуту не пишем, проблема уже в логе/Telegram
        for icao, now_local, slot, date_str in due:
            markets = city_markets[icao]
            if not markets:
                continue
            buckets = []
            for m in markets:
                bid_yes, ask_yes = self._best_bid_ask(books.get(m["yes_token"]))
                bid_no, ask_no = self._best_bid_ask(books.get(m["no_token"]))
                buckets.append({"label": m["label"], "yes_token": m["yes_token"], "no_token": m["no_token"],
                                "bid_yes": bid_yes, "ask_yes": ask_yes, "bid_no": bid_no, "ask_no": ask_no})
            self._write_minute(icao, date_str, slot, now_local.isoformat(), buckets)
            result[icao] = {"now_local": now_local, "date": date_str, "slot": slot, "buckets": buckets}
        if ahead:
            self._write_ahead(ahead, books)

        # кэш Gamma за прошедшие даты города больше не нужен (сегодня и даты «заранее» остаются)
        keep = {}
        for icao, now_local, _, d in due:
            keep[icao] = {d} | {(now_local + timedelta(days=k)).strftime("%Y-%m-%d") for k in self.ahead_days}
        for key in [k for k in self._gamma_cache if k[0] in keep and k[1] not in keep[k[0]]]:
            del self._gamma_cache[key]
        for key in [k for k in self._gamma_failed_at if k[0] in keep and k[1] not in keep[k[0]]]:
            del self._gamma_failed_at[key]
        return result

    def _write_ahead(self, ahead, books):
        """Цены событий на завтра/послезавтра -- в <output_dir>_ahead, файл по местной дате съёмки."""
        os.makedirs(self.ahead_dir, exist_ok=True)
        by_file = {}
        for icao, now_local, slot, snap_date, k, markets in ahead:
            for m in markets:
                bid_yes, ask_yes = self._best_bid_ask(books.get(m["yes_token"]))
                bid_no, ask_no = self._best_bid_ask(books.get(m["no_token"]))
                by_file.setdefault(snap_date, []).append({
                    "date": (now_local + timedelta(days=k)).strftime("%Y-%m-%d"), "icao": icao,
                    "city": self.cities[icao]["name"], "days_ahead": k, "snapshot_date": snap_date,
                    "snapshot_slot": slot, "snapshot_timestamp": now_local.isoformat(), "bucket": m["label"],
                    "bid_yes": bid_yes, "ask_yes": ask_yes, "bid_no": bid_no, "ask_no": ask_no,
                })
            self._ahead_written.add((snap_date, icao, slot))
        for snap_date, recs in by_file.items():
            path = os.path.join(self.ahead_dir, f"polymarket_clob_1min_ahead_{snap_date.replace('-', '_')}.jsonl")
            with open(path, "a", encoding="utf-8") as f:
                for r in recs:
                    f.write(json.dumps(r, ensure_ascii=False) + "\n")

    def _write_minute(self, icao, date_str, slot, snapshot_ts, buckets):
        path = self._output_path(date_str)
        with open(path, "a", encoding="utf-8") as f:
            for b in buckets:
                record = {
                    "date": date_str, "icao": icao, "city": self.cities[icao]["name"],
                    "snapshot_slot": slot, "snapshot_timestamp": snapshot_ts, "bucket": b["label"],
                    "bid_yes": b["bid_yes"], "ask_yes": b["ask_yes"], "bid_no": b["bid_no"], "ask_no": b["ask_no"],
                }
                f.write(json.dumps(record, ensure_ascii=False) + "\n")
        self.written_keys.add((date_str, icao, slot))
        self._last_values[icao] = {(b["label"], side, price): b[field] for b in buckets for side, price, field in (("yes", "bid", "bid_yes"), ("yes", "ask", "ask_yes"), ("no", "bid", "bid_no"), ("no", "ask", "ask_no"))}

    def _changes_path(self, date_str):
        d = os.path.join(self.output_dir, "changes")
        os.makedirs(d, exist_ok=True)
        return os.path.join(d, f"polymarket_clob_changes_{date_str.replace('-', '_')}.jsonl")

    def _write_changes(self, icao, date_str, now_local, buckets, threshold_cents):
        """
        Изменения цен из частой проверки -- по строке на каждое значение (корзина × Yes/No × bid/ask), которое
        сдвинулось на threshold_cents и больше от последнего записанного значения этого ключа (базой служит минутный
        снимок, после него -- записанное изменение). Появление и исчезновение цены (null) пишутся всегда. Минутные
        файлы при этом не трогаются. Возвращает число записанных изменений.
        """
        last = self._last_values.setdefault(icao, {})
        time_str, ts = now_local.strftime("%H:%M:%S"), now_local.isoformat()
        out = []
        for b in buckets:
            for side, price, field in (("yes", "bid", "bid_yes"), ("yes", "ask", "ask_yes"), ("no", "bid", "bid_no"), ("no", "ask", "ask_no")):
                key = (b["label"], side, price)
                new, old = b[field], last.get(key)
                if new is None and old is None:
                    continue
                if new is not None and old is not None and abs(new - old) * 100 < threshold_cents - 1e-9:
                    continue
                out.append({"date": date_str, "icao": icao, "city": self.cities[icao]["name"], "time": time_str,
                            "timestamp": ts, "bucket": b["label"], "side": side, "price": price,
                            "value": new, "prev": old})
                last[key] = new
        if out:
            with open(self._changes_path(date_str), "a", encoding="utf-8") as f:
                for rec in out:
                    f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        return len(out)

    def fetch_live(self, icaos, save_change_cents=None):
        """
        Быстрый снимок цен только по городам icaos — для частого мониторинга между минутными проходами (см.
        fav_bot.py, fast_monitor). Минутные файлы не трогаются; если save_change_cents задан, в отдельный файл
        изменений (changes/polymarket_clob_changes_<дата>.jsonl) пишутся только сдвинувшиеся значения -- см.
        _write_changes. Бакеты — из кэша Gamma,
        уже собранного минутным проходом; город без кэша пропускается. Возвращает тот же формат, что run_cycle,
        но slot — с секундами ("HH:MM:SS").
        """
        cities, token_ids = [], []
        for icao in icaos:
            now_local = datetime.now(pytz.timezone(self.cities[icao]["tz"]))
            markets = self._gamma_cache.get((icao, now_local.strftime("%Y-%m-%d")))
            if markets:
                cities.append((icao, now_local, markets))
                token_ids += [t for m in markets for t in (m["yes_token"], m["no_token"])]
        if not token_ids:
            return {}
        books = self._fetch_order_books(list(dict.fromkeys(token_ids)))
        if not books:
            return {}
        result = {}
        for icao, now_local, markets in cities:
            buckets = []
            for m in markets:
                bid_yes, ask_yes = self._best_bid_ask(books.get(m["yes_token"]))
                bid_no, ask_no = self._best_bid_ask(books.get(m["no_token"]))
                buckets.append({"label": m["label"], "yes_token": m["yes_token"], "no_token": m["no_token"],
                                "bid_yes": bid_yes, "ask_yes": ask_yes, "bid_no": bid_no, "ask_no": ask_no})
            snap = {"now_local": now_local, "date": now_local.strftime("%Y-%m-%d"),
                    "slot": now_local.strftime("%H:%M:%S"), "buckets": buckets}
            if save_change_cents is not None:
                n = self._write_changes(icao, snap["date"], now_local, buckets, save_change_cents)
                if n:
                    self._count("fast_changes", n)
            result[icao] = snap
        return result

    def prune_written_keys(self, keep_dates):
        """Не копить в памяти ключи прошедших дней (1440 минут × 47 городов в сутки)."""
        self.written_keys = {k for k in self.written_keys if k[0] in keep_dates}
        self._ahead_written = {k for k in self._ahead_written if k[0] in keep_dates}

    # ------------------------------------------------------------------ #
    # Сводка майнинга за дату
    # ------------------------------------------------------------------ #

    def compress_old(self):
        """Сжимает в gzip файлы минутных цен (и changes/, и _ahead) за даты старше compress_after_days дней (UTC):
        JSONL сжимается в 10-15 раз, отчёты читают и .jsonl.gz. Возвращает (файлов, байт до, байт после)."""
        if self.compress_after_days <= 0:
            return 0, 0, 0
        cutoff = (datetime.now(pytz.utc).date() - timedelta(days=self.compress_after_days)).strftime("%Y_%m_%d")
        n = before = after = 0
        for d in (self.output_dir_minute, os.path.join(self.output_dir_minute, "changes"), self.ahead_dir):
            if not os.path.isdir(d):
                continue
            for name in sorted(os.listdir(d)):
                m = re.search(r"_(\d{4}_\d{2}_\d{2})\.jsonl$", name)
                if not m or m.group(1) >= cutoff:
                    continue
                src = os.path.join(d, name)
                tmp = src + ".gz.tmp"
                try:
                    with open(src, "rb") as fi, gzip.open(tmp, "wb", compresslevel=6) as fo:
                        shutil.copyfileobj(fi, fo, 1 << 20)
                    size_in, size_out = os.path.getsize(src), os.path.getsize(tmp)
                    os.replace(tmp, src + ".gz")
                    os.remove(src)
                    n, before, after = n + 1, before + size_in, after + size_out
                except Exception as e:
                    self.logger.warning(f"⚠️ Не удалось сжать {src}: {e}")
                    if os.path.exists(tmp):
                        os.remove(tmp)
        if n:
            self.logger.info(f"🗜️ [CLOB-1min {self.kind}] Сжато файлов: {n}, {before / 1e6:.0f} МБ -> {after / 1e6:.0f} МБ")
        return n, before, after

    def day_coverage(self, date_str):
        """{icao: число снятых минут} по файлу даты (локальная дата городов)."""
        counts = {}
        path = self._output_path(date_str)
        if not os.path.exists(path):
            return counts
        seen = set()
        with open(path, "r", encoding="utf-8") as f:
            for line in f:
                try:
                    rec = json.loads(line)
                except (ValueError, json.JSONDecodeError):
                    continue
                key = (rec.get("icao"), str(rec.get("snapshot_slot"))[:5])  # частые снимки "HH:MM:SS" — в свою минуту
                if key not in seen:
                    seen.add(key)
                    counts[key[0]] = counts.get(key[0], 0) + 1
        return counts
