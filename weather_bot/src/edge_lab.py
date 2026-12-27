#!/usr/bin/env python3
"""
edge_lab.py — проверка кандидатов в стратегии на настоящих bid/ask, которые накопил бот.

1. Сжимает сырые цены (15-минутные polymarket_clob, минутные polymarket_clob_1min, рынки min, цены «заранее») в
   компактные файлы <out>/pack/<набор>_<дата>.npz, один файл на день. Повторный запуск добавляет только новые дни.
   Папку pack можно унести с сервера и считать по ней что угодно.
2. Прогоняет правила и печатает таблицы. Вывод латиницей: его смотрят через ssh из PowerShell. Копия -- <out>/report.txt,
   все сделки правил -- <out>/trades.csv.

Правила (все решения -- только по данным на момент входа, итог -- факт Polymarket, комиссия тейкера 0.01*p*(1-p)):
  REACH  -- днём покупаем Yes лидера, если его температура по METAR уже достигнута, термометр всё ещё у максимума и
            стакан узкий (рынок в этот момент переоценивает «ещё один градус»); рядом -- те же условия без «достигнут»;
  BEST   -- то же событие «теплее уже не станет» более дешёвой из двух ставок: Yes лидера или No корзины над ним (No
            выигрывает всегда, когда выигрывает Yes лидера, и ещё если станет теплее сразу на две корзины);
  NOON   -- то же правило, но окно не по местным часам, а по солнцу: 12:30-15:30 солнечного времени;
  CEIL   -- днём по местному времени покупаем No корзины на одну ступень ГОРЯЧЕЕ лидера (лидер -- самый дорогой Yes);
  CEIL-M -- то же лимитной заявкой: ждём, пока кто-то продаст No по нашей цене;
  FLOOR  -- зеркально для рынков min: утром No корзины на ступень ХОЛОДНЕЕ лидера;
  LEAD   -- покупка Yes лидера днём при узком стакане (США и остальные отдельно);
  BOT    -- нынешний вход бота: первое касание ask 73-80;
  AHEAD  -- лидер и корзина над ним за день до события (цены «заранее»);
  ARB    -- минуты, когда все Yes (или все No) вместе дешевле гарантированной выплаты;
  SPEED  -- цена новой корзины через N минут после METAR, поднявшего максимум дня: сколько стоит скорость;
  PRICE  -- то же, что NOON, но без METAR: «максимум достигнут» = все корзины холоднее лидера уже стоят почти ноль.

ГЛАВНОЕ ПРАВИЛО И КРИТЕРИЙ записаны 27.12.2026, до того как кто-либо видел результат на новых данных:
  правило   -- NOON spread<=5, только Азия и США;
  данные    -- «новые», то есть не участвовавшие в подборе: 24.10-05.12 и после 23.12 для всех городов и все дни для
               городов, которых нет в edge_lab_metar.npz;
  GO        -- не меньше 100 сделок, в среднем не меньше +1.5 цента с контракта и нижняя 90%-я граница выше нуля;
  NO-GO     -- не меньше 100 сделок и средний результат не выше нуля;
  UNCLEAR   -- всё остальное: торговать рано, копить сделки на бумаге.
Деление на регионы найдено на 33 городах подбора и подтвердилось (по ценам, без METAR) на городах вне подбора.

METAR -- открытые данные NOAA, лежат рядом в edge_lab_metar.npz (33 станции, 17.09-23.12.2026). Остальные станции и свежие
дни скрипт сам скачивает из архива IEM (mesonet.agron.iastate.edu), по одному запросу, в <out>/metar; без сети работает
на том, что есть. Станции, у которых максимум METAR не совпадает с итогом рынка, из правил с METAR исключаются.

Запуск из папки weather_bot:  nice -n 15 python -m src.edge_lab
Память -- один день за раз (около 100 МБ). Кроме своей папки <out>, ничего не меняет.
"""
import argparse
import glob
import json
import os
import re
import sys
import time
import urllib.parse
import urllib.request
from array import array
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import numpy as np

from .cities import CITIES
from .fav_minute_report import data_files, open_text, sig

# набор: (папка в data_mining, цены «заранее», рынок)
SETS = {
    "max15": ("polymarket_clob", False, "max"),
    "max1": ("polymarket_clob_1min", False, "max"),
    "max1a": ("polymarket_clob_1min_ahead", True, "max"),
    "min1": ("polymarket_clob_1min_min", False, "min"),
    "min1a": ("polymarket_clob_1min_min_ahead", True, "min"),
}
FACTS = {"max": "polymarket_gamma", "min": "polymarket_gamma_min"}
METAR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "edge_lab_metar.npz")
METAR_DELAY = 10                    # минут от наблюдения до появления METAR в открытых источниках
# долгота аэропортов: солнечное время отличается от местных часов на величину до двух часов (Мадрид)
LON = {"KLGA": -73.9, "KLAX": -118.4, "KORD": -87.9, "KDAL": -96.9, "KMIA": -80.3, "KHOU": -95.3, "KSFO": -122.4, "KSEA": -122.3,
       "KATL": -84.4, "KBKF": -104.8, "KAUS": -97.7, "MMMX": -99.1, "EGLC": 0.1, "EDDM": 11.8, "LEMD": -3.6, "EHAM": 4.8,
       "EFHK": 25.0, "RKSI": 126.5, "RKPK": 128.9, "RJTT": 139.8, "ZSPD": 121.8, "ZUCK": 106.6, "ZUUU": 104.0, "WSSS": 104.0,
       "VILK": 80.9, "WMKK": 101.7, "NZWN": 174.8, "SAEZ": -58.5, "SBGR": -46.5, "ZGGG": 113.3, "OEJN": 39.2, "LTFM": 28.7, "ZHCC": 113.8,
       "CYYZ": -79.6, "MPMG": -79.6, "LFPG": 2.5, "LIMC": 8.7, "EPWA": 21.0, "LTAC": 33.0, "LLBG": 34.9, "UUWW": 37.3, "FACT": 18.6,
       "OPKC": 67.2, "ZBAA": 116.6, "ZGSZ": 113.8, "ZHHH": 114.2, "ZSQD": 120.1, "ZSJN": 117.2, "RPLL": 121.0, "RCSS": 121.5, "VHHH": 113.9}
IEM = "https://mesonet.agron.iastate.edu/cgi-bin/request/asos.py"
METAR_FROM = "2026-09-17"
NOT_BY_METAR = {"VHHH", "LFPG"}     # Гонконг рынок считает по обсерватории, Париж -- не по этому аэропорту: правила с METAR не для них
STATION_OK = 0.8                    # доля дней, когда максимум METAR попадает в выигравшую корзину; ниже -- станция не та
FIELDS = ("by", "ay", "bn", "an")   # bid/ask Yes, bid/ask No; в файлах -- десятые доли цента, -1 -- цены нет
PERIODS = (("A sep18-oct23", "0000", "2026-10-23"), ("B oct24-dec05", "2026-10-24", "2026-12-05"), ("C dec06-", "2026-12-06", "9999"))


# ───────────────────────── упаковка ─────────────────────────
def split_line(line, ahead):
    """Быстрый разбор строки майнера (порядок ключей у него постоянный) -> (дата события, icao, дней вперёд, минута,
    корзина, bid_yes, ask_yes, bid_no, ask_no) строками; None, если строка битая. Иной формат -- через json."""
    p = line.split('"')
    if not ahead and len(p) == 33 and p[13] == "snapshot_slot" and p[25] == "bid_yes" and p[31] == "ask_no":
        return p[3], p[7], 0, p[15], p[23], p[26], p[28], p[30], p[32]
    if ahead and len(p) == 39 and p[13] == "days_ahead" and p[31] == "bid_yes" and p[37] == "ask_no":
        return p[3], p[7], int(p[14].strip(" :,")), p[21], p[29], p[32], p[34], p[36], p[38]
    try:
        r = json.loads(line)
        return (str(r["date"])[:10], r["icao"], int(r.get("days_ahead") or 0), r["snapshot_slot"], str(r["bucket"]),
                *(str(r.get(k)) for k in ("bid_yes", "ask_yes", "bid_no", "ask_no")))
    except (ValueError, KeyError, TypeError):
        return None


class Prices(dict):
    """Кэш «кусок строки с ценой» -> десятые доли цента."""
    def __missing__(self, s):
        try:
            v = float(s.strip(" :,}\r\n"))
            v = -1 if v != v else int(round(v * 1000))
        except ValueError:
            v = -1
        self[s] = v
        return v


def read_lines(path):
    """Строки файла; оборванный архив или битые байты -- всё, что было до повреждения."""
    try:
        with open_text(path) as f:
            yield from f
    except (EOFError, OSError, UnicodeDecodeError) as e:
        print(f"  {os.path.basename(path)}: damaged, used up to the break ({type(e).__name__})", flush=True)


def pack_file(path, ahead, out):
    """Один сырой файл (сутки) -> npz: матрицы корзина x минута по каждой из четырёх цен. Возвращает число строк."""
    rows, meta, price, slots = {}, [], Prices(), {}
    ri, ti, vals = array("i"), array("h"), [array("h") for _ in FIELDS]
    cur, seen, n = None, {}, 0
    for line in read_lines(path):
        r = split_line(line, ahead)
        if r is None:
            continue
        day, ic, k, slot, lab = r[:5]
        t = slots.get(slot)
        if t is None:
            m = re.search(r"(\d{1,2}):(\d{2})", slot)
            if not m:
                continue
            t = slots[slot] = int(m.group(1)) * 60 + int(m.group(2))
        # у отрицательных температур майнер теряет минус, и в событии бывают две корзины с одной подписью:
        # различаем их по порядку внутри одной минуты
        g = (ic, k, day, t)
        if g != cur:
            cur, seen = g, {}
        occ = seen.get(lab, 0)
        seen[lab] = occ + 1
        key = (ic, k, day, lab, occ)
        i = rows.get(key)
        if i is None:
            i = rows[key] = len(meta)
            meta.append([ic, day, k, lab, occ])
        ri.append(i)
        ti.append(t)
        for a, s in zip(vals, r[5:]):
            a.append(price[s])
        n += 1
    if not n:
        return 0
    ri, ti = np.frombuffer(ri, dtype=np.int32), np.frombuffer(ti, dtype=np.int16)
    mins, col = np.unique(ti, return_inverse=True)
    arr = {}
    for name, a in zip(FIELDS, vals):
        m = np.full((len(meta), len(mins)), -1, dtype=np.int16)
        m[ri, col] = np.frombuffer(a, dtype=np.int16)
        arr[name] = np.diff(m, axis=1, prepend=np.int16(0)).astype(np.int16)   # по времени почти всё нули -- сильно жмётся
    tmp = out + ".tmp.npz"
    np.savez_compressed(tmp, t=mins, meta=np.array(json.dumps(meta, ensure_ascii=False)), **arr)
    os.replace(tmp, out)
    return n


def pack_all(data, out, since):
    """Пакует все завершённые дни, которых ещё нет в <out>/pack."""
    folder = os.path.join(out, "pack")
    os.makedirs(folder, exist_ok=True)
    now = datetime.now(timezone.utc)
    for name, (sub, ahead, _) in SETS.items():
        files = data_files(os.path.join(data, sub))
        done = new = lines = 0
        t0 = time.time()
        for path in files:
            m = re.search(r"(\d{4})_(\d{2})_(\d{2})\.jsonl(?:\.gz)?$", os.path.basename(path))
            if not m:
                continue
            day = "-".join(m.groups())
            if since and day < since:
                continue
            # файл суток дописывается, пока день не кончится в самом западном городе
            if now < datetime(*map(int, m.groups()), tzinfo=timezone.utc) + timedelta(days=1, hours=10):
                continue
            dst = os.path.join(folder, f"{name}_{day}.npz")
            if os.path.exists(dst):
                done += 1
                continue
            lines += pack_file(path, ahead, dst)
            new += 1
        print(f"pack {name:6s} files {len(files):3d}  ready {done:3d}  new {new:3d}  lines {lines / 1e6:6.2f}M  {time.time() - t0:5.0f}s", flush=True)


# ───────────────────────── события ─────────────────────────
def order_buckets(labs):
    """Корзины события от холодной к горячей: [(номер в файле, нижняя граница, верхняя граница)] или None, если порядок не
    восстановить. Минус в подписях теряется ("-5°C" -> "5°C"): всё событие ниже нуля -- числа идут в обратную сторону;
    событие через ноль -- числа в порядке файла сначала убывают, потом растут."""
    s = [sig(x) for x in labs]
    lo = [i for i, (k, _) in enumerate(s) if k == "lo"]
    hi = [i for i, (k, _) in enumerate(s) if k == "hi"]
    if len(lo) != 1 or len(hi) != 1 or any(not n for _, n in s) or len(s) < 5:
        return None
    a, b = s[lo[0]][1][-1], s[hi[0]][1][0]
    ex = [i for i in range(len(s)) if i not in (lo[0], hi[0])]
    v = [s[i][1][0] for i in ex]

    def build(order, sign, sa, sb):
        mid = [(i, *sorted((g * s[i][1][0], g * s[i][1][-1]))) for i, g in zip(order, sign)]
        return [(lo[0], -np.inf, sa * a)] + mid + [(hi[0], sb * b, np.inf)]

    if len(set(v)) == len(v):
        if a < min(v) and max(v) < b:
            return build([ex[i] for i in np.argsort(v)], [1] * len(v), 1, 1)
        if a > max(v) and min(v) > b:
            return build([ex[i] for i in np.argsort(v)[::-1]], [-1] * len(v), -1, -1)
    for order in (ex, ex[::-1]):
        w = [s[i][1][0] for i in order]
        z = int(np.argmin(w))
        if w[z] == 0 and all(x == w[0] - i for i, x in enumerate(w[:z + 1])) and all(x == i for i, x in enumerate(w[z:])):
            return build(order, [-1] * z + [1] * (len(w) - z), -1, 1)
    return None


def fetch_metar(folder, url=IEM, pause=1.0, since="", until=""):
    """Докачивает из архива IEM то, чего нет в edge_lab_metar.npz: станции без данных целиком, остальные -- с последнего дня.
    Один файл <folder>/<icao>.csv на станцию, моложе 12 часов не перекачивается. Ошибки сети не мешают проверке.
    since/until -- вместо этого все станции за указанные даты (для edge_tape), скачанное не перекачивается."""
    os.makedirs(folder, exist_ok=True)
    base, last = {}, METAR_FROM
    if os.path.exists(METAR) and not since:
        z = np.load(METAR)
        base = {str(x) for x in z["stations"]}
        last = (datetime.fromisoformat(str(z["t0"])) + timedelta(minutes=int(z["dm"].sum()) - 2880)).strftime("%Y-%m-%d")
    end = datetime.fromisoformat(until) + timedelta(days=2) if until else datetime.now(timezone.utc) + timedelta(days=1)
    got = bad = 0
    t0 = time.time()
    for ic in sorted(set(CITIES) - NOT_BY_METAR):
        path = os.path.join(folder, ic + ".csv")
        if os.path.exists(path) and (since or time.time() - os.path.getmtime(path) < 12 * 3600):
            got += 1
            continue
        a = datetime.fromisoformat(last if ic in base else since or METAR_FROM)
        st = ic[1:] if ic.startswith("K") else ic
        if ic == "KBKF" and (not since or since >= "2026-11-30"):
            st = "DEN"                                                              # Денвер с декабря считается по KDEN
        q = [("station", st), ("data", "tmpc"), ("year1", a.year), ("month1", a.month), ("day1", a.day), ("year2", end.year),
             ("month2", end.month), ("day2", end.day), ("tz", "Etc/UTC"), ("format", "onlycomma"), ("latlon", "no"), ("elev", "no"),
             ("missing", "empty"), ("trace", "empty"), ("direct", "no"), ("report_type", 3), ("report_type", 4)]
        for k in range(3):
            try:
                with urllib.request.urlopen(url + "?" + urllib.parse.urlencode(q), timeout=40) as r:
                    text = r.read().decode("utf-8", "replace")
                if not text.startswith("station,valid"):
                    raise ValueError(text[:60])
                with open(path + ".tmp", "w", encoding="utf-8") as f:
                    f.write(text)
                os.replace(path + ".tmp", path)
                got += 1
                break
            except (OSError, ValueError) as e:
                err = f"{type(e).__name__} {e}"[:90]
                time.sleep(pause * 3 * (k + 1))
        else:
            bad += 1
            print(f"  metar {ic}: {err}", flush=True)
            if bad == 2 and not got:
                print("  metar: archive is not reachable, going on without it", flush=True)
                break
        time.sleep(pause)
    print(f"metar from IEM: stations {got}, failed {bad}  {time.time() - t0:.0f}s", flush=True)


def add_metar_csv(out, folder):
    """Добавляет скачанные станции и дни; если за день есть оба источника, берётся тот, где наблюдений больше."""
    new = defaultdict(lambda: ([], []))
    for path in glob.glob(os.path.join(folder, "*.csv")):
        ic = os.path.basename(path)[:-4]
        tz, seen = city_tz(ic), set()
        with open(path, encoding="utf-8") as f:
            for line in f:
                p = line.rstrip("\r\n").split(",")
                try:
                    x, v = datetime.strptime(p[1], "%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc), round(float(p[2]), 1)
                except (ValueError, IndexError):
                    continue            # заголовок или пропуск температуры
                if x in seen or not -60 < v < 60:
                    continue
                seen.add(x)
                x = x.astimezone(tz)
                a = new[(ic, x.strftime("%Y-%m-%d"))]
                a[0].append(x.hour * 60 + x.minute)
                a[1].append(v)
    for k, (m, v) in new.items():
        if len(m) > len(out.get(k, ((), ()))[0]):
            i = np.argsort(m, kind="stable")
            out[k] = (np.array(m)[i], np.array(v)[i])
    return out


def load_metar():
    """{(icao, местная дата): (минуты местных суток, температура °C)}; пусто, если файла нет."""
    if not os.path.exists(METAR):
        return {}
    z = np.load(METAR)
    st, t0 = [str(x) for x in z["stations"]], datetime.fromisoformat(str(z["t0"])).replace(tzinfo=timezone.utc)
    mins, temp, out = np.cumsum(z["dm"]), np.cumsum(z["t"].astype(np.int32)) / 10, defaultdict(lambda: ([], []))
    tz = [city_tz(x) for x in st]
    for i, m, t in zip(z["s"], mins, temp):
        x = (t0 + timedelta(minutes=int(m))).astimezone(tz[i])
        a = out[(st[i], x.strftime("%Y-%m-%d"))]
        a[0].append(x.hour * 60 + x.minute)
        a[1].append(t)
    return {k: (np.array(a), np.array(b)) for k, (a, b) in out.items()}


def load_facts(data):
    """{(рынок, дата, icao): подпись выигравшей корзины (sig)} из месячных файлов факта."""
    out = {}
    for kind, sub in FACTS.items():
        for p in glob.glob(os.path.join(data, sub, "polymarket_gamma_????_??.jsonl")):
            with open(p, encoding="utf-8") as f:
                for line in f:
                    try:
                        r = json.loads(line)
                        out[(kind, str(r["date"])[:10], r["icao"])] = sig(r["bucket"])
                    except (ValueError, KeyError):
                        continue
    return out


def events(folder, name, facts, stat):
    """По одному событию: dict(ic, d, k, t, win, by, ay, bn, an) -- корзины от холодной к горячей, цены в центах, NaN --
    цены нет. Событие без факта или с невосстановимым порядком корзин пропускается (stat -- счётчики)."""
    kind = SETS[name][2]
    for path in sorted(glob.glob(os.path.join(folder, f"{name}_????-??-??.npz"))):
        z = np.load(path)
        t, meta = z["t"], json.loads(str(z["meta"]))
        arr = {k: np.cumsum(z[k], axis=1, dtype=np.int32) for k in FIELDS}
        groups = defaultdict(list)
        for i, (ic, day, k, lab, occ) in enumerate(meta):
            groups[(ic, day, k)].append(i)
        for (ic, day, k), idx in groups.items():
            cnt = {i: int((arr["ay"][i] >= 0).sum() + (arr["by"][i] >= 0).sum()) for i in idx}
            first = {meta[i][3]: cnt[i] for i in idx if meta[i][4] == 0}
            idx = [i for i in idx if meta[i][4] == 0 or cnt[i] > first.get(meta[i][3], 0) / 2]   # случайный повтор снимка
            stat["events"] += 1
            order = order_buckets([meta[i][3] for i in idx])
            win = facts.get((kind, day, ic))
            if order is None or win is None:
                stat["no_order" if order is None else "no_fact"] += 1
                continue
            val = np.array([x[1:] for x in order])
            idx = [idx[x[0]] for x in order]
            hit = [j for j, i in enumerate(idx) if sig(meta[i][3]) == win]
            if len(hit) != 1:
                stat["fact_unclear"] += 1
                continue
            stat["used"] += 1
            e = dict(ic=ic, d=day, k=k, t=t, win=hit[0], lab=[meta[i][3] for i in idx], val=val)
            for f in FIELDS:
                m = arr[f][idx].astype(np.float32) / 10
                m[m < 0] = np.nan
                e[f] = m
            # у почти решённой корзины продавцов Yes уже нет: ask пропадает, bid остаётся высоким
            e["y"] = np.where(np.isnan(e["ay"]) & (e["by"] >= 50), 100.0, e["ay"]).astype(np.float32)
            yield e


# ───────────────────────── правила ─────────────────────────
def fee(p):
    return p * (100 - p) / 10000   # центов с контракта: 0.01 * p * (1 - p)


def region(ic):
    return "US" if ic[0] == "K" else "Asia" if ic[0] in "RVWZN" or ic == "OPKC" else "EMEA" if ic[0] in "EFLOU" else "Americas"


SEEN_CITIES = set()                 # города подбора -- станции из edge_lab_metar.npz
SEEN_DAYS = (("2026-09-18", "2026-10-23"), ("2026-12-06", "2026-12-23"))


def is_new(row):
    """Сделка, которой не было в данных подбора правил: другой город или другой день."""
    return row[1] not in SEEN_CITIES or not any(a <= row[0] <= b for a, b in SEEN_DAYS)


class Book:
    """Сделки всех правил и печать таблиц."""
    def __init__(self):
        self.tr = defaultdict(list)

    def add(self, rule, e, price, won, t, maker=False, extra=""):
        price = float(price)
        self.tr[rule].append((e["d"], e["ic"], int(t), round(price, 1), int(won), (100.0 if won else 0.0) - price - (0 if maker else fee(price)), extra))

    @staticmethod
    def stats(rows, seed=1, reps=2000, q=2.5):
        """Среднее в центах, интервал (по умолчанию 95%) и P(<=0): бутстрап по дням (сделки одного дня зависимы)."""
        by = defaultdict(lambda: [0.0, 0])
        for r in rows:
            by[r[0]][0] += r[5]
            by[r[0]][1] += 1
        s, n = (np.array(x, dtype=float) for x in zip(*by.values()))
        k = np.random.default_rng(seed).integers(0, len(s), (reps, len(s)))
        m = s[k].sum(1) / n[k].sum(1)
        return s.sum() / n.sum(), np.percentile(m, q), np.percentile(m, 100 - q), float((m <= 0).mean()), len(s)

    def line(self, rule, rows, nev=0):
        if len(rows) < 8:
            return f"{rule:34s} n {len(rows):4d}"
        m, a, b, p, nd = self.stats(rows)
        pr, w = np.mean([r[3] for r in rows]), 100 * np.mean([r[4] for r in rows])
        return (f"{rule:34s} n {len(rows):4d}  /day {len(rows) / nd:4.1f}  price {pr:5.1f}  win {w:5.1f}%  "
                f"pnl {m:+6.2f}c [{a:+6.2f};{b:+6.2f}]  P<=0 {p:.3f}" + (f"  filled {100 * len(rows) / nev:3.0f}%" if nev else ""))

    def table(self, title, rules, say, nev=None):
        say(f"\n== {title}")
        for rule in rules:
            rows = self.tr.get(rule, [])
            say(self.line(rule, rows, (nev or {}).get(rule, 0)))
            if len(rows) >= 40:
                parts = []
                for nm, a, b in PERIODS:
                    q = [r for r in rows if a <= r[0] <= b]
                    if len(q) >= 8:
                        m, lo, hi, p, _ = self.stats(q)
                        parts.append(f"{nm[0]}: n{len(q)} {m:+.1f} [{lo:+.1f};{hi:+.1f}]")
                for nm in ("US", "Asia", "EMEA", "Americas"):
                    q = [r for r in rows if region(r[1]) == nm]
                    if len(q) >= 8:
                        parts.append(f"{nm}: n{len(q)} {self.stats(q)[0]:+.1f}")
                say("      " + " | ".join(parts))
                parts = []
                for nm, reg in (("Asia+US", ("Asia", "US")), ("rest", ("EMEA", "Americas"))):
                    q = [r for r in rows if is_new(r) and region(r[1]) in reg]
                    if len(q) >= 8:
                        m, lo, hi, p, _ = self.stats(q)
                        parts.append(f"{nm}: n{len(q)} {m:+.1f} [{lo:+.1f};{hi:+.1f}]")
                if parts:
                    say("      NEW DATA  " + " | ".join(parts))


def first_true(mask):
    i = int(mask.argmax())
    return i if mask.size and mask[i] else None


def neighbour(e, step):
    """Для каждой минуты: индекс лидера (самый дорогой Yes) и корзины на step ступеней от него; ok -- она есть."""
    y = np.where(np.isnan(e["y"]), -1, e["y"])
    lead = y.argmax(axis=0)
    nb = lead + step
    ok = (nb >= 0) & (nb < len(y)) & (y.max(axis=0) >= 0)
    return lead, np.where(ok, nb, 0), ok


CEIL_ASK = (8, 30)              # ask Yes соседней корзины, центы
SPREADS = (2, 3, 4, 6, 99)     # ask Yes + ask No - 100


def ceil_rules(e, bk, cal, nev, step=1, h0=13, h1=17, tag="CEIL"):
    """No соседа лидера по настоящему ask No: первая подходящая минута окна; плюс калибровка по часам и лимитные заявки."""
    t = e["t"]
    lead, nb, ok = neighbour(e, step)
    c = np.arange(len(t))
    ya, na, yb = e["ay"][nb, c], e["an"][nb, c], e["by"][nb, c]
    ok = ok & ~np.isnan(ya) & ~np.isnan(na)
    spr = np.where(ok, ya + na - 100, 999)
    band = ok & (ya >= CEIL_ASK[0]) & (ya < CEIL_ASK[1])
    # калибровка: первая минута каждого часа, где сосед в полосе цены
    for h in range(6, 19):
        i = first_true(band & (t >= h * 60) & (t < h * 60 + 60))
        if i is not None:
            cal[(tag, h)].append((e["d"], float(ya[i]), float(yb[i]) if yb[i] == yb[i] else 0.0, int(e["win"] == nb[i]), float(spr[i])))
    win = band & (t >= h0 * 60) & (t < h1 * 60)
    for s in SPREADS:
        i = first_true(win & (spr <= s + .05))
        if i is None:
            continue
        won = e["win"] != nb[i]
        bk.add(f"{tag} spread<={s}", e, na[i], won, t[i], extra=e["lab"][nb[i]])
        if s in (3, 4):   # задержка входа: та же корзина, цена через 1, 3 и 10 минут, но не хуже первой больше чем на 1 цент
            for lag in (1, 3, 10):
                j = np.flatnonzero((t >= t[i] + lag) & (t <= t[i] + lag + 5))
                if len(j) and t[1] - t[0] <= 2:
                    p = e["an"][nb[i], j[0]]
                    if p == p and p <= na[i] + 1.05:
                        bk.add(f"{tag} spread<={s} lag{lag}m", e, p, won, t[j[0]])
    # лимитная заявка на покупку No: цена = лучший bid No (100 - ask Yes) + k; висит 2 часа, снимается в конце окна + 1 ч
    i = first_true(win)
    if i is not None:
        b, won = nb[i], e["win"] != nb[i]
        later = np.flatnonzero((t > t[i]) & (t <= min(t[i] + 120, h1 * 60 + 60)))
        for k in (0, 1, 2):
            p = 100 - ya[i] + k
            if p >= na[i]:      # такая цена исполнится сразу -- это уже тейкер
                continue
            name = f"{tag}-M join+{k}"
            nev[name] += 1
            nev[name + " loose"] += 1
            an, ay = e["an"][b, later], e["ay"][b, later]
            strict = first_true(np.nan_to_num(an, nan=999) <= p + .01)       # кто-то отдаёт No по нашей цене или дешевле
            if strict is not None:
                bk.add(name, e, p, won, t[later[strict]], maker=True)
            loose = first_true((np.nan_to_num(an, nan=999) <= p + .01) | (np.nan_to_num(ay, nan=-1) > 100 - p + .01))   # или наш уровень съеден
            if loose is not None:
                bk.add(name + " loose", e, p, won, t[later[loose]], maker=True)


def metar_state(e, metar, low=False):
    """По минутам: корзина уже достигнутого максимума дня (для рынка min -- минимума), -1 -- неизвестна; и насколько
    термометр сейчас от него отошёл (°C). Учитываются только METAR, опубликованные к этой минуте."""
    n = len(e["t"])
    m, v = metar.get((e["ic"], e["d"]), ((), ()))
    if len(m) < 4:
        return np.full(n, -1), np.full(n, 99.0)
    ext = (np.minimum if low else np.maximum).accumulate(v)
    i = np.searchsorted(m + METAR_DELAY, e["t"], side="right") - 1
    x = ext[np.maximum(i, 0)]
    b = np.where(i >= 3, bucket_of(e, x), -1)
    return b, np.where(i >= 3, np.abs(x - v[np.maximum(i, 0)]), 99.0)


def bucket_of(e, x):
    """Номер корзины для температуры в °C; города США -- в °F, корзина 2 градуса (подпись "54-55" или просто "54")."""
    us = e["ic"].startswith("K")
    r = np.floor(np.asarray(x) * 1.8 + 32.5) if us else np.floor(np.asarray(x) + .5)
    lo, hi = e["val"][:, 0], e["val"][:, 1]
    hi = np.where(us & (hi == lo), lo + 1, hi)
    m = (r[..., None] >= lo) & (r[..., None] <= hi)
    return np.where(m.any(-1), m.argmax(-1), -1)


REACH_ASK = (50, 96)


def city_tz(ic):
    return ZoneInfo(CITIES.get(ic, {}).get("tz", "Asia/Shanghai"))     # снятый с торгов ZHCC -- по Шанхаю


def solar_window(e, a, b):
    """Местные минуты суток, соответствующие солнечному времени a-b (в минутах); None -- долгота неизвестна."""
    if e["ic"] not in LON:
        return None
    x = datetime.fromisoformat(e["d"] + "T14:00")
    g = 2 * np.pi * (x.timetuple().tm_yday - 81) / 364
    eot = 9.87 * np.sin(2 * g) - 7.53 * np.cos(g) - 1.5 * np.sin(g)
    shift = LON[e["ic"]] * 4 + eot - x.replace(tzinfo=city_tz(e["ic"])).utcoffset().total_seconds() / 60
    return a - shift, b - shift


def reach_rules(e, bk, metar, window, low=False, tag="REACH"):
    """Yes лидера, чья температура уже достигнута, а термометр ещё у максимума; для сравнения -- лидер выше максимума и
    лидер при уже остывающем воздухе. window -- местные минуты суток [от, до)."""
    if window is None:
        return
    b, away = metar_state(e, metar, low)
    if (b < 0).all():
        return
    t = e["t"]
    lead, _, _ = neighbour(e, 0)
    c = np.arange(len(t))
    ya, na = e["ay"][lead, c], e["an"][lead, c]
    ok = ~np.isnan(ya) & ~np.isnan(na) & (ya >= REACH_ASK[0]) & (ya < REACH_ASK[1]) & (t >= window[0]) & (t < window[1]) & (b >= 0)
    spr = np.where(ok, ya + na - 100, 999)
    over = np.nan_to_num(e["ay"].sum(axis=0) - 100, nan=999)      # сумма всех ask Yes сверх 100: стакан события целиком
    beyond = lead < b if low else lead > b
    for nm, m in (("", (lead == b) & (away < .9)), (" beyond", beyond & (away < .9)), (" cooling", (lead == b) & (away >= .9))):
        for what, x, s in (("spread", spr, 3), ("spread", spr, 5), ("spread", spr, 8), ("sum", over, 5), ("sum", over, 8)):
            i = first_true(ok & m & (x <= s + .05))
            if i is None:
                continue
            won = e["win"] == lead[i]
            bk.add(f"{tag}{nm} {what}<={s}", e, ya[i], won, t[i], extra=e["lab"][lead[i]])
            if nm == "" and what == "spread" and s == 5 and t[1] - t[0] <= 2:      # задержка входа: не дороже первой цены больше чем на 1 цент
                for lag in (1, 3, 10):
                    j = np.flatnonzero((t >= t[i] + lag) & (t <= t[i] + lag + 5))
                    p = e["ay"][lead[i], j[0]] if len(j) else np.nan
                    if p == p and p <= ya[i] + 1.05:
                        bk.add(f"{tag} spread<={s} lag{lag}m", e, p, won, t[j[0]])


def best_rules(e, bk, metar, window, tag="BEST"):
    """Максимум уже достигнут и термометр у максимума: берём более дешёвую из двух ставок с узким стаканом."""
    if window is None:
        return
    b, away = metar_state(e, metar)
    if (b < 0).all():
        return
    t = e["t"]
    lead, up, has = neighbour(e, 1)
    c = np.arange(len(t))
    when = (t >= window[0]) & (t < window[1]) & (b >= 0) & (lead == b) & (away < .9)
    yes, no = e["ay"][lead, c], np.where(has, e["an"][up, c], np.nan)
    ys, ns = yes + e["an"][lead, c] - 100, no + np.where(has, e["ay"][up, c], np.nan) - 100
    for s in (3, 5, 8):
        y = np.where(when & (yes >= REACH_ASK[0]) & (yes < REACH_ASK[1]) & (ys <= s + .05), yes, 999)
        n = np.where(when & (no >= REACH_ASK[0]) & (no < REACH_ASK[1]) & (ns <= s + .05), no, 999)
        i = first_true(np.minimum(y, n) < 999)
        if i is None:
            continue
        take_no = n[i] <= y[i]
        won = e["win"] != up[i] if take_no else e["win"] == lead[i]
        bk.add(f"{tag} spread<={s}", e, min(y[i], n[i]), won, t[i], extra=("No " + e["lab"][up[i]]) if take_no else ("Yes " + e["lab"][lead[i]]))


def price_rules(e, bk, window):
    """«Максимум уже достигнут» без METAR: все корзины холоднее лидера продаются не дороже 0.2 цента."""
    if window is None:
        return
    t = e["t"]
    lead, _, _ = neighbour(e, 0)
    c = np.arange(len(t))
    ya, na = e["ay"][lead, c], e["an"][lead, c]
    cold = np.where(np.arange(len(e["ay"]))[:, None] < lead, np.nan_to_num(e["ay"], nan=0), 0).max(axis=0)
    ok = ~np.isnan(ya) & ~np.isnan(na) & (ya >= REACH_ASK[0]) & (ya < REACH_ASK[1]) & (t >= window[0]) & (t < window[1]) & (cold <= .25)
    for s in (5, 8):
        i = first_true(ok & (np.where(ok, ya + na - 100, 999) <= s + .05))
        if i is not None:
            bk.add(f"PRICE spread<={s}", e, ya[i], e["win"] == lead[i], t[i], extra=e["lab"][lead[i]])


def station_check(e, metar, chk, low=False):
    """Попал ли максимум (минимум) METAR за сутки в выигравшую корзину -- проверка, что станция та самая."""
    m, v = metar.get((e["ic"], e["d"]), ((), ()))
    if len(m) >= 18 and m[0] <= 180 and m[-1] >= 1260:
        a = chk[("min" if low else "max", e["ic"])]
        a[0] += int(bucket_of(e, v.min() if low else v.max()) == e["win"])
        a[1] += 1


LAGS = (0, 2, 4, 6, 8, 10, 15, 20, 30, 45, 60)


def speed_rules(e, metar, speed):
    """METAR поднял максимум дня в новую корзину: её ask через N минут после наблюдения и No прежней корзины."""
    m, v = metar.get((e["ic"], e["d"]), ((), ()))
    if len(m) < 4:
        return
    b = bucket_of(e, np.maximum.accumulate(v))
    for i in range(3, len(m)):
        if not (b[i] > b[i - 1] >= 0 and 9 * 60 <= m[i] < 18 * 60):
            continue
        for lag in LAGS:
            j = int(np.searchsorted(e["t"], m[i] + lag))
            if j >= len(e["t"]) or e["t"][j] - m[i] - lag > 1:
                continue
            y, no = e["ay"][b[i], j], e["an"][b[i - 1], j]
            if y == y and 2 <= y < 98:
                speed[("new", lag)].append((e["ic"], y, 100.0 * (e["win"] == b[i]) - y - fee(y)))
            if no == no and no < 99.5:
                speed[("old", lag)].append((e["ic"], no, 100.0 * (e["win"] != b[i - 1]) - no - fee(no)))


def lead_rules(e, bk):
    """Покупка Yes лидера: узкий стакан днём и нынешний вход бота."""
    t = e["t"]
    lead, _, _ = neighbour(e, 0)
    c = np.arange(len(t))
    ya, na = e["ay"][lead, c], e["an"][lead, c]
    ok = ~np.isnan(ya) & ~np.isnan(na)
    spr = np.where(ok, ya + na - 100, 999)
    for h in (13, 14):
        for s in (3, 5, 8):
            i = first_true(ok & (t >= h * 60) & (t < 1080) & (ya >= 70) & (ya < 95) & (spr <= s + .05))
            if i is not None:
                grp = "US" if e["ic"].startswith("K") else "other"
                bk.add(f"LEAD {grp} from {h}h spread<={s}", e, ya[i], e["win"] == lead[i], t[i], extra=e["lab"][lead[i]])
    if t[0] <= 6 * 60:
        i = first_true(~np.isnan(ya) & (ya >= 73))
        if i is not None and ya[i] <= 80:       # как бот: первая корзина дня с ask >= 73; если она дороже 80 -- день пропущен
            bk.add("BOT first touch 73-80", e, ya[i], e["win"] == lead[i], t[i], extra=e["lab"][lead[i]])


def arb_rules(e, arb):
    """Минуты, когда полный набор Yes дешевле 100 или полный набор No дешевле 100*(n-1), с комиссией за каждую корзину."""
    n = len(e["ay"])
    for nm, m, pay in (("YES", e["ay"], 100.0), ("NO", e["an"], 100.0 * (n - 1))):
        s = (m + m * (100 - m) / 10000).sum(axis=0)      # NaN, если какой-то цены нет: такая минута не считается
        edge = np.where(np.isnan(s), -999, pay - s)
        for lim in (1, 2, 3):
            hit = edge >= lim
            if hit.any():
                a = arb[(nm, lim)]
                a[0] += 1
                a[1] += int(hit.sum())
                a[2].append(float(edge[hit].max()))
        arb[(nm, "minutes")] = arb.get((nm, "minutes"), 0) + int((edge > -999).sum())


def ahead_rules(e, bk):
    """За день до события: лидер 60-80 и сосед над ним в 10, 12 и 14 часов местного времени."""
    if e["k"] != 1:
        return
    t = e["t"]
    lead, nb, ok = neighbour(e, 1)
    for h in (10, 12, 14):
        i = first_true((t >= h * 60) & (t < h * 60 + 5))
        if i is None:
            continue
        p = e["ay"][lead[i], i]
        if 60 <= p < 80:
            bk.add(f"AHEAD leader 60-80 at {h}h", e, p, e["win"] == lead[i], t[i])
        y, no = e["ay"][nb[i], i], e["an"][nb[i], i]
        if ok[i] and CEIL_ASK[0] <= y < CEIL_ASK[1] and no == no:
            bk.add(f"AHEAD No above leader at {h}h", e, no, e["win"] != nb[i], t[i])


# ───────────────────────── запуск ─────────────────────────
def run(data, out, sets):
    facts, metar = load_facts(data), load_metar()
    SEEN_CITIES.update(k[0] for k in metar)
    metar = add_metar_csv(metar, os.path.join(out, "metar"))
    folder = os.path.join(out, "pack")
    lines = []

    def say(s=""):
        lines.append(s)
        print(s, flush=True)

    say(f"facts: {len(facts)}  metar station-days: {len(metar)}  stations {len({k[0] for k in metar})}  last day {max((k[1] for k in metar), default='-')}")
    chk = defaultdict(lambda: [0, 0])
    bk, bk1, cal, nev, nev1, arb, speed = Book(), Book(), defaultdict(list), defaultdict(int), defaultdict(int), {}, defaultdict(list)
    for nm in ("YES", "NO"):
        for lim in (1, 2, 3):
            arb[(nm, lim)] = [0, 0, []]
    for name in sets:
        stat, days, icaos, t0 = defaultdict(int), set(), set(), time.time()
        for e in events(folder, name, facts, stat):
            if name == "max15" and "max1" in sets and os.path.exists(os.path.join(folder, f"max1_{e['d']}.npz")):
                continue        # за этот день есть минутные цены -- не считаем его дважды
            days.add(e["d"])
            icaos.add(e["ic"])
            if SETS[name][1]:
                if name == "max1a":
                    ahead_rules(e, bk)
                continue
            if name in ("max15", "max1"):
                ceil_rules(e, bk, cal, nev)
                lead_rules(e, bk)
                reach_rules(e, bk, metar, (780, 1080))
                reach_rules(e, bk, metar, solar_window(e, 750, 930), tag="NOON")
                best_rules(e, bk, metar, (780, 1080))
                best_rules(e, bk, metar, solar_window(e, 750, 930), tag="BEST-NOON")
                price_rules(e, bk, solar_window(e, 750, 930))
                station_check(e, metar, chk)
                if name == "max1":      # лимитные заявки и задержки честно видны только на минутных ценах
                    reach_rules(e, bk1, metar, (780, 1080))
                    speed_rules(e, metar, speed)
                    ceil_rules(e, bk1, defaultdict(list), nev1)
                    arb_rules(e, arb)
            else:
                ceil_rules(e, bk, cal, nev, step=-1, h0=4, h1=8, tag="FLOOR")
                reach_rules(e, bk, metar, (300, 600), low=True, tag="REACHMIN")
                station_check(e, metar, chk, low=True)
        say(f"{name:6s} days {len(days):3d} {min(days, default='-')} .. {max(days, default='-')}  cities {len(icaos):3d}  "
            f"events {stat['events']} used {stat['used']} no_fact {stat['no_fact']} no_order {stat['no_order']} unclear {stat['fact_unclear']}  {time.time() - t0:.0f}s")

    # станции, по которым рынок явно считается иначе, из правил с METAR убираем
    wrong = {k for k, (a, n) in chk.items() if n >= 5 and a < STATION_OK * n}
    for kind in ("max", "min"):
        a, n = (sum(v[i] for k, v in chk.items() if k[0] == kind) for i in (0, 1))
        if n:
            say(f"station check {kind}: METAR extreme is in the winning bucket on {100 * a / n:.1f}% of {n} city-days; dropped: "
                + (", ".join(f"{k[1]} {chk[k][0]}/{chk[k][1]}" for k in sorted(wrong) if k[0] == kind) or "none"))
    for b in (bk, bk1):
        for rule, rows in b.tr.items():
            if rule.startswith(("REACH", "NOON", "BEST")):
                b.tr[rule] = [r for r in rows if ("min" if rule.startswith("REACHMIN") else "max", r[1]) not in wrong]
    for k in speed:
        speed[k] = [r for r in speed[k] if ("max", r[0]) not in wrong]

    bk.table("REACH: buy Yes of the leader already reached by METAR, 13-18 local, ask 50-96 (beyond / cooling = control groups; "
             "sum = all Yes asks minus 100)",
             [f"REACH{x} {f}" for x in ("", " beyond", " cooling") for f in ("spread<=3", "spread<=5", "spread<=8", "sum<=5", "sum<=8")], say)
    bk.table("NOON: same rule, window 12:30-15:30 by the sun instead of the clock",
             [f"NOON{x} {f}" for x in ("", " beyond") for f in ("spread<=3", "spread<=5", "spread<=8", "sum<=5", "sum<=8")], say)
    bk.table("BEST: the cheaper of two bets on 'no further warming': Yes of the leader or No one step above",
             [f"{x} spread<={s}" for x in ("BEST", "BEST-NOON") for s in (3, 5, 8)], say)
    bk.table("PRICE: same as NOON without METAR -- every bucket colder than the leader is offered at 0.2c or less",
             [f"PRICE spread<={s}" for s in (5, 8)], say)
    bk1.table("REACH on 1-min data only: entry delay", [f"REACH spread<=5{x}" for x in ("", " lag1m", " lag3m", " lag10m")], say)
    bk.table("REACHMIN: mirror rule for min markets, 5-10 local", [f"REACHMIN{x} spread<={s}" for x in ("", " beyond") for s in (3, 5, 8)], say)
    if speed:
        say("\n== SPEED: minutes after the METAR observation that lifted the daily max into a new bucket (1-min data)")
        say(" lag |  buy Yes of the new bucket at ask  |  buy No of the previous (dead) bucket at ask")
        for lag in LAGS:
            row = f"{lag:4d} |"
            for k in ("new", "old"):
                q = speed.get((k, lag), [])
                row += f"  n {len(q):5d}  ask {np.mean([r[1] for r in q]):5.1f}  pnl {np.mean([r[2] for r in q]):+6.2f}c  |" if len(q) >= 20 else f"  n {len(q):5d}  |"
            say(row)

    for tag, what in (("CEIL", "bucket one step ABOVE the leader (max markets)"), ("FLOOR", "bucket one step BELOW the leader (min markets)")):
        if any(k[0] == tag for k in cal):
            say(f"\n== {what}, ask Yes {CEIL_ASK[0]}-{CEIL_ASK[1]}c, first minute of each local hour: seller of Yes gets, cents per contract")
            say("hour     n    ask    bid  spread  win%   at ask     mid   at bid (= taker No, before fee)")
            for h in range(6, 19) if tag == "CEIL" else range(6, 12):
                q = cal.get((tag, h), [])
                if len(q) >= 20:
                    a, b, w, s = (np.mean([r[i] for r in q]) for i in (1, 2, 3, 4))
                    say(f"{h:4d} {len(q):5d}  {a:5.1f}  {b:5.1f}  {s:5.1f}  {100 * w:5.1f}   {a - 100 * w:+5.1f}   {(a + b) / 2 - 100 * w:+5.1f}   {b - 100 * w:+5.1f}")
    bk.table("CEIL: buy No one step above the leader, 13-17 local, taker at real ask No (15-min and 1-min data)", [f"CEIL spread<={s}" for s in SPREADS], say)
    bk1.table("CEIL on 1-min data only: entry delay", [f"CEIL spread<={s}{x}" for s in (3, 4) for x in ("", " lag1m", " lag3m", " lag10m")], say)
    bk1.table("CEIL-M: limit order to buy No, 1-min data, order lives 2 h (strict fill = somebody sells No at our price)",
              [f"CEIL-M join+{k}{x}" for k in (0, 1, 2) for x in ("", " loose")], say, nev1)
    bk.table("FLOOR: mirror rule for min markets, 4-8 local", [f"FLOOR spread<={s}" for s in SPREADS], say)
    bk.table("LEAD: buy the leader 70-95c, tight book", [f"LEAD {g} from {h}h spread<={s}" for g in ("US", "other") for h in (13, 14) for s in (3, 5, 8)], say)
    bk.table("BOT: current live entry", ["BOT first touch 73-80"], say)
    bk.table("AHEAD: one day before the event", [f"AHEAD {x} at {h}h" for x in ("leader 60-80", "No above leader") for h in (10, 12, 14)], say)
    say("\n== ARB: full set cheaper than its payout (after fee), 1-min data; order size is unknown")
    for nm in ("YES", "NO"):
        for lim in (1, 2, 3):
            ev, mins, best = arb[(nm, lim)]
            say(f"{nm:3s} edge>={lim}c  events {ev:4d}  minutes {mins:6d} of {arb.get((nm, 'minutes'), 0)}  median best edge {np.median(best) if best else 0:.1f}c")

    say("\n== VERDICT on new data (days and cities that were not used to find the rules), Asia + US")
    say("GO = 100+ trades, mean at least +1.5c and the lower 90% bound above zero; NO-GO = 100+ trades and mean not above zero")
    for rule in ("NOON spread<=5", "NOON spread<=8", "REACH spread<=5", "BEST-NOON spread<=5", "PRICE spread<=5", "CEIL spread<=4"):
        rows = [r for r in bk.tr.get(rule, []) if is_new(r) and region(r[1]) in ("Asia", "US")]
        head = ("MAIN RULE  " if rule == "NOON spread<=5" else "           ") + f"{rule:22s}"
        if len(rows) < 8:
            say(f"{head} UNCLEAR  trades {len(rows)}")
            continue
        m, lo, hi, _, _ = bk.stats(rows)
        low90 = bk.stats(rows, reps=4000, q=10)[1]
        word = "UNCLEAR" if len(rows) < 100 else "GO" if m >= 1.5 and low90 > 0 else "NO-GO" if m <= 0 else "UNCLEAR"
        say(f"{head} {word:7s}  trades {len(rows):4d}  mean {m:+.2f}c  95% [{lo:+.2f};{hi:+.2f}]  lower 90% bound {low90:+.2f}c")
    rows = bk.tr.get("BOT first touch 73-80", [])
    if len(rows) >= 100:
        m, lo, hi, _, _ = bk.stats(rows)
        say(f"CURRENT BOT ENTRY 73-80, all days and cities: {'LOSES' if hi < 0 else 'EARNS' if lo > 0 else 'UNCLEAR'}  trades {len(rows)}  mean {m:+.2f}c  95% [{lo:+.2f};{hi:+.2f}]")

    os.makedirs(out, exist_ok=True)
    with open(os.path.join(out, "report.txt"), "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    with open(os.path.join(out, "trades.csv"), "w", encoding="utf-8") as f:
        f.write("data,rule,date,icao,minute,price,won,pnl_cents,bucket\n")
        for src, b in (("all", bk), ("1min", bk1)):
            for rule, rows in b.tr.items():
                for d, ic, t, p, w, x, extra in rows:
                    f.write(f"{src},{rule},{d},{ic},{t},{p},{w},{x:.3f},{extra}\n")


def main():
    ap = argparse.ArgumentParser(description="Проверка кандидатов в стратегии на накопленных bid/ask")
    ap.add_argument("--data", default="data_mining")
    ap.add_argument("--out", default="", help="по умолчанию <data>/edge_lab")
    ap.add_argument("--since", default="", help="упаковывать дни с этой даты")
    ap.add_argument("--sets", default=",".join(SETS), help="наборы данных через запятую")
    ap.add_argument("--no-pack", action="store_true", help="только таблицы по уже упакованным дням")
    ap.add_argument("--no-net", action="store_true", help="не докачивать METAR")
    ap.add_argument("--metar-url", default=IEM)
    a = ap.parse_args()
    out = a.out or os.path.join(a.data, "edge_lab")
    sets = [s for s in a.sets.split(",") if s in SETS]
    if not sets:
        sys.exit("unknown --sets")
    if not a.no_pack:
        for k in [k for k in SETS if k not in sets]:
            SETS.pop(k)
        pack_all(a.data, out, a.since)
    if not a.no_net:
        fetch_metar(os.path.join(out, "metar"), a.metar_url)
    run(a.data, out, sets)


if __name__ == "__main__":
    main()
