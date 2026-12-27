#!/usr/bin/env python3
"""
Отчёт бота «Фаворит» (src/fav_bot.py) на минутных ценах: момент, когда ставка (корзина) ПЕРВОЙ за день достигает N¢
(по умолчанию 75) — она и есть фаворит, цена следующей Yes в этот момент, статистика промахов фаворита и бэктесты
покупки по ask: по разделу на каждый час старта (--bt-hours), в каждом — свои графики k.1–k.4
(следующая Yes и No, промахи, серии промахов) по сделкам этого раздела и его фильтрам.

Строится каждую ночь ботом (FavBot._start_reports) в двух вариантах: по всем городам и отчёт бота (--cities,
--only-backtest: только бэктест, как торгует бот, с начала суток).
Можно запустить и вручную:  python -m src.fav_minute_report --since 2026-12-05 --out report.html  (из папки weather_bot).

Источник цен: data_mining/polymarket_clob_1min/*.jsonl (реальный ask_yes/ask_no, снимок каждую минуту). Вход в
бэктесте — по реальной минутной цене (без интерполяции, чтобы не подглядывать в будущее; включить: --interp).
Источник исходов: data_mining/polymarket_gamma/polymarket_gamma_<YYYY>_<MM>.jsonl (месячные файлы).
Основа — эдхок-скрипт fav75_report.py (исследование по 15-минутным ценам).
"""
import argparse
import glob
import gzip
import json
import math
import os
import re
import sys

import numpy as np
import pandas as pd

DATA_DEFAULT = "data_mining"
try:
    from .cities import CITIES as _CITIES   # города, снятые с Polymarket (Jinan, Zhengzhou), в отчёт не попадают
except ImportError:
    _CITIES = None


# ───────────────────────── вспомогательное ─────────────────────────
def open_text(path):
    """Файл данных: обычный .jsonl или сжатый .jsonl.gz (майнер сжимает старые дни)."""
    return gzip.open(path, "rt", encoding="utf-8") if path.endswith(".gz") else open(path, encoding="utf-8")


def data_files(folder):
    """*.jsonl и *.jsonl.gz папки по порядку; если есть оба варианта одного файла -- берём несжатый."""
    plain = glob.glob(os.path.join(folder, "*.jsonl"))
    have = set(plain)
    gz = [p for p in glob.glob(os.path.join(folder, "*.jsonl.gz")) if p[:-3] not in have]
    return sorted(plain + gz, key=lambda p: os.path.basename(p).replace(".gz", ""))


def read_jsonl(paths):
    rows = []
    for p in sorted(paths):
        with open(p, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    rows.append(json.loads(line))
                except json.JSONDecodeError:
                    pass
    return pd.DataFrame(rows)


def sig(label):
    """Нормализованная подпись корзины: (вид, числа). Не зависит от пробелов/регистра/значка °."""
    s = str(label).lower().replace("°", " ").replace("º", " ")
    nums = tuple(float(x) for x in re.findall(r"(?<!\d)-?\d+(?:\.\d+)?", s))
    if re.search(r"below|lower|less|under|[≤<]", s):
        kind = "lo"
    elif re.search(r"higher|above|more|over|[≥>]|\d\s*\+", s):
        kind = "hi"
    else:
        kind = "ex"
    return (kind, nums)


def order_key(sg):
    """Числовой ключ для упорядочивания корзин одного события снизу вверх."""
    kind, nums = sg
    if not nums:
        return 0.0
    m = sum(nums) / len(nums)
    return m - 0.25 if kind == "lo" else m + 0.25 if kind == "hi" else m


def calc_res(ws, fav_sig, buckets):
    """Итог события: hit / a1 (выиграла корзина на 1 выше) / oth / None (итог неизвестен) + пометка проблемы."""
    if ws is None:
        return None, "unresolved"
    if ws == fav_sig:
        return "hit", None
    if ws not in buckets:
        return "oth", "win_not_in_event"
    idx = buckets.index(fav_sig) if fav_sig in buckets else -1
    return ("a1" if idx >= 0 and idx + 1 < len(buckets) and buckets[idx + 1] == ws else "oth"), None


def group_records(piv, real, win, day, ic, pivno=None):
    """Для бэктестов с произвольным «От» (целые центы): записи города-дня — минуты, где целая часть максимального ask
    выросла. Событие для порога L = первая запись с ask >= L (первая минута, когда какая-то корзина достигла L).
    Возвращает (метки фаворитов, итоги по ним, записи); запись: [минута, индекс метки, ask, 1 если цена интерполирована,
    1 если это первая минута сетки, ask No этой корзины в ту же минуту (None, если нет), ask следующей по цене Yes,
    индекс её метки, 1 если она выше фаворита по температуре] (последние три -- None, если другой корзины нет)."""
    vals = piv.to_numpy(dtype=float)
    if vals.size == 0:
        return [], [], []
    filled = np.where(np.isnan(vals), -np.inf, vals)
    am = filled.argmax(axis=1)
    mx = filled[np.arange(len(vals)), am]
    realv = real.to_numpy(dtype=bool)
    nov = pivno.reindex(index=piv.index, columns=piv.columns).to_numpy(dtype=float) if pivno is not None else None
    slots, cols = list(piv.index), list(piv.columns)
    buckets = sorted({sig(b) for b in cols}, key=order_key)
    ws = win.get((day, ic))
    labs, rs, idx_of, recs = [], [], {}, []
    best, last_fl = -np.inf, None
    for i in range(len(slots)):
        v = mx[i]
        if v == -np.inf or v <= best:
            continue
        best = v
        fl = math.floor(v)
        if last_fl is not None and fl <= last_fl:
            continue
        last_fl = fl
        ci = int(am[i])
        fav = cols[ci]
        li = idx_of.get(fav)
        if li is None:
            li = idx_of[fav] = len(labs)
            labs.append(str(fav))
            rs.append(calc_res(ws, sig(fav), buckets)[0])
        row = filled[i].copy()
        row[ci] = -np.inf
        ni = int(row.argmax())
        nxt = nli = up = None
        if row[ni] > -np.inf:   # следующая Yes -- вторая по цене корзина в эту минуту
            nb = cols[ni]
            nli = idx_of.get(nb)
            if nli is None:
                nli = idx_of[nb] = len(labs)
                labs.append(str(nb))
                rs.append(calc_res(ws, sig(nb), buckets)[0])
            nxt, up = fnum(row[ni]), 1 if order_key(sig(nb)) > order_key(sig(fav)) else 0
        recs.append([tnum(slots[i]), li, fnum(v), 0 if realv[i, ci] else 1, 1 if i == 0 else 0,
                     fnum(nov[i, ci]) if nov is not None else None, nxt, nli, up])
    return labs, rs, recs


def minute_pivots(g, interp):
    """Города-день -> (ask_yes, ask_no, признак «реальный замер») на минутной сетке с линейной интерполяцией
    внутри диапазона замеров каждой корзины (за его пределами — NaN, без экстраполяции)."""
    raw = g.pivot(index="slot_min", columns="bucket", values="ask_yes").sort_index()
    rawno = g.pivot(index="slot_min", columns="bucket", values="ask_no").sort_index()
    if not interp or raw.empty:
        return raw, rawno, raw.notna()
    grid = sorted(set(range(int(raw.index.min()), int(raw.index.max()) + 1)) | set(raw.index))
    rr, rn = raw.reindex(grid), rawno.reindex(grid)
    real = rr.notna()
    iy = rr.interpolate(method="linear", limit_area="inside").round(1)
    inn = rn.interpolate(method="linear", limit_area="inside").round(1)
    return iy, inn, real


def slot_to_min(s):
    m = re.search(r"(\d{1,2}):(\d{2})", str(s))
    return int(m.group(1)) * 60 + int(m.group(2)) if m else None


def time_to_min(s):
    """"HH:MM:SS" -> дробные минуты от полуночи (время частой проверки бота)."""
    m = re.search(r"(\d{1,2}):(\d{2})(?::(\d{2}))?", str(s))
    return int(m.group(1)) * 60 + int(m.group(2)) + int(m.group(3) or 0) / 60 if m else None


def min_to_slot(x):
    t = int(round(float(x) * 60))
    return f"{t // 3600:02d}:{t // 60 % 60:02d}" + (f":{t % 60:02d}" if t % 60 else "")


def tnum(x):
    """Минута для JSON: целая -- int, дробная (частая проверка) -- с точностью до секунды."""
    x = float(x)
    return int(x) if x.is_integer() else round(x, 4)


def norm_date(series):
    return pd.to_datetime(series, errors="coerce").dt.strftime("%Y-%m-%d")


def fnum(x, nd=1):
    return None if x is None or (isinstance(x, float) and math.isnan(x)) else round(float(x), nd)


# ───────────────────────── загрузка ─────────────────────────
def load_live_trades(trades_dir, strategy_set, since, cities):
    """Реальные сделки бота из журналов trades_<YYYY_MM_DD>.jsonl (TradingEngine): только разрешённые позиции
    стратегии strategy_set с даты since; cities -- множество ICAO или None. Для линии факта на бэктесте."""
    out = []
    for path in sorted(glob.glob(os.path.join(trades_dir, "trades_????_??_??.jsonl"))):
        with open(path, encoding="utf-8") as f:
            for line in f:
                try:
                    r = json.loads(line)
                except (ValueError, json.JSONDecodeError):
                    continue
                if r.get("strategy_set") != strategy_set or r.get("status") != "resolved" or r.get("pnl_net") is None:
                    continue
                d = str(r.get("opened_date") or "")
                if (since and d < since) or (cities and r.get("icao") not in cities):
                    continue
                lot = float(r.get("lot") or 0) or 1.0
                price = r.get("fill_price") if r.get("fill_price") is not None else r.get("order_price")
                out.append(dict(d=d, c=r.get("city") or r.get("icao"), pnl=round(float(r["pnl_net"]), 4), lot=lot,
                                p=fnum(float(price) * 100) if price is not None else None, hit=bool(r.get("hit")),
                                b=str(r.get("bet_label") or "")))
    out.sort(key=lambda x: (x["d"], x["c"]))
    return out


def load_gamma_monthly(data, facts_dir=""):
    facts_dir = facts_dir or os.path.join(data, "polymarket_gamma")
    files = [p for p in glob.glob(f"{facts_dir}/*.jsonl")
             if re.search(r"polymarket_gamma_\d{4}_\d{2}\.jsonl$", os.path.basename(p))]
    out = {}
    if not files:
        return out, 0
    w = read_jsonl(files)
    if w.empty:
        return out, len(files)
    w["date"] = norm_date(w["date"])
    for d, ic, b in zip(w["date"], w["icao"], w["bucket"]):
        out[(d, ic)] = sig(b)
    return out, len(files)


_date_cache = {}


def norm1(d):
    d = str(d)
    r = _date_cache.get(d)
    if r is None:
        if re.match(r"^\d{4}-\d{2}-\d{2}", d):
            r = d[:10]
        else:
            t = pd.to_datetime(d, errors="coerce")
            r = None if pd.isna(t) else t.strftime("%Y-%m-%d")
        _date_cache[d] = r
    return r


def print_coverage(cov, data):
    print("=== ПОКРЫТИЕ ДАННЫХ ===")
    dates = sorted(cov["dates"])
    if not dates:
        print("CLOB: данных нет\n")
        return
    print(f"CLOB: файлов {cov['files']}, дат {len(dates)}: {dates[0]} … {dates[-1]}")
    print(f"      городов {len(cov['icaos'])}, строк {cov['rows']}")
    offs = sorted(cov["offs"])
    print(f"      минуты слотов в часе: {offs[:14]}{' …' if len(offs) > 14 else ''}")
    pg = sorted(cov["per_group"])
    if pg:
        print(f"      слотов после старта на город-день: медиана {pg[len(pg) // 2]}, мин {pg[0]}, макс {pg[-1]}")
    pdc = {d: len(v) for d, v in cov["per_date"].items()}
    if pdc:
        vals = sorted(pdc.values())
        dmin = min(pdc, key=pdc.get)
        print(f"      городов в день: медиана {vals[len(vals) // 2]}, мин {vals[0]} ({dmin}), макс {vals[-1]}")
    gd = []
    for p in glob.glob(f"{data}/polymarket_gamma/polymarket_gamma_*.jsonl"):
        m = re.search(r"polymarket_gamma_(\d{4})_(\d{2})_(\d{2})\.jsonl$", os.path.basename(p))
        if m:
            gd.append("-".join(m.groups()))
    if gd:
        gd.sort()
        print(f"Gamma (старые live-цены, по дням): {gd[0]} … {gd[-1]}, файлов {len(gd)}")
    print()


def process_clob(data, win, a):
    """Потоково: один файл (день) за раз, чтобы не упереться в память."""
    files = data_files(a.clob_dir)
    if not files:
        sys.exit(f"Нет файлов в {a.clob_dir}")
    only = set(a.cities.split(",")) if a.cities else None
    start1 = int(a.start_hour * 60)
    start2 = int(a.start_hour2 * 60)
    bt_starts = [int(h * 60) for h in a.bt_hours]
    start_min = min([start1, start2] + bt_starts)
    cov = dict(files=len(files), rows=0, dates=set(), icaos=set(), offs=set(), per_date={}, per_group=[])
    events, events2 = [], []
    bts = {h: [] for h in bt_starts}  # записи для разделов бэктеста по минуте старта
    diag = dict(groups=0, no_cross=0, at_start_skipped=0, unresolved=0, win_not_in_event=0)
    diag2 = dict(groups=0, no_cross=0, at_start_skipped=0, unresolved=0, win_not_in_event=0)
    for path in files:
        rows = []
        with open_text(path) as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    r = json.loads(line)
                    day = norm1(r["date"])
                    ic = r["icao"]
                    slot = slot_to_min(r["snapshot_slot"])
                    bucket = str(r["bucket"])
                except (ValueError, KeyError):
                    continue
                if day is None or slot is None:
                    continue
                if a.since and day < a.since:
                    continue
                if (only and ic not in only) or (_CITIES is not None and ic not in _CITIES):
                    continue
                cov["rows"] += 1
                cov["dates"].add(day)
                cov["icaos"].add(ic)
                cov["offs"].add(slot % 60)
                cov["per_date"].setdefault(day, set()).add(ic)
                if slot < start_min:
                    continue
                try:
                    ask = float(r.get("ask_yes"))
                except (TypeError, ValueError):
                    continue
                if ask != ask:
                    continue
                try:
                    ask_no = float(r.get("ask_no"))
                except (TypeError, ValueError):
                    ask_no = float("nan")
                rows.append((day, ic, r.get("city") or ic, slot, bucket, ask, ask_no))
        if a.changes:
            rows = merge_changes(rows, path, a, start_min, only)
        if not rows:
            continue
        df = pd.DataFrame(rows, columns=["date", "icao", "city", "slot_min", "bucket", "ask_yes", "ask_no"])
        del rows
        if df["ask_yes"].max() <= 1.0:  # доллары -> центы
            df["ask_yes"] *= 100.0
            df["ask_no"] *= 100.0
        df = df.drop_duplicates(["date", "icao", "slot_min", "bucket"], keep="last")
        cov["per_group"].extend(df.groupby(["date", "icao"])["slot_min"].nunique().tolist())
        # набор 1: с start_hour; набор 2: с start_hour2 — дни, где к этому часу корзина уже >= порога,
        # входят на первой минуте (иначе выборка смещена: выпали бы как раз «устоявшие» с утра фавориты).
        # Интерполяция считается по всему дню (с самого раннего замера), потом сетка обрезается по часу старта.
        for (day, ic), g in df.groupby(["date", "icao"]):
            city = g["city"].dropna().iloc[0] if g["city"].notna().any() else ic
            piv, pivno, real = minute_pivots(g, not a.no_interp)
            for start, evs, dg, inc, tr in ((start1, events, diag, a.include_at_start, True),
                                            (start2, events2, diag2, True, False)):
                cut = piv.index >= start
                detect_group(piv[cut], pivno[cut], real[cut], day, ic, city, win, a, evs, dg, inc, tr, None)
            for start, grp in bts.items():
                cut = piv.index >= start
                labs, rs, recs = group_records(piv[cut], real[cut], win, day, ic, pivno[cut])
                if recs:
                    grp.append(dict(d=day, c=str(city), l=labs, s=rs, r=recs))
        del df
    for ev in (events, events2):
        ev.sort(key=lambda e: (e["d"], e["city"]))
    bt_list = [dict(h=int(st // 60) if st % 60 == 0 else st / 60, r=bts[st]) for st in bt_starts]
    return events, events2, diag, diag2, cov, bt_list


def merge_changes(rows, path, a, start_min, only):
    """
    Добавляет к минутным строкам дня цены из частых проверок бота (changes/polymarket_clob_changes_<дата>.jsonl --
    так бот видит цены каждые 5 сек у городов с корзиной >= 50¢). В файле изменений -- только сдвинувшиеся цены,
    поэтому на каждое время проверки собирается полный срез: последний минутный снимок, поверх него все изменения
    до этого момента. Время такой строки -- дробная минута (с секундами).
    """
    m = re.search(r"(\d{4}_\d{2}_\d{2})\.jsonl(\.gz)?$", os.path.basename(path))
    if not m:
        return rows
    cpath = os.path.join(os.path.dirname(path), "changes", f"polymarket_clob_changes_{m.group(1)}.jsonl")
    if not os.path.exists(cpath):
        cpath += ".gz"
        if not os.path.exists(cpath):
            return rows
    changes = {}
    with open_text(cpath) as f:
        for line in f:
            try:
                r = json.loads(line)
                if r.get("price") != "ask" or r.get("side") not in ("yes", "no"):
                    continue
                day, ic, t = norm1(r["date"]), r["icao"], time_to_min(r["time"])
            except (ValueError, KeyError):
                continue
            if day is None or t is None or t < start_min or (a.since and day < a.since):
                continue
            if (only and ic not in only) or (_CITIES is not None and ic not in _CITIES):
                continue
            v = r.get("value")
            changes.setdefault((day, ic), []).append(
                (t, str(r["bucket"]), 0 if r["side"] == "yes" else 1, None if v is None else float(v), r.get("city") or ic))
    if not changes:
        return rows
    by_group = {}
    for row in rows:
        by_group.setdefault((row[0], row[1]), []).append(row)
    extra = []
    for key, chs in changes.items():
        snaps = {}
        for row in by_group.get(key, []):
            snaps.setdefault(row[3], {})[row[4]] = [row[5], row[6]]
        city = chs[0][4]
        # события по времени: минутный снимок (полный срез) и изменения; на одинаковом времени снимок раньше
        timeline = sorted([(t, 0, snap) for t, snap in snaps.items()] + [(c[0], 1, c) for c in chs], key=lambda x: (x[0], x[1]))
        state, pending = {}, None
        for t, kind, item in timeline:
            if kind == 0:
                if pending is not None:
                    extra += [(key[0], key[1], city, pending, b, v[0], v[1]) for b, v in state.items() if v[0] is not None]
                    pending = None
                state = {b: list(v) for b, v in item.items()}
                continue
            if pending is not None and t != pending:
                extra += [(key[0], key[1], city, pending, b, v[0], v[1]) for b, v in state.items() if v[0] is not None]
            _, bucket, side, val, _ = item
            state.setdefault(bucket, [None, float("nan")])[side] = val if val is not None else (None if side == 0 else float("nan"))
            pending = t
        if pending is not None:
            extra += [(key[0], key[1], city, pending, b, v[0], v[1]) for b, v in state.items() if v[0] is not None]
    return rows + extra


# ───────────────────────── поиск событий ─────────────────────────
def detect_group(piv, pivno, real, day, ic, city, win, a, events, diag, include_at_start, trace, grp):
    if piv.empty:
        return
    diag["groups"] += 1
    if grp is not None:
        labs, rs, recs = group_records(piv, real, win, day, ic)
        if recs:
            grp.append(dict(d=day, c=str(city), l=labs, s=rs, r=recs))
    vals = piv.to_numpy(dtype=float)
    filled = np.where(np.isnan(vals), -np.inf, vals)
    mx = filled.max(axis=1)
    if trace and a.trace and a.trace == f"{ic}:{day}":
        print(f"--- trace {a.trace} (только минуты с реальным замером)")
        for k, s_ in enumerate(piv.index):
            if real.iloc[k].any():
                top = piv.iloc[k].dropna().sort_values(ascending=False).head(3)
                print(min_to_slot(s_), " | ".join(f"{b}: {v:.1f}" for b, v in top.items()))
    # фаворит дня = корзина, которая ПЕРВОЙ достигла порога (первая минута сетки, где какая-то корзина >= порога)
    hits = np.nonzero(mx >= a.thr)[0]
    if not len(hits):
        diag["no_cross"] += 1
        return
    i = int(hits[0])
    s = piv.index[i]
    row = piv.iloc[i]
    ci = int(filled[i].argmax())  # если на одной минуте несколько — берём самую дорогую
    fav = piv.columns[ci]
    at_start = i == 0
    if at_start and not include_at_start:
        diag["at_start_skipped"] += 1
        return

    rest = row.drop(labels=[fav]).dropna().sort_values(ascending=False)
    nxt, nxtb, pos = None, "", ""
    fav_sig = sig(fav)
    if len(rest):
        nxtb = str(rest.index[0])
        nxt = float(rest.iloc[0])
        pos = "выше" if order_key(sig(nxtb)) > order_key(fav_sig) else "ниже"

    pt = pfav = None  # предыдущая минута сетки: время и цена фаворита
    if i > 0:
        ps = piv.index[i - 1]
        pt = min_to_slot(ps)
        pfav = fnum(piv.iloc[i - 1, ci])

    try:
        no_price = float(pivno.loc[s, fav])
    except (KeyError, ValueError, TypeError):
        no_price = None

    buckets = sorted({sig(b) for b in piv.columns}, key=order_key)
    res, issue = calc_res(win.get((day, ic)), fav_sig, buckets)
    if issue:
        diag[issue] += 1

    events.append(dict(
        d=day, icao=ic, city=str(city), fav=str(fav), favp=fnum(row[fav]), t=min_to_slot(s),
        nxt=fnum(nxt), pt=pt, pfav=pfav, no=fnum(no_price), nxtb=nxtb, pos=pos, start=bool(at_start), res=res,
        ip=not bool(real.iloc[i, ci])))


# ───────────────────────── HTML ─────────────────────────
HTML = r"""<!doctype html>
<html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>__PAGETITLE__</title>
<style>
:root{--bg:#f6f7f9;--card:#fff;--ink:#1c2330;--mut:#667085;--line:#e3e6ec;--acc:#2a5db0}
@media (prefers-color-scheme:dark){:root{--bg:#14171c;--card:#1c2027;--ink:#e6e9ef;--mut:#98a1b3;--line:#2b313b;--acc:#7aa7ee}}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--ink);font:14px/1.45 system-ui,-apple-system,"Segoe UI",sans-serif}
main{max-width:1280px;margin:0 auto;padding:20px 16px 60px}
h1{font-size:20px;margin:0 0 4px}h2{font-size:16px;margin:0 0 6px}
.sub{color:var(--mut);margin:0 0 14px}
.card{background:var(--card);border:1px solid var(--line);border-radius:8px;padding:14px 16px;margin:0 0 16px}
.ctl{display:flex;flex-wrap:wrap;gap:6px 16px;align-items:center;margin:6px 0 8px}
.ctl label{cursor:pointer;white-space:nowrap}
button,select{font:inherit;color:var(--ink);background:var(--card);border:1px solid var(--line);border-radius:6px;padding:3px 10px;cursor:pointer}
button:hover{border-color:var(--acc)}
input[type=number]{font:inherit;color:var(--ink);background:var(--card);border:1px solid var(--line);border-radius:6px;padding:3px 6px;width:70px}
.rng{display:inline-flex;gap:6px;align-items:center}
button:focus-visible,select:focus-visible,input:focus-visible{outline:2px solid var(--acc);outline-offset:1px}
#cities{display:grid;grid-template-columns:repeat(auto-fill,minmax(150px,1fr));gap:2px 10px;max-height:190px;overflow:auto;margin-top:8px}
#cities label{white-space:nowrap;cursor:pointer}
#cities small{color:var(--mut)}
.note{color:var(--mut);font-size:12.5px;margin:4px 0 0}
.plot{width:100%}
.stats{display:flex;flex-direction:column;gap:4px;margin:6px 0 4px;font-size:13px}
.stats .row{display:flex;flex-wrap:wrap;gap:6px 18px;align-items:center}
.stats .lbl{font-weight:600;min-width:64px}
.stats .g{color:#2e8b57}.stats .r{color:#c0392b}
</style>
__PLOTLY__
</head><body><main>
<h1>__TITLE__</h1>
<p class="sub" id="summary"></p>
<label id="interpBox" hidden title="Цены между замерами линейно интерполируются по минутам. Интерполяция заглядывает в следующий замер, поэтому бэктест с ней оптимистичнее реального."><input type="checkbox" id="interpCb"> интерполяция цен между замерами</label>

<div class="card">
  <h2>Города</h2>
  <div class="ctl"><button id="all">Все</button><button id="none">Никого</button><button id="pre" hidden>Предвыбранные</button><span id="cnt" class="note"></span></div>
  <p class="note" id="prenote" hidden></p>
  <div id="cities"></div>
</div>

<div id="btcards"></div>
</main>

<script>
const DATA = __DATA__;
let E = DATA.events;
let E2 = DATA.events2 || [];
const SLOT = !!DATA.noSlot;   // режим «No самой дорогой Yes в слоте»: группы бэктеста -- DATA.slotBts[за сколько дней]
const SLOT_GROUPS = SLOT ? Object.values(DATA.slotBts).flatMap(L => L.flatMap(b => b.r)) : [];
const CITIES = [...new Set([...E, ...(DATA.alt ? DATA.alt.events : [])].map(e => e.city).concat(SLOT_GROUPS.map(g => g.c)))].sort((a, b) => a.localeCompare(b));
const NO = !!DATA.noMode;   // режим «ставки No»: при входе фаворита Yes в диапазон покупаем No этой корзины
const PRE = DATA.preselect ? new Set(DATA.preselect) : null;   // предвыбранные города (убыточные на Yes)
const sel = new Set(PRE ? CITIES.filter(c => PRE.has(c)) : CITIES);
// Разделы бэктеста: по одному на час старта (DATA.bts), номера 1, 2, ...; у каждого свои фильтры и свои графики k.1-k.4.
// режим слота: какую корзину берём (0-2 -- место по ask Yes, 3-4 -- пара соседних: самая дорогая + её более дорогой сосед)
const RANK_TXT = ['самая дорогая Yes', '2-я по цене Yes', '3-я по цене Yes', 'пара соседних: Yes на обе', 'пара соседних: No на обе',
  'три самые дорогие Yes'];   // 5 -- Yes на три самые дорогие корзины, сумма их ask -- в диапазоне второй строки бегунков
const BT = (DATA.bts || []).map((b, i) => ({i, h: b.h, p: '30', view: 'box', date: null, B: [], skipped: [], st: true, ahead: 0, rank: 0, ties: 0,
  rng: {lo: DATA.thr, hi: DATA.hi, nlo: DATA.noLo ?? 0, nhi: DATA.noHi ?? 100}, city: null}));
// альтернативная стратегия «после N промахов» -- раздел сразу после раздела 0:00 (или первого), на тех же данных
if (!NO && BT.length) {
  const j = Math.max(0, BT.findIndex(s => s.h === 0));
  BT.splice(j + 1, 0, {...BT[j], rng: {...BT[j].rng}, B: [], skipped: [], alt: true, N: 2, ext: false});
}
BT.forEach((s, i) => s.k = i + 1);
const BT_HTML = s => `
<div class="card">
  <h2>${s.k}. ${SLOT ? `No по цене Yes в слоте ${s.h}:00` : s.alt ? `Альтернативная стратегия: покупка после N промахов подряд (вход с ${s.h}:00)` : `Доходность простого бэктеста по городам при входе с ${s.h}:00`}</h2>
  <div class="ctl">
    <label>Период: <select id="p${s.k}" class="per"><option value="30" selected>30 дней</option><option value="180">6 месяцев</option></select></label>
    ${SLOT ? `<label>Когда: <select id="w${s.k}"><option value="0" selected>в день события</option><option value="1">за 1 день</option><option value="2">за 2 дня</option></select></label>` : ''}
    ${NO ? '' : `<span class="rng"><span class="note">Покупаем по ask:</span>
      <label>От <input type="number" id="lo${s.k}" min="0" max="100" step="1" value="${DATA.thr}"></label>
      <label>До <input type="number" id="hi${s.k}" min="0" max="100" step="1" value="${DATA.hi}"></label>
      <span class="note">¢</span></span>`}
    <label ${SLOT ? 'hidden' : ''} title="Если к старту корзина уже стоит не дешевле От — входим по первой доступной цене старта. Если галочка снята — такие дни не покупаем.">
      <input type="checkbox" id="st${s.k}" checked> входить на старте (${s.h}:00), если уже ≥ От</label>
    ${s.alt ? `<label>N промахов: <input type="range" id="n${s.k}" min="1" max="10" step="1" value="${s.N}"> <b id="nv${s.k}">${s.N}</b></label>
    <label title="После неудачи на N+1 покупаем и на N+2, N+3 … пока идут промахи, до первого попадания."><input type="checkbox" id="ex${s.k}"> Продлевать серию</label>` : ''}
  </div>
  ${s.alt ? `<p class="note"><b>Стратегия.</b> Как на графике ${s.k - 1}.3: сначала берём сделки простого бэктеста этого раздела — дни, когда фаворит (корзина, первой с ${s.h}:00 достигшая От) куплен по ask в диапазоне От–До (входы на старте — по галочке), за выбранный период; дни вне диапазона не учитываются вовсе. По этим сделкам каждого города (✓ — фаворит сыграл, ✗ — промах) ждём ✓, затем N ✗ подряд; на следующей сделке (N+1) покупаем. После неё, независимо от результата, снова ждём ✓ и N ✗. С галочкой «Продлевать серию»: если на N+1 был ✗, покупаем и на N+2, N+3 … пока идут ✗; первая ✓ обрывает серию, и отсчёт N ✗ начинается от неё. Начало периода считается как после ✓. При N = 2 сделок ровно столько, сколько на графике ${s.k - 1}.3 серий длины 2 и больше, после которых уже есть следующая сделка.</p>` : ''}
  ${NO ? `<div class="ctl"><span class="rng"><span class="note">Цена Yes${SLOT ? ' корзины' : ' фаворита'}:</span>
      <label>От <input type="range" id="lo${s.k}" min="0" max="100" step="1" value="${DATA.thr}"> <b id="lov${s.k}">${DATA.thr}</b>¢</label>
      <label>До <input type="range" id="hi${s.k}" min="0" max="100" step="1" value="${DATA.hi}"> <b id="hiv${s.k}">${DATA.hi}</b>¢</label></span>
    <span class="rng"><span class="note" id="nlbl${s.k}">Покупаем No по ask:</span>
      <label>От <input type="range" id="nlo${s.k}" min="0" max="100" step="1" value="${s.rng.nlo}"> <b id="nlov${s.k}">${s.rng.nlo}</b>¢</label>
      <label>До <input type="range" id="nhi${s.k}" min="0" max="100" step="1" value="${s.rng.nhi}"> <b id="nhiv${s.k}">${s.rng.nhi}</b>¢</label></span></div>` : ''}
  ${SLOT ? `<p class="note"><b>Стратегия.</b> В ${s.h}:00 по местному времени (первый снимок в пределах ${DATA.slotWindow || 30} минут) в выбранный день — в день события, за 1 день или за 2 дня до него — берём самую дорогую по ask Yes корзину события и, если её ask Yes в диапазоне «Цена Yes корзины», а ask No в диапазоне «Покупаем No», покупаем No по ask. Если у второй по цене корзины такой же ask Yes (ничья), день пропускаем. No выигрывает, если эта корзина не сыграла: +(100 − цена No), иначе −цена No. Ниже «выигрыш» — выигрыш ставки No; «серия промахов» — подряд сыгравшие корзины, т. е. проигрыши No. Цены «за 1 и 2 дня» снимаются с 16.12.2026. Нажмите на столбец города — под общей кривой откроется кривая по этому городу.</p>` : NO ? `<p class="note"><b>Ставка No.</b> Момент входа и фаворит — как в отчёте бота: корзина, первой начиная с ${s.h}:00 достигшая цены Yes «От»; если её ask Yes в этот момент не выше «До», а ask No этой же корзины в ту же минуту в диапазоне бегунков, покупаем No по этому ask. No выигрывает, если фаворит промахнулся: +(100 − цена No), иначе −цена No. Ниже везде «выигрыш» — выигрыш ставки No.</p>` : ''}
  <p class="note" ${SLOT ? 'hidden' : ''}>Решение о покупке — по ask фаворита в момент входа. Фаворит — корзина, первой начиная с ${s.h}:00 достигшая цены От (любое значение): покупаем по её ask, если он не выше До; дороже До не покупаем. Галочка «входить на старте»: если к ${s.h}:00 корзина уже стоит ≥ От, входим по первой доступной цене в ${s.h}:00 (при ask не выше До); если галочка снята, такие дни не покупаем — их число видно в подписи под графиком. Нажмите на столбец города — под общей кривой откроется кривая бэктеста по этому городу.</p>
  <div id="pst${s.k}" class="stats"></div>
  <div id="c${s.k}p" class="plot" style="height:320px"></div>
  <p class="note" id="note${s.k}p"></p>
  <div id="bt${s.k}" hidden style="border:1px solid var(--line);border-radius:8px;padding:10px 12px;margin:8px 0 10px">
    <div class="ctl" style="justify-content:space-between;margin:0"><b id="bttitle${s.k}"></b><button id="btclose${s.k}" title="Закрыть">✕</button></div>
    <div id="c${s.k}b" class="plot" style="height:300px"></div>
    <div id="btstats${s.k}" class="stats"></div>
    <p class="note" id="btnote${s.k}"></p>
  </div>
  <div id="c${s.k}" class="plot" style="height:480px"></div>
  <p class="note" id="note${s.k}"></p>
  ${s.alt ? '' : NO ? NO_SUB_HTML(s) : SUB_HTML(s)}
</div>`;
// отчёт No: только длины серий проигрышей No (как k.3), по сделкам раздела с его фильтрами
const NO_SUB_HTML = s => `
  <h3>${s.k}.1. Длины серий проигрышей No подряд</h3>
  <div id="c${s.k}_3" class="plot" style="height:400px"></div>
  <p class="note" id="note${s.k}_3"></p>`;
// графики k.1-k.4 раздела: те же сделки, что в бэктесте раздела (период, города, От/До, вход на старте)
const SUB_HTML = s => `
  <h3>${s.k}.1. Следующая Yes и No фаворита в момент покупки</h3>
  <div class="ctl"><label>Вид: <select id="v${s.k}"><option value="box" selected>по городам за период</option><option value="date">одна дата</option></select></label>
    <span id="dnav${s.k}" hidden><button id="prev${s.k}" title="Предыдущая дата">◀</button> <select id="dsel${s.k}"></select> <button id="next${s.k}" title="Следующая дата">▶</button></span></div>
  <div id="c${s.k}_1" class="plot" style="height:480px"></div>
  <p class="note" id="note${s.k}_1"></p>
  <h3>${s.k}.2. Промахи фаворита по городам</h3>
  <div id="c${s.k}_2" class="plot" style="height:440px"></div>
  <p class="note" id="note${s.k}_2"></p>
  <h3>${s.k}.3. Длины серий промахов подряд</h3>
  <div id="c${s.k}_3" class="plot" style="height:400px"></div>
  <p class="note" id="note${s.k}_3"></p>
  <h3>${s.k}.4. Максимальная серия промахов по городам и её структура</h3>
  <div id="c${s.k}_4" class="plot" style="height:440px"></div>
  <p class="note" id="note${s.k}_4"></p>`;
document.getElementById('btcards').innerHTML = BT.map(BT_HTML).join('');
// линия факта (реальные сделки бота) -- в разделе, где час старта совпадает с часом бота (--start-hour)
const btLive = s => !NO && !s.alt && s.h === DATA.startHour && (DATA.onlyBacktest || LIVE.length > 0);
const cfg = {displaylogo: false, responsive: true};
const dayNum = s => { const [y, m, d] = s.split('-').map(Number); return Date.UTC(y, m - 1, d) / 864e5; };
if (SLOT) DATA.maxDate = SLOT_GROUPS.map(g => g.d).sort().pop() || '';
let MAXD = (DATA.events.length || SLOT_GROUPS.length) ? dayNum(DATA.maxDate) : 0;
// период: '30' -- последние 30 дней, 'YYYY-MM' -- календарный месяц, '180' -- последние 6 месяцев, 'date' -- всё
const inP = (e, p) => p === '30' ? dayNum(e.d) > MAXD - 30 : p === '180' ? dayNum(e.d) > MAXD - 183
  : /^\d{4}-\d{2}$/.test(p) ? e.d.startsWith(p) : true;
const cityColor = c => `hsl(${(CITIES.indexOf(c) * 137.5) % 360},55%,50%)`;
const css = n => getComputedStyle(document.documentElement).getPropertyValue(n).trim();
const mean = a => a.reduce((s, x) => s + x, 0) / a.length;
const median = a => { const s = [...a].sort((x, y) => x - y), m = s.length >> 1; return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2; };
const std = a => { if (a.length < 2) return 0; const m = mean(a); return Math.sqrt(a.reduce((s, x) => s + (x - m) ** 2, 0) / (a.length - 1)); };
const clamp = x => Math.max(0, Math.min(100, x));
const r1 = x => Math.round(x * 10) / 10;
const RES = {hit: 'фаворит угадал', a1: 'промах: выиграла корзина на 1 выше', oth: 'промах: другая корзина', null: 'итог ещё неизвестен'};

function layout(extra) {
  return Object.assign({
    margin: {l: 60, r: 20, t: 20, b: 40},
    paper_bgcolor: 'rgba(0,0,0,0)', plot_bgcolor: 'rgba(0,0,0,0)',
    font: {color: css('--ink'), size: 12},
    xaxis: {type: 'category', tickangle: -45, automargin: true, gridcolor: css('--line')},
    yaxis: {gridcolor: css('--line'), zerolinecolor: css('--line')},
    legend: {orientation: 'h', y: 1.08}
  }, extra);
}

/* ───── графики k.1-k.4 раздела бэктеста: s -- раздел, all -- его сделки (города, От/До и вход на старте уже учтены) ───── */
function chart1(s, all) {
  const p = s.view === 'date' ? 'date' : s.p, note = document.getElementById(`note${s.k}_1`), plot = `c${s.k}_1`;
  const YC = '#2a5db0', NC = '#d9480f';
  const evs = all.filter(e => e.nxt !== null || e.no !== null);
  document.getElementById(`dnav${s.k}`).hidden = p !== 'date';
  const xaxis = names => ({tickvals: names.map((_, i) => i), ticktext: names, tickangle: -45, automargin: true,
    range: [-0.6, Math.max(names.length - 0.4, 0.6)], gridcolor: css('--line')});
  if (p === 'date') {
    const dates = [...new Set(evs.map(e => e.d))].sort();
    const dsel = document.getElementById(`dsel${s.k}`);
    if (!dates.includes(s.date)) s.date = dates.length ? dates[dates.length - 1] : null;
    dsel.innerHTML = dates.map(d => `<option value="${d}"${d === s.date ? ' selected' : ''}>${d}</option>`).join('');
    const day = evs.filter(e => e.d === s.date).sort((a, b) => a.city.localeCompare(b.city));
    const names = day.map(e => e.city);
    const col = e => e.res === 'hit' ? '#2e8b57' : e.res === null ? '#8a8f98' : '#c0392b';
    const base = e => `${e.city} · ${e.d}<br>фаворит ${e.fav}: ${e.favp}¢ в ${e.t}${e.ip ? ' (интерполяция)' : ''}` +
      (e.start ? '<br>уже ≥ порога на первом слоте' : '') + `<br>${RES[e.res]}`;
    const ix = day.map((e, i) => i);
    const yes = ix.filter(i => day[i].nxt !== null), no = ix.filter(i => day[i].no !== null);
    Plotly.react(plot, [{
      type: 'scatter', mode: 'markers', name: 'Следующая Yes (круг)', x: yes.map(i => i - 0.18), y: yes.map(i => day[i].nxt),
      marker: {size: 12, symbol: 'circle', color: yes.map(i => col(day[i]))}, hoverinfo: 'text',
      text: yes.map(i => base(day[i]) + `<br>следующая Yes (${day[i].nxtb}, ${day[i].pos}): ${day[i].nxt}¢`)
    }, {
      type: 'scatter', mode: 'markers', name: 'No фаворита (квадрат)', x: no.map(i => i + 0.18), y: no.map(i => day[i].no),
      marker: {size: 11, symbol: 'square', color: no.map(i => col(day[i]))}, hoverinfo: 'text',
      text: no.map(i => base(day[i]) + `<br>No фаворита: ${day[i].no}¢`)
    }], layout({xaxis: xaxis(names), yaxis: {title: 'Цена, ¢', gridcolor: css('--line'), rangemode: 'tozero'}}), cfg);
    note.textContent = `Дата ${s.date || '—'}: ${day.length} городов. Круг — следующая Yes (вторая по цене корзина), квадрат — No фаворита (ask_no его корзины) в момент покупки (вход с ${s.h}:00 по цене От). Цвет: зелёный — фаворит угадал, красный — промах, серый — итог ещё неизвестен.`;
    return;
  }
  const sub = evs.filter(e => inP(e, p));
  const ALL = 'Все выбранные';
  const pick = (name, key) => (name === ALL ? sub : sub.filter(e => e.city === name)).map(e => e[key]).filter(v => v !== null);
  const names = [ALL, ...CITIES.filter(c => sel.has(c) && sub.some(e => e.city === c))];
  const series = (key, title, color, dark, off) => {
    const st = [];
    names.forEach((n, i) => { const v = pick(n, key); if (v.length) st.push({i, n, cnt: v.length, m: mean(v), md: median(v), s: std(v)}); });
    return [{
      type: 'box', name: title, legendgroup: key, x: st.map(s => s.i + off), width: 0.34,
      q1: st.map(s => clamp(s.m - s.s)), q3: st.map(s => clamp(s.m + s.s)),
      lowerfence: st.map(s => clamp(s.m - 2 * s.s)), upperfence: st.map(s => clamp(s.m + 2 * s.s)),
      median: st.map(s => s.md), mean: st.map(s => s.m), boxmean: true,
      marker: {color}, line: {width: 1.6, color}, fillcolor: color + '30', hoverinfo: 'skip'
    }, {
      type: 'scatter', mode: 'markers', legendgroup: key, showlegend: false, x: st.map(s => s.i + off), y: st.map(s => s.m),
      marker: {symbol: 'diamond', size: 7, color: dark}, hoverinfo: 'text',
      text: st.map(s => `${s.n} · ${title}<br>n = ${s.cnt}<br>среднее ${r1(s.m)}¢ · медиана ${r1(s.md)}¢<br>σ = ${r1(s.s)}¢`)
    }];
  };
  Plotly.react(plot, [...series('nxt', 'Следующая Yes', YC, '#14366e', -0.19), ...series('no', 'No фаворита', NC, '#8a2f08', 0.19)],
    layout({xaxis: xaxis(names), yaxis: {title: 'Цена, ¢', gridcolor: css('--line'), range: [0, 100]}}), cfg);
  note.textContent = `События: ${sub.length}. Для каждого города пара ящиков: синий — следующая Yes (вторая по цене корзина), оранжевый — No фаворита (ask_no его корзины), оба в момент покупки (вход с ${s.h}:00 по цене От). Ящик — среднее ±1σ, усы — среднее ±2σ (обрезано до 0–100¢), линия в ящике — медиана, ромб и пунктир — среднее; σ — выборочная; n смотрите в подсказке.`;
}

/* ───── график 2 ───── */
function chart2(s, all) {
  const evs = all.filter(e => e.res !== null && inP(e, s.p));
  const by = {};
  evs.forEach(e => { const o = by[e.city] ||= {n: 0, a1: 0, oth: 0}; o.n++; if (e.res === 'a1') o.a1++; else if (e.res === 'oth') o.oth++; });
  const rows = Object.entries(by).map(([c, o]) => ({c, ...o, miss: o.a1 + o.oth, pct: (o.a1 + o.oth) / o.n}))
    .sort((a, b) => a.miss - b.miss || a.pct - b.pct || a.c.localeCompare(b.c));
  const x = rows.map(r => r.c);
  const cd = rows.map(r => [r.miss, r.n, Math.round(r.pct * 100)]);
  const ht = '%{x}<br>%{fullData.name}: %{y}<br>промахов %{customdata[0]} из %{customdata[1]} (%{customdata[2]}%)<extra></extra>';
  Plotly.react(`c${s.k}_2`, [
    {type: 'bar', name: 'на 1 корзину выше', x, y: rows.map(r => r.a1), customdata: cd, hovertemplate: ht, marker: {color: '#e8590c'}},
    {type: 'bar', name: 'все остальные мимо', x, y: rows.map(r => r.oth), customdata: cd, hovertemplate: ht, marker: {color: '#7c8aa5'}},
    {type: 'scatter', mode: 'text', x, y: rows.map(r => r.miss), text: rows.map(r => Math.round(r.pct * 100) + '%'),
     textposition: 'top center', showlegend: false, hoverinfo: 'skip', textfont: {size: 11}}
  ], layout({barmode: 'stack', yaxis: {title: 'Число промахов', gridcolor: css('--line')},
    xaxis: {type: 'category', tickangle: -45, automargin: true, categoryorder: 'array', categoryarray: x}}), cfg);
  const tot = rows.reduce((s, r) => s + r.n, 0), mis = rows.reduce((s, r) => s + r.miss, 0);
  document.getElementById(`note${s.k}_2`).textContent = `Событий с известным итогом: ${tot}, промахов: ${mis}` + (tot ? ` (${Math.round(100 * mis / tot)}%)` : '') +
    `. Города отсортированы по общему числу промахов по возрастанию (при равенстве — по доле промахов; процент подписан над столбцом). Промах = выиграла корзина, не совпадающая с фаворитом.`;
}

/* ───── график 3 ───── */
function chart3(s, all) {
  const evs = all.filter(e => inP(e, s.p));   // с открытыми сделками: серия перед открытой сделкой не учитывается
  const byCity = {};
  evs.forEach(e => (byCity[e.city] ||= []).push(e));
  const hist = {};  // city -> {len: count}
  let maxLen = 0, total = 0;
  Object.entries(byCity).forEach(([c, arr]) => {
    arr.sort((a, b) => a.d.localeCompare(b.d));
    let s = 0;
    const push = () => { if (s > 0) { (hist[c] ||= {})[s] = (hist[c][s] || 0) + 1; maxLen = Math.max(maxLen, s); total++; s = 0; } };
    arr.forEach(e => { if (e.res === null) s = 0; else if (WIN(e)) push(); else s++; });   // промах -- проигрыш нашей ставки
    push();
  });
  const lens = Array.from({length: maxLen}, (_, i) => i + 1);
  // внутри каждого столбца города идут снизу вверх по убыванию вклада: k-й по величине город — k-й слой
  const per = {};
  lens.forEach(l => {
    per[l] = Object.keys(hist).filter(c => hist[c][l]).map(c => ({c, n: hist[c][l]}))
      .sort((x, y) => y.n - x.n || x.c.localeCompare(y.c));
  });
  const layers = Math.max(0, ...lens.map(l => per[l].length));
  const traces = Array.from({length: layers}, (_, k) => ({
    type: 'bar', showlegend: false, x: lens,
    y: lens.map(l => per[l][k] ? per[l][k].n : null),
    text: lens.map(l => per[l][k] ? per[l][k].c : ''),
    customdata: lens.map(l => per[l][k] ? per[l][k].c : ''),
    marker: {color: lens.map(l => per[l][k] ? cityColor(per[l][k].c) : 'rgba(0,0,0,0)'), line: {width: 0.5, color: css('--card')}},
    textposition: 'inside', insidetextanchor: 'middle', textfont: {size: 10, color: '#fff'},
    hovertemplate: '%{customdata}<br>серия из %{x}: %{y} раз<extra></extra>'
  }));
  Plotly.react(`c${s.k}_3`, traces, layout({barmode: 'stack', showlegend: false,
    xaxis: {title: NO ? 'Длина серии проигрышей No подряд' : 'Длина серии промахов подряд', dtick: 1, gridcolor: css('--line'), type: 'linear'},
    yaxis: {title: 'Число серий', gridcolor: css('--line')}}), cfg);
  document.getElementById(`note${s.k}_3`).textContent = `Серий: ${total}. Серия — подряд идущие ${NO ? 'проигрыши No (корзина сыграла)' : 'промахи фаворита'} в сделках бэктеста города (с фильтрами раздела; дни без сделки серию не прерывают); ${NO ? 'выигрыш No' : 'попадание'} обрывает серию; незавершённая серия на конце периода тоже учитывается, а серия, за которой идёт открытая сделка (итога ещё нет), — нет. Столбец разбит по городам: внизу город с наибольшим числом таких серий, выше — по убыванию (название города на сегменте и в подсказке).`;
}

/* ───── график 4 ───── */
const streaksOf = arr => { const out = []; let s = 0; arr.forEach(e => { if (e.res === 'hit') { if (s > 0) out.push(s); s = 0; } else s++; }); if (s > 0) out.push(s); return out; };
function chart4(s, all) {
  const evs = all.filter(e => e.res !== null && inP(e, s.p));
  const by = {}; evs.forEach(e => (by[e.city] ||= []).push(e));
  const rows = Object.entries(by).map(([c, arr]) => {
    arr.sort((a, b) => a.d.localeCompare(b.d));
    const st = streaksOf(arr), cnt = {}; st.forEach(l => cnt[l] = (cnt[l] || 0) + 1);
    return {c, n: arr.length, max: st.length ? Math.max(...st) : 0, cnt, ns: st.length};
  }).sort((a, b) => a.max - b.max || a.ns - b.ns || a.c.localeCompare(b.c));
  const names = rows.map(r => r.c), gmax = Math.max(0, ...rows.map(r => r.max)), maxNs = Math.max(1, ...rows.map(r => r.ns));
  const traces = [{
    type: 'bar', name: 'Макс. серия', x: rows.map((_, i) => i - 0.2), y: rows.map(r => r.max), width: 0.34,
    marker: {color: '#c0392b'}, text: rows.map(r => r.max), textposition: 'outside', cliponaxis: false,
    customdata: rows.map(r => [r.c, r.n, r.ns]),
    hovertemplate: '%{customdata[0]}<br>макс. серия: %{y}<br>событий: %{customdata[1]}, серий: %{customdata[2]}<extra></extra>'
  }];
  for (let k = gmax; k >= 1; k--) {   // снизу вверх: сначала самые длинные серии
    const light = Math.max(30, 80 - 9 * (k - 1));
    traces.push({
      type: 'bar', yaxis: 'y2', name: 'серия ' + k, x: rows.map((_, i) => i + 0.2), width: 0.34,
      y: rows.map(r => r.cnt[k] || null), text: rows.map(r => r.cnt[k] ? `${k}: ${r.cnt[k]}` : ''),
      textposition: 'inside', insidetextanchor: 'middle', textfont: {size: 10, color: light > 55 ? '#111' : '#fff'},
      marker: {color: `hsl(215,55%,${light}%)`, line: {width: 0.5, color: css('--card')}},
      customdata: rows.map(r => r.c), hovertemplate: `%{customdata}<br>серий из ${k} подряд: %{y} шт<extra></extra>`, showlegend: false
    });
  }
  Plotly.react(`c${s.k}_4`, traces, layout({barmode: 'stack', showlegend: false,
    xaxis: {tickvals: names.map((_, i) => i), ticktext: names, tickangle: -45, automargin: true, range: [-0.6, Math.max(names.length - 0.4, 0.6)], gridcolor: css('--line')},
    yaxis: {title: {text: 'Макс. длина серии (красный)'}, gridcolor: css('--line'), range: [0, gmax + 1.2], dtick: 1},
    yaxis2: {title: {text: 'Число серий (синяя структура)'}, overlaying: 'y', side: 'right', range: [0, maxNs * 1.15], showgrid: false}}), cfg);
  document.getElementById(`note${s.k}_4`).textContent = `Слева в паре — максимальная серия промахов подряд у города (красный, левая ось). Справа — структура всех серий города (синий, правая ось): подпись «k: n» значит, что серий из k промахов подряд было n штук; внизу самые длинные серии. Города отсортированы по макс. серии по возрастанию (при равенстве — по числу серий). Города без промахов тоже показаны (макс. серия 0).`;
}

/* ───── факт: реальные сделки бота (DATA.live), пересчитанные на лот бэктеста, чтобы сравнивать напрямую ───── */
const LIVE = DATA.live || [];
const LOT = DATA.lot || 1;      // контрактов на сделку в бэктесте
const CT = LOT === 1 ? '1 контракт' : `${LOT} конт.`;
const liveC = t => t.pnl / (t.lot || 1) * LOT;                 // результат реальной сделки, пересчитанный на LOT контрактов, $
const liveOf = (city, p) => LIVE.filter(t => sel.has(t.c) && (city === null || t.c === city) && inP(t, p));
const LIVE_COLOR = '#e67e22';

/* ───── разделы бэктеста по городам (с разных часов старта) ───── */
const fee = () => DATA.fee || 0;
// пара соседних корзин (e.pair = 'yes' | 'no'): два контракта, e.cost -- их общая цена, e.pp -- результат в центах до комиссии
const PX = e => e.pair ? e.cost : NO ? e.nop : e.favp;       // цена покупки: ask Yes фаворита или ask No его корзины
const WIN = e => e.pair ? e.win : NO ? (e.res !== null && e.res !== 'hit') : e.res === 'hit';   // выигрыш нашей ставки
const pnlE = e => e.pair ? (e.pp / 100 - (e.legs || 2) * fee()) * LOT
  : ((WIN(e) ? (100 - PX(e)) : -PX(e)) / 100 - fee()) * LOT;   // покупка всегда по фактическому ask

/* Показатели: сделки, депозит, баланс, P&L, просадка ниже 0, макс. просадка (по балансу на конец дня, от пика).
   Депозит -- максимальная за период сумма позиций, открытых за один день (цена покупки x контракты, без комиссии);
   с него стартует баланс, от него считается доходность в %. */
function btStats(items, dateOf, pnlOf, hitOf, cityOf, costOf) {
  const byDay = {}, costDay = {};
  items.forEach(x => { const d = dateOf(x); byDay[d] = (byDay[d] || 0) + pnlOf(x); costDay[d] = (costDay[d] || 0) + costOf(x); });
  const dep = Math.max(0, ...Object.values(costDay)) || 1;
  let cum = 0, low = 0, peak = 0, dd = 0, ddPct = 0;
  Object.keys(byDay).sort().forEach(d => {
    cum += byDay[d]; low = Math.min(low, cum); if (cum > peak) peak = cum;
    if (peak - cum > dd) { dd = peak - cum; ddPct = dd / (dep + peak) * 100; }
  });
  const bal = dep + cum;
  // Макс. серия промахов -- внутри одного города (по датам); в общей строке -- самая длинная из городов, с названием
  const byCity = {}; items.forEach(x => (byCity[cityOf ? cityOf(x) : ''] ||= []).push(x));
  let maxStreak = 0, streakCities = [];
  Object.entries(byCity).forEach(([c, arr]) => {
    let streak = 0, best = 0;
    [...arr].sort((a, b) => dateOf(a).localeCompare(dateOf(b))).forEach(x => { if (hitOf(x)) streak = 0; else best = Math.max(best, ++streak); });
    if (best > maxStreak) { maxStreak = best; streakCities = [c]; } else if (best && best === maxStreak) streakCities.push(c);
  });
  if (Object.keys(byCity).length < 2) streakCities = [];
  const wins = items.filter(hitOf).length;
  return {n: items.length, wins, dep, bal, pnl: cum, pct: cum / dep * 100, ddz: -low, ddzPct: -low / dep * 100, dd, ddPct,
    maxStreak, streakCities: streakCities.sort()};
}
function statsRow(label, st, full) {
  if (!st.n) return `<div class="row"><span class="lbl">${label}:</span><span class="note">нет сделок</span></div>`;
  const c = st.pnl >= 0 ? 'g' : 'r', sign = st.pnl >= 0 ? '+' : '';
  return `<div class="row"><span class="lbl">${label}:</span><span>Сделок: <b>${st.n}</b></span>` +
    `<span>Выигрышей: <b>${st.wins} (${Math.round(100 * st.wins / st.n)}%)</b></span>` +
    `<span title="Максимальная за период сумма позиций, открытых за один день">Депозит: <b>$${st.dep.toFixed(2)}</b></span>` +
    `<span>Баланс: <b>${st.bal < 0 ? '−' : ''}$${Math.abs(st.bal).toFixed(2)}</b></span>` +
    `<span>P&amp;L: <b class="${c}">${money(st.pnl)} (${sign}${st.pct.toFixed(1)}%)</b></span>` +
    (full ? `<span title="Насколько накопленный результат опускался ниже нуля (ниже депозита)">Просадка ниже 0: <b>$${st.ddz.toFixed(2)} (${st.ddzPct.toFixed(1)}%)</b></span>` +
            `<span>Макс. просадка: <b>$${st.dd.toFixed(2)} (${st.ddPct.toFixed(1)}%)</b></span>` +
            `<span>Макс. серия промахов: <b>${st.maxStreak}</b>` +
            (st.streakCities.length ? ` (${st.streakCities.slice(0, 3).join(', ')}${st.streakCities.length > 3 ? ` и ещё ${st.streakCities.length - 3}` : ''})` : '') +
            `</span>` : '') + `</div>`;
}
const costE = e => PX(e) / 100 * LOT;   // сумма позиции, $
const btS = evs => btStats(evs, e => e.d, pnlE, WIN, e => e.city, costE);
const liveS = live => btStats(live, t => t.d, liveC, t => t.hit, t => t.c, t => (t.p || 0) / 100 * LOT);
const okNo = (x, r) => x !== null && x !== undefined && x >= r.nlo && x <= r.nhi;
const inRng = (e, r) => e.favp !== null && e.favp >= r.lo && e.favp <= r.hi &&   // дешевле От / дороже До — не покупаем
  (e.pair === 'yes3' ? e.cost >= r.nlo && e.cost <= r.nhi : e.pair === 'yes' ? e.yes2 !== null : (!NO || (okNo(e.nop, r) && (e.pair !== 'no' || okNo(e.nop2, r)))));
const r2 = x => Math.round(x * 100) / 100;
const money = x => (x >= 0 ? '+' : '−') + '$' + Math.abs(x).toFixed(2);
const dayStr = n => new Date(n * 864e5).toISOString().slice(0, 10);
const hhmm = m => {  // минуты от полуночи; дробные (частые проверки бота) -- с секундами
  const t = Math.round(m * 60), h = Math.floor(t / 3600), mi = Math.floor(t / 60) % 60, se = t % 60;
  return String(h).padStart(2, '0') + ':' + String(mi).padStart(2, '0') + (se ? ':' + String(se).padStart(2, '0') : '');
};
const favLabel = e => e.pair === 'yes3' ? `корзины ${e.fav} в ${e.t}: Yes ${e.prices.join('¢, ')}¢<br>` +
    `покупка Yes на три за ${e.cost}¢, ${e.hits ? 'одна сыграла' : 'ни одна не сыграла'}` :
  e.pair ? `корзины ${e.fav} в ${e.t}: Yes ${e.favp}¢ и ${e.yes2}¢, No ${e.nop ?? '—'}¢ и ${e.nop2 ?? '—'}¢<br>` +
    `покупка ${e.pair === 'yes' ? 'Yes' : 'No'} на обе за ${r2(e.cost)}¢, сыграла ${e.hits ? (e.hits === 1 ? 'одна' : 'обе') : 'ни одна'}` :
  `${SLOT ? 'корзина' : 'фаворит'} ${e.fav}: ask ${e.favp}¢ в ${e.t}${e.ip ? ' (интерполяция между замерами)' : ' (реальный замер)'}<br>` + (NO ? `покупка No по ${e.nop}¢ (${SLOT ? 'корзина' : 'фаворит'} ${e.res === 'hit' ? 'сыграла' : 'не сыграла'})` : `покупка по ${e.favp}¢`);
const bound = {};

/* События бэктеста пересчитываются под «От»: фаворит — корзина, первой достигшая От
   (первая запись города-дня с ценой ≥ От; записи идут по возрастанию цены). */
function btBuild(G, lo, allowStart, rank = 0) {
  const evs = [], skipped = [];
  let ties = 0;
  for (const g of G) {
    if (SLOT && rank === 5) {   // Yes на три самые дорогие корзины
      if (g.r.length < 3 || g.r.some(x => x[2] === null)) continue;
      if (g.t3) { ties++; continue; }
      const cost = g.r.reduce((a, x) => a + x[2], 0), known = g.s.every(x => x !== null);
      const hits = g.s.filter(x => x === 'hit').length, pp = (hits ? 100 : 0) - cost;
      evs.push({d: g.d, city: g.c, t: hhmm(g.r[0][0]), fav: g.l.join(' + '), favp: g.r[0][2], prices: g.r.map(x => x[2]),
        nop: null, res: known ? g.s[0] : null, pair: 'yes3', legs: 3, cost: r2(cost), pp, hits, win: pp > 0, ip: false, start: false});
      continue;
    }
    if (SLOT && rank >= 3) {   // пара соседних корзин
      const r = g.r[0], n = g.n;
      if (!r || !n) continue;
      if (r[6] || n[4]) { ties++; continue; }
      const side = rank === 3 ? 'yes' : 'no', known = g.s[0] !== null && n[1] !== null;
      const hits = (g.s[0] === 'hit') + (n[1] === 'hit');
      const cost = side === 'yes' ? r[2] + (n[2] ?? 0) : (r[5] ?? 0) + (n[3] ?? 0);
      const pp = (side === 'yes' ? (hits ? 100 : 0) : 100 * (2 - hits)) - cost;
      evs.push({d: g.d, city: g.c, t: hhmm(r[0]), fav: `${g.l[0]} + ${n[0]}`, favp: r[2], yes2: n[2], nop: r[5] ?? null,
        nop2: n[3] ?? null, res: known ? g.s[0] : null, pair: side, cost, pp, hits, win: pp > 0, ip: false, start: false});
      continue;
    }
    const r = SLOT ? g.r[rank] : g.r.find(x => x[2] >= lo);   // в режиме слота цена Yes проверяется в inRng
    if (!r) continue;
    if (SLOT && r[6]) { ties++; continue; }
    if (r[4] && !allowStart) { skipped.push({d: g.d, city: g.c}); continue; }
    evs.push({d: g.d, city: g.c, t: hhmm(r[0]), fav: g.l[r[1]], favp: r[2], res: g.s[r[1]], ip: !!r[3], start: !!r[4], nop: r[5] ?? null,
      no: r[5] ?? null, nxt: r[6] ?? null, nxtb: r[7] != null ? g.l[r[7]] : '', pos: r[8] ? 'выше' : 'ниже'});
  }
  return {evs, skipped, ties};
}

function backtestBars(o) {
  const base = o.src.filter(e => sel.has(e.city) && e.res !== null && inP(e, o.p));
  const evs = base.filter(e => inRng(e, o.r));
  const skipped = base.length - evs.length;
  const by = {}; evs.forEach(e => (by[e.city] ||= []).push(e));
  const rows = Object.entries(by).map(([c, arr]) => {
    const pnl = arr.reduce((s, e) => s + pnlE(e), 0), stake = arr.reduce((s, e) => s + PX(e) / 100 * LOT, 0), wins = arr.filter(WIN).length;
    return {c, n: arr.length, wins, pnl, avg: pnl / arr.length, roi: pnl / stake * 100};
  }).sort((a, b) => b.pnl - a.pnl || a.c.localeCompare(b.c));
  const live = o.live ? liveOf(null, o.p) : [];
  const liveBy = {}; live.forEach(t => (liveBy[t.c] ||= []).push(t));
  const names = rows.map(r => r.c).concat(Object.keys(liveBy).filter(c => !by[c]).sort());
  const liveTrace = live.length ? [{
    type: 'bar', name: 'Факт (реальные сделки)', x: names, y: names.map(c => liveBy[c] ? r2(liveBy[c].reduce((s, t) => s + liveC(t), 0)) : null),
    marker: {color: LIVE_COLOR}, customdata: names.map(c => liveBy[c] ? [liveBy[c].length, liveBy[c].filter(t => t.hit).length] : [0, 0]),
    hovertemplate: `%{x}<br>факт: %{y} $ на ${CT}<br>сделок %{customdata[0]}, выигрышей %{customdata[1]}<extra></extra>`
  }] : [];
  Plotly.react(o.plot, [{
    type: 'bar', name: 'Бэктест', x: rows.map(r => r.c), y: rows.map(r => r2(r.pnl)), marker: {color: rows.map(r => r.pnl >= 0 ? '#2e8b57' : '#c0392b')},
    text: rows.map(r => money(r.pnl)), textposition: 'outside', cliponaxis: false, textfont: {size: 10},
    customdata: rows.map(r => [r.n, r.wins, Math.round(100 * r.wins / r.n), r2(r.avg), r.roi.toFixed(1)]),
    hovertemplate: '%{x}<br>итог: %{y} $<br>сделок %{customdata[0]}, выигрышей %{customdata[1]} (%{customdata[2]}%)<br>в среднем %{customdata[3]} $ за сделку, ROI %{customdata[4]}%<extra></extra>'
  }, ...liveTrace], layout({showlegend: live.length > 0, barmode: 'group', yaxis: {title: `Итог, $ (${CT} на сделку)`, gridcolor: css('--line'), zerolinecolor: css('--mut')},
    xaxis: {type: 'category', tickangle: -45, automargin: true, categoryorder: 'array', categoryarray: names, gridcolor: css('--line')}}), cfg);
  const el = document.getElementById(o.plot);
  if (!bound[o.plot] && el.on) {
    el.on('plotly_click', ev => { const pt = ev.points && ev.points[0]; if (pt) o.onClick(pt.x); });
    bound[o.plot] = true;
  }
  const n = rows.reduce((s, r) => s + r.n, 0), tot = rows.reduce((s, r) => s + r.pnl, 0), w = rows.reduce((s, r) => s + r.wins, 0);
  document.getElementById(o.note).textContent = (SLOT ? `Слот ${o.hour}:00, ${['в день события', 'за 1 день до события', 'за 2 дня до события'][o.ahead]}: ${RANK_TXT[o.rank]} в слоте (ничьих по цене пропущено: ${o.ties}); ` : `Бэктест (вход с ${o.hour}:00): в момент входа смотрим ask Yes фаворита (цены между замерами линейно интерполированы по минутам: ${DATA.interp ? 'да' : 'нет'}) и `) + `${o.rank === 5 ? `покупаем по ${CT} Yes трёх самых дорогих корзин, если ask Yes самой дорогой от ${o.r.lo}¢ до ${o.r.hi}¢, а сумма трёх ask от ${o.r.nlo}¢ до ${o.r.nhi}¢ (вторая строка бегунков); выигрыш, если сыграла одна из трёх: +(100 − сумма), иначе −сумма; комиссия за три контракта; день, где 3-я и 4-я корзины стоят одинаково, пропускаем` : o.rank === 3 ? `покупаем по ${CT} Yes самой дорогой корзины и её более дорогого соседа, если ask Yes самой дорогой от ${o.r.lo}¢ до ${o.r.hi}¢ (бегунки No здесь не участвуют); выигрыш, если сыграла одна из двух: +(100 − цена пары), иначе −цена пары` : o.rank === 4 ? `покупаем по ${CT} No самой дорогой корзины и её более дорогого соседа, если ask Yes самой дорогой от ${o.r.lo}¢ до ${o.r.hi}¢, а ask No обеих от ${o.r.nlo}¢ до ${o.r.nhi}¢; если не сыграла ни одна: +(200 − цена пары), если сыграла одна из двух: +(100 − цена пары) — это выигрыш, только если пара стоила меньше 100¢` : NO ? `покупаем ${CT} No этой корзины по ask No, если ask Yes от ${o.r.lo}¢ до ${o.r.hi}¢, а ask No от ${o.r.nlo}¢ до ${o.r.nhi}¢ включительно; No выигрывает, ${SLOT ? 'если корзина не сыграла' : 'при промахе фаворита'}: +(100 − цена No), иначе −цена No` : `покупаем ${CT} по этому ask, только если он от ${o.r.lo}¢ до ${o.r.hi}¢ включительно; выигрыш +(100 − цена), проигрыш −цена`}, комиссия $${fee()} за сделку. Итого по выбранным: ${n} сделок, ${w} выигрышей (${n ? Math.round(100 * w / n) : 0}%), результат ${money(tot)}. Пропущено по цене (ask${NO ? ' Yes или No' : ''} вне диапазона): ${skipped} из ${base.length}. Города по убыванию результата.` +
    (SLOT ? '' : o.allowStart
      ? ` Дни, где к ${o.hour}:00 корзина уже ≥ ${o.r.lo}¢, входим по первой доступной цене в ${o.hour}:00 (таких входов среди учтённых: ${base.filter(e => e.start && inRng(e, o.r)).length}).`
      : ` Дни, где к ${o.hour}:00 корзина уже ≥ ${o.r.lo}¢, не покупаем (галочка снята): ${(o.skipped || []).filter(e => sel.has(e.city) && inP(e, o.p)).length}.`) +
    (o.live ? (live.length
      ? ` Оранжевые столбцы — факт: реальные сделки бота, результат пересчитан на ${CT} (P&L сделки / лот × ${LOT}): ${live.length} сделок, ${live.filter(t => t.hit).length} выигрышей, ${money(live.reduce((s, t) => s + liveC(t), 0))}.`
      : ' Реальных сделок бота за период пока нет.') : '');
  portfolioCurve(o.plot.slice(1), evs, live, o.hour);
  o.after();
}

function cumSeries(items, dateOf, pnlOf, startDate) {
  const byDay = {}; items.forEach(x => { byDay[dateOf(x)] = (byDay[dateOf(x)] || 0) + pnlOf(x); });
  const days = Object.keys(byDay).sort(); let cum = 0;
  const xs = [startDate], ys = [0];
  days.forEach(d => { cum += byDay[d]; xs.push(d); ys.push(r2(cum)); });
  return {xs, ys, cum};
}
function portfolioCurve(k, evs, live, hour) {
  const el = document.getElementById(`c${k}p`), note = document.getElementById(`note${k}p`), stDiv = document.getElementById(`pst${k}`);
  if (!el) return;
  stDiv.innerHTML = statsRow(`Бэктест (все выбранные города, ${SLOT ? 'в слоте' : 'с'} ${hour}:00)`, btS(evs), true) + (live.length ? statsRow('Факт', liveS(live), true) : '');
  const first = [...evs.map(e => e.d), ...live.map(t => t.d)].sort()[0];
  if (!first) { Plotly.purge(el); note.textContent = 'Нет сделок за период.'; return; }
  const start = dayStr(dayNum(first) - 1);
  const bt = cumSeries(evs, e => e.d, pnlE, start), lv = cumSeries(live, t => t.d, liveC, start);
  const traces = [{type: 'scatter', mode: 'lines+markers', name: 'Бэктест', x: bt.xs, y: bt.ys, line: {shape: 'hv', width: 1.8, color: '#2a5db0'}, marker: {size: 5}}];
  if (live.length) traces.push({type: 'scatter', mode: 'lines+markers', name: 'Факт (реальные сделки)', x: lv.xs, y: lv.ys,
    line: {shape: 'hv', width: 2.2, color: LIVE_COLOR}, marker: {size: 6}});
  Plotly.react(el, traces, layout({showlegend: true, margin: {l: 60, r: 20, t: 10, b: 40},
    xaxis: {type: 'date', gridcolor: css('--line')}, yaxis: {title: `Накоплено, $ (${CT})`, gridcolor: css('--line'), zerolinecolor: css('--mut')}}), cfg);
  note.textContent = `Итоговая кривая по выбранным городам: бэктест ${money(bt.cum)} за ${evs.length} сделок` +
    (live.length ? `, факт ${money(lv.cum)} за ${live.length} сделок (на ${CT}).` : '; реальных сделок бота за период пока нет.') +
    (live.length ? ' Сравнение показывает, насколько живая торговля (цена исполнения, пропущенные минуты, задержки) отличается от бэктеста.' : '') +
    ` Депозит — максимальная за период сумма позиций, открытых за один день; баланс стартует с него, доходность в % считается от него; просадки — по балансу на конец каждого дня; P&L — на ${CT} за сделку.`;
}

function drawCurve(ids, c, pnl, ok, label) {
  const panel = document.getElementById(ids.panel);
  if (!c || !sel.has(c)) { panel.hidden = true; return false; }
  const arr = ids.src.filter(e => e.city === c && ok(e) && inP(e, ids.p)).sort((a, b) => a.d.localeCompare(b.d) || a.t.localeCompare(b.t));
  if (!arr.length) { panel.hidden = true; return false; }
  let cum = 0, peak = 0, dd = 0, wins = 0;
  const xs = [dayStr(dayNum(arr[0].d) - 1)], ys = [0], cols = ['#8a8f98'], txt = ['старт'];
  arr.forEach(e => {
    const p = pnl(e), win = WIN(e); cum += p; peak = Math.max(peak, cum); dd = Math.max(dd, peak - cum); if (win) wins++;
    xs.push(e.d); ys.push(r2(cum)); cols.push(win ? '#2e8b57' : '#c0392b');
    txt.push(`${e.d} · ${label(e)}<br>${win ? 'выигрыш' : 'проигрыш'} ${money(p)}` +
      (win && p <= 0 ? `<br>(контракт выиграл: +${r2(100 - PX(e))}¢, но комиссия ${r2(fee() * 100)}¢ больше)` : '') + `<br>накоплено ${money(cum)}`);
  });
  document.getElementById(ids.title).textContent = `${ids.name}: ${c} — ${money(cum)} за ${arr.length} сделок`;
  const live = ids.live ? liveOf(c, ids.p) : [];
  const lv = cumSeries(live, t => t.d, liveC, xs[0]);
  document.getElementById(ids.note).textContent = `Выигрышей ${wins} из ${arr.length} (${Math.round(100 * wins / arr.length)}%), макс. просадка от пика ${money(-dd)}. Кривая — накопленный результат по датам событий; зелёные точки — выигрыши, красные — проигрыши.` +
    (ids.live ? (live.length ? ` Оранжевая линия — факт: ${live.length} реальных сделок бота, ${money(lv.cum)} на ${CT}.` : ' Реальных сделок бота по городу за период пока нет.') : '');
  const stEl = document.getElementById(ids.stats);
  if (stEl) stEl.innerHTML = statsRow('Бэктест', btStats(arr, e => e.d, pnl, WIN, e => e.city, costE), true) + (live.length ? statsRow('Факт', liveS(live), true) : '');
  panel.hidden = false;
  const liveTr = live.length ? [{type: 'scatter', mode: 'lines+markers', name: 'Факт', x: lv.xs, y: lv.ys, line: {shape: 'hv', width: 2, color: LIVE_COLOR},
    marker: {size: 6}, hoverinfo: 'text', text: [`старт`].concat(live.map(t => `${t.d} · факт: ${t.b} по ${t.p}¢, лот ${t.lot}<br>${t.hit ? 'выигрыш' : 'проигрыш'} ${money(t.pnl)} (${money(liveC(t))} на ${CT})`))}] : [];
  Plotly.react(ids.plot, [{type: 'scatter', mode: 'lines+markers', name: 'Бэктест', x: xs, y: ys, line: {shape: 'hv', width: 1.6, color: '#2a5db0'},
    marker: {size: 7, color: cols}, hoverinfo: 'text', text: txt}, ...liveTr],
    layout({showlegend: live.length > 0, margin: {l: 60, r: 20, t: 10, b: 40},
      xaxis: {type: 'date', gridcolor: css('--line')}, yaxis: {title: 'Накоплено, $', gridcolor: css('--line'), zerolinecolor: css('--mut')}}), cfg);
  return true;
}
function renderBtCurve(s) {   // кривая города в разделе бэктеста s
  if (!drawCurve({panel: `bt${s.k}`, title: `bttitle${s.k}`, note: `btnote${s.k}`, stats: `btstats${s.k}`, plot: `c${s.k}b`,
    name: SLOT ? `Слот ${s.h}:00 (${RANK_TXT[s.rank]}, ${['в день события', 'за 1 день', 'за 2 дня'][s.ahead]})` : s.alt ? `После ${s.N} промахов${s.ext ? ', с продлением' : ''}, с ${s.h}:00` : `Бэктест с ${s.h}:00`, src: s.B, p: s.p, live: btLive(s)},
    s.city, pnlE, e => e.res !== null && inRng(e, s.rng), favLabel)) s.city = null;
}
function chartBt(s) {
  const B = btBuild((SLOT ? DATA.slotBts[s.ahead][s.i].r : DATA.bts[s.i].r) || [], s.rng.lo, s.st, s.rank);
  let pend = [];
  if (s.alt) ({buy: B.evs, pend} = altPick(B.evs, s));
  s.B = B.evs; s.ties = B.ties;
  backtestBars({src: B.evs, skipped: B.skipped, p: s.p, r: s.rng, plot: `c${s.k}`, note: `note${s.k}`, hour: s.h, allowStart: s.st, ahead: s.ahead, rank: s.rank, ties: B.ties, live: btLive(s),
    onClick: c => { s.city = c; renderBtCurve(s); }, after: () => renderBtCurve(s)});
  if (s.alt) {   // серия набрана, а следующей сделки ещё не было -- вход ждёт (в статистике и в подписи)
    const pc = pend.filter(c => sel.has(c)), open = B.evs.filter(e => e.res === null && sel.has(e.city)).length;
    const row = document.querySelector(`#pst${s.k} .row`);
    if (row) row.insertAdjacentHTML('beforeend', `<span title="Серия из N ✗ набрана, следующей сделки ещё не было">Ждут входа: <b>${pc.length}</b></span>` +
      `<span title="Куплено, итога ещё нет">Открыто: <b>${open}</b></span>`);
    document.getElementById(`note${s.k}`).textContent += ` Ждут входа (серия из ${s.N} ✗ набрана, следующей сделки ещё не было): ${pc.length}${pc.length ? ' — ' + pc.sort().join(', ') : ''}; открыто (куплено, итога ещё нет): ${open}.`;
  }
  if (!s.alt) subCharts(s);
}
// «после N промахов»: evs -- все дни с событием (включая входы на старте); возвращает купленные и не купленные из-за старта
// Как график k.3: сначала оставляем сделки простого бэктеста (цена в От–До, вход на старте по галочке, период),
// по ним по каждому городу считаем ✓/✗ и выбираем входы: после ✓ и N ✗ подряд покупаем на следующей сделке (N+1).
function altPick(evs, s) {
  const by = {}, buy = [], pend = [];
  evs.filter(e => inRng(e, s.rng) && inP(e, s.p)).forEach(e => (by[e.city] ||= []).push(e));
  Object.values(by).forEach(arr => {
    arr.sort((a, b) => a.d.localeCompare(b.d));
    let wait = false, m = 0;   // wait -- ждём ✓; m -- ✗ подряд после неё (начало периода -- как после ✓)
    arr.forEach(e => {
      if (!wait && m >= s.N) buy.push(e);
      if (e.res === null) return;
      if (e.res === 'hit') { wait = false; m = 0; }
      else if (!wait) { if (m < s.N) m++; else if (!s.ext) wait = true; }
    });
    const last = arr[arr.length - 1];
    if (last && last.res !== null && !wait && m >= s.N) pend.push(last.city);   // следующая сделка была бы входом
  });
  return {buy, pend};
}
function subCharts(s) {
  const all = s.B.filter(e => sel.has(e.city) && inRng(e, s.rng));
  if (NO) { chart3(s, all); return; }
  chart1(s, all); chart2(s, all); chart3(s, all); chart4(s, all);
}

/* ───── управление ───── */
function renderAll() {
  document.getElementById('cnt').textContent = `выбрано ${sel.size} из ${CITIES.length}`;
  BT.forEach(chartBt);
}
const cbox = document.getElementById('cities');
const cntAll = {}; E.forEach(e => cntAll[e.city] = (cntAll[e.city] || 0) + 1);
CITIES.forEach(c => {
  const l = document.createElement('label');
  const i = document.createElement('input'); i.type = 'checkbox'; i.checked = sel.has(c);
  i.onchange = () => { i.checked ? sel.add(c) : sel.delete(c); renderAll(); };
  l.append(i, ' ' + c + ' ');
  const s = document.createElement('small'); s.textContent = cntAll[c] || 0; l.append(s);
  cbox.append(l);
});
const setAll = v => { sel.clear(); if (v) CITIES.forEach(c => sel.add(c)); cbox.querySelectorAll('input').forEach(i => i.checked = v); renderAll(); };
document.getElementById('all').onclick = () => setAll(true);
document.getElementById('none').onclick = () => setAll(false);
if (PRE) {
  const b = document.getElementById('pre'), n = document.getElementById('prenote');
  b.hidden = false; n.hidden = false; n.textContent = DATA.preselectNote || '';
  b.onclick = () => { sel.clear(); CITIES.filter(c => PRE.has(c)).forEach(c => sel.add(c));
    cbox.querySelectorAll('label').forEach(l => { l.querySelector('input').checked = sel.has(l.childNodes[1].textContent.trim()); }); renderAll(); };
}
// Месяцы между «30 дней» и «6 месяцев» -- до 6 последних календарных месяцев, по которым есть данные
const MONTHS = [...new Set([...E, ...E2, ...(DATA.bts || []).flatMap(b => b.r), ...LIVE].map(x => String(x.d).slice(0, 7))
  .filter(m => /^\d{4}-\d{2}$/.test(m)))].sort().slice(-6);
const addMonths = el => {
  let after = el.querySelector('option[value="30"]');
  MONTHS.forEach(m => { const o = new Option(m, m); after.after(o); after = o; });
};
BT.forEach(s => {
  const per = document.getElementById(`p${s.k}`);
  addMonths(per);
  per.onchange = () => { s.p = per.value; per.blur(); chartBt(s); };
  if (SLOT) { const w = document.getElementById(`w${s.k}`); w.onchange = () => { s.ahead = +w.value; w.blur(); chartBt(s); }; }
  const st = document.getElementById(`st${s.k}`);
  st.onchange = () => { s.st = st.checked; chartBt(s); };
  [['lo', 'lo'], ['hi', 'hi']].forEach(([pre, f]) => {
    const el = document.getElementById(`${pre}${s.k}`), out = document.getElementById(`${pre}v${s.k}`);
    if (out) el.oninput = () => { out.textContent = el.value; };
    el.onchange = () => {
      let v = parseFloat(el.value);
      if (isNaN(v)) v = s.rng[f];
      v = Math.min(100, Math.max(0, f === 'lo' ? Math.round(v) : v));   // «От» — целые центы
      el.value = v; s.rng[f] = v; chartBt(s);
    };
  });
  if (NO) [['nlo', 'nlo'], ['nhi', 'nhi']].forEach(([pre, f]) => {
    const el = document.getElementById(`${pre}${s.k}`), out = document.getElementById(`${pre}v${s.k}`);
    el.oninput = () => { out.textContent = el.value; };
    el.onchange = () => { s.rng[f] = +el.value; chartBt(s); };
  });
  if (!NO && !s.alt) {
    const v = document.getElementById(`v${s.k}`), dsel = document.getElementById(`dsel${s.k}`);
    const all = () => s.B.filter(e => sel.has(e.city) && inRng(e, s.rng));
    v.onchange = () => { s.view = v.value; v.blur(); chart1(s, all()); };
    const step = d => { const o = [...dsel.options].map(x => x.value), i = o.indexOf(s.date) + d;
      if (i >= 0 && i < o.length) { s.date = o[i]; chart1(s, all()); } };
    document.getElementById(`prev${s.k}`).onclick = () => step(-1);
    document.getElementById(`next${s.k}`).onclick = () => step(1);
    dsel.onchange = () => { s.date = dsel.value; chart1(s, all()); };
  }
  if (s.alt) {
    const n = document.getElementById(`n${s.k}`), nv = document.getElementById(`nv${s.k}`), ex = document.getElementById(`ex${s.k}`);
    n.oninput = () => { nv.textContent = n.value; };
    n.onchange = () => { s.N = +n.value; chartBt(s); };
    ex.onchange = () => { s.ext = ex.checked; chartBt(s); };
  }
  document.getElementById(`btclose${s.k}`).onclick = () => { s.city = null; document.getElementById(`bt${s.k}`).hidden = true; };
});
if (DATA.onlyBacktest) document.querySelectorAll('[data-full]').forEach(el => el.remove());
const setSummary = () => { document.getElementById('summary').textContent = SLOT
  ? `Города: ${CITIES.length}, события ${SLOT_GROUPS.map(g => g.d).sort()[0] || '—'} … ${DATA.maxDate || '—'}. Цены — ask из CLOB: в день события — минутные снимки, за 1 и 2 дня — снимки «заранее». Итоги — факт Polymarket.`
  : E.length
  ? `События: ${E.length}, города: ${CITIES.length}, даты: ${E[0].d} … ${DATA.maxDate}. Фаворит = корзина, которая первой за день достигла ${DATA.thr}¢ (слоты с ${DATA.startHour}:00 по местному времени). Цены — ask из CLOB${DATA.interp ? ', между замерами линейно интерполированы по минутам (момент входа может быть интерполированным).' : ' (без интерполяции).'}`
  : 'Событий не найдено.'; };
setSummary();
// Переключатель интерполяции: в отчёте посчитаны оба варианта (--interp-toggle), меняем местами текущий и запасной
if (DATA.alt) {
  const box = document.getElementById('interpBox'), cb = document.getElementById('interpCb');
  box.hidden = false; cb.checked = !!DATA.interp;
  cb.onchange = () => {
    const cur = {events: E, events2: E2, bts: DATA.bts, interp: DATA.interp, maxDate: DATA.maxDate}, a = DATA.alt;
    E = a.events; E2 = a.events2 || []; DATA.events = E; DATA.events2 = E2; DATA.bts = a.bts;
    DATA.interp = a.interp; DATA.maxDate = a.maxDate; DATA.alt = cur;
    MAXD = E.length ? dayNum(DATA.maxDate) : 0;
    setSummary(); renderAll();
  };
}
renderAll();
</script></body></html>
"""


SLOT_WINDOW_MIN = 30   # режим --no-slot: снимок слота -- первый в пределах стольких минут после HH:00
SLOT_RANKS = 3         # режим --no-slot: сколько самых дорогих корзин сохранять (выбор «Корзина» в отчёте)


def process_slots(a, win):
    """Режим --no-slot: в слот h:00 (местное время дня съёмки) берём одну из SLOT_RANKS самых дорогих корзин Yes события (выбор в отчёте) и покупаем её No.
    Сегодня (k=0) -- минутные цены (--clob-dir), за 1 и 2 дня (k=1, 2) -- цены «заранее» (--ahead-dir).
    Возвращает {k: [{h, r: [группа, ...]}]}; группа в формате бэктеста: {d, c, l: [метки], s: [итоги], r: [[минута, i,
    ask Yes, 0, 0, ask No, ничья]]} -- по одной записи на каждую из SLOT_RANKS самых дорогих корзин (i -- место по цене
    Yes, 0 -- самая дорогая). «Ничья» = 1, если у соседней по цене корзины такой же ask Yes: такой день отчёт пропускает."""
    only = set(a.cities.split(",")) if a.cities else None
    starts = [int(h * 60) for h in a.bt_hours]
    want = {m for st in starts for m in range(st, st + SLOT_WINDOW_MIN)}
    srcs = [(0, data_files(a.clob_dir))] + [(k, data_files(a.ahead_dir)) for k in (1, 2)]
    out, diag = {}, {}
    for k, files in srcs:
        snaps = {}   # (дата события, icao) -> {минута: {корзина: (ask_yes, ask_no)}}
        city_of = {}
        for path in files:
            with open_text(path) as f:
                for line in f:
                    try:
                        r = json.loads(line)
                        if int(r.get("days_ahead", 0) or 0) != k:
                            continue
                        mnt = slot_to_min(str(r["snapshot_slot"])[:5])
                        if mnt not in want:
                            continue
                        day, ic = norm1(r["date"]), r["icao"]
                        ay = r.get("ask_yes")
                        an = r.get("ask_no")
                    except (ValueError, KeyError, TypeError):
                        continue
                    if day is None or ay is None or (a.since and day < a.since) or (only and ic not in only):
                        continue
                    city_of[ic] = r.get("city") or ic
                    snaps.setdefault((day, ic), {}).setdefault(mnt, {})[str(r["bucket"])] = (float(ay), None if an is None else float(an))
        dg = dict(groups=0, no_snapshot=0, tie=0, unresolved=0)
        res_list = []
        for st in starts:
            groups = []
            for (day, ic), by_min in sorted(snaps.items()):
                mins = [m for m in sorted(by_min) if st <= m < st + SLOT_WINDOW_MIN]
                if not mins:
                    dg["no_snapshot"] += 1
                    continue
                bk = by_min[mins[0]]
                scale = 100.0 if max(v[0] for v in bk.values()) <= 1.0 else 1.0
                # три самые дорогие по ask Yes корзины (выбор «Корзина» в отчёте); ничья с соседом по цене -- флаг r[6]
                ranked = sorted(bk.items(), key=lambda kv: -kv[1][0])[:SLOT_RANKS + 1]
                yes_all = [v[0] for _, v in ranked]
                dg["groups"] += 1
                if len(yes_all) > 1 and yes_all[0] == yes_all[1]:
                    dg["tie"] += 1
                buckets = sorted({sig(b) for b in bk}, key=order_key)
                ws = win.get((day, ic))
                if ws is None:
                    dg["unresolved"] += 1
                labs, rs, recs = [], [], []
                for i, (b, (ay, an)) in enumerate(ranked[:SLOT_RANKS]):
                    tie = (i > 0 and yes_all[i - 1] == ay) or (i + 1 < len(yes_all) and yes_all[i + 1] == ay)
                    labs.append(b)
                    rs.append(calc_res(ws, sig(b), buckets)[0])
                    recs.append([tnum(mins[0]), i, fnum(ay * scale), 0, 0, fnum(an * scale) if an is not None else None,
                                 1 if tie else 0])
                g = dict(d=day, c=str(city_of[ic]), l=labs, s=rs, r=recs)
                # три самые дорогие: набор неоднозначен, только если 3-я и 4-я корзины стоят одинаково
                g["t3"] = 1 if len(yes_all) > SLOT_RANKS and yes_all[SLOT_RANKS - 1] == yes_all[SLOT_RANKS] else 0
                # пара соседних корзин: самая дорогая + более дорогой из её соседей по температуре;
                # n = [метка, итог, ask Yes, ask No, ничья] соседа (ничья -- оба соседа одной цены)
                order = sorted(bk, key=lambda b: order_key(sig(b)))
                fi = order.index(ranked[0][0])
                nb = [order[j] for j in (fi - 1, fi + 1) if 0 <= j < len(order)]
                if nb:
                    nb.sort(key=lambda b: -bk[b][0])
                    b2 = nb[0]
                    ay2, an2 = bk[b2]
                    tie2 = len(nb) > 1 and bk[nb[0]][0] == bk[nb[1]][0]
                    g["n"] = [b2, calc_res(ws, sig(b2), buckets)[0], fnum(ay2 * scale),
                              fnum(an2 * scale) if an2 is not None else None, 1 if tie2 else 0]
                groups.append(g)
            res_list.append(dict(h=int(st // 60) if st % 60 == 0 else st / 60, r=groups))
        out[k] = res_list
        diag[k] = dg
        print(f"--no-slot, за {k} дн.: файлов {len(files)}, город-дней {len(snaps)}, по слотам {dg}")
    return out


def yes_city_pnl(groups, lo, hi, lot, fee):
    """P&L ставки Yes на фаворита по городам (как btBuild/pnlE в отчёте, входы на старте разрешены)."""
    out = {}
    for g in groups:
        r = next((x for x in g["r"] if x[2] >= lo), None)
        if r is None or r[2] > hi:
            continue
        res = g["s"][r[1]]
        if res is None:
            continue
        p = r[2]
        out[g["c"]] = out.get(g["c"], 0.0) + (((100 - p) if res == "hit" else -p) / 100 - fee) * lot
    return out


def build_html(events, events2, a, bt_list=(), live=(), alt=None, slot_bts=None):
    try:
        from plotly.offline import get_plotlyjs
        plotly_tag = "<script>" + get_plotlyjs() + "</script>"
    except Exception:
        plotly_tag = '<script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>'
    payload = dict(
        events=events,
        events2=events2,
        maxDate=max((e["d"] for e in events + events2), default=""),
        thr=int(a.thr) if float(a.thr).is_integer() else a.thr,
        startHour=int(a.start_hour),
        fee=a.fee,
        startHour2=int(a.start_hour2),
        bts=list(bt_list),
        includeAtStart=bool(a.include_at_start),
        interp=not a.no_interp,
        hi=a.hi,
        lot=a.lot,
        startBalance=a.start_balance,
        onlyBacktest=bool(a.only_backtest),
        live=list(live),
        alt=alt,
        noMode=bool(a.no_bets),
        noSlot=bool(slot_bts),
        slotWindow=SLOT_WINDOW_MIN,
        slotBts={str(k): v for k, v in (slot_bts or {}).items()},
        noLo=a.no_lo,
        noHi=a.no_hi,
        preselect=getattr(a, "preselect", None),
        preselectNote=getattr(a, "preselect_note", ""),
    )
    thr_txt = str(int(a.thr)) if float(a.thr).is_integer() else str(a.thr)
    hi_txt = str(int(a.hi)) if float(a.hi).is_integer() else str(a.hi)
    if slot_bts and not a.title:
        a.title = f"Ставки No по цене Yes в слоте ({a.kind})" + (" — города бота" if a.cities else "")
    if a.no_bets and not a.title:
        a.title = f"Ставки No на фаворита {a.kind}: Yes {thr_txt}–{hi_txt}¢" + (" — города бота" if a.cities else "")
    title = a.title or (f"Бот «Фаворит {a.kind}»: бэктест {thr_txt}–{hi_txt}¢ с 00:00" if a.only_backtest
                        else f"Фаворит {a.kind} дорожает до {thr_txt}¢ (минутные цены)")
    return (HTML.replace("__PLOTLY__", plotly_tag)
            .replace("__TITLE__", title)
            .replace("__PAGETITLE__", a.title or f"Фаворит {a.kind} ≥ {thr_txt}¢")
            .replace("__KIND__", a.kind)
            .replace("__HI__", hi_txt)
            .replace("__THR__", thr_txt)
            .replace("__START1__", str(int(a.start_hour)))
            .replace("__START2__", str(int(a.start_hour2)))
            .replace("__DATA__", json.dumps(payload, ensure_ascii=False, separators=(",", ":"))))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--data", default=DATA_DEFAULT, help="папка data_mining")
    ap.add_argument("--clob-dir", default="", help="папка минутных цен (по умолчанию <data>/polymarket_clob_1min)")
    ap.add_argument("--out", default="", help="путь HTML (по умолчанию data_mining/reports/fav_minute_report.html)")
    ap.add_argument("--thr", "--lo", dest="thr", type=float, default=75.0,
                    help="порог фаворита для графиков 1–4 и значение «От» по умолчанию в бэктестах, центов")
    ap.add_argument("--hi", type=float, default=85.0, help="значение «До» по умолчанию в бэктестах, центов")
    ap.add_argument("--cities", default="", help="только эти ICAO через запятую (отчёт бота)")
    ap.add_argument("--only-backtest", action="store_true", help="только бэктест с --start-hour (отчёт бота)")
    ap.add_argument("--start-hour", type=float, default=0.0, help="с какого локального часа следим")
    ap.add_argument("--include-at-start", action="store_true",
                    help="учитывать дни, где фаворит уже >= порога на первом слоте (момента 'дорожания' нет)")
    ap.add_argument("--fee", type=float, default=0.012, help="комиссия бэктеста, USD на контракт")
    ap.add_argument("--lot", type=float, default=1.0, help="контрактов на сделку в бэктесте (бот передаёт свой лот)")
    ap.add_argument("--start-balance", type=float, default=100.0, help="стартовый баланс для баланса и просадки, $")
    ap.add_argument("--bt-hours", default="",
                    help="часы старта бэктестов через запятую -- по разделу на каждый (по умолчанию --start-hour и --start-hour2)")
    ap.add_argument("--start-hour2", type=float, default=12.0, help="второй час старта для графика 6 (бэктест «с полудня»)")
    ap.add_argument("--interp", action="store_true",
                    help="интерполировать пропущенные минуты (по умолчанию нет: вход только по реальной цене)")
    ap.add_argument("--since", default="", help="не раньше этой даты YYYY-MM-DD")
    ap.add_argument("--live-trades-dir", default="", help="папка журналов сделок бота (trades_*.jsonl) -- линия факта")
    ap.add_argument("--live-strategy", default="fav_threshold", help="набор стратегий TradingEngine для линии факта")
    ap.add_argument("--no-changes", dest="changes", action="store_false",
                    help="не учитывать цены частых проверок бота (<clob-dir>/changes/), только минутные снимки")
    ap.add_argument("--facts-dir", default="", help="папка месячных файлов факта (по умолчанию <data>/polymarket_gamma)")
    ap.add_argument("--interp-toggle", action="store_true",
                    help="посчитать и с интерполяцией, и без -- в отчёте переключатель (файл почти вдвое больше)")
    ap.add_argument("--fifteen-min", action="store_true",
                    help="заголовок для старых 15-минутных цен (fav75) -- без кириллицы в команде (PowerShell портит её в ssh)")
    ap.add_argument("--title", default="", help="свой заголовок отчёта (например, для 15-минутных данных fav75)")
    ap.add_argument("--kind", default="max", choices=["max", "min"], help="рынок: max (highest) или min (lowest) -- для заголовка")
    ap.add_argument("--no-bets", action="store_true",
                    help="разовый отчёт по ставкам No: при входе фаворита Yes в диапазон покупаем No его корзины (только бэктест)")
    ap.add_argument("--no-lo", type=float, default=0.0, help="бегунок «No от» по умолчанию, центов")
    ap.add_argument("--no-hi", type=float, default=100.0, help="бегунок «No до» по умолчанию, центов")
    ap.add_argument("--no-slot", action="store_true",
                    help="с --no-bets: в слот каждого раздела (--bt-hours) покупаем No самой дорогой Yes; в отчёте выбор "
                         "«сегодня / за 1 день / за 2 дня» (цены «заранее» -- из --ahead-dir)")
    ap.add_argument("--ahead-dir", default="", help="папка цен «заранее» (по умолчанию <clob-dir>_ahead)")
    ap.add_argument("--preselect-losers", action="store_true",
                    help="предвыбрать города, убыточные на ставке Yes (бэктест с интерполяцией, вход с --losers-hour, "
                         "диапазон --lo/--hi, весь период)")
    ap.add_argument("--losers-hour", type=float, default=0.0, help="час старта бэктеста для --preselect-losers")
    ap.add_argument("--trace", default="", help="печать динамики цен для ICAO:YYYY-MM-DD (отладка)")
    a = ap.parse_args()
    a.no_interp = not a.interp
    if a.no_bets:
        a.only_backtest = True
    if a.fifteen_min and not a.title:
        thr = int(a.thr) if float(a.thr).is_integer() else a.thr
        a.title = f"Фаворит дорожает до {thr}¢ (15-минутные цены)"
    a.bt_hours = [float(x) for x in a.bt_hours.split(",") if x.strip()] if a.bt_hours else [a.start_hour, a.start_hour2]
    a.clob_dir = a.clob_dir or os.path.join(a.data, "polymarket_clob_1min")

    win, n_gm = load_gamma_monthly(a.data, a.facts_dir)
    print(f"Итоги Polymarket (месячные файлы gamma): файлов {n_gm}, исходов {len(win)}\n")
    if a.no_slot:
        a.no_bets = a.only_backtest = True
        a.ahead_dir = a.ahead_dir or a.clob_dir.rstrip("/") + "_ahead"
        slot_bts = process_slots(a, win)
        out = a.out or os.path.join(a.data, "reports", "fav_no_slot_report.html")
        os.makedirs(os.path.dirname(out) or ".", exist_ok=True)
        with open(out, "w", encoding="utf-8") as f:
            f.write(build_html([], [], a, slot_bts[0], [], None, slot_bts))
        print(f"\nОтчёт: {out}")
        return
    events, events2, diag, diag2, cov, bt_list = process_clob(a.data, win, a)
    alt = None
    if a.interp_toggle:  # второй проход с противоположной интерполяцией -- для переключателя в отчёте
        import copy
        b = copy.copy(a)
        b.no_interp = not a.no_interp
        ev_b, ev2_b, _, _, _, bt_b = process_clob(a.data, win, b)
        alt = dict(events=ev_b, events2=ev2_b, bts=bt_b, interp=not b.no_interp,
                   maxDate=max((e["d"] for e in ev_b + ev2_b), default=""))
        print(f"(переключатель интерполяции: второй вариант посчитан, событий {len(ev_b)})")
    if a.preselect_losers:
        import copy
        b = copy.copy(a)
        b.no_interp, b.bt_hours = False, [a.losers_hour]
        bt_l = process_clob(a.data, win, b)[5][0]["r"]
        pnl = yes_city_pnl(bt_l, a.thr, a.hi, a.lot, a.fee)
        a.preselect = sorted(c for c, v in pnl.items() if v < 0)
        print(f"\nYes-бэктест с интерполяцией (вход с {a.losers_hour:g}:00, {a.thr:g}-{a.hi:g}c, весь период), P&L по городам:")
        for c, v in sorted(pnl.items(), key=lambda kv: kv[1]):
            print(f"  {c:<20} {v:+8.2f}{'   <- убыточный' if v < 0 else ''}")
        txt = ", ".join(f"{c} ({pnl[c]:+.2f} $)" for c in a.preselect)
        a.preselect_note = (f"Предвыбраны города, убыточные на ставке Yes в бэктесте с интерполяцией (вход с "
                            f"{a.losers_hour:g}:00, Yes {a.thr:g}–{a.hi:g}¢, входы на старте учтены, весь период, "
                            f"лот {a.lot:g}): {txt or 'таких нет'}. Остальные города можно отметить вручную.")
    print_coverage(cov, a.data)
    print("=== РЕЗУЛЬТАТ ===")
    print(f"город-дней с данными после {a.start_hour:g}:00: {diag['groups']}")
    print(f"событий (фаворит дошёл до {a.thr:g}¢): {len(events)}")
    print(f"пропущено — фаворит не дошёл до порога: {diag['no_cross']}")
    print(f"пропущено — уже >= порога на старте: {diag['at_start_skipped']}"
          f"{'' if not diag['at_start_skipped'] else '  (включить: --include-at-start)'}")
    print(f"без итога (нет в gamma monthly): {diag['unresolved']}")
    if diag["win_not_in_event"]:
        print(f"ВНИМАНИЕ: у {diag['win_not_in_event']} событий победившей корзины нет среди корзин CLOB — "
              f"возможно, разные форматы меток; проверьте sig() / --trace")
    res = [e["res"] for e in events if e["res"] is not None]
    if res:
        print(f"hit rate фаворита: {res.count('hit') / len(res):.1%} по {len(res)} событиям с известным итогом")

    print(f"\n--- набор 2 (вход с {a.start_hour2:g}:00, для графика 6) ---")
    print(f"событий: {len(events2)}; пропущено — не дошёл до порога после {a.start_hour2:g}:00: {diag2['no_cross']}; "
          f"без итога: {diag2['unresolved']}")
    res2 = [e["res"] for e in events2 if e["res"] is not None]
    if res2:
        print(f"hit rate: {res2.count('hit') / len(res2):.1%} по {len(res2)} событиям "
              f"(с {a.start_hour:g}:00 было {res.count('hit') / len(res):.1%})" if res else
              f"hit rate: {res2.count('hit') / len(res2):.1%} по {len(res2)} событиям")

    out = a.out or os.path.join(a.data, "reports", "fav_minute_report.html")
    os.makedirs(os.path.dirname(out), exist_ok=True)
    with open(out, "w", encoding="utf-8") as f:
        live = load_live_trades(a.live_trades_dir, a.live_strategy, a.since,
                                set(a.cities.split(",")) if a.cities else None) if a.live_trades_dir else []
        if a.live_trades_dir:
            print(f"Реальных сделок ({a.live_strategy}) для линии факта: {len(live)}")
        f.write(build_html(events, events2, a, bt_list, live, alt))
    print(f"\nОтчёт: {out}")


if __name__ == "__main__":
    main()
