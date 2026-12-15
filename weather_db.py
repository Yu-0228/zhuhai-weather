#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""SQLite 数据层：原始观测、日数据、采集记录，以及清洗与统计分析。

- observations：和风天气实时观测（清洗后的数值 + 原始 JSON）
- daily：Open-Meteo 历史 / 预报日数据（archive / forecast）
- collection_runs：每次采集的结果、耗时、缺失与异常计数
"""

from __future__ import annotations

import json
import math
import re
import sqlite3
import statistics
import time
from datetime import date, datetime, timedelta
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = BASE_DIR / "weather.db"

# 各字段合理范围，超出视为异常值（剔除并计数）
RANGE_RULES: dict[str, tuple[float, float]] = {
    "temperature": (-50, 60),
    "feels_like": (-60, 70),
    "humidity": (0, 100),
    "pressure": (800, 1100),
    "visibility": (0, 100),
    "precipitation": (0, 500),
    "uv_index": (0, 20),
    "wind_scale": (0, 17),
    "aqi": (0, 600),
    "pm25": (0, 1000),
    "pm10": (0, 1500),
    "so2": (0, 2000),
    "no2": (0, 2000),
    "o3": (0, 2000),
    "co": (0, 100),
}

AIR_KEYS = {
    "aqi": "AQI",
    "pm25": "PM2.5(μg/m³)",
    "pm10": "PM10(μg/m³)",
    "so2": "SO2(μg/m³)",
    "no2": "NO2(μg/m³)",
    "o3": "O3(μg/m³)",
    "co": "CO(mg/m³)",
}

OBS_FIELDS = [
    "temperature", "feels_like", "humidity", "pressure", "visibility",
    "precipitation", "uv_index", "wind_scale", "aqi", "pm25", "pm10",
    "so2", "no2", "o3", "co",
]

SCHEMA = """
CREATE TABLE IF NOT EXISTS observations (
    city          TEXT NOT NULL,
    observed_at   TEXT NOT NULL,
    crawled_at    TEXT NOT NULL,
    temperature   REAL, feels_like REAL, humidity REAL, pressure REAL,
    visibility    REAL, precipitation REAL, uv_index REAL,
    condition     TEXT, weather_code TEXT,
    wind_direction TEXT, wind_scale REAL,
    aqi REAL, pm25 REAL, pm10 REAL, so2 REAL, no2 REAL, o3 REAL, co REAL,
    raw           TEXT,
    PRIMARY KEY (city, observed_at)
);
CREATE INDEX IF NOT EXISTS idx_obs_city_time ON observations(city, observed_at);

CREATE TABLE IF NOT EXISTS daily (
    city        TEXT NOT NULL,
    date        TEXT NOT NULL,
    source      TEXT NOT NULL,
    weather_code INTEGER,
    temp_max    REAL, temp_min REAL,
    precip_sum  REAL, precip_prob REAL,
    humidity_mean REAL, wind_max REAL, wind_dir REAL,
    fetched_at  TEXT,
    PRIMARY KEY (city, date, source)
);
CREATE INDEX IF NOT EXISTS idx_daily_city_date ON daily(city, date);

CREATE TABLE IF NOT EXISTS collection_runs (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    city           TEXT NOT NULL,
    kind           TEXT NOT NULL DEFAULT 'observation',
    started_at     TEXT NOT NULL,
    finished_at    TEXT,
    status         TEXT NOT NULL,
    duration_ms    INTEGER,
    rows_inserted  INTEGER DEFAULT 0,
    rows_skipped   INTEGER DEFAULT 0,
    missing_fields INTEGER DEFAULT 0,
    outlier_fields INTEGER DEFAULT 0,
    message        TEXT,
    issues         TEXT
);
CREATE INDEX IF NOT EXISTS idx_runs_city_time ON collection_runs(city, started_at);
"""


def connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=20)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    return conn


def init_db() -> None:
    with connect() as conn:
        conn.executescript(SCHEMA)


# ---------------------------------------------------------------- 清洗
_NUM_RE = re.compile(r"-?\d+(?:\.\d+)?")


def parse_number(value) -> float | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    m = _NUM_RE.search(str(value).replace(",", ""))
    return float(m.group()) if m else None


def normalize_time(raw: str, fallback: datetime | None = None) -> str:
    """把和风的观测时间统一成 YYYY-MM-DD HH:MM:SS。"""
    s = (raw or "").strip()
    now = fallback or datetime.now()
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y/%m/%d %H:%M"):
        try:
            return datetime.strptime(s, fmt).strftime("%Y-%m-%d %H:%M:%S")
        except ValueError:
            continue
    m = re.fullmatch(r"(\d{1,2})-(\d{1,2})\s+(\d{1,2}):(\d{2})", s)
    if m:
        month, day, hour, minute = map(int, m.groups())
        guess = datetime(now.year, month, day, hour, minute)
        if guess > now + timedelta(days=1):  # 跨年时落在明年
            guess = guess.replace(year=now.year - 1)
        return guess.strftime("%Y-%m-%d %H:%M:%S")
    return now.strftime("%Y-%m-%d %H:%M:%S")


def clean_observation(payload: dict) -> tuple[dict, list[str], list[str]]:
    """把爬虫返回的字符串清洗成数值，返回 (数值字典, 缺失字段, 异常字段)。"""
    cur = payload.get("current") or {}
    air = payload.get("air_quality") or {}

    raw_values: dict[str, float | None] = {}
    for field in OBS_FIELDS[:7] + ["wind_scale"]:
        raw_values[field] = parse_number(cur.get(field))
    for field, air_key in AIR_KEYS.items():
        raw_values[field] = parse_number(air.get(air_key))

    cleaned: dict[str, float | None] = {}
    missing: list[str] = []
    outliers: list[str] = []
    for field, value in raw_values.items():
        if value is None:
            missing.append(field)
            cleaned[field] = None
            continue
        low, high = RANGE_RULES[field]
        if not (low <= value <= high):
            outliers.append(field)
            cleaned[field] = None
        else:
            cleaned[field] = value

    cleaned.update({
        "condition": cur.get("condition") or "",
        "weather_code": str(cur.get("weather_code") or ""),
        "wind_direction": cur.get("wind_direction") or "",
    })
    return cleaned, missing, outliers


# ---------------------------------------------------------------- 写入
def save_observation(city: str, payload: dict) -> dict:
    """清洗并落库一条实时观测，返回本次采集的统计信息。"""
    cleaned, missing, outliers = clean_observation(payload)
    observed_at = normalize_time((payload.get("current") or {}).get("observation_time", ""))
    crawled_at = payload.get("crawled_at") or time.strftime("%Y-%m-%d %H:%M:%S")

    columns = [
        "city", "observed_at", "crawled_at",
        "temperature", "feels_like", "humidity", "pressure", "visibility",
        "precipitation", "uv_index", "condition", "weather_code",
        "wind_direction", "wind_scale", "aqi", "pm25", "pm10", "so2",
        "no2", "o3", "co", "raw",
    ]
    values = [
        city, observed_at, crawled_at,
        cleaned["temperature"], cleaned["feels_like"], cleaned["humidity"],
        cleaned["pressure"], cleaned["visibility"], cleaned["precipitation"],
        cleaned["uv_index"], cleaned["condition"], cleaned["weather_code"],
        cleaned["wind_direction"], cleaned["wind_scale"], cleaned["aqi"],
        cleaned["pm25"], cleaned["pm10"], cleaned["so2"], cleaned["no2"],
        cleaned["o3"], cleaned["co"],
        json.dumps(payload, ensure_ascii=False),
    ]
    placeholders = ",".join("?" * len(columns))
    sql = f"INSERT OR IGNORE INTO observations ({','.join(columns)}) VALUES ({placeholders})"

    with connect() as conn:
        cur = conn.execute(sql, values)
        inserted = cur.rowcount

    return {
        "observed_at": observed_at,
        "inserted": int(inserted),
        "skipped": 1 - int(inserted),
        "missing": missing,
        "outliers": outliers,
        "cleaned": cleaned,
    }


def log_run(
    city: str,
    kind: str,
    started_at: str,
    started_ts: float,
    status: str,
    *,
    inserted: int = 0,
    skipped: int = 0,
    missing: int = 0,
    outliers: int = 0,
    message: str = "",
    issues: list[str] | None = None,
) -> None:
    finished_at = time.strftime("%Y-%m-%d %H:%M:%S")
    duration_ms = int((time.time() - started_ts) * 1000)
    with connect() as conn:
        conn.execute(
            """INSERT INTO collection_runs
               (city, kind, started_at, finished_at, status, duration_ms,
                rows_inserted, rows_skipped, missing_fields, outlier_fields, message, issues)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                city, kind, started_at, finished_at, status, duration_ms,
                inserted, skipped, missing, outliers, message,
                json.dumps(issues or [], ensure_ascii=False),
            ),
        )


def upsert_daily(city: str, rows: list[dict], source: str) -> int:
    """写入 Open-Meteo 日数据（archive / forecast），按 (city,date,source) 更新。"""
    if not rows:
        return 0
    fetched_at = time.strftime("%Y-%m-%d %H:%M:%S")
    sql = """
        INSERT INTO daily (city, date, source, weather_code, temp_max, temp_min,
                           precip_sum, precip_prob, humidity_mean, wind_max, wind_dir, fetched_at)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(city, date, source) DO UPDATE SET
            weather_code=excluded.weather_code,
            temp_max=excluded.temp_max,
            temp_min=excluded.temp_min,
            precip_sum=excluded.precip_sum,
            precip_prob=excluded.precip_prob,
            humidity_mean=excluded.humidity_mean,
            wind_max=excluded.wind_max,
            wind_dir=excluded.wind_dir,
            fetched_at=excluded.fetched_at
    """
    count = 0
    with connect() as conn:
        for r in rows:
            if not r.get("date"):
                continue
            conn.execute(sql, (
                city, r["date"], source, r.get("weather_code"),
                r.get("temp_max"), r.get("temp_min"), r.get("precip_sum"),
                r.get("precip_prob"), r.get("humidity_mean"),
                r.get("wind_max"), r.get("wind_dir"), fetched_at,
            ))
            count += 1
    return count


# ---------------------------------------------------------------- 查询
def _row_to_daily(row: sqlite3.Row) -> dict:
    avg = None
    if row["temp_max"] is not None and row["temp_min"] is not None:
        avg = round((row["temp_max"] + row["temp_min"]) / 2, 1)
    return {
        "date": row["date"],
        "temp_max": row["temp_max"],
        "temp_min": row["temp_min"],
        "temp_avg": avg,
        "precip": row["precip_sum"],
        "precip_prob": row["precip_prob"],
        "humidity": row["humidity_mean"],
        "wind_max": row["wind_max"],
        "wind_dir": row["wind_dir"],
        "weather_code": row["weather_code"],
        "source": row["source"],
    }


def merged_daily(city: str, start: str | None = None, end: str | None = None) -> list[dict]:
    """合并 archive 与 forecast，同一天优先使用历史实况。"""
    clauses = ["city = ?"]
    params: list[str] = [city]
    if start:
        clauses.append("date >= ?")
        params.append(start)
    if end:
        clauses.append("date <= ?")
        params.append(end)
    sql = f"SELECT * FROM daily WHERE {' AND '.join(clauses)} ORDER BY date, source"
    with connect() as conn:
        rows = conn.execute(sql, params).fetchall()

    merged: dict[str, dict] = {}
    for row in rows:
        item = _row_to_daily(row)
        existing = merged.get(item["date"])
        # archive 优先级最高，其次 forecast
        if existing is None or (existing["source"] != "archive" and item["source"] == "archive"):
            merged[item["date"]] = item
    return [merged[d] for d in sorted(merged)]


def latest_daily(city: str, limit: int = 10) -> list[dict]:
    with connect() as conn:
        rows = conn.execute(
            "SELECT * FROM daily WHERE city=? ORDER BY date DESC LIMIT ?",
            (city, limit),
        ).fetchall()
    return [_row_to_daily(r) for r in rows]


def observation_count(city: str) -> int:
    with connect() as conn:
        return int(conn.execute(
            "SELECT COUNT(*) FROM observations WHERE city=?", (city,)
        ).fetchone()[0])


def daily_coverage(city: str) -> dict:
    with connect() as conn:
        row = conn.execute(
            """SELECT COUNT(DISTINCT date) AS days,
                      MIN(date) AS first_date, MAX(date) AS last_date,
                      SUM(CASE WHEN source='archive' THEN 1 ELSE 0 END) AS archive_rows,
                      SUM(CASE WHEN source='forecast' THEN 1 ELSE 0 END) AS forecast_rows
               FROM daily WHERE city=?""",
            (city,),
        ).fetchone()
    return {
        "days": row["days"] or 0,
        "first_date": row["first_date"],
        "last_date": row["last_date"],
        "archive_rows": row["archive_rows"] or 0,
        "forecast_rows": row["forecast_rows"] or 0,
    }


def quality_summary(city: str, recent: int = 12) -> dict:
    with connect() as conn:
        run_row = conn.execute(
            """SELECT COUNT(*) AS total,
                      SUM(CASE WHEN status IN ('success','duplicate') THEN 1 ELSE 0 END) AS ok,
                      SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END) AS failed,
                      SUM(missing_fields) AS missing,
                      SUM(outlier_fields) AS outliers,
                      AVG(duration_ms) AS avg_ms,
                      MAX(finished_at) AS last_run
               FROM collection_runs WHERE city=?""",
            (city,),
        ).fetchone()
        runs = conn.execute(
            """SELECT kind, started_at, finished_at, status, duration_ms, rows_inserted,
                      rows_skipped, missing_fields, outlier_fields, message, issues
               FROM collection_runs WHERE city=? ORDER BY id DESC LIMIT ?""",
            (city, recent),
        ).fetchall()
        obs_row = conn.execute(
            """SELECT COUNT(*) AS total, MAX(observed_at) AS latest,
                      SUM(CASE WHEN observed_at >= datetime('now','localtime','-1 day') THEN 1 ELSE 0 END) AS last24
               FROM observations WHERE city=?""",
            (city,),
        ).fetchone()

    total = run_row["total"] or 0
    ok = run_row["ok"] or 0
    return {
        "runs_total": total,
        "runs_ok": ok,
        "runs_failed": run_row["failed"] or 0,
        "success_rate": round(ok / total * 100, 1) if total else 0.0,
        "missing_total": run_row["missing"] or 0,
        "outlier_total": run_row["outliers"] or 0,
        "avg_duration_ms": round(run_row["avg_ms"] or 0),
        "last_run": run_row["last_run"],
        "observations": obs_row["total"] or 0,
        "observations_24h": obs_row["last24"] or 0,
        "latest_observation": obs_row["latest"],
        "coverage": daily_coverage(city),
        "recent_runs": [
            {
                "kind": r["kind"],
                "started_at": r["started_at"],
                "finished_at": r["finished_at"],
                "status": r["status"],
                "duration_ms": r["duration_ms"],
                "rows_inserted": r["rows_inserted"],
                "rows_skipped": r["rows_skipped"],
                "missing_fields": r["missing_fields"],
                "outlier_fields": r["outlier_fields"],
                "message": r["message"],
                "issues": json.loads(r["issues"] or "[]"),
            }
            for r in runs
        ],
    }


def _pearson(xs: list[float], ys: list[float]) -> float | None:
    n = len(xs)
    if n < 3:
        return None
    mx, my = sum(xs) / n, sum(ys) / n
    cov = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    vx = sum((x - mx) ** 2 for x in xs)
    vy = sum((y - my) ** 2 for y in ys)
    if vx <= 0 or vy <= 0:
        return None
    return round(cov / math.sqrt(vx * vy), 3)


SEASONS = {"春": (3, 4, 5), "夏": (6, 7, 8), "秋": (9, 10, 11), "冬": (12, 1, 2)}


def stats_summary(city: str, days: int = 365) -> dict:
    end = date.today()
    start = end - timedelta(days=days)
    rows = merged_daily(city, start.isoformat(), end.isoformat())

    monthly: dict[str, list[dict]] = {}
    seasonal: dict[str, list[dict]] = {k: [] for k in SEASONS}
    temps: list[float] = []
    precips: list[float] = []
    rain_days = heavy_days = 0

    for r in rows:
        if r["temp_avg"] is not None:
            temps.append(r["temp_avg"])
        if r["precip"] is not None:
            precips.append(r["precip"])
        if (r["precip"] or 0) >= 0.1:
            rain_days += 1
        if (r["precip"] or 0) >= 25:
            heavy_days += 1

        month_key = r["date"][:7]
        monthly.setdefault(month_key, []).append(r)
        month = int(r["date"][5:7])
        for name, months in SEASONS.items():
            if month in months:
                seasonal[name].append(r)
                break

    def agg(items: list[dict]) -> dict:
        ok = [x for x in items if x["temp_avg"] is not None]
        maxes = [x["temp_max"] for x in items if x["temp_max"] is not None]
        mins = [x["temp_min"] for x in items if x["temp_min"] is not None]
        precip_values = [x["precip"] for x in items if x["precip"] is not None]
        return {
            "days": len(items),
            "temp_avg": round(statistics.mean([x["temp_avg"] for x in ok]), 1) if ok else None,
            "temp_max": round(max(maxes), 1) if maxes else None,
            "temp_min": round(min(mins), 1) if mins else None,
            "precip": round(sum(precip_values), 1) if precip_values else None,
            "rainy_days": sum(1 for x in items if (x["precip"] or 0) >= 0.1),
        }

    monthly_out = []
    for month_key in sorted(monthly):
        item = agg(monthly[month_key])
        item["month"] = month_key
        monthly_out.append(item)

    seasonal_out = []
    for name, items in seasonal.items():
        item = agg(items)
        item["season"] = name
        seasonal_out.append(item)

    max_row = max(rows, key=lambda r: r["temp_max"] or -999, default=None)
    min_row = min(rows, key=lambda r: r["temp_min"] if r["temp_min"] is not None else 999, default=None)
    rain_row = max(rows, key=lambda r: r["precip"] or -1, default=None)

    xs = [r["temp_avg"] for r in rows if r["temp_avg"] is not None and r["precip"] is not None]
    ys = [r["precip"] for r in rows if r["temp_avg"] is not None and r["precip"] is not None]

    return {
        "range": {"start": start.isoformat(), "end": end.isoformat(), "days": len(rows)},
        "monthly": monthly_out,
        "seasonal": seasonal_out,
        "extremes": {
            "temp_max": {"value": max_row["temp_max"], "date": max_row["date"]} if max_row else None,
            "temp_min": {"value": min_row["temp_min"], "date": min_row["date"]} if min_row else None,
            "precip_max": {"value": rain_row["precip"], "date": rain_row["date"]} if rain_row else None,
        },
        "rain": {
            "rainy_days": rain_days,
            "heavy_rain_days": heavy_days,
            "total_precip": round(sum(precips), 1) if precips else 0,
            "rainy_ratio": round(rain_days / len(rows) * 100, 1) if rows else 0,
        },
        "correlation": {"r": _pearson(xs, ys), "n": len(xs)},
        "temp_mean": round(statistics.mean(temps), 1) if temps else None,
        "precip_mean": round(statistics.mean(precips), 1) if precips else None,
    }


def detect_anomalies(city: str, days: int = 730, limit: int = 60) -> dict:
    """3σ 规则识别异常高温 / 低温 / 强降水。"""
    end = date.today()
    start = end - timedelta(days=days)
    rows = merged_daily(city, start.isoformat(), end.isoformat())

    temps = [r["temp_avg"] for r in rows if r["temp_avg"] is not None]
    precip = [r["precip"] for r in rows if r["precip"] is not None]
    if len(temps) < 10 or len(precip) < 10:
        return {"summary": {"temp_mean": None, "temp_std": None, "precip_mean": None,
                            "precip_std": None, "count": 0}, "anomalies": []}

    t_mean, t_std = statistics.mean(temps), statistics.pstdev(temps)
    p_mean, p_std = statistics.mean(precip), statistics.pstdev(precip)

    items: list[dict] = []
    for r in rows:
        if r["temp_avg"] is not None and t_std > 0:
            z = (r["temp_avg"] - t_mean) / t_std
            if abs(z) >= 3:
                items.append({
                    "date": r["date"],
                    "type": "异常高温" if z > 0 else "异常低温",
                    "metric": "气温",
                    "value": r["temp_avg"],
                    "unit": "°C",
                    "z": round(z, 2),
                })
        if r["precip"] is not None and p_std > 0:
            z = (r["precip"] - p_mean) / p_std
            if z >= 3:
                items.append({
                    "date": r["date"],
                    "type": "异常强降水",
                    "metric": "降水",
                    "value": r["precip"],
                    "unit": "mm",
                    "z": round(z, 2),
                })

    items.sort(key=lambda x: x["date"], reverse=True)
    return {
        "summary": {
            "temp_mean": round(t_mean, 1),
            "temp_std": round(t_std, 2),
            "precip_mean": round(p_mean, 1),
            "precip_std": round(p_std, 2),
            "count": len(items),
        },
        "anomalies": items[:limit],
    }


def predict_temperature(city: str, window: int = 7, horizon: int = 7,
                        history: int = 120) -> dict:
    """移动平均短期预测 + 回测误差（MAE / RMSE / MAPE）。"""
    end = date.today()
    start = end - timedelta(days=history)
    rows = [r for r in merged_daily(city, start.isoformat(), end.isoformat())
            if r["temp_avg"] is not None]

    values = [r["temp_avg"] for r in rows]
    dates = [r["date"] for r in rows]
    if len(values) < window + 3:
        return {"ok": False, "message": "历史数据不足，无法预测"}

    # 回测：用前 window 天均值预测下一天
    errors: list[float] = []
    pct_errors: list[float] = []
    for i in range(window, len(values)):
        pred = sum(values[i - window:i]) / window
        actual = values[i]
        errors.append(pred - actual)
        if actual != 0:
            pct_errors.append(abs(pred - actual) / abs(actual) * 100)

    mae = statistics.mean(abs(e) for e in errors)
    rmse = math.sqrt(statistics.mean(e * e for e in errors))
    mape = statistics.mean(pct_errors) if pct_errors else None

    # 未来预测：滚动使用“实际 + 预测”
    rolling = values[-window:]
    future = []
    last_date = datetime.strptime(dates[-1], "%Y-%m-%d").date()
    for step in range(1, horizon + 1):
        pred = round(sum(rolling) / window, 1)
        future.append({
            "date": (last_date + timedelta(days=step)).isoformat(),
            "temp_avg": pred,
        })
        rolling = rolling[1:] + [pred]

    return {
        "ok": True,
        "window": window,
        "history": [
            {"date": d, "temp_avg": v}
            for d, v in list(zip(dates, values))[-30:]
        ],
        "prediction": future,
        "metrics": {
            "mae": round(mae, 2),
            "rmse": round(rmse, 2),
            "mape": round(mape, 1) if mape is not None else None,
            "samples": len(errors),
        },
    }


def year_compare(city: str) -> dict:
    """今年迄今为止 vs 去年同期对比。"""
    today = date.today()
    this_start = date(today.year, 1, 1)
    last_start = date(today.year - 1, 1, 1)
    last_end = date(today.year - 1, today.month, today.day)

    this_rows = merged_daily(city, this_start.isoformat(), today.isoformat())
    last_rows = merged_daily(city, last_start.isoformat(), last_end.isoformat())

    def summary(rows: list[dict]) -> dict:
        temps = [r["temp_avg"] for r in rows if r["temp_avg"] is not None]
        precips = [r["precip"] for r in rows if r["precip"] is not None]
        return {
            "days": len(rows),
            "temp_avg": round(statistics.mean(temps), 1) if temps else None,
            "temp_max": round(max(temps), 1) if temps else None,
            "temp_min": round(min(temps), 1) if temps else None,
            "precip": round(sum(precips), 1) if precips else None,
            "rainy_days": sum(1 for r in rows if (r["precip"] or 0) >= 0.1),
        }

    this_monthly: dict[str, list[dict]] = {}
    last_monthly: dict[str, list[dict]] = {}
    for r in this_rows:
        this_monthly.setdefault(r["date"][5:7], []).append(r)
    for r in last_rows:
        last_monthly.setdefault(r["date"][5:7], []).append(r)

    def monthly_avg(group: dict[str, list[dict]]) -> list[dict]:
        out = []
        for month in sorted(group):
            temps = [r["temp_avg"] for r in group[month] if r["temp_avg"] is not None]
            precips = [r["precip"] for r in group[month] if r["precip"] is not None]
            out.append({
                "month": month,
                "temp_avg": round(statistics.mean(temps), 1) if temps else None,
                "precip": round(sum(precips), 1) if precips else None,
            })
        return out

    return {
        "this_year": today.year,
        "last_year": today.year - 1,
        "this_summary": summary(this_rows),
        "last_summary": summary(last_rows),
        "this_monthly": monthly_avg(this_monthly),
        "last_monthly": monthly_avg(last_monthly),
    }


def export_rows(city: str, days: int = 365) -> list[dict]:
    end = date.today() + timedelta(days=7)
    start = date.today() - timedelta(days=days)
    rows = merged_daily(city, start.isoformat(), end.isoformat())
    out = []
    for r in rows:
        out.append({
            "日期": r["date"],
            "最高气温(°C)": r["temp_max"],
            "最低气温(°C)": r["temp_min"],
            "平均气温(°C)": r["temp_avg"],
            "降水量(mm)": r["precip"],
            "降水概率(%)": r["precip_prob"],
            "平均湿度(%)": r["humidity"],
            "最大风速(km/h)": r["wind_max"],
            "天气代码": r["weather_code"],
            "数据来源": "历史实况" if r["source"] == "archive" else "预报",
        })
    return out
