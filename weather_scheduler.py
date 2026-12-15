#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""定时采集与外部数据同步。

- APScheduler 每 10 分钟抓取各城市实时观测并写入 SQLite
- 每小时同步 Open-Meteo 7 天预报与逐小时预报
- 启动时回填约两年的历史日数据（用于历史查询与统计分析）
"""

from __future__ import annotations

import threading
import time
from datetime import date, datetime, timedelta

import requests

import weather_codes as wc
import weather_db as db
from cities import CITIES, DEFAULT_CITY
from qweather_monitor import collect

ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
TIMEZONE = "Asia/Shanghai"
HEADERS = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/131.0.0.0 Safari/537.36"}

# 内存中的逐小时预报缓存：{city: {"ts": float, "rows": [...]}}
HOURLY_CACHE: dict[str, dict] = {}
_cache_lock = threading.Lock()

_scheduler = None


def _request_json(url: str, params: dict, timeout: int = 30) -> dict:
    last_error: Exception | None = None
    for attempt in range(1, 4):
        try:
            resp = requests.get(url, params=params, headers=HEADERS, timeout=timeout)
            resp.raise_for_status()
            return resp.json()
        except (requests.RequestException, ValueError) as exc:
            last_error = exc
            if attempt < 3:
                time.sleep(attempt * 2)
    raise RuntimeError(f"请求失败：{url} ({last_error})")


def fetch_archive(city_key: str, start: str, end: str) -> list[dict]:
    cfg = CITIES[city_key]
    data = _request_json(ARCHIVE_URL, {
        "latitude": cfg["lat"], "longitude": cfg["lon"],
        "start_date": start, "end_date": end,
        "daily": ",".join([
            "weather_code", "temperature_2m_max", "temperature_2m_min",
            "precipitation_sum", "wind_speed_10m_max",
            "wind_direction_10m_dominant", "relative_humidity_2m_mean",
        ]),
        "timezone": TIMEZONE,
    })
    daily = data.get("daily") or {}
    times = daily.get("time") or []
    rows = []
    for i, day in enumerate(times):
        def pick(key):
            values = daily.get(key) or []
            return values[i] if i < len(values) else None

        rows.append({
            "date": day,
            "weather_code": pick("weather_code"),
            "temp_max": pick("temperature_2m_max"),
            "temp_min": pick("temperature_2m_min"),
            "precip_sum": pick("precipitation_sum"),
            "precip_prob": None,
            "humidity_mean": pick("relative_humidity_2m_mean"),
            "wind_max": pick("wind_speed_10m_max"),
            "wind_dir": pick("wind_direction_10m_dominant"),
        })
    return rows


def fetch_forecast(city_key: str) -> dict:
    cfg = CITIES[city_key]
    data = _request_json(FORECAST_URL, {
        "latitude": cfg["lat"], "longitude": cfg["lon"],
        "daily": ",".join([
            "weather_code", "temperature_2m_max", "temperature_2m_min",
            "precipitation_sum", "precipitation_probability_max",
            "wind_speed_10m_max", "wind_direction_10m_dominant",
        ]),
        "hourly": ",".join([
            "temperature_2m", "relative_humidity_2m", "precipitation",
            "precipitation_probability", "weather_code",
            "wind_speed_10m", "wind_direction_10m", "surface_pressure",
        ]),
        "timezone": TIMEZONE,
        "forecast_days": 7,
    })

    daily = data.get("daily") or {}
    times = daily.get("time") or []
    daily_rows = []
    for i, day in enumerate(times):
        def pick(key):
            values = daily.get(key) or []
            return values[i] if i < len(values) else None

        daily_rows.append({
            "date": day,
            "weather_code": pick("weather_code"),
            "temp_max": pick("temperature_2m_max"),
            "temp_min": pick("temperature_2m_min"),
            "precip_sum": pick("precipitation_sum"),
            "precip_prob": pick("precipitation_probability_max"),
            "humidity_mean": None,
            "wind_max": pick("wind_speed_10m_max"),
            "wind_dir": pick("wind_direction_10m_dominant"),
        })

    hourly = data.get("hourly") or {}
    h_times = hourly.get("time") or []
    now = datetime.now()
    current_hour = now.strftime("%Y-%m-%dT%H:00")
    hourly_rows = []
    for i, stamp in enumerate(h_times):
        if stamp < current_hour:
            continue

        def pick(key):
            values = hourly.get(key) or []
            return values[i] if i < len(values) else None

        code = pick("weather_code")
        hourly_rows.append({
            "time": stamp,
            "temperature": pick("temperature_2m"),
            "humidity": pick("relative_humidity_2m"),
            "precipitation": pick("precipitation"),
            "precip_prob": pick("precipitation_probability"),
            "weather_code": code,
            "condition": wc.describe(code),
            "icon": wc.to_qweather(code),
            "wind_speed": pick("wind_speed_10m"),
            "wind_dir": pick("wind_direction_10m"),
            "pressure": pick("surface_pressure"),
        })
        if len(hourly_rows) >= 48:
            break

    return {"daily": daily_rows, "hourly": hourly_rows}


# ---------------------------------------------------------------- 任务
def collect_one(city_key: str) -> dict:
    started_at = time.strftime("%Y-%m-%d %H:%M:%S")
    start = time.time()
    try:
        payload = collect(city_key)
        stats = db.save_observation(city_key, payload)
        db.log_run(
            city_key, "observation", started_at, start,
            "success" if stats["inserted"] else "duplicate",
            inserted=stats["inserted"], skipped=stats["skipped"],
            missing=len(stats["missing"]), outliers=len(stats["outliers"]),
            message="采集成功" if stats["inserted"] else "观测时间重复，已跳过",
            issues=[
                *(f"缺失字段：{x}" for x in stats["missing"]),
                *(f"异常剔除：{x}" for x in stats["outliers"]),
            ],
        )
        return {"ok": True, "city": city_key, **stats}
    except Exception as exc:  # 单城市失败不影响其他城市
        db.log_run(city_key, "observation", started_at, start, "failed", message=str(exc)[:300])
        return {"ok": False, "city": city_key, "error": str(exc)}


def collect_all() -> list[dict]:
    results = []
    for index, city_key in enumerate(CITIES):
        results.append(collect_one(city_key))
        if index < len(CITIES) - 1:
            time.sleep(0.8)  # 轻微限速，避免请求过密
    return results


def refresh_forecast_one(city_key: str) -> dict:
    started_at = time.strftime("%Y-%m-%d %H:%M:%S")
    start = time.time()
    try:
        data = fetch_forecast(city_key)
        count = db.upsert_daily(city_key, data["daily"], "forecast")
        with _cache_lock:
            HOURLY_CACHE[city_key] = {"ts": time.time(), "rows": data["hourly"]}
        db.log_run(city_key, "forecast", started_at, start, "success",
                   inserted=count, message="预报同步成功")
        return {"ok": True, "city": city_key, "daily": count, "hourly": len(data["hourly"])}
    except Exception as exc:
        db.log_run(city_key, "forecast", started_at, start, "failed", message=str(exc)[:300])
        return {"ok": False, "city": city_key, "error": str(exc)}


def refresh_all_forecasts() -> list[dict]:
    results = []
    for index, city_key in enumerate(CITIES):
        results.append(refresh_forecast_one(city_key))
        if index < len(CITIES) - 1:
            time.sleep(0.5)
    return results


def backfill_one(city_key: str, years: int = 2) -> dict:
    end = date.today() - timedelta(days=5)  # 历史接口有约 5 天延迟
    start = date.today() - timedelta(days=365 * years)
    started_at = time.strftime("%Y-%m-%d %H:%M:%S")
    ts = time.time()
    try:
        rows = fetch_archive(city_key, start.isoformat(), end.isoformat())
        count = db.upsert_daily(city_key, rows, "archive")
        db.log_run(city_key, "backfill", started_at, ts, "success", inserted=count,
                   message=f"历史回填 {start} ~ {end}")
        return {"ok": True, "city": city_key, "rows": count}
    except Exception as exc:
        db.log_run(city_key, "backfill", started_at, ts, "failed", message=str(exc)[:300])
        return {"ok": False, "city": city_key, "error": str(exc)}


def backfill_all(years: int = 2) -> list[dict]:
    results = []
    for city_key in CITIES:
        coverage = db.daily_coverage(city_key)
        if coverage["archive_rows"] and coverage["days"] >= 365 * years * 0.8:
            results.append({"ok": True, "city": city_key, "skipped": True})
            continue
        results.append(backfill_one(city_key, years))
    return results


def get_hourly(city_key: str, max_age: float = 1800) -> list[dict]:
    """读取逐小时预报缓存，过期或缺失时即时补拉。"""
    with _cache_lock:
        cached = HOURLY_CACHE.get(city_key)
    if cached and time.time() - cached["ts"] < max_age:
        return cached["rows"]
    try:
        data = fetch_forecast(city_key)
        with _cache_lock:
            HOURLY_CACHE[city_key] = {"ts": time.time(), "rows": data["hourly"]}
        db.upsert_daily(city_key, data["daily"], "forecast")
        return data["hourly"]
    except Exception:
        return cached["rows"] if cached else []


def start_scheduler() -> "BackgroundScheduler":
    global _scheduler
    if _scheduler is not None:
        return _scheduler

    from apscheduler.schedulers.background import BackgroundScheduler

    db.init_db()
    scheduler = BackgroundScheduler(
        timezone=TIMEZONE,
        job_defaults={"coalesce": True, "max_instances": 1, "misfire_grace_time": 300},
    )
    now = datetime.now()
    scheduler.add_job(collect_all, "interval", minutes=10, id="collect",
                      next_run_time=now + timedelta(seconds=3))
    scheduler.add_job(refresh_all_forecasts, "interval", minutes=60, id="forecast",
                      next_run_time=now + timedelta(seconds=8))
    scheduler.add_job(backfill_all, "date", run_date=now + timedelta(seconds=12),
                      id="backfill")
    scheduler.start()
    _scheduler = scheduler
    print(f"[scheduler] 已启动：每 10 分钟采集，每 60 分钟同步预报")
    return scheduler


if __name__ == "__main__":
    db.init_db()
    print(collect_one(DEFAULT_CITY))
    print(refresh_forecast_one(DEFAULT_CITY))
    print(backfill_one(DEFAULT_CITY, years=1))
