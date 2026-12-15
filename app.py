#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""城市气象监测平台后端。

数据链路：
  和风天气实时页面 --(每 10 分钟)--> SQLite.observations
  Open-Meteo 历史/预报 --(启动回填 + 每小时同步)--> SQLite.daily
  所有前端请求只访问本地 API / 数据库。

启动：python app.py    访问：http://127.0.0.1:8000
"""

from __future__ import annotations

import csv
import io
import os
import re
import threading
import time
from datetime import date, timedelta
from pathlib import Path
from urllib.parse import quote

import requests
from flask import Flask, Response, abort, jsonify, request, send_from_directory

import weather_codes as wc
import weather_db as db
import weather_scheduler as scheduler
from cities import CITIES, DEFAULT_CITY, city_list, get_city
from qweather_monitor import collect

BASE_DIR = Path(__file__).resolve().parent
CACHE_TTL = 60  # 秒，实时观测缓存

app = Flask(__name__)
db.init_db()

_cache_lock = threading.Lock()
_cache: dict[str, dict] = {}


# ---------------------------------------------------------------- 实时数据
def get_weather(city_key: str, force: bool = False) -> dict:
    """按城市获取实时观测，TTL 内复用缓存。"""
    with _cache_lock:
        entry = _cache.get(city_key)
        fresh = entry is not None and time.time() - entry["ts"] < CACHE_TTL
        if fresh and not force:
            data = dict(entry["data"])
        else:
            data = collect(city_key)
            _cache[city_key] = {"data": data, "ts": time.time()}
        data["server_time"] = time.strftime("%H:%M:%S")
        data["cache_age"] = int(time.time() - _cache[city_key]["ts"])
        return data


def get_weather_safe(city_key: str, force: bool = False) -> tuple[dict, str | None]:
    try:
        return get_weather(city_key, force=force), None
    except Exception as exc:  # 站点异常时回退缓存，避免页面空白
        entry = _cache.get(city_key)
        if entry and entry.get("data"):
            data = dict(entry["data"])
            data["server_time"] = time.strftime("%H:%M:%S")
            data["cache_age"] = int(time.time() - entry["ts"])
            return data, f"抓取失败，展示缓存数据：{exc}"
        return {"city_key": city_key, "city": CITIES[city_key]["name"]}, f"抓取失败：{exc}"


# ---------------------------------------------------------------- 预警
def build_alerts(weather: dict, today: dict | None) -> list[dict]:
    alerts: list[dict] = []

    def add(level: str, title: str, detail: str) -> None:
        alerts.append({"level": level, "title": title, "detail": detail})

    cur = weather.get("current") or {}
    temp = db.parse_number(cur.get("temperature"))
    if temp is not None:
        if temp >= 37:
            add("danger", "高温红色预警", f"当前气温 {temp:.0f}°C，请避免午后户外活动。")
        elif temp >= 35:
            add("warn", "高温橙色预警", f"当前气温 {temp:.0f}°C，注意防暑降温。")
        elif temp <= 0:
            add("danger", "低温预警", f"当前气温 {temp:.0f}°C，注意防寒保暖。")
        elif temp <= 5:
            add("warn", "低温提示", f"当前气温 {temp:.0f}°C，早晚温差较大。")

    scale = db.parse_number(cur.get("wind_scale"))
    if scale is not None and scale >= 6:
        add("warn", "大风预警", f"当前风力 {scale:.0f} 级，注意高空坠物与出行安全。")

    aqi = db.parse_number((weather.get("air_quality") or {}).get("AQI"))
    if aqi is not None:
        if aqi >= 200:
            add("danger", "空气重污染", f"AQI {aqi:.0f}，建议减少户外活动并佩戴防护口罩。")
        elif aqi >= 150:
            add("warn", "空气污染提醒", f"AQI {aqi:.0f}，敏感人群请减少户外运动。")

    if today:
        precip = today.get("precip")
        if precip is not None:
            if precip >= 50:
                add("danger", "暴雨预警", f"今日预计降水 {precip:.1f} mm，注意城市内涝。")
            elif precip >= 25:
                add("warn", "大雨提醒", f"今日预计降水 {precip:.1f} mm，出行请带好雨具。")
        prob = today.get("precip_prob")
        if prob is not None and prob >= 80 and (precip or 0) < 25:
            add("info", "降水提示", f"今日降水概率 {prob:.0f}%，建议随身携带雨具。")

    return alerts


# ---------------------------------------------------------------- 工具
def parse_city() -> tuple[str, dict]:
    return get_city(request.args.get("city"))


def parse_days(default: int, minimum: int = 1, maximum: int = 730) -> int:
    try:
        value = int(request.args.get("days", default))
    except (TypeError, ValueError):
        value = default
    return max(minimum, min(maximum, value))


def daily_with_meta(row: dict) -> dict:
    item = dict(row)
    item["text"] = wc.describe(row.get("weather_code"))
    item["icon"] = wc.to_qweather(row.get("weather_code"))
    return item


# ---------------------------------------------------------------- 页面
@app.get("/")
def index():
    return send_from_directory(BASE_DIR, "weather_dashboard.html")


@app.get("/echarts.min.js")
def echarts_js():
    return send_from_directory(BASE_DIR, "echarts.min.js", max_age=86400 * 7)


# ---------------------------------------------------------------- 基础 API
@app.get("/api/cities")
def api_cities():
    # 仅提供珠海，产品定位为珠海市气象监测
    cities = [c for c in city_list() if c["key"] == DEFAULT_CITY]
    return jsonify({
        "ok": True,
        "default": DEFAULT_CITY,
        "cities": cities,
    })


@app.get("/api/weather")
def api_weather():
    city_key, cfg = parse_city()
    force = request.args.get("refresh") in {"1", "true"}
    data, error = get_weather_safe(city_key, force=force)
    data["city_key"] = city_key

    today = date.today()
    forecast_rows = [
        r for r in db.merged_daily(city_key, today.isoformat(), (today + timedelta(days=8)).isoformat())
        if r["date"] >= today.isoformat()
    ]
    today_row = daily_with_meta(forecast_rows[0]) if forecast_rows else None
    quality = db.quality_summary(city_key, recent=1)

    payload = {
        "ok": error is None,
        "error": error,
        "data": {
            **data,
            "city": data.get("city") or cfg["name"],
            "today": today_row,
            "alerts": build_alerts(data, forecast_rows[0] if forecast_rows else None),
            "quality": {
                "success_rate": quality["success_rate"],
                "latest_observation": quality["latest_observation"],
            },
        },
    }
    return jsonify(payload)


@app.get("/api/hourly")
def api_hourly():
    city_key, _ = parse_city()
    rows = scheduler.get_hourly(city_key)
    now = time.strftime("%Y-%m-%dT%H:00")
    rows = [r for r in rows if r["time"] >= now][:24]
    return jsonify({"ok": True, "city": city_key, "hours": rows})


@app.get("/api/forecast")
def api_forecast():
    city_key, _ = parse_city()
    today = date.today()
    rows = db.merged_daily(city_key, today.isoformat(), (today + timedelta(days=8)).isoformat())
    days = [daily_with_meta(r) for r in rows if r["date"] >= today.isoformat()][:8]
    if not days:
        scheduler.refresh_forecast_one(city_key)
        rows = db.merged_daily(city_key, today.isoformat(), (today + timedelta(days=8)).isoformat())
        days = [daily_with_meta(r) for r in rows if r["date"] >= today.isoformat()][:8]
    return jsonify({"ok": True, "city": city_key, "days": days})


@app.get("/api/history")
def api_history():
    city_key, _ = parse_city()
    days = parse_days(365, 7, 730)
    end = date.today()
    start = end - timedelta(days=days)
    rows = [daily_with_meta(r) for r in db.merged_daily(city_key, start.isoformat(), end.isoformat())]
    return jsonify({
        "ok": True,
        "city": city_key,
        "start": start.isoformat(),
        "end": end.isoformat(),
        "rows": rows,
    })


@app.get("/api/stats")
def api_stats():
    city_key, _ = parse_city()
    days = parse_days(365, 30, 730)
    return jsonify({"ok": True, "city": city_key, **db.stats_summary(city_key, days)})


@app.get("/api/anomalies")
def api_anomalies():
    city_key, _ = parse_city()
    days = parse_days(730, 30, 730)
    return jsonify({"ok": True, "city": city_key, **db.detect_anomalies(city_key, days)})


@app.get("/api/prediction")
def api_prediction():
    city_key, _ = parse_city()
    return jsonify({"ok": True, "city": city_key, **db.predict_temperature(city_key)})


@app.get("/api/compare")
def api_compare():
    city_key, _ = parse_city()
    return jsonify({"ok": True, "city": city_key, **db.year_compare(city_key)})


@app.get("/api/quality")
def api_quality():
    city_key, _ = parse_city()
    return jsonify({"ok": True, "city": city_key, **db.quality_summary(city_key)})


@app.get("/api/export.csv")
def api_export():
    city_key, cfg = parse_city()
    days = parse_days(365, 7, 730)
    rows = db.export_rows(city_key, days)
    fieldnames = list(rows[0].keys()) if rows else ["日期", "最高气温(°C)", "最低气温(°C)"]

    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(rows)

    filename = f"{cfg['name']}_气象数据_{date.today().isoformat()}.csv"
    ascii_name = f"weather_{city_key}_{date.today().isoformat()}.csv"
    return Response(
        "\ufeff" + buffer.getvalue(),
        mimetype="text/csv; charset=utf-8",
        headers={
            "Content-Disposition": (
                f"attachment; filename=\"{ascii_name}\"; "
                f"filename*=UTF-8''{quote(filename)}"
            ),
        },
    )


# ---------------------------------------------------------------- 天气图标代理
_icon_cache: dict[str, bytes] = {}
_ICON_URL = "https://static.qweather.com/img/common/icon/202106d/{code}.png"
_ICON_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/131.0.0.0 Safari/537.36",
    "Referer": "https://www.qweather.com/",
}


@app.get("/icon/<code>.png")
def weather_icon(code: str):
    if not re.fullmatch(r"\d{3}", code):
        abort(404)
    if code not in _icon_cache:
        try:
            resp = requests.get(_ICON_URL.format(code=code), headers=_ICON_HEADERS, timeout=10)
            resp.raise_for_status()
        except requests.RequestException:
            abort(404)
        _icon_cache[code] = resp.content
    return Response(
        _icon_cache[code],
        mimetype="image/png",
        headers={"Cache-Control": "public, max-age=86400"},
    )


if __name__ == "__main__":
    scheduler.start_scheduler()
    port = int(os.environ.get("PORT", "8000"))
    app.run(host="0.0.0.0", port=port, debug=False, threaded=True)
