#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""爬取和风天气珠海城市页面的实时气象监测信息。

数据来源：https://www.qweather.com/weather/zhuhai-101280701.html
页面由服务端直出，实时实况、空气质量、24 小时预报均可直接在 HTML 中解析。

用法：python qweather_monitor.py
"""

from __future__ import annotations

import json
import re
import time
from typing import Any

import requests
from bs4 import BeautifulSoup

from cities import CITIES, DEFAULT_CITY, get_city

CITY_NAME = CITIES[DEFAULT_CITY]["name"]
CITY_URL = f"https://www.qweather.com/weather/{CITIES[DEFAULT_CITY]['slug']}.html"

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "zh-CN,zh;q=0.9",
    "Referer": "https://www.qweather.com/",
}

# 和风天气图标代码 -> 天气现象
WEATHER_CODES = {
    "100": "晴", "101": "多云", "102": "少云", "103": "晴间多云", "104": "阴",
    "150": "晴（夜间）", "151": "多云（夜间）", "152": "少云（夜间）", "153": "晴间多云（夜间）",
    "300": "阵雨", "301": "强阵雨", "302": "雷阵雨", "303": "强雷阵雨",
    "304": "雷阵雨伴有冰雹", "305": "小雨", "306": "中雨", "307": "大雨",
    "308": "极端降雨", "309": "毛毛雨", "310": "暴雨", "311": "大暴雨",
    "312": "特大暴雨", "313": "冻雨", "314": "小到中雨", "315": "中到大雨",
    "316": "大到暴雨", "317": "暴雨到大暴雨", "318": "大暴雨到特大暴雨", "399": "雨",
    "400": "小雪", "401": "中雪", "402": "大雪", "403": "暴雪",
    "404": "雨夹雪", "405": "雨雪天气", "406": "阵雨夹雪", "407": "阵雪",
    "408": "小到中雪", "409": "中到大雪", "410": "大到暴雪", "499": "雪",
    "500": "薄雾", "501": "雾", "502": "霾", "503": "扬沙", "504": "浮尘",
    "507": "沙尘暴", "508": "强沙尘暴", "509": "浓雾", "510": "强浓雾",
    "511": "中度霾", "512": "重度霾", "513": "严重霾", "514": "大雾",
    "515": "特强浓雾", "900": "热", "901": "冷", "999": "未知",
}

WIND_DIRECTIONS = [
    "北风", "北东北风", "东北风", "东东北风", "东风", "东东南风", "东南风", "南东南风",
    "南风", "南西南风", "西南风", "西西南风", "西风", "西西北风", "西北风", "北西北风",
]


def fetch_html(url: str, retries: int = 3, timeout: int = 15) -> str:
    """带重试的页面请求。"""
    last_err: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(url, headers=HEADERS, timeout=timeout)
            resp.raise_for_status()
            resp.encoding = resp.encoding or "utf-8"
            return resp.text
        except requests.RequestException as exc:
            last_err = exc
            if attempt < retries:
                time.sleep(attempt * 2)
    raise SystemExit(f"请求失败：{url}\n{last_err}")


def _text(node) -> str:
    return node.get_text(" ", strip=True) if node else ""


def parse_current(soup: BeautifulSoup) -> dict[str, Any]:
    """解析页面顶部的实时实况板块。"""
    box = soup.select_one(".c-city-weather-current")
    if box is None:
        raise SystemExit("页面结构变化：未找到实时实况板块 .c-city-weather-current")

    live_items = box.select(".current-live__item")
    temp = condition = ""
    if len(live_items) >= 2:
        ps = live_items[1].find_all("p", recursive=False)
        if len(ps) >= 2:
            temp = _text(ps[0])
            condition = _text(ps[1])

    # 天气图标代码：/img/common/icon/202106d/501.png
    icon = box.select_one(".current-live img")
    code = ""
    if icon and icon.get("src"):
        m = re.search(r"/(\d+)\.png", icon["src"])
        if m:
            code = m.group(1)

    air_tag = _text(box.select_one(".air-tag"))  # 例如 "AQI 优"
    aqi_level = air_tag.replace("AQI", "").strip()

    basic: dict[str, str] = {}
    for item in box.select(".current-basic___item"):
        ps = item.find_all("p", recursive=False)
        if len(ps) >= 2:
            basic[_text(ps[1])] = _text(ps[0])

    wind_dir = wind_scale = ""
    for label, value in basic.items():
        if label.endswith("风"):
            wind_dir, wind_scale = label, value
            break

    return {
        "observation_time": _text(box.select_one(".current-time")),
        "temperature": temp,
        "condition": condition,
        "weather_code": code,
        "aqi_level": aqi_level,
        "summary": _text(box.select_one(".current-abstract")),
        "wind_direction": wind_dir,
        "wind_scale": wind_scale,
        "humidity": basic.get("相对湿度", ""),
        "uv_index": basic.get("紫外线", ""),
        "feels_like": basic.get("体感温度", ""),
        "visibility": basic.get("能见度", ""),
        "precipitation": basic.get("降水量", ""),
        "pressure": basic.get("大气压", ""),
    }


def _extract_js_json(html: str, var_name: str) -> Any:
    """提取页面内 window.<name> = {...} / [...] 的 JSON 数据。"""
    m = re.search(rf"window\.{var_name}\s*=\s*(\{{.*?\}}|\[.*?\]);", html, re.S)
    if not m:
        return None
    try:
        return json.loads(m.group(1))
    except json.JSONDecodeError:
        return None


def parse_air_quality(html: str) -> dict[str, Any]:
    """解析 window.air 中的空气质量数值。"""
    air = _extract_js_json(html, "air") or {}
    keys = {
        "aqi": "AQI",
        "pm25": "PM2.5(μg/m³)",
        "pm10": "PM10(μg/m³)",
        "so2": "SO2(μg/m³)",
        "no2": "NO2(μg/m³)",
        "o3": "O3(μg/m³)",
        "co": "CO(mg/m³)",
    }
    return {keys[k]: air.get(k) for k in keys if k in air}


def _hour_to_clock(label: str) -> str:
    """把 11pm / 12am 之类的标签转成 23:00 / 12:00。"""
    m = re.fullmatch(r"(\d{1,2})\s*(am|pm)", label.strip(), re.I)
    if not m:
        return label
    raw_hour = int(m.group(1))
    hour, half = raw_hour % 12, m.group(2).lower()
    if half == "pm":
        hour += 12
    elif raw_hour == 12:
        hour = 12  # 站点把正午标注成 12am，这里按序列修正为 12:00
    return f"{hour:02d}:00"


def deg_to_wind(deg: float | str) -> str:
    """风向角度 -> 中文风向。"""
    try:
        idx = int((float(deg) % 360) / 22.5 + 0.5) % 16
    except (TypeError, ValueError):
        return ""
    return WIND_DIRECTIONS[idx]


def parse_hourly(html: str, limit: int = 24) -> list[dict[str, Any]]:
    """解析 window.hour24 中的逐小时预报。"""
    raw = _extract_js_json(html, "hour24") or []
    rows = []
    for item in raw[:limit]:
        code = str(item.get("code", ""))
        rows.append({
            "time": _hour_to_clock(item.get("time", "")),
            "code": code,
            "temperature": f"{item.get('tmp')}°" if item.get("tmp") else "",
            "condition": WEATHER_CODES.get(code, f"代码{code}"),
            "wind": deg_to_wind(item.get("deg")),
        })
    return rows


def collect(city_key: str = DEFAULT_CITY) -> dict[str, Any]:
    key, cfg = get_city(city_key)
    url = f"https://www.qweather.com/weather/{cfg['slug']}.html"
    html = fetch_html(url)
    soup = BeautifulSoup(html, "html.parser")
    return {
        "city_key": key,
        "city": cfg["name"],
        "url": url,
        "crawled_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "current": parse_current(soup),
        "air_quality": parse_air_quality(html),
        "hourly": parse_hourly(html),
    }


def print_report(data: dict[str, Any]) -> None:
    cur = data["current"]
    air = data["air_quality"]
    print("=" * 62)
    print(f"  {data['city']}  实时气象监测")
    print(f"  观测时间：{cur['observation_time']}    抓取时间：{data['crawled_at']}")
    print("=" * 62)
    print(f"  天气：{cur['condition']}（{cur['weather_code']}）    气温：{cur['temperature']}")
    print(f"  体感：{cur['feels_like']}    湿度：{cur['humidity']}    "
          f"风：{cur['wind_direction']}{cur['wind_scale']}")
    print(f"  能见度：{cur['visibility']}    降水量：{cur['precipitation']}    "
          f"气压：{cur['pressure']}")
    print(f"  紫外线：{cur['uv_index']}    空气质量：{cur['aqi_level']}")
    if air:
        print("  空气指标：" + "  ".join(f"{k}={v}" for k, v in air.items()))
    if cur["summary"]:
        print(f"  趋势摘要：{cur['summary']}")

    hourly = data["hourly"]
    if hourly:
        print("-" * 62)
        print("  未来 24 小时（每 2 小时）")
        print(f"  {'时间':<6} {'气温':<5} {'天气':<9} 风向")
        for row in hourly:
            print(f"  {row['time']:<7} {row['temperature']:<6} {row['condition']:<10} {row['wind']}")
    print("=" * 62)


def main() -> None:
    data = collect()
    print_report(data)


if __name__ == "__main__":
    main()
