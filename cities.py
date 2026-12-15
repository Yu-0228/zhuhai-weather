#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""城市配置：和风天气页面 slug + 经纬度（供 Open-Meteo 使用）。"""

from __future__ import annotations

DEFAULT_CITY = "zhuhai"

CITIES: dict[str, dict] = {
    "zhuhai":    {"name": "珠海市", "slug": "zhuhai-101280701",    "lat": 22.27, "lon": 113.57},
    "guangzhou": {"name": "广州市", "slug": "guangzhou-101280101", "lat": 23.13, "lon": 113.26},
    "shenzhen":  {"name": "深圳市", "slug": "shenzhen-101280601",  "lat": 22.55, "lon": 114.06},
    "xiamen":    {"name": "厦门市", "slug": "xiamen-101230201",    "lat": 24.48, "lon": 118.09},
    "haikou":    {"name": "海口市", "slug": "haikou-101310101",    "lat": 20.03, "lon": 110.32},
    "hangzhou":  {"name": "杭州市", "slug": "hangzhou-101210101",  "lat": 30.27, "lon": 120.16},
    "shanghai":  {"name": "上海市", "slug": "shanghai-101020100",  "lat": 31.23, "lon": 121.47},
    "chengdu":   {"name": "成都市", "slug": "chengdu-101270101",   "lat": 30.57, "lon": 104.07},
    "beijing":   {"name": "北京市", "slug": "beijing-101010100",   "lat": 39.90, "lon": 116.41},
}


def get_city(city_key: str | None) -> tuple[str, dict]:
    """返回 (city_key, 配置)，未知城市回退到默认城市。"""
    key = (city_key or DEFAULT_CITY).strip().lower()
    if key not in CITIES:
        key = DEFAULT_CITY
    return key, CITIES[key]


def city_list() -> list[dict]:
    return [
        {"key": key, "name": cfg["name"], "lat": cfg["lat"], "lon": cfg["lon"]}
        for key, cfg in CITIES.items()
    ]
