# -*- coding: utf-8 -*-
"""
지표추적자 (Indicator Tracker) v5.0
- 일간(14): 시장거래량, 코스피외국인, WTI유가, 비트코인 공포지수(24/7), 미 국채10년, 환율(원/달러/엔), SOX, 러셀2000, 구리/금, VIX, MOVE, 하이일드
- 주간(5): 천연가스, 희토류 ETF, S&P500 동일가중, 장단기 금리차, 비트코인
- 월간(5): 연준 기준금리, CPI, 실업률, M2 통화량, 산업생산
외부 패키지(pip install) 없이 파이썬 표준 라이브러리만 사용합니다.
"""

import csv
import io
import json
import math
import os
import re
import ssl
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
IS_VERCEL = os.environ.get("VERCEL") == "1"

JSON_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/126.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "ko-KR,ko;q=0.9,en-US;q=0.8,en;q=0.7",
}

CSV_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/126.0.0.0 Safari/537.36"
    ),
    "Accept": "text/csv,text/plain,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}

HTML_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/126.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,*/*;q=0.8",
    "Accept-Language": "ko-KR,ko;q=0.9",
    "Referer": "https://finance.naver.com/sise/sise_trans_style.naver",
}

XML_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/126.0.0.0 Safari/537.36"
    ),
    "Accept": "application/rss+xml, application/xml, text/xml, */*",
    "Accept-Language": "ko-KR,ko;q=0.9,en-US;q=0.8,en;q=0.7",
}

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DISK_CACHE_PATH = os.path.join(BASE_DIR, "cache_market.json")

_CACHE = {"ts": 0.0, "data": None}
CACHE_TTL_SEC = 300  # 5분 캐시
CACHE_VERSION = "5.0"

STATUS_PRIORITY = {
    "danger": 0,  # 경계 (최상단)
    "warn": 1,    # 주의
    "watch": 2,   # 관망
    "safe": 3,    # 안정 (하단)
}

FNG_KR_LABEL = {
    "Extreme Fear": "극단적 공포",
    "Fear": "공포",
    "Neutral": "중립",
    "Greed": "탐욕",
    "Extreme Greed": "극단적 탐욕",
}


def _is_us_weekend(now_utc: datetime = None) -> bool:
    """미국 주식/옵션(VIX)·선물 휴장 주말 구간 여부 (금 22:00 UTC ~ 일 22:00 UTC / 한국 토 07:00 ~ 월 07:00)."""
    dt = now_utc or datetime.now(timezone.utc)
    wd = dt.weekday()  # Mon=0 ... Fri=4, Sat=5, Sun=6
    if wd == 5:
        return True
    if wd == 4 and dt.hour >= 22:
        return True
    if wd == 6 and dt.hour < 22:
        return True
    return False


def _load_disk_cache():
    if IS_VERCEL:
        return None, 0.0
    try:
        if not os.path.exists(DISK_CACHE_PATH):
            return None, 0.0
        with open(DISK_CACHE_PATH, "r", encoding="utf-8") as f:
            obj = json.load(f)
        if isinstance(obj, dict) and obj.get("version") == CACHE_VERSION and isinstance(obj.get("data"), dict):
            return obj["data"], float(obj.get("ts", 0.0))
    except Exception:
        pass
    return None, 0.0


def _save_disk_cache(data: dict, ts: float):
    if IS_VERCEL:
        return
    try:
        tmp_path = DISK_CACHE_PATH + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump({"version": CACHE_VERSION, "ts": ts, "data": data}, f, ensure_ascii=False)
        os.replace(tmp_path, DISK_CACHE_PATH)
    except Exception:
        pass


def get_cached_payload():
    now_ts = time.time()
    if _CACHE["data"] is not None:
        return _CACHE["data"], (now_ts - _CACHE["ts"]) >= CACHE_TTL_SEC
    disk_data, disk_ts = _load_disk_cache()
    if disk_data is not None:
        _CACHE["data"] = disk_data
        _CACHE["ts"] = disk_ts
        return disk_data, (now_ts - disk_ts) >= CACHE_TTL_SEC
    return None, True


def _urlopen_bytes(url: str, headers: dict, timeout: float = 4.5) -> bytes:
    req = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.read()
    except ssl.SSLError:
        ctx = ssl._create_unverified_context()
        with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
            return resp.read()


def _urlopen_text(url: str, headers: dict, timeout: float = 4.5, encoding: str = "utf-8") -> str:
    return _urlopen_bytes(url, headers=headers, timeout=timeout).decode(encoding, errors="replace")


def fetch_yahoo_series(symbol: str, range_str: str = "1y", interval: str = "1d"):
    """Yahoo Finance v8 chart API에서 일자별 종가 및 거래량을 수집합니다."""
    encoded = urllib.parse.quote(symbol, safe="")
    payload = None
    last_err = None

    for host, t_out in (("query1.finance.yahoo.com", 4.5), ("query2.finance.yahoo.com", 3.5)):
        url = (
            f"https://{host}/v8/finance/chart/{encoded}"
            f"?range={range_str}&interval={interval}&includePrePost=false"
        )
        try:
            text = _urlopen_text(url, JSON_HEADERS, timeout=t_out)
            cand = json.loads(text)
            if cand.get("chart", {}).get("result"):
                payload = cand
                break
        except Exception as exc:
            last_err = exc

    if not payload:
        raise ValueError(f"Yahoo fetch failed for {symbol}: {last_err}")

    res = payload["chart"]["result"][0]
    meta = res.get("meta") or {}
    timestamps = res.get("timestamp") or []
    quote_list = (res.get("indicators") or {}).get("quote") or [{}]
    closes_raw = quote_list[0].get("close") or []
    vols_raw = quote_list[0].get("volume") or [None] * len(timestamps)

    by_date_close = {}
    by_date_vol = {}
    ordered_dates = []
    for ts, val, vol in zip(timestamps, closes_raw, vols_raw):
        if val is None or (isinstance(val, float) and math.isnan(val)):
            continue
        d_str = datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d")
        if d_str not in by_date_close:
            ordered_dates.append(d_str)
        by_date_close[d_str] = float(val)
        if vol is not None and not (isinstance(vol, float) and math.isnan(vol)) and float(vol) > 0:
            by_date_vol[d_str] = float(vol)
        elif d_str not in by_date_vol:
            by_date_vol[d_str] = 0.0

    points = [(d, by_date_close[d], by_date_vol.get(d, 0.0)) for d in ordered_dates]
    reg_price = meta.get("regularMarketPrice")
    reg_vol = meta.get("regularMarketVolume")
    if reg_price is not None and not (isinstance(reg_price, float) and math.isnan(reg_price)):
        reg_price = float(reg_price)
        reg_time = meta.get("regularMarketTime")
        if reg_time:
            reg_date = datetime.fromtimestamp(reg_time, tz=timezone.utc).strftime("%Y-%m-%d")
        else:
            reg_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        rv = float(reg_vol) if (reg_vol is not None and not (isinstance(reg_vol, float) and math.isnan(reg_vol))) else 0.0
        if points and points[-1][0] == reg_date:
            prev_v = points[-1][2]
            points[-1] = (reg_date, reg_price, max(prev_v, rv))
        else:
            points.append((reg_date, reg_price, rv))

    if not points:
        raise ValueError(f"No valid close points for {symbol}")

    latest = points[-1][1]
    prev = points[-2][1] if len(points) >= 2 else latest
    diff = latest - prev
    pct = ((diff / prev) * 100.0) if prev not in (0, None) else 0.0

    return {
        "symbol": symbol,
        "latest": latest,
        "prev": prev,
        "diff": diff,
        "pct": pct,
        "dates": [p[0] for p in points],
        "series": [round(p[1], 4) for p in points],
        "volumes": [round(p[2], 2) for p in points],
        "as_of": points[-1][0],
    }


def fetch_btc_fear_greed(limit: int = 180):
    """Alternative.me 크립토 공포·탐욕 지수(0~100, 365일 매일 갱신)를 수집합니다."""
    url = f"https://api.alternative.me/fng/?limit={limit}&format=json"
    text = _urlopen_text(url, JSON_HEADERS, timeout=4.5)
    payload = json.loads(text)
    rows = payload.get("data") or []
    if not rows:
        raise ValueError("Empty Fear & Greed response")

    by_date = {}
    ordered_dates = []
    # API는 최신순으로 내려오므로 역순으로 시간순 정렬
    for item in reversed(rows):
        val_raw = item.get("value")
        ts_raw = item.get("timestamp")
        if val_raw is None or ts_raw is None:
            continue
        try:
            val = float(val_raw)
            ts = int(ts_raw)
        except (ValueError, TypeError):
            continue
        d_str = datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d")
        if d_str not in by_date:
            ordered_dates.append(d_str)
        by_date[d_str] = (val, item.get("value_classification") or "")

    if not ordered_dates:
        raise ValueError("No valid Fear & Greed points")

    dates = ordered_dates
    series = [by_date[d][0] for d in dates]
    latest = series[-1]
    prev = series[-2] if len(series) >= 2 else latest
    diff = latest - prev
    cls_en = by_date[dates[-1]][1]
    cls_kr = FNG_KR_LABEL.get(cls_en)
    if not cls_kr:
        if latest <= 25:
            cls_kr = "극단적 공포"
        elif latest <= 45:
            cls_kr = "공포"
        elif latest <= 55:
            cls_kr = "중립"
        elif latest <= 75:
            cls_kr = "탐욕"
        else:
            cls_kr = "극단적 탐욕"

    return {
        "latest": latest,
        "prev": prev,
        "diff": diff,
        "classification_en": cls_en,
        "classification_kr": cls_kr,
        "dates": dates,
        "series": series,
        "as_of": dates[-1],
    }


def _compute_volume_ratio_series(quote_obj: dict, is_kr: bool = False):
    if not quote_obj:
        return None
    dates = quote_obj.get("dates") or []
    vols = quote_obj.get("volumes") or []
    valid = [(d, v) for d, v in zip(dates, vols) if v is not None and v > 0]

    if is_kr and valid:
        now_kst = datetime.now(KST)
        today_kst = now_kst.strftime("%Y-%m-%d")
        if (9, 0) <= (now_kst.hour, now_kst.minute) < (15, 25) and valid[-1][0] == today_kst and len(valid) >= 22:
            valid = valid[:-1]

    if len(valid) < 21:
        return None

    out_dates = []
    out_ratios = []
    for i in range(20, len(valid)):
        avg20 = sum(x[1] for x in valid[i - 20 : i]) / 20.0
        if avg20 <= 0:
            continue
        ratio_pct = (valid[i][1] / avg20) * 100.0
        out_dates.append(valid[i][0])
        out_ratios.append(round(ratio_pct, 1))

    if not out_ratios:
        return None

    return {
        "dates": out_dates,
        "ratios": out_ratios,
        "latest_ratio": out_ratios[-1],
        "prev_ratio": out_ratios[-2] if len(out_ratios) >= 2 else out_ratios[-1],
        "latest_vol": valid[-1][1],
        "as_of": out_dates[-1],
    }


def fetch_fred_series(series_id: str, lookback_days: int = 2200, max_points: int = 60, calc_yoy: bool = False):
    cosd = (datetime.now(timezone.utc) - timedelta(days=lookback_days)).strftime("%Y-%m-%d")
    url = f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={series_id}&cosd={cosd}"
    text = _urlopen_text(url, CSV_HEADERS, timeout=5.5)

    first_line = text.splitlines()[0].strip().lower() if text.strip() else ""
    if "," not in first_line or ("date" not in first_line and series_id.lower() not in first_line):
        raise ValueError(f"Invalid FRED CSV for {series_id}")

    reader = csv.reader(io.StringIO(text))
    rows = list(reader)
    if len(rows) < 2:
        raise ValueError(f"Empty FRED CSV for {series_id}")

    points = []
    for row in rows[1:]:
        if len(row) < 2:
            continue
        dt_str, val_str = row[0].strip(), row[1].strip()
        if not val_str or val_str == ".":
            continue
        try:
            points.append((dt_str, float(val_str)))
        except ValueError:
            continue

    if not points:
        raise ValueError(f"No numeric FRED data for {series_id}")

    if calc_yoy:
        if len(points) < 13:
            raise ValueError(f"Not enough monthly points for YoY {series_id}")
        yoy_points = []
        for i in range(12, len(points)):
            prev_yr = points[i - 12][1]
            if prev_yr == 0:
                continue
            yoy_val = ((points[i][1] / prev_yr) - 1.0) * 100.0
            yoy_points.append((points[i][0], yoy_val))
        points = yoy_points[-max_points:]
    else:
        points = points[-max_points:]

    latest = points[-1][1]
    prev = points[-2][1] if len(points) >= 2 else latest
    diff = latest - prev
    pct = ((diff / abs(prev)) * 100.0) if prev not in (0, None) else 0.0

    return {
        "symbol": series_id,
        "latest": latest,
        "prev": prev,
        "diff": diff,
        "pct": pct,
        "dates": [p[0] for p in points],
        "series": [round(p[1], 4) for p in points],
        "as_of": points[-1][0],
    }


def _parse_naver_investor_html(html: str):
    rows = []
    for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", html, flags=re.S | re.I):
        tds = re.findall(r"<td[^>]*>(.*?)</td>", tr, flags=re.S | re.I)
        if len(tds) < 4:
            continue
        c0 = re.sub(r"<[^>]+>", "", tds[0]).strip()
        m = re.match(r"^(\d{2})\.(\d{2})\.(\d{2})$", c0)
        if not m:
            continue
        date_iso = f"20{m.group(1)}-{m.group(2)}-{m.group(3)}"

        def _num(cell):
            txt = re.sub(r"<[^>]+>", "", cell).strip().replace(",", "").replace("+", "")
            return float(txt)

        try:
            indiv = _num(tds[1])
            foreign = _num(tds[2])
            inst = _num(tds[3])
            rows.append((date_iso, foreign, inst, indiv))
        except ValueError:
            continue
    return rows


def fetch_kospi_foreign_flow():
    bizdate = datetime.now(KST).strftime("%Y%m%d")

    def _get_page(page_no: int):
        url = f"https://finance.naver.com/sise/investorDealTrendDay.naver?bizdate={bizdate}&sosok=01&page={page_no}"
        html = _urlopen_text(url, HTML_HEADERS, timeout=4.0, encoding="euc-kr")
        return _parse_naver_investor_html(html)

    all_rows = {}
    with ThreadPoolExecutor(max_workers=4) as ex:
        futs = [ex.submit(_get_page, p) for p in (1, 2, 3, 4)]
        for fut in as_completed(futs):
            try:
                for row in fut.result():
                    all_rows[row[0]] = row
            except Exception:
                pass

    if not all_rows:
        raise ValueError("Empty Naver KOSPI investor flow")

    ordered = [all_rows[d] for d in sorted(all_rows.keys())]
    dates = [r[0] for r in ordered]
    foreign_series = [r[1] for r in ordered]
    inst_series = [r[2] for r in ordered]
    indiv_series = [r[3] for r in ordered]

    latest = foreign_series[-1]
    prev = foreign_series[-2] if len(foreign_series) >= 2 else 0.0
    sum_5d = sum(foreign_series[-5:])
    sum_20d = sum(foreign_series[-20:])

    streak_dir = 1 if latest > 0 else (-1 if latest < 0 else 0)
    streak_days = 0
    if streak_dir != 0:
        for val in reversed(foreign_series):
            if (val > 0 and streak_dir > 0) or (val < 0 and streak_dir < 0):
                streak_days += 1
            else:
                break

    return {
        "source": "naver_kospi",
        "latest": latest,
        "prev": prev,
        "inst_latest": inst_series[-1],
        "indiv_latest": indiv_series[-1],
        "sum_5d": sum_5d,
        "sum_20d": sum_20d,
        "streak_dir": streak_dir,
        "streak_days": streak_days,
        "dates": dates,
        "series": foreign_series,
        "as_of": dates[-1],
    }


def _clean_headline(raw_title: str, source_name: str = "") -> str:
    title = (raw_title or "").strip()
    if source_name and title.endswith(f" - {source_name}"):
        title = title[: -(len(source_name) + 3)].strip()
    else:
        m = re.match(r"^(.*)\s+-\s+[^-]{2,25}$", title)
        if m:
            title = m.group(1).strip()
    title = re.sub(
        r"^\s*[\[\(](속보|종합|특징주|마켓뷰|뉴욕마감|오전장|마감|단독|1보|2보|시황|외환|채권)[\]\)]\s*",
        "",
        title,
    )
    title = re.sub(r"\s+", " ", title).strip()
    return title


def _title_tokens(title: str) -> set:
    return set(re.findall(r"[가-힣A-Za-z0-9]{2,}", title))


def fetch_morning_news_top3():
    feed_urls = [
        "https://news.google.com/rss/search?q="
        + urllib.parse.quote("뉴욕증시 OR 코스피 OR 나스닥 OR 국제유가 OR 연준 OR 환율 OR 반도체 when:2d")
        + "&hl=ko&gl=KR&ceid=KR:ko",
        "https://news.google.com/rss/headlines/section/topic/BUSINESS?hl=ko&gl=KR&ceid=KR:ko",
    ]

    keywords = [
        "증시", "코스피", "코스닥", "나스닥", "다우", "S&P", "연준", "금리",
        "환율", "달러", "엔화", "반도체", "엔비디아", "삼성전자", "하이닉스",
        "외국인", "국채", "물가", "CPI", "유가", "원유", "전쟁", "중동",
        "관세", "트럼프", "비트코인", "수출", "경기", "AI",
    ]

    def _fetch_feed(url):
        xml_text = _urlopen_text(url, XML_HEADERS, timeout=4.0)
        root = ET.fromstring(xml_text)
        out = []
        for idx, item in enumerate(root.findall("./channel/item")[:16]):
            raw_title = item.findtext("title", "")
            link = item.findtext("link", "")
            source_el = item.find("source")
            source = source_el.text.strip() if (source_el is not None and source_el.text) else ""
            clean = _clean_headline(raw_title, source)
            if len(clean) < 10:
                continue
            score = sum(2 for kw in keywords if kw.lower() in clean.lower()) + max(0, 10 - idx)
            out.append({"title": clean, "link": link, "score": score})
        return out

    all_candidates = []
    with ThreadPoolExecutor(max_workers=2) as ex:
        futs = [ex.submit(_fetch_feed, u) for u in feed_urls]
        for fut in as_completed(futs):
            try:
                all_candidates.extend(fut.result())
            except Exception:
                pass

    all_candidates.sort(key=lambda x: x["score"], reverse=True)

    selected = []
    seen_tokens = []

    def _is_dup(title: str) -> bool:
        toks = _title_tokens(title)
        if not toks:
            return False
        for prev in seen_tokens:
            overlap = len(toks & prev) / max(1, min(len(toks), len(prev)))
            if overlap >= 0.45:
                return True
        return False

    for art in all_candidates:
        if len(selected) >= 3:
            break
        if not _is_dup(art["title"]):
            selected.append({"title": art["title"], "link": art["link"]})
            seen_tokens.append(_title_tokens(art["title"]))

    return selected


def _calc_period_deltas(series, freq: str = "daily", unit_mode: str = "pct"):
    n = len(series)
    if n < 2:
        return []

    if unit_mode == "flow_sum":
        specs = [("당일", 1), ("5일 누적", 5), ("20일 누적", 20)]
        out = []
        for label, win in specs:
            w = min(n, win)
            tot = sum(series[-w:])
            sign = "+" if tot > 0 else ""
            val_str = f"{sign}{tot:,.0f}억"
            direction = "up" if tot > 10 else ("down" if tot < -10 else "flat")
            out.append({"label": label, "value": val_str, "direction": direction})
        return out

    if unit_mode == "vol_avg":
        specs = [("최근", 1), ("5일 평균", 5), ("20일 평균", 20)]
        out = []
        for label, win in specs:
            w = min(n, win)
            avg = sum(series[-w:]) / w
            direction = "up" if avg >= 115 else ("down" if avg <= 75 else "flat")
            out.append({"label": label, "value": f"{avg:.0f}%", "direction": direction})
        return out

    if unit_mode == "score":
        # 365일 연속 데이터(공포·탐욕 지수): 1주(7일) / 1개월(30일) / 3개월(90일)
        specs = [("1주", 7), ("1개월", 30), ("3개월", 90)]
        out = []
        latest = series[-1]
        for label, offset in specs:
            if n <= offset:
                continue
            d = latest - series[-1 - offset]
            sign = "+" if d > 0 else ""
            direction = "up" if d >= 1 else ("down" if d <= -1 else "flat")
            out.append({"label": label, "value": f"{sign}{d:.0f}점", "direction": direction})
        return out

    if freq == "monthly":
        specs = [("3개월", 3), ("1년", 12), ("3년", 36)]
    else:
        specs = [("1주", 5), ("1개월", 21), ("3개월", 63)]

    out = []
    latest = series[-1]
    for label, offset in specs:
        if n <= offset:
            continue
        base = series[-1 - offset]
        if unit_mode == "pt":
            d = latest - base
            sign = "+" if d > 0 else ""
            val_str = f"{sign}{d:.2f}%p"
            direction = "up" if d > 0.005 else ("down" if d < -0.005 else "flat")
        else:
            if base == 0:
                continue
            p = ((latest / base) - 1.0) * 100.0
            sign = "+" if p > 0 else ""
            val_str = f"{sign}{p:.1f}%"
            direction = "up" if p > 0.05 else ("down" if p < -0.05 else "flat")
        out.append({"label": label, "value": val_str, "direction": direction})
    return out


def _make_card(
    id_,
    name,
    short_code,
    value_str,
    change_str,
    direction,
    status,
    status_label,
    one_liner,
    detail_note,
    threshold_hint,
    dates,
    series,
    as_of="",
    extras=None,
    ok=True,
    freq="daily",
    unit_suffix="",
    unit_prefix="",
    decimals=2,
    delta_mode="pct",
    ref_lines=None,
    chart_type="line",
):
    clean_pairs = [
        (d, float(v))
        for d, v in zip(dates or [], series or [])
        if v is not None and not (isinstance(v, float) and math.isnan(v))
    ]
    c_dates = [p[0] for p in clean_pairs]
    c_series = [round(p[1], 4) for p in clean_pairs]

    return {
        "id": id_,
        "name": name,
        "code": short_code,
        "value": value_str,
        "change": change_str,
        "direction": direction,
        "status": status,
        "status_label": status_label,
        "one_liner": one_liner,
        "detail": detail_note,
        "threshold": threshold_hint,
        "dates": c_dates,
        "series": c_series,
        "as_of": as_of or (c_dates[-1] if c_dates else ""),
        "extras": extras or [],
        "ok": ok,
        "freq": freq,
        "unit_prefix": unit_prefix,
        "unit_suffix": unit_suffix,
        "decimals": decimals,
        "ref_lines": ref_lines or [],
        "chart_type": chart_type,
        "period_deltas": _calc_period_deltas(c_series, freq=freq, unit_mode=delta_mode),
    }


def _fallback_card(id_, name, code, detail, threshold, freq="daily"):
    return _make_card(
        id_=id_,
        name=name,
        short_code=code,
        value_str="--",
        change_str="--",
        direction="flat",
        status="watch",
        status_label="확인필요",
        one_liner="데이터 일시 지연 — 우측 상단 새로고침을 눌러 다시 확인하세요",
        detail_note=detail,
        threshold_hint=threshold,
        dates=[],
        series=[],
        ok=False,
        freq=freq,
    )


def _dir_of(val: float, eps: float = 0.0001) -> str:
    if val > eps:
        return "up"
    if val < -eps:
        return "down"
    return "flat"


def _fmt_pct(pct: float) -> str:
    sign = "+" if pct > 0 else ""
    return f"{sign}{pct:.2f}%"


def _fmt_pt(diff: float, suffix: str = "%p") -> str:
    sign = "+" if diff > 0 else ""
    return f"{sign}{diff:.2f}{suffix}"


def _fmt_eok(val: float) -> str:
    sign = "+" if val > 0 else ""
    return f"{sign}{val:,.0f}억"


def _sort_by_risk(cards):
    indexed = list(enumerate(cards))
    indexed.sort(
        key=lambda item: (
            4 if not item[1].get("ok", True) else STATUS_PRIORITY.get(item[1].get("status", "watch"), 2),
            item[0],
        )
    )
    return [c for _, c in indexed]


def _build_all_indicators(
    raw_yahoo: dict,
    raw_fred: dict,
    kr_flow: dict = None,
    btc_fng: dict = None,
    is_weekend: bool = None,
):
    if is_weekend is None:
        is_weekend = _is_us_weekend()

    daily = []
    weekly = []
    monthly = []

    btc = raw_yahoo.get("BTC-USD")

    # ---------------- DAILY 14 ----------------
    # 0-A. 비트코인 공포지수 (주말 포함 24/7 위험심리 체온계)
    if btc_fng:
        v = btc_fng["latest"]
        d = btc_fng["diff"]
        cls_kr = btc_fng["classification_kr"]
        btc_pct = btc["pct"] if btc else 0.0
        btc_shock_danger = bool(btc and btc_pct <= -5.0)
        btc_shock_warn = bool(btc and btc_pct <= -2.5)

        if v <= 25 or d <= -12 or btc_shock_danger:
            st, sl = "danger", "경계"
            if btc_shock_danger and v > 25:
                msg = f"BTC 실시간 급락({_fmt_pct(btc_pct)}) — 주말·장외 지정학 충격 선반영 경계"
            else:
                msg = f"{cls_kr}({v:.0f}점) — 24시간 위험회피 급확산, 장 개장 변동성 경계"
        elif v <= 40 or d <= -7 or btc_shock_warn:
            st, sl = "warn", "주의"
            if btc_shock_warn and v > 40:
                msg = f"BTC 약세({_fmt_pct(btc_pct)}) — 장외 위험심리 위축, 개장 흐름 주시"
            else:
                msg = f"{cls_kr}({v:.0f}점) — 위험자산 투심 위축, 돌발 뉴스·개장 갭 주의"
        elif v >= 78:
            st, sl = "warn", "주의"
            msg = f"{cls_kr}({v:.0f}점) — 과열 구간, 단기 차익 실현 매물 출회 유의"
        elif v <= 48:
            st, sl = "watch", "관망"
            msg = f"{cls_kr}({v:.0f}점) — 위험심리 보수적 관망 구간"
        else:
            st, sl = "safe", "안정"
            msg = f"{cls_kr}({v:.0f}점) — 주말·장외 특이 공포 없이 위험선호 안정"

        extras = [{"label": "심리 구간", "value": cls_kr}]
        if btc:
            extras.append({"label": "BTC 실시간", "value": f"${btc['latest']:,.0f} ({_fmt_pct(btc_pct)})"})
        extras.append({"label": "반영 주기", "value": "365일 (주말 VIX 대체)"})

        daily.append(_make_card(
            "btc_fng", "비트코인 공포지수", "BTC F&G",
            f"{v:.0f}점", f"{d:+.0f}점", _dir_of(d, 0.5),
            st, sl, msg,
            "주말에 멈추는 VIX와 달리 365일 열려 있는 크립토 시장의 공포·탐욕 지수(0=극단공포, 100=극단탐욕)입니다. 공포지수 갱신 전 돌발 충격도 BTC 실시간 급락으로 함께 감지합니다.",
            "경계 기준: 25점 이하(극단적 공포), 하루 -12점 급락, 또는 BTC 24시간 -5% 급락",
            btc_fng["dates"], btc_fng["series"], btc_fng["as_of"],
            extras=extras, unit_suffix="점", decimals=0, delta_mode="score",
            ref_lines=[
                {"value": 25, "label": "극단공포 25", "color": "#DC2626"},
                {"value": 75, "label": "과열 75", "color": "#D97706"},
            ],
        ))
    elif btc:
        # Alternative.me 지연 시 24/7 BTC 실시간 변동으로 자동 대체
        v, pct = btc["latest"], btc["pct"]
        if pct <= -5.0:
            st, sl, msg = "danger", "경계", "BTC 24h 급락 — 주말·장외 지정학 충격 선반영 경계"
        elif pct <= -2.5:
            st, sl, msg = "warn", "주의", "BTC 24h 약세 — 위험자산 투자 심리 위축 주의"
        elif pct >= 4.0:
            st, sl, msg = "safe", "안정", "BTC 24h 강세 — 위험자산 선호 심리 우호적"
        else:
            st, sl, msg = "safe", "안정", "BTC 24h 안정권 — 장외 특이 공포 신호 없음"
        daily.append(_make_card(
            "btc_fng", "비트코인 공포대체 (24h)", "BTC 24H",
            f"${v:,.0f}", _fmt_pct(pct), _dir_of(pct, 0.05),
            st, sl, msg,
            "공포지수 서버 지연 시 365일 거래되는 비트코인 실시간 등락률로 주말·장외 공포 심리를 대체 추적합니다.",
            "경계 기준: 24시간 -5.0% 이상 급락 시 위험 회피 경보",
            btc["dates"], btc["series"], btc["as_of"],
            extras=[{"label": "대체 모드", "value": "BTC 실시간 24시간 변동"}],
            unit_prefix="$", decimals=0,
        ))
    else:
        daily.append(_fallback_card("btc_fng", "비트코인 공포지수", "BTC F&G", "주말 포함 24/7 위험심리 체온계", "25점 이하 극단적 공포 경계"))

    # 0-B. WTI 국제유가 (전쟁·지정학·인플레 핵심 -> 주간에서 일간으로 승격!)
    wti = raw_yahoo.get("CL=F")
    if wti:
        v, pct = wti["latest"], wti["pct"]
        series = wti["series"]
        wk_pct = ((v / series[-6]) - 1.0) * 100.0 if len(series) >= 6 and series[-6] else pct
        if v >= 85 or pct >= 3.5 or wk_pct >= 8.0:
            st, sl, msg = "danger", "경계", "유가 급등·고유가 경보 — 전쟁·공급 차질발 물가 및 증시 압박 경계"
        elif v >= 80 or pct >= 1.8 or wk_pct >= 4.5:
            st, sl, msg = "warn", "주의", "유가 상방 압력 — 지정학 리스크·인플레 우려 확산 주시"
        elif v <= 58 or pct <= -4.0:
            st, sl, msg = "warn", "주의", "유가 급락·저점 압박 — 글로벌 원유 수요·경기 위축 우려 점검"
        else:
            st, sl, msg = "safe", "안정", "유가 안정 밴드 — 물가·지정학 충격 제한적"

        extras = [{"label": "주간 등락", "value": _fmt_pct(wk_pct)}]
        if is_weekend:
            extras.append({"label": "주말 안내", "value": "선물 휴장(월요일 오전 개장 반영)"})

        daily.append(_make_card(
            "wti", "WTI 국제유가", "CL=F",
            f"${v:.2f}", _fmt_pct(pct), _dir_of(pct, 0.05),
            st, sl, msg,
            "전쟁·지정학 리스크와 인플레이션을 가장 즉각적으로 반영하는 핵심 원자재 지표입니다. 유가가 급등하면 국채 금리와 증시 밸류에이션을 동시에 압박합니다.",
            "경계 기준: 일간 +3.5% 급등, 주간 +8% 급등, 또는 $85 돌파",
            wti["dates"], series, wti["as_of"],
            extras=extras, unit_prefix="$", decimals=1,
            ref_lines=[
                {"value": 80, "label": "주의 $80", "color": "#D97706"},
                {"value": 85, "label": "경계 $85", "color": "#DC2626"},
            ],
        ))
    else:
        daily.append(_fallback_card("wti", "WTI 국제유가", "CL=F", "전쟁·지정학·인플레이션 핵심 온도계", "일간 +3.5% 급등 또는 $85 돌파 경계"))

    # 0-C. 시장 거래량 (20일 평균 대비)
    spy_q = raw_yahoo.get("SPY")
    kr_vol_q = raw_yahoo.get("^KS11") or raw_yahoo.get("069500.KS")
    us_vol = _compute_volume_ratio_series(spy_q, is_kr=False)
    kr_vol = _compute_volume_ratio_series(kr_vol_q, is_kr=True)

    if us_vol or kr_vol:
        extras = []
        if us_vol and kr_vol:
            kr_map = dict(zip(kr_vol["dates"], kr_vol["ratios"]))
            last_kr = kr_vol["ratios"][0]
            comb_dates = []
            comb_ratios = []
            for d, uv in zip(us_vol["dates"], us_vol["ratios"]):
                if d in kr_map:
                    last_kr = kr_map[d]
                comb_dates.append(d)
                comb_ratios.append(round((uv + last_kr) / 2.0, 1))
            v = round((us_vol["latest_ratio"] + kr_vol["latest_ratio"]) / 2.0, 1)
            comb_ratios[-1] = v
            as_of = us_vol["as_of"]
            extras.append({"label": "미국(SPY)", "value": f"평균의 {us_vol['latest_ratio']:.0f}%"})
            extras.append({"label": "한국(코스피)", "value": f"평균의 {kr_vol['latest_ratio']:.0f}%"})
            extras.append({"label": "기준선", "value": "20일 평균 = 100%"})
        elif us_vol:
            comb_dates, comb_ratios = us_vol["dates"], us_vol["ratios"]
            v = us_vol["latest_ratio"]
            as_of = us_vol["as_of"]
            extras.append({"label": "미국(SPY)", "value": f"평균의 {v:.0f}%"})
            extras.append({"label": "기준선", "value": "20일 평균 = 100%"})
        else:
            comb_dates, comb_ratios = kr_vol["dates"], kr_vol["ratios"]
            v = kr_vol["latest_ratio"]
            as_of = kr_vol["as_of"]
            extras.append({"label": "한국(코스피)", "value": f"평균의 {v:.0f}%"})
            extras.append({"label": "기준선", "value": "20일 평균 = 100%"})

        diff_avg = v - 100.0
        spy_pct = spy_q["pct"] if spy_q else 0.0
        if v <= 62:
            st, sl, msg = "warn", "주의", "거래량 반토막(극단적 한산장) — 얇은 호가 속 휩소·추세 왜곡 주의"
        elif v <= 78:
            st, sl, msg = "watch", "관망", "평소보다 한산한 거래량 — 관망세 짙어 돌파·이탈 신호 신뢰도 낮음"
        elif v >= 145 and spy_pct <= -0.8:
            st, sl, msg = "danger", "경계", "하락 동반 거래량 폭증 — 투매·대규모 손바뀜 변동성 경계"
        elif v >= 135:
            st, sl, msg = "safe", "안정", "거래량 실린 활발한 장세 — 기관·외국인 참여 동반 추세 신뢰도 높음"
        else:
            st, sl, msg = "safe", "안정", "평소 수준의 정상 거래량 — 호가 공백 없이 유동성 원활"

        daily.append(_make_card(
            "mkt_vol", "시장 거래량", "VOL 20D",
            f"{v:.0f}%", f"평균대비 {diff_avg:+.0f}%p", _dir_of(diff_avg, 2.0),
            st, sl, msg,
            "미국 대표 ETF(SPY)와 한국 코스피의 최근 거래량을 직전 20거래일 평균(=100%)과 비교한 수치입니다. 60% 이하로 반토막 나면 작은 주문에도 주가가 과하게 흔들립니다.",
            "체크 기준: 60% 이하(한산·휩소 주의), 100%(보통), 140% 이상(대량 수급·변곡점)",
            comb_dates, comb_ratios, as_of,
            extras=extras, unit_suffix="%", decimals=0, delta_mode="vol_avg",
            ref_lines=[
                {"value": 100, "label": "평균 100%", "color": "#4B5563"},
                {"value": 60, "label": "한산 60%", "color": "#D97706"},
            ],
            chart_type="vol_bar",
        ))
    else:
        daily.append(_fallback_card("mkt_vol", "시장 거래량", "VOL 20D", "한·미 시장 20일 평균 대비 거래량 비율", "60% 이하 한산장 주의"))

    # 0-D. 코스피 외국인 수급
    if kr_flow:
        v = kr_flow["latest"]
        s5 = kr_flow["sum_5d"]
        s_dir = kr_flow["streak_dir"]
        s_days = kr_flow["streak_days"]
        streak_txt = (
            f"{s_days}거래일 연속 {'순매수' if s_dir > 0 else '순매도'}"
            if s_days >= 2
            else ("순매수 전환" if v > 0 else "순매도 전환")
        )
        if v <= -5000 or s5 <= -12000:
            st, sl, msg = "danger", "경계", f"외국인 대규모 이탈({streak_txt}) — 국내 대형주 수급 압박 경계"
        elif v <= -2000 or s5 <= -5000:
            st, sl, msg = "warn", "주의", f"외국인 매도 우위({streak_txt}) — 지수 반등 탄력 둔화 체크"
        elif v >= 2000 or s5 >= 5000:
            st, sl, msg = "safe", "안정", f"외국인 자금 유입({streak_txt}) — 코스피·반도체 대형주 수급 우호적"
        else:
            st, sl, msg = "watch", "관망", f"외국인 방향성 탐색({streak_txt}) — 원/달러 환율 연동 흐름 주시"

        extras = [
            {"label": "5일 누적", "value": _fmt_eok(s5)},
            {"label": "기관 수급", "value": _fmt_eok(kr_flow["inst_latest"])},
            {"label": "개인 수급", "value": _fmt_eok(kr_flow["indiv_latest"])},
        ]
        daily.append(_make_card(
            "kr_foreign", "코스피 외국인 수급", "KOSPI 외인",
            _fmt_eok(v), f"5일 {_fmt_eok(s5)}", _dir_of(v, 10.0),
            st, sl, msg,
            "한국 코스피 시장의 외국인 일별 순매수 금액(억원)입니다. 단 하루 등락보다 5일 누적 방향과 원/달러 환율의 동조 여부가 핵심입니다.",
            "경계 기준: 일간 -5,000억 이하 매도 또는 5일 누적 -1.2조 이탈",
            kr_flow["dates"], kr_flow["series"], kr_flow["as_of"],
            extras=extras, unit_suffix="억", decimals=0, delta_mode="flow_sum",
            ref_lines=[{"value": 0, "label": "기준 0억", "color": "#6B7280"}],
            chart_type="bar",
        ))
    else:
        ewy = raw_yahoo.get("EWY")
        if ewy:
            v, pct = ewy["latest"], ewy["pct"]
            if pct <= -2.0:
                st, sl, msg = "danger", "경계", "해외 한국 ETF 급락 — 국내장 개장 시 외국인 매도 경계"
            elif pct <= -0.8:
                st, sl, msg = "warn", "주의", "해외 한국 투자 심리 약세 — 외국인 수급 위축 가능성 체크"
            elif pct >= 1.2:
                st, sl, msg = "safe", "안정", "해외 한국 ETF 강세 — 국내 증시 외국인 매수 유입 기대"
            else:
                st, sl, msg = "watch", "관망", "해외 한국 자금 보합 — 장 초반 외국인 현·선물 방향 확인"
            daily.append(_make_card(
                "kr_foreign", "한국 외국인 수급 (EWY)", "EWY ETF",
                f"${v:.2f}", _fmt_pct(pct), _dir_of(pct, 0.02),
                st, sl, msg,
                "네이버 수급 지연 시 미국 상장 MSCI 한국 ETF(EWY)로 외국인 자금의 한국 증시 선호도를 대체 추적합니다.",
                "경계 기준: 일간 -2.0% 이상 급락 시 국내장 외국인 이탈 주의",
                ewy["dates"], ewy["series"], ewy["as_of"],
                extras=[{"label": "대체 지표", "value": "MSCI 한국 ETF(EWY)"}],
                unit_prefix="$", decimals=2,
            ))
        else:
            daily.append(_fallback_card("kr_foreign", "코스피 외국인 수급", "KOSPI 외인", "국내 증시 외국인 일별 순매수", "일간 -5,000억 이하 매도 주의"))

    # 1. 미 국채 10년물 (^TNX)
    tnx = raw_yahoo.get("^TNX")
    if tnx:
        v, d = tnx["latest"], tnx["diff"]
        if d >= 0.08 or v >= 4.75:
            st, sl, msg = "danger", "경계", "금리 급등·고금리 부담 — 기술주·성장주 압박 주의"
        elif d >= 0.04 or v >= 4.45:
            st, sl, msg = "warn", "주의", "금리 상방 압력 — 성장주 추격 매수 자제 구간"
        elif d <= -0.05:
            st, sl, msg = "safe", "안정", "금리 진정 우호적 — 기술주·반도체 투심 개선"
        else:
            st, sl, msg = "safe", "안정", "금리 안정권 흐름 — 증시 전반 중립 영향"
        daily.append(_make_card(
            "us10y", "미 국채 10년물", "US10Y",
            f"{v:.2f}%", _fmt_pt(d, "%p"), _dir_of(d, 0.005),
            st, sl, msg,
            "시장의 중력 역할을 하는 대표 기준 금리입니다. 절대 수치보다 하루 변화 속도가 기술주 변동성에 직결됩니다.",
            "경계 기준: 하루 +0.08%p 이상 급등 또는 4.5%~4.75% 상회",
            tnx["dates"], tnx["series"], tnx["as_of"],
            unit_suffix="%", decimals=2, delta_mode="pt",
            ref_lines=[{"value": 4.5, "label": "주의 4.5%", "color": "#D97706"}],
        ))
    else:
        daily.append(_fallback_card("us10y", "미 국채 10년물", "US10Y", "성장주 기준 금리", "하루 +0.08%p 이상 급등 주의"))

    # 2. 원/달러 환율 (KRW=X)
    krw = raw_yahoo.get("KRW=X")
    if krw:
        v, pct = krw["latest"], krw["pct"]
        if pct >= 0.7 or v >= 1460:
            st, sl, msg = "danger", "경계", "원화 약세 심화 — 국내장 외국인 수급 이탈 경계"
        elif pct >= 0.35 or v >= 1410:
            st, sl, msg = "warn", "주의", "환율 레벨 부담 — 개장 후 외국인 선물 수급 확인 필요"
        elif pct <= -0.4:
            st, sl, msg = "safe", "안정", "원화 강세 전환 — 국내 증시 외국인 자금 유입 우호적"
        else:
            st, sl, msg = "safe", "안정", "환율 숨 고르기 — 국내 증시 외국인 수급 중립"
        daily.append(_make_card(
            "usdkrw", "원/달러 환율", "USD/KRW",
            f"{v:,.1f}원", _fmt_pct(pct), _dir_of(pct, 0.02),
            st, sl, msg,
            "국내 증시 외국인 현·선물 매매 방향과 가장 밀접하게 움직이는 지표입니다. DXY와 비교해 원화 단독 약세 여부를 확인합니다.",
            "경계 기준: 일간 +0.7% 급등 또는 1,460원 상회",
            krw["dates"], krw["series"], krw["as_of"],
            unit_suffix="원", decimals=1,
            ref_lines=[{"value": 1450, "label": "경계 1450", "color": "#DC2626"}],
        ))
    else:
        daily.append(_fallback_card("usdkrw", "원/달러 환율", "USD/KRW", "국내 증시 외국인 수급 지표", "일간 +0.7% 급등 주의"))

    # 3. 달러 인덱스 (DX-Y.NYB)
    dxy = raw_yahoo.get("DX-Y.NYB")
    if dxy:
        v, pct = dxy["latest"], dxy["pct"]
        if pct >= 0.65 or v >= 108:
            st, sl, msg = "danger", "경계", "강달러 압박 심화 — 신흥국·원자재·증시 전반 부담"
        elif pct >= 0.3 or v >= 105:
            st, sl, msg = "warn", "주의", "달러 강세 우위 — 글로벌 위험자산 탄력 둔화 체크"
        elif pct <= -0.4:
            st, sl, msg = "safe", "안정", "달러 약세 진정 — 글로벌 유동성·신흥국 증시 우호적"
        else:
            st, sl, msg = "safe", "안정", "달러 방향성 탐색 — 글로벌 자금 흐름 안정"
        daily.append(_make_card(
            "dxy", "달러 인덱스", "DXY",
            f"{v:.2f}", _fmt_pct(pct), _dir_of(pct, 0.02),
            st, sl, msg,
            "유로·엔·파운드 등 6개 주요 통화 대비 달러의 체력입니다. DXY는 잠잠한데 원/달러만 오르면 한국 고유 리스크 신호입니다.",
            "경계 기준: 일간 +0.65% 이상 급등 또는 108선 돌파",
            dxy["dates"], dxy["series"], dxy["as_of"],
            decimals=2,
            ref_lines=[{"value": 105, "label": "주의 105", "color": "#D97706"}],
        ))
    else:
        daily.append(_fallback_card("dxy", "달러 인덱스", "DXY", "글로벌 달러 유동성 강도", "일간 +0.65% 급등 주의"))

    # 4. 엔/달러 환율 (JPY=X)
    jpy = raw_yahoo.get("JPY=X")
    if jpy:
        v, pct = jpy["latest"], jpy["pct"]
        if pct <= -1.1:
            st, sl, msg = "danger", "경계", "엔화 급강세 — 엔 캐리 청산발 글로벌 기술주 충격 주의"
        elif pct <= -0.55:
            st, sl, msg = "warn", "주의", "엔화 강세 전환 — 아시아·미 성장주 변동성 주시"
        elif pct >= 0.8:
            st, sl, msg = "watch", "관망", "엔화 약세 확대 — 일본 당국 개입 가능성 염두"
        else:
            st, sl, msg = "safe", "안정", "엔화 안정 구간 — 엔 캐리 청산 위험 낮음"
        daily.append(_make_card(
            "usdjpy", "엔/달러 환율", "USD/JPY",
            f"{v:.2f}엔", _fmt_pct(pct), _dir_of(pct, 0.02),
            st, sl, msg,
            "엔화가 갑자기 강세(수치 급락)로 꺾이면 저금리 엔화로 매수했던 글로벌 기술주·위험자산이 동시에 청산되는 경향이 있습니다.",
            "경계 기준: 하루 -1.0% 이상 급락(엔화 급강세)",
            jpy["dates"], jpy["series"], jpy["as_of"],
            unit_suffix="엔", decimals=2,
        ))
    else:
        daily.append(_fallback_card("usdjpy", "엔/달러 환율", "USD/JPY", "엔 캐리 청산 경보", "하루 -1.0% 급락 주의"))

    # 5. 필라델피아 반도체 (SOX)
    sox = raw_yahoo.get("^SOX")
    if sox:
        v, pct = sox["latest"], sox["pct"]
        if pct >= 1.5:
            st, sl, msg = "safe", "안정", "반도체 주도력 강세 — AI·국내 대형 반도체 투심 우호적"
        elif pct <= -2.2:
            st, sl, msg = "danger", "경계", "반도체 급락 경계 — AI 섹터·국장 반도체 동반 약세 주의"
        elif pct <= -0.9:
            st, sl, msg = "warn", "주의", "반도체 숨 고르기 — 단기 차익 매물 소화 여부 확인"
        else:
            st, sl, msg = "safe", "안정", "반도체 보합 흐름 — AI 인프라 업황 기조 유지"
        daily.append(_make_card(
            "sox", "필라델피아 반도체", "SOX",
            f"{v:,.1f}", _fmt_pct(pct), _dir_of(pct, 0.02),
            st, sl, msg,
            "AI 인프라 투자 심리와 한국 증시(삼성전자·SK하이닉스)의 가장 직관적인 선행 온도계입니다.",
            "경계 기준: 하루 -2.0% 이상 하락 및 20일선 이탈",
            sox["dates"], sox["series"], sox["as_of"],
            decimals=0,
        ))
    else:
        daily.append(_fallback_card("sox", "필라델피아 반도체", "SOX", "AI·반도체 주도력 지표", "일간 -2.0% 급락 주의"))

    # 6. 러셀 2000 (^RUT)
    rut = raw_yahoo.get("^RUT")
    ixic = raw_yahoo.get("^IXIC")
    if rut:
        v, pct = rut["latest"], rut["pct"]
        rel_note = []
        if ixic:
            spread = pct - ixic["pct"]
            sign = "+" if spread > 0 else ""
            rel_note.append({"label": "나스닥 대비", "value": f"{sign}{spread:.2f}%p"})
        if pct >= 1.0:
            st, sl, msg = "safe", "안정", "중소형주 온기 확산 — 순환매·위험선호 건강한 장세"
        elif pct <= -1.6:
            st, sl, msg = "danger", "경계", "중소형주 급랭 — 금리·유동성 압박이 중소형주부터 타격"
        elif pct <= -0.7:
            st, sl, msg = "warn", "주의", "중소형주 탄력 둔화 — 빅테크 쏠림 착시 여부 점검"
        else:
            st, sl, msg = "watch", "관망", "중소형주 보합권 — 대형주에서 순환매 확산 대기"
        daily.append(_make_card(
            "rut", "러셀 2000", "RUT",
            f"{v:,.1f}", _fmt_pct(pct), _dir_of(pct, 0.02),
            st, sl, msg,
            "부채 비중이 높은 미국 중소형주 지수입니다. 나스닥은 버티는데 러셀 2000만 계속 빠지면 시장 내부 체력이 약해지고 있다는 신호입니다.",
            "체크 기준: 나스닥 대비 상대 강도 및 20일선 이탈 여부",
            rut["dates"], rut["series"], rut["as_of"], extras=rel_note,
            decimals=0,
        ))
    else:
        daily.append(_fallback_card("rut", "러셀 2000", "RUT", "중소형주 위험선호·시장 폭", "일간 -1.5% 급락 주의"))

    # 7. 구리 / 금 비율
    hg = raw_yahoo.get("HG=F")
    gc = raw_yahoo.get("GC=F")
    if hg and gc:
        hg_map = dict(zip(hg["dates"], hg["series"]))
        gc_map = dict(zip(gc["dates"], gc["series"]))
        common_dates = [d for d in hg["dates"] if d in gc_map and gc_map[d] > 0]
        ratio_series = [round((hg_map[d] / gc_map[d]) * 1000.0, 4) for d in common_dates]
        if not ratio_series:
            common_dates = [hg["as_of"]]
            ratio_series = [round((hg["latest"] / max(1e-6, gc["latest"])) * 1000.0, 4)]
        v = ratio_series[-1]
        prev = ratio_series[-2] if len(ratio_series) >= 2 else v
        pct = ((v - prev) / prev * 100.0) if prev else 0.0

        if pct >= 1.0:
            st, sl, msg = "safe", "안정", "구리 강세 우위 — 실물경기·AI 전력망 기대 반영"
        elif pct <= -1.3:
            st, sl, msg = "danger", "경계", "금 강세·구리 약세 — 안전자산 도피 심리 확대 주의"
        elif pct <= -0.5:
            st, sl, msg = "warn", "주의", "구리/금 비율 둔화 — 경기 눈높이 소폭 하향 체크"
        else:
            st, sl, msg = "safe", "안정", "실물·안전자산 균형 — 뚜렷한 경기 위축 신호 없음"

        extras = [
            {"label": "구리 선물", "value": f"${hg['latest']:.2f}/lb ({_fmt_pct(hg['pct'])})"},
            {"label": "금 선물", "value": f"${gc['latest']:,.1f}/oz ({_fmt_pct(gc['pct'])})"},
        ]
        daily.append(_make_card(
            "cu_au", "구리 / 금 비율", "Cu/Au",
            f"{v:.2f}", _fmt_pct(pct), _dir_of(pct, 0.02),
            st, sl, msg,
            "구리(경기 확장·전력 인프라) 가격을 금(안전자산) 가격으로 나눈 비율(×1000)입니다. 오르면 위험자산 선호, 꺾이면 안전자산 도피를 뜻합니다.",
            "체크 기준: 20일 이평선 하향 이탈(안전자산 쏠림) 여부",
            common_dates, ratio_series, common_dates[-1], extras=extras,
            decimals=2,
        ))
    else:
        daily.append(_fallback_card("cu_au", "구리 / 금 비율", "Cu/Au", "실물경기 vs 안전자산 선호", "비율 급락 시 안전자산 쏠림 주의"))

    # 8. VIX (주말 휴장 안내 포함)
    vix = raw_yahoo.get("^VIX")
    if vix:
        v, pct = vix["latest"], vix["pct"]
        if v >= 25 or pct >= 15:
            st, sl, msg = "danger", "경계", "공포 구간 진입 — 급등락 장세, 현금 비중 방어 우선"
        elif v >= 20 or pct >= 8:
            st, sl, msg = "warn", "주의", "경계선(20) 부근 — 변동성 확대, 손절·분할 원칙 엄수"
        elif v <= 12.5:
            st, sl, msg = "warn", "주의", "극단적 안도 구간 — 시장 방심 속 돌발 조정 유의"
        else:
            st, sl, msg = "safe", "안정", "변동성 안정권 — 정상적인 추세 대응 가능 환경"

        vix_extras = []
        if is_weekend:
            msg += " (주말 휴장·금요일 종가 고정)"
            vix_extras.append({"label": "주말 휴장", "value": "금요일 종가 고정 · 비트코인 공포지수 참고"})

        daily.append(_make_card(
            "vix", "VIX 주식 변동성", "VIX",
            f"{v:.2f}", _fmt_pct(pct), _dir_of(pct, 0.05),
            st, sl, msg,
            "S&P 500 옵션 가격에 반영된 향후 30일 예상 변동성(공포 지수)입니다. 주말에는 미국 옵션장이 닫혀 움직이지 않으므로 주말 이슈는 비트코인 공포지수로 함께 확인합니다.",
            "경계 기준: 20 돌파(주의), 25 이상(경계), 12 이하(과열 방심)",
            vix["dates"], vix["series"], vix["as_of"],
            extras=vix_extras, decimals=1,
            ref_lines=[
                {"value": 20, "label": "주의 20", "color": "#D97706"},
                {"value": 25, "label": "경계 25", "color": "#DC2626"},
            ],
        ))
    else:
        daily.append(_fallback_card("vix", "VIX 주식 변동성", "VIX", "주식 시장 공포 체온계", "20 돌파 주의 / 25 이상 경계"))

    # 9. MOVE
    move = raw_yahoo.get("^MOVE")
    if move:
        v, pct = move["latest"], move["pct"]
        if v >= 115 or pct >= 10:
            st, sl, msg = "danger", "경계", "채권 변동성 발작 — 주식 시장 선행 충격 가능성 높음"
        elif v >= 98 or pct >= 5:
            st, sl, msg = "warn", "주의", "채권 시장 흔들림 — 국채 금리 급변 여부 면밀 주시"
        else:
            st, sl, msg = "safe", "안정", "채권 변동성 차분함 — 금리발 주식 급락 위험 낮음"
        daily.append(_make_card(
            "move", "MOVE 채권 변동성", "MOVE",
            f"{v:.1f}", _fmt_pct(pct), _dir_of(pct, 0.05),
            st, sl, msg,
            "채권판 VIX 지수입니다. 주식(VIX)보다 하루이틀 먼저 튀어 오르는 경우가 많아 기관들이 선행 경보기로 애용합니다.",
            "경계 기준: 100 상회(주의), 115 이상(채권 스트레스 경계)",
            move["dates"], move["series"], move["as_of"],
            decimals=1,
            ref_lines=[
                {"value": 100, "label": "주의 100", "color": "#D97706"},
                {"value": 115, "label": "경계 115", "color": "#DC2626"},
            ],
        ))
    else:
        daily.append(_fallback_card("move", "MOVE 채권 변동성", "MOVE", "주식보다 먼저 반응하는 채권 공포 지수", "100 상회 주의 / 115 이상 경계"))

    # 10. 하이일드 스프레드
    hy = raw_fred.get("BAMLH0A0HYM2")
    if hy:
        v, d = hy["latest"], hy["diff"]
        if v >= 4.5 or d >= 0.20:
            st, sl, msg = "danger", "경계", "신용 스프레드 확대 — 기업 자금 경색·경기 둔화 경보"
        elif v >= 3.6 or d >= 0.08:
            st, sl, msg = "warn", "주의", "신용 위험 소폭 상승 — 주가와 괴리 벌어지는지 점검"
        else:
            st, sl, msg = "safe", "안정", "기업 신용 안정적 — 자금 조달 환경 양호"
        daily.append(_make_card(
            "hy_oas", "하이일드 스프레드", "HY OAS",
            f"{v:.2f}%p", _fmt_pt(d, "%p"), _dir_of(d, 0.005),
            st, sl, msg,
            "신용등급이 낮은 회사채와 미 국채 간 금리 차이입니다. 주가는 버티는데 이 수치가 슬금슬금 오르면 침체 전조일 수 있습니다.",
            "경계 기준: 4.0%p 돌파 또는 단기 +0.20%p 이상 급확대",
            hy["dates"], hy["series"], hy["as_of"],
            unit_suffix="%p", decimals=2, delta_mode="pt",
            ref_lines=[{"value": 4.0, "label": "경계 4.0%p", "color": "#DC2626"}],
        ))
    else:
        hyg = raw_yahoo.get("HYG")
        if hyg:
            v, pct = hyg["latest"], hyg["pct"]
            st, sl, msg = ("danger", "경계", "하이일드 채권 급락 — 신용 경색 주의") if pct <= -0.8 else (
                ("warn", "주의", "하이일드 채권 약세 — 기업 신용 심리 체크") if pct <= -0.35 else
                ("safe", "안정", "하이일드 채권 견조 — 신용 시장 안정 유지")
            )
            daily.append(_make_card(
                "hy_oas", "하이일드 채권 (HYG)", "HYG",
                f"${v:.2f}", _fmt_pct(pct), _dir_of(pct, 0.02),
                st, sl, msg,
                "실시간 하이일드 ETF 가격으로 기업 신용 심리를 추적합니다. 하락할수록 신용 위험 증가를 뜻합니다.",
                "경계 기준: 일간 -0.8% 이상 하락 시 위험 회피 신호",
                hyg["dates"], hyg["series"], hyg["as_of"],
                unit_prefix="$", decimals=2,
            ))
        else:
            daily.append(_fallback_card("hy_oas", "하이일드 스프레드", "HY OAS", "기업 신용 위험·부도 경보기", "4.0%p 돌파 시 경계"))

    # ---------------- WEEKLY 5 ----------------
    ng = raw_yahoo.get("NG=F")
    if ng:
        v, pct = ng["latest"], ng["pct"]
        series = ng["series"]
        wk_pct = ((v / series[-6]) - 1.0) * 100.0 if len(series) >= 6 and series[-6] else pct
        if wk_pct >= 12:
            st, sl, msg = "warn", "주의", "주간 급등세 — 에너지 원가·전력 테마 변동성 확대"
        elif wk_pct <= -12:
            st, sl, msg = "watch", "관망", "주간 급락세 — 기상 노이즈 반영, 에너지 물가 부담 완화"
        else:
            st, sl, msg = "safe", "안정", "천연가스 추세 안정 — 데이터센터 전력 원가 부담 제한"
        weekly.append(_make_card(
            "natgas", "천연가스 선물", "NG=F",
            f"${v:.2f}", f"주간 {_fmt_pct(wk_pct)}", _dir_of(wk_pct, 0.1),
            st, sl, msg,
            "북미 단기 날씨 예보에 일간 7~10%씩 흔들리므로 매일 보지 말고 주간 추세선과 전력·원전 섹터 참고용으로만 봅니다.",
            "체크 포인트: 일간 등락 무시, 주간 ±12% 추세 이탈 여부",
            ng["dates"], series, ng["as_of"],
            extras=[{"label": "일간 등락", "value": _fmt_pct(pct)}],
            unit_prefix="$", decimals=2,
        ))
    else:
        weekly.append(_fallback_card("natgas", "천연가스 선물", "NG=F", "에너지 물가·전력 원가 추세", "주간 ±12% 추세 이탈 확인"))

    remx = raw_yahoo.get("REMX")
    if remx:
        v, pct = remx["latest"], remx["pct"]
        series = remx["series"]
        wk_pct = ((v / series[-6]) - 1.0) * 100.0 if len(series) >= 6 and series[-6] else pct
        if wk_pct >= 5:
            st, sl, msg = "warn", "주의", "희토류 강세 — 미·중 공급망 갈등·자원 무기화 이슈 체크"
        elif wk_pct <= -5:
            st, sl, msg = "watch", "관망", "희토류 약세 — 전기차·전략소재 수요 둔화 반영"
        else:
            st, sl, msg = "safe", "안정", "전략금속 보합 — 공급망 특이 충격 없음"
        weekly.append(_make_card(
            "remx", "희토류·전략금속 ETF", "REMX",
            f"${v:.2f}", f"주간 {_fmt_pct(wk_pct)}", _dir_of(wk_pct, 0.1),
            st, sl, msg,
            "원물 현물가 대신 글로벌 희토류·리튬·전략금속 대표 ETF로 미·중 수출 통제 및 방산·로봇 소재 온도를 주간 점검합니다.",
            "체크 포인트: 주간 ±5% 이상 급변 시 중국 수출 규제 뉴스 확인",
            remx["dates"], series, remx["as_of"],
            extras=[{"label": "일간 등락", "value": _fmt_pct(pct)}],
            unit_prefix="$", decimals=2,
        ))
    else:
        weekly.append(_fallback_card("remx", "희토류·전략금속 ETF", "REMX", "미·중 공급망·전략소재 온도계", "주간 ±5% 급변 시 이슈 확인"))

    rsp = raw_yahoo.get("RSP")
    if rsp:
        v, pct = rsp["latest"], rsp["pct"]
        series = rsp["series"]
        wk_pct = ((v / series[-6]) - 1.0) * 100.0 if len(series) >= 6 and series[-6] else pct
        extras = [{"label": "일간 등락", "value": _fmt_pct(pct)}]
        spy_wk = None
        if spy_q and len(spy_q["series"]) >= 6 and spy_q["series"][-6]:
            spy_wk = ((spy_q["latest"] / spy_q["series"][-6]) - 1.0) * 100.0
            diff_wk = wk_pct - spy_wk
            sign = "+" if diff_wk > 0 else ""
            extras.append({"label": "주간 SPY 대비", "value": f"{sign}{diff_wk:.2f}%p"})
        if spy_wk is not None and (wk_pct - spy_wk) >= 0.8:
            st, sl, msg = "safe", "안정", "시장 폭 확장 — 빅테크 외 전반적 순환매 건강한 흐름"
        elif spy_wk is not None and (wk_pct - spy_wk) <= -1.2:
            st, sl, msg = "warn", "주의", "빅테크 쏠림 심화 — 지수 상승 대비 체감 장세 약함"
        elif wk_pct <= -2.5:
            st, sl, msg = "danger", "경계", "시장 전반 매도 우위 — 업종 전반 동반 조정 구간"
        else:
            st, sl, msg = "safe", "안정", "대형·중형 균형 흐름 — 지수 왜곡 크지 않음"
        weekly.append(_make_card(
            "rsp", "S&P500 동일가중", "RSP",
            f"${v:.2f}", f"주간 {_fmt_pct(wk_pct)}", _dir_of(wk_pct, 0.1),
            st, sl, msg,
            "S&P 500 전 종목에 똑같은 비중을 둔 지수입니다. 시총가중(SPY) 대비 처지면 소수 빅테크만 지수를 떠받치는 착시장입니다.",
            "체크 포인트: SPY 대비 주간 상대 강도",
            rsp["dates"], series, rsp["as_of"], extras=extras,
            unit_prefix="$", decimals=1,
        ))
    else:
        weekly.append(_fallback_card("rsp", "S&P500 동일가중", "RSP", "시장 폭·순환매 확인", "SPY 대비 상대 약세 지속 시 주의"))

    yc = raw_fred.get("T10Y2Y")
    yc_label = "장단기 금리차 (10Y-2Y)"
    yc_code = "10Y-2Y"
    if (not yc) and tnx and raw_yahoo.get("^IRX"):
        irx = raw_yahoo["^IRX"]
        irx_map = dict(zip(irx["dates"], irx["series"]))
        c_dates = [d for d in tnx["dates"] if d in irx_map]
        if len(c_dates) >= 2:
            tnx_map = dict(zip(tnx["dates"], tnx["series"]))
            c_series = [round(tnx_map[d] - irx_map[d], 4) for d in c_dates]
            yc = {
                "latest": c_series[-1],
                "prev": c_series[-2],
                "diff": c_series[-1] - c_series[-2],
                "dates": c_dates,
                "series": c_series,
                "as_of": c_dates[-1],
            }
            yc_label = "장단기 금리차 (10Y-3M)"
            yc_code = "10Y-3M"

    if yc:
        v, d = yc["latest"], yc["diff"]
        if v < 0:
            st, sl, msg = "warn", "주의", "장단기 금리 역전 상태 — 고금리 누적 피로도 점검"
        elif d >= 0.15:
            st, sl, msg = "warn", "주의", "금리차 급확대(스티프닝) — 경기 둔화·재정 우려 체크"
        else:
            st, sl, msg = "safe", "안정", "정상 우상향 구간 — 극단적 침체 왜곡 완화"
        weekly.append(_make_card(
            "t10y2y", yc_label, yc_code,
            f"{v:+.2f}%p", _fmt_pt(d, "%p"), _dir_of(d, 0.005),
            st, sl, msg,
            "장기 국채 금리에서 단기 국채 금리를 뺀 값입니다. 역전 후 빠르게 정상화(급확대)되는 국면에서 경기 변곡점이 자주 나타납니다.",
            "체크 포인트: 0%p 기준 역전 여부 및 급격한 기울기 변화",
            yc["dates"], yc["series"], yc["as_of"],
            unit_suffix="%p", decimals=2, delta_mode="pt",
            ref_lines=[{"value": 0.0, "label": "역전선 0", "color": "#DC2626"}],
        ))
    else:
        weekly.append(_fallback_card("t10y2y", "장단기 금리차 (10Y-2Y)", "10Y-2Y", "경기 사이클 변곡점 지표", "역전 해소 직후 급확대 주시"))

    if btc:
        v, pct = btc["latest"], btc["pct"]
        series = btc["series"]
        wk_pct = ((v / series[-8]) - 1.0) * 100.0 if len(series) >= 8 and series[-8] else pct
        if wk_pct >= 6:
            st, sl, msg = "safe", "안정", "위험선호·유동성 강세 — 공격적 투자 심리 우위"
        elif wk_pct <= -8:
            st, sl, msg = "danger", "경계", "유동성 선행 위축 — 고위험 자산군 투매 경보"
        elif wk_pct <= -4:
            st, sl, msg = "warn", "주의", "위험선호 식는 중 — 성장주·고베타 종목 탄력 주시"
        else:
            st, sl, msg = "watch", "관망", "유동성 심리 중립 — 방향성 재탐색 구간"
        weekly.append(_make_card(
            "btc", "비트코인 (유동성 지표)", "BTC",
            f"${v:,.0f}", f"주간 {_fmt_pct(wk_pct)}", _dir_of(wk_pct, 0.1),
            st, sl, msg,
            "24시간 거래되는 글로벌 잉여 유동성의 바로미터입니다. 나스닥 고베타 기술주보다 유동성 변화를 먼저 반영하는 경우가 많습니다.",
            "체크 포인트: 주간 -8% 이상 급락 시 유동성 경색 경계",
            btc["dates"], series, btc["as_of"],
            extras=[{"label": "24시간 등락", "value": _fmt_pct(pct)}],
            unit_prefix="$", decimals=0,
        ))
    else:
        weekly.append(_fallback_card("btc", "비트코인 (유동성 지표)", "BTC", "글로벌 잉여 유동성 선행 온도계", "주간 -8% 급락 시 경계"))

    # ---------------- MONTHLY 5 ----------------
    ff = raw_fred.get("FEDFUNDS")
    ff_freq = "monthly"
    ff_extras = []
    if not ff and raw_yahoo.get("^IRX"):
        ff = raw_yahoo["^IRX"]
        ff_freq = "daily"
        ff_extras.append({"label": "실시간 대체", "value": "미 3개월 국채금리(^IRX)"})

    if ff:
        v, d = ff["latest"], ff["diff"]
        if d < -0.05:
            st, sl, msg = "safe", "안정", "금리 인하 사이클 진행 — 유동성 환경 점진 완화"
        elif d > 0.05:
            st, sl, msg = "danger", "경계", "금리 인상 기조 — 자산시장 전반 하방 압력"
        elif v >= 4.5:
            st, sl, msg = "warn", "주의", "고금리 동결 유지 — 기업 이자 부담 누적 체크"
        else:
            st, sl, msg = "safe", "안정", "기준금리 중립권 유지 — 통화정책 충격 제한적"
        monthly.append(_make_card(
            "fedfunds", "미국 연준 기준금리", "FEDFUNDS",
            f"{v:.2f}%", _fmt_pt(d, "%p"), _dir_of(d, 0.01),
            st, sl, msg,
            "글로벌 자금 조달 비용의 출발점입니다. 연방기금금리 추세로 연준의 완화·긴축 사이클을 확인합니다.",
            "체크 포인트: 동결 지속 vs 인하 재개 속도",
            ff["dates"], ff["series"], ff["as_of"],
            extras=ff_extras, freq=ff_freq,
            unit_suffix="%", decimals=2, delta_mode="pt",
        ))
    else:
        monthly.append(_fallback_card("fedfunds", "미국 연준 기준금리", "FEDFUNDS", "글로벌 통화정책 기준", "FOMC 점도표·인하 속도 체크", freq="monthly"))

    cpi = raw_fred.get("CPIAUCSL")
    if cpi:
        v, d = cpi["latest"], cpi["diff"]
        if v >= 3.3 or d >= 0.25:
            st, sl, msg = "danger", "경계", "물가 재반등 경계 — 연준 금리 인하 후퇴 리스크"
        elif v >= 2.7 or d >= 0.10:
            st, sl, msg = "warn", "주의", "물가 끈적임 지속 — 2% 목표 안착까지 시간 필요"
        else:
            st, sl, msg = "safe", "안정", "물가 2%대 안착 흐름 — 통화 완화 여력 확보"
        monthly.append(_make_card(
            "cpi", "미국 소비자물가 (CPI)", "CPI YoY",
            f"{v:.2f}%", _fmt_pt(d, "%p"), _dir_of(d, 0.01),
            st, sl, msg,
            "전년 동월 대비 미국 소비자물가 상승률입니다. 연준 목표(2.0%) 대비 내려오는지, 다시 고개를 드는지가 핵심입니다.",
            "경계 기준: 3.0% 상회 또는 2개월 연속 반등",
            cpi["dates"], cpi["series"], cpi["as_of"],
            freq="monthly", unit_suffix="%", decimals=2, delta_mode="pt",
            ref_lines=[
                {"value": 2.0, "label": "목표 2%", "color": "#059669"},
                {"value": 3.0, "label": "경계 3%", "color": "#DC2626"},
            ],
        ))
    else:
        monthly.append(_fallback_card("cpi", "미국 소비자물가 (CPI)", "CPI YoY", "인플레이션 추세", "3.0% 재돌파 시 경계", freq="monthly"))

    unrate = raw_fred.get("UNRATE")
    if unrate:
        v, d = unrate["latest"], unrate["diff"]
        if v >= 4.8 or d >= 0.3:
            st, sl, msg = "danger", "경계", "고용 냉각 가속 — 경기 침체(삼의 법칙) 경보 점검"
        elif v >= 4.3 or d >= 0.2:
            st, sl, msg = "warn", "주의", "고용 완만한 둔화 — 소비 위축 전이 여부 확인"
        else:
            st, sl, msg = "safe", "안정", "고용 시장 견조 — 미국 소비·경기 하방 지지"
        monthly.append(_make_card(
            "unrate", "미국 실업률", "UNRATE",
            f"{v:.1f}%", _fmt_pt(d, "%p"), _dir_of(d, 0.01),
            st, sl, msg,
            "미국 소비 경제의 버팀목인 고용 건전성 지표입니다. 실업률이 저점 대비 0.5%p 이상 빠르게 오르면 경기 침체 신호로 봅니다.",
            "경계 기준: 전월 대비 +0.3%p 급등 또는 4.8% 돌파",
            unrate["dates"], unrate["series"], unrate["as_of"],
            freq="monthly", unit_suffix="%", decimals=1, delta_mode="pt",
            ref_lines=[{"value": 4.8, "label": "경계 4.8%", "color": "#DC2626"}],
        ))
    else:
        monthly.append(_fallback_card("unrate", "미국 실업률", "UNRATE", "고용 시장·경기 침체 확인", "단기 급등 시 침체 경보", freq="monthly"))

    m2 = raw_fred.get("M2SL")
    if m2:
        v, d = m2["latest"], m2["diff"]
        if v >= 3.0:
            st, sl, msg = "safe", "안정", "시중 유동성 재확장 — 중장기 자산시장 우호적 토양"
        elif v < 0:
            st, sl, msg = "danger", "경계", "유동성 역성장(수축) — 증시 상승 탄력 제한"
        else:
            st, sl, msg = "watch", "관망", "유동성 완만한 증가 — 급격한 과열·경색 모두 낮음"
        monthly.append(_make_card(
            "m2", "미국 M2 통화량", "M2 YoY",
            f"{v:+.2f}%", _fmt_pt(d, "%p"), _dir_of(d, 0.01),
            st, sl, msg,
            "시중에 풀린 돈의 총량 증가율(전년 대비)입니다. M2 증가율이 플러스로 확장될 때 주식·자산시장의 중기 추세가 잘 붙습니다.",
            "체크 포인트: 0% 하회(수축 경계) vs +3% 이상(유동성 우호)",
            m2["dates"], m2["series"], m2["as_of"],
            freq="monthly", unit_suffix="%", decimals=2, delta_mode="pt",
            ref_lines=[{"value": 0.0, "label": "수축선 0%", "color": "#DC2626"}],
        ))
    else:
        monthly.append(_fallback_card("m2", "미국 M2 통화량", "M2 YoY", "중장기 글로벌 유동성 추세", "0% 하회 시 유동성 위축", freq="monthly"))

    ind = raw_fred.get("INDPRO")
    if ind:
        v, d = ind["latest"], ind["diff"]
        if v >= 1.5:
            st, sl, msg = "safe", "안정", "실물 제조·생산 확장 — 기업 실적 기반 탄탄"
        elif v <= -1.0:
            st, sl, msg = "danger", "경계", "실물 생산 위축 — 경기 민감주 실적 하향 주의"
        else:
            st, sl, msg = "watch", "관망", "실물 경기 저속 성장 — 업종별 실적 차별화 구간"
        monthly.append(_make_card(
            "indpro", "미국 산업생산 (YoY)", "INDPRO",
            f"{v:+.2f}%", _fmt_pt(d, "%p"), _dir_of(d, 0.01),
            st, sl, msg,
            "제조업·광업·전력 생산을 합산한 실물 경기 성적표입니다. 주가와 실물 경제의 괴리를 월 단위로 점검할 때 유용합니다.",
            "체크 포인트: 마이너스(-1% 이하) 장기화 시 경기 둔화 확인",
            ind["dates"], ind["series"], ind["as_of"],
            freq="monthly", unit_suffix="%", decimals=2, delta_mode="pt",
            ref_lines=[{"value": 0.0, "label": "기준 0%", "color": "#6B7280"}],
        ))
    else:
        monthly.append(_fallback_card("indpro", "미국 산업생산 (YoY)", "INDPRO", "실물 제조·전력 경기 성적표", "-1% 하회 지속 시 둔화", freq="monthly"))

    return _sort_by_risk(daily), _sort_by_risk(weekly), _sort_by_risk(monthly)


def _summarize_overall(daily_cards, is_weekend: bool = None):
    """한눈에 읽히는 3줄 정돈 브리핑 (핵심 변수 / 수급·유가·주말심리 / 오늘 대응)."""
    if is_weekend is None:
        is_weekend = _is_us_weekend()

    counts = {"safe": 0, "watch": 0, "warn": 0, "danger": 0}
    by_id = {}
    dangers = []
    warns = []

    for c in daily_cards:
        if not c.get("ok", True):
            continue
        by_id[c["id"]] = c
        st = c.get("status", "watch")
        if st in counts:
            counts[st] += 1
        if st == "danger":
            dangers.append(c)
        elif st == "warn":
            warns.append(c)

    def _tag(c):
        return f"{c['name']}({c['value']})"

    macro_press = [by_id[k] for k in ("us10y", "usdkrw", "dxy", "usdjpy", "wti") if k in by_id and by_id[k]["status"] in ("danger", "warn")]
    vol_press = [by_id[k] for k in ("vix", "move", "hy_oas", "btc_fng") if k in by_id and by_id[k]["status"] in ("danger", "warn")]
    wti_card = by_id.get("wti")
    fng_card = by_id.get("btc_fng")

    # 1줄: 핵심 변수
    if dangers:
        focus = ", ".join(_tag(c) for c in (dangers + warns)[:2])
        if wti_card and wti_card["status"] == "danger":
            p1_label, p1_tone = "유가·경계", "danger"
            p1_text = f"{focus} — 지정학·유가 급등과 거시 변동성 경보가 동시에 켜졌습니다."
        elif macro_press and vol_press:
            p1_label, p1_tone = "경계 신호", "danger"
            p1_text = f"{focus} — 금리·환율 부담과 공포 지표가 동시에 커졌습니다."
        elif macro_press:
            p1_label, p1_tone = "거시 압력", "danger"
            p1_text = f"{focus} — 금리·환율·유가 쪽에서 증시 상단을 누르고 있습니다."
        else:
            p1_label, p1_tone = "경계 신호", "danger"
            p1_text = f"{focus} — 단기 변동성·공포 확대 신호가 감지됩니다."
    elif warns:
        focus = ", ".join(_tag(c) for c in warns[:2])
        p1_label, p1_tone = "주의 변수", "warn"
        p1_text = f"{focus} 쪽 압력이 서서히 쌓이는 구간입니다."
    else:
        p1_label, p1_tone = "시장 날씨", "safe"
        if is_weekend:
            p1_text = "주말 휴장 구간(VIX·선물 금요일 종가 고정)이며 24시간 크립토 심리도 차분합니다."
        else:
            p1_text = "유가·금리·환율·변동성 지표가 전반적으로 차분하게 유지 중입니다."

    # 2줄: 수급 · 거래량 · 주말 심리
    vol_card = by_id.get("mkt_vol")
    kr_card = by_id.get("kr_foreign")
    sox_card = by_id.get("sox")

    flow_bits = []
    if is_weekend and fng_card:
        flow_bits.append(f"주말 VIX 휴장 · 비트코인 공포지수({fng_card['value']})")
    if wti_card and wti_card["status"] in ("danger", "warn"):
        flow_bits.append(f"WTI 유가({wti_card['value']} {wti_card['change']})")
    if vol_card and vol_card["series"]:
        vr = vol_card["series"][-1]
        if vr <= 62:
            flow_bits.append(f"거래량({vr:.0f}%) 반토막 한산장")
        elif vr <= 78:
            flow_bits.append(f"거래량({vr:.0f}%) 다소 한산")
        elif vr >= 135:
            flow_bits.append(f"거래량({vr:.0f}%) 활발")
    if kr_card:
        if kr_card["status"] in ("danger", "warn"):
            flow_bits.append(f"코스피 외국인({kr_card['value']}) 매도 우위")
        elif kr_card["status"] == "safe":
            flow_bits.append(f"코스피 외국인({kr_card['value']}) 유입")
    if sox_card and len(flow_bits) < 3:
        if sox_card["status"] == "safe":
            flow_bits.append(f"반도체(SOX {sox_card['change']}) 견조")
        elif sox_card["status"] in ("danger", "warn"):
            flow_bits.append(f"반도체(SOX {sox_card['change']}) 약세")

    if flow_bits:
        p2_text = " · ".join(flow_bits[:3]) + " 흐름입니다."
    else:
        p2_text = "거래량과 외국인 수급 모두 뚜렷한 쏠림 없이 중립권입니다."

    # 3줄: 오늘 대응 + 배지
    thin_vol = bool(vol_card and vol_card["series"] and vol_card["series"][-1] <= 65)
    if counts["danger"] >= 3:
        level, badge = "danger", "경계 모드"
        p3_text = "신규 진입은 아끼고 현금 비중과 기존 보유 종목 손절선 점검을 우선하세요."
    elif counts["danger"] >= 1 or counts["warn"] >= 4:
        level, badge = "warn", "주의 필요"
        if is_weekend:
            p3_text = "주말 지정학 이슈는 월요일 아침 선물(유가·나스닥·VIX) 개장 반응 확인 후 나눠서 대응하세요."
        elif thin_vol:
            p3_text = "거래량이 얇아 속임수 등락이 잦으니 추격 매수를 피하고 나눠서 대응하세요."
        else:
            p3_text = "서둘러 따라 사기보다 유가·환율과 외국인 수급 방향을 확인하며 천천히 분할 대응하세요."
    elif counts["warn"] >= 2:
        level, badge = "watch", "관망 구간"
        if is_weekend:
            p3_text = "주말 사이 돌발 뉴스는 비트코인 공포지수와 월요일 오전 유가 선물 개장가로 먼저 체크하세요."
        elif thin_vol:
            p3_text = "한산한 장세인 만큼 무리한 돌파 매매보다 지지선 확인 후 차분히 접근하세요."
        else:
            p3_text = "무리하게 비중을 늘리기보다 주도 섹터 눌림목 위주로 살펴보는 편이 유리합니다."
    else:
        level, badge = "safe", "안정 흐름"
        if is_weekend:
            p3_text = "주말 돌발 변수가 생기면 VIX 대신 비트코인 공포지수와 BTC 실시간 등락을 먼저 확인하세요."
        else:
            p3_text = "거시 변수 부담이 적은 날이니 평소 원칙과 종목 실적 흐름에 맞춰 대응하세요."

    points = [
        {"label": p1_label, "tone": p1_tone, "text": p1_text},
        {"label": "수급·심리", "tone": "neutral", "text": p2_text},
        {"label": "오늘 대응", "tone": "action", "text": p3_text},
    ]

    return {
        "level": level,
        "badge": badge,
        "summary": f"{p1_text} {p2_text} {p3_text}",
        "points": points,
        "counts": counts,
    }


def build_payload(force: bool = False):
    now_ts = time.time()
    if (not force) and _CACHE["data"] is not None and (now_ts - _CACHE["ts"] < CACHE_TTL_SEC):
        return _CACHE["data"]

    yahoo_specs = [
        ("^TNX", "1y", "1d"),
        ("^IRX", "1y", "1d"),
        ("KRW=X", "1y", "1d"),
        ("DX-Y.NYB", "1y", "1d"),
        ("JPY=X", "1y", "1d"),
        ("^SOX", "1y", "1d"),
        ("^RUT", "1y", "1d"),
        ("^IXIC", "1y", "1d"),
        ("HG=F", "1y", "1d"),
        ("GC=F", "1y", "1d"),
        ("^VIX", "1y", "1d"),
        ("^MOVE", "1y", "1d"),
        ("HYG", "1y", "1d"),
        ("EWY", "1y", "1d"),
        ("^KS11", "1y", "1d"),
        ("069500.KS", "1y", "1d"),
        ("NG=F", "1y", "1d"),
        ("REMX", "1y", "1d"),
        ("CL=F", "1y", "1d"),
        ("RSP", "1y", "1d"),
        ("SPY", "1y", "1d"),
        ("BTC-USD", "1y", "1d"),
    ]

    fred_specs = [
        ("FEDFUNDS", 2200, 60, False),
        ("CPIAUCSL", 2600, 60, True),
        ("UNRATE", 2200, 60, False),
        ("M2SL", 2600, 60, True),
        ("INDPRO", 2600, 60, True),
        ("BAMLH0A0HYM2", 550, 260, False),
        ("T10Y2Y", 550, 260, False),
    ]

    raw_yahoo = {}
    raw_fred = {}
    kr_flow = None
    btc_fng = None
    news = []

    ex = ThreadPoolExecutor(max_workers=26)
    try:
        futs = {}
        for sym, rng, itv in yahoo_specs:
            futs[ex.submit(fetch_yahoo_series, sym, rng, itv)] = ("yahoo", sym)
        for sid, days, mpts, yoy in fred_specs:
            futs[ex.submit(fetch_fred_series, sid, days, mpts, yoy)] = ("fred", sid)
        futs[ex.submit(fetch_kospi_foreign_flow)] = ("kr_flow", "kospi")
        futs[ex.submit(fetch_btc_fear_greed, 180)] = ("btc_fng", "fng")
        futs[ex.submit(fetch_morning_news_top3)] = ("news", "top3")

        try:
            for fut in as_completed(futs, timeout=7.5):
                kind, key = futs[fut]
                try:
                    res = fut.result(timeout=0.1)
                    if kind == "yahoo":
                        raw_yahoo[key] = res
                    elif kind == "fred":
                        raw_fred[key] = res
                    elif kind == "kr_flow":
                        kr_flow = res
                    elif kind == "btc_fng":
                        btc_fng = res
                    elif kind == "news":
                        news = res
                except Exception:
                    pass
        except TimeoutError:
            pass
    finally:
        ex.shutdown(wait=False, cancel_futures=True)

    weekend_flag = _is_us_weekend()
    daily, weekly, monthly = _build_all_indicators(
        raw_yahoo, raw_fred, kr_flow=kr_flow, btc_fng=btc_fng, is_weekend=weekend_flag
    )
    overall = _summarize_overall(daily, is_weekend=weekend_flag)

    payload = {
        "mode": "live",
        "stale": False,
        "is_weekend": weekend_flag,
        "updated_at": datetime.now(KST).strftime("%Y.%m.%d %H:%M KST"),
        "overall": overall,
        "news": news,
        "tabs": {
            "daily": daily,
            "weekly": weekly,
            "monthly": monthly,
        },
    }

    _CACHE["ts"] = now_ts
    _CACHE["data"] = payload
    _save_disk_cache(payload, now_ts)
    return payload
