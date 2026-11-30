#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
투자 에이전트 데이터 자동 수집 & HTML 대시보드 갱신 스크립트 (update_data.py)

국내 주식 3단계 전 종목 스캔 아키텍처:
  [1단계] 네이버 금융 시가총액(코스피 sosok=0 / 코스닥 sosok=1) 마지막 페이지까지 전 종목(~2,500개) 수집
          -> 스팩(SPAC), ETF/ETN, 관리종목, 거래정지, 일 거래대금 10억 원 미만 제외
          -> 유망 후보군 약 400~600개 추출
  [2단계] 후보군 전체에 대해 ThreadPoolExecutor(max_workers=5) + 요청 간 0.05초 딜레이 적용
          -> 일·주·월봉 캔들 수집 및 EMA 8종 / 일목균형표 / 볼린저밴드 / 큰 파동 추세선 분석
          -> 장기(주봉·재무) 및 스윙(일봉·돌파) 조건식 + 추세선 돌파/이탈 판별
  [3단계] 최종 포착 종목에 대해서만 상세 재무제표(최근 3개년+최근 분기)와
          구글 뉴스(상승 호재 / 하락 악재·리스크) 수집 -> 속도와 안정성 확보

사용 예시:
  python update_data.py                  # 국내 주식 + 업비트 + 시장지표 + 구글 뉴스 전체 갱신
  python update_data.py --krx-only       # 국내 주식(매일 20:05)만 갱신 (기존 업비트 데이터 유지)
  python update_data.py --upbit-only     # 업비트(매일 09:05)만 갱신 (기존 국내 주식 데이터 유지)
  python update_data.py --morning-news   # 오전 8시 밤사이 핵심 뉴스 요약 갱신

필수 패키지:
  pip install requests beautifulsoup4
"""

from __future__ import annotations

import argparse
import ast
import concurrent.futures
import json
import math
import re
import sys
import threading
import time
import urllib.parse
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

try:
    import requests
except ImportError as exc:
    print(
        "[오류] 필수 패키지(requests)가 설치되어 있지 않습니다. 아래 명령어로 설치해 주세요:\n"
        "  pip install -r requirements.txt",
        file=sys.stderr,
    )
    raise SystemExit(1) from exc

try:
    from bs4 import BeautifulSoup
except ImportError:
    BeautifulSoup = None  # bs4 미설치 로컬 환경에서는 네이버 공식 JSON API / 정규식 파서 자동 사용

try:
    import lxml  # noqa: F401
    BS_PARSER = "lxml"
except ImportError:
    BS_PARSER = "html.parser"

KST = timezone(timedelta(hours=9))


def now_kst() -> datetime:
    return datetime.now(KST)


# =============================================================================
# 0. 전역 설정 및 상수
# =============================================================================
BASE_DIR = Path(__file__).resolve().parent
DEFAULT_HTML_PATH = BASE_DIR / "index.html"
MIRROR_HTML_PATH = BASE_DIR / "investment_agent_dashboard.html"
HISTORY_PATH = BASE_DIR / "state.json"

DEFAULT_MAX_WORKERS = 5
DEFAULT_REQUEST_DELAY = 0.05            # 요청 간 딜레이 (초)
MIN_DAILY_TRADING_VALUE = 1_000_000_000 # 1차 필터: 일 거래대금 10억 원 미만 제외

KRX_DAILY_COUNT = 2500                  # 국내 주식 최근 10년치(약 2,500거래일)
UPBIT_DAILY_MAX_COUNT = 3500            # 업비트 코인 최대 10년치(최대 3,500일봉)
MAX_HTML_BYTES = 4_850_000              # index.html 최대 허용 용량 (5MB 미만 보장)

TRENDLINE_WINDOWS = {
    "daily": 250,
    "weekly": 52,
    "monthly": 36,
}

EMA_PERIODS = (5, 15, 33, 56, 112, 224, 448, 896)

HTTP_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/128.0.0.0 Safari/537.36"
    ),
    "Referer": "https://finance.naver.com/",
    "Accept-Language": "ko-KR,ko;q=0.9,en-US;q=0.8,en;q=0.7",
}

# 스팩 / ETF / ETN / 리츠 등 제외 패턴
ETF_BRAND_PREFIXES = (
    "KODEX", "TIGER", "KBSTAR", "RISE", "ACE", "SOL", "HANARO", "KOSEF",
    "PLUS", "ARIRANG", "TIMEFOLIO", "WOORI", "WON", "KIWOOM", "KOACT",
    "FOCUS", "TREX", "SMART", "KTOP", "MIGHTY", "HK ", "QV ", "TRUE ",
    "N2 ", "하나 ", "신한 ", "삼성 ", "메리츠 ", "대신 ", "미래에셋 ", "한국투자 ",
    "KB ", "NH ", "한투 ", "키움 ",
)
EXCLUDED_NAME_REGEX = re.compile(
    r"(스팩|SPAC|ETN|ETF|인버스|레버리지|선물|국고채|미국채|회사채|머니마켓|CD금리|KOFR|액티브|합성|리츠|인프라|맥쿼리인프라)",
    re.IGNORECASE,
)

BULLISH_KEYWORDS = (
    "수주", "계약", "공급", "호실적", "흑자", "상승", "돌파", "신고가", "급등", "강세",
    "최대", "성장", "확대", "기대", "상향", "승인", "허가", "매수", "순유입", "반등",
    "출시", "협업", "파트너십", "증액", "인수", "자사주", "배당", "모멘텀", "랠리",
)
BEARISH_KEYWORDS = (
    "하락", "급락", "약세", "적자", "우려", "리스크", "부담", "감소", "둔화", "이탈",
    "매도", "청산", "하향", "규제", "소송", "유상증자", "전환사채", "오버행", "언락",
    "지연", "철회", "손실", "차익실현", "악재", "경고", "충격", "위축", "축소",
)

# 스레드 로컬 requests.Session + 전역 최소 딜레이 보조
_thread_local = threading.local()


def get_session() -> requests.Session:
    sess = getattr(_thread_local, "session", None)
    if sess is None:
        sess = requests.Session()
        sess.headers.update(HTTP_HEADERS)
        _thread_local.session = sess
    return sess


def safe_get(
    url: str,
    params: Optional[Dict[str, Any]] = None,
    timeout: float = 10.0,
    retries: int = 3,
    delay: float = 0.0,
) -> Optional[requests.Response]:
    sess = get_session()
    for attempt in range(retries + 1):
        try:
            if delay > 0:
                time.sleep(delay)
            resp = sess.get(url, params=params, timeout=timeout)
            if resp.status_code == 200:
                return resp
            if resp.status_code in (429, 500, 502, 503, 504) and attempt < retries:
                time.sleep(0.45 * (attempt + 1))
                continue
        except requests.RequestException:
            if attempt < retries:
                time.sleep(0.3 * (attempt + 1))
    return None


def parse_number(text: str) -> Optional[float]:
    if text is None:
        return None
    cleaned = re.sub(r"[^\d.\-+]", "", str(text).replace(",", ""))
    if not cleaned or cleaned in ("-", "+", ".", "-.", "+."):
        return None
    try:
        return float(cleaned)
    except ValueError:
        return None


def fmt_market_cap_kr(eok_won: float) -> str:
    """시가총액(억 원 단위) -> '17조 200억' 또는 '9,850억' 포맷"""
    val = int(round(eok_won))
    if val >= 10_000:
        jo = val // 10_000
        rem = val % 10_000
        return f"{jo:,}조 {rem:,}억" if rem > 0 else f"{jo:,}조"
    return f"{val:,}억"


# =============================================================================
# 1. [1단계] 코스피·코스닥 전 종목(~2,500개) 수집 및 1차 필터(~400~600개)
# =============================================================================
def fetch_excluded_krx_codes() -> Set[str]:
    """네이버 금융 관리종목 및 거래정지 종목 코드 수집"""
    excluded: Set[str] = set()
    urls = [
        "https://finance.naver.com/sise/management.naver",
        "https://finance.naver.com/sise/trading_halt.naver",
    ]
    for url in urls:
        resp = safe_get(url, delay=DEFAULT_REQUEST_DELAY)
        if not resp:
            continue
        html = resp.content.decode("cp949", errors="ignore")
        for m in re.finditer(r"/item/main\.naver\?code=(\d{6})", html):
            excluded.add(m.group(1))
    print(f"[1단계] 관리종목·거래정지 제외 코드 {len(excluded)}개 확인")
    return excluded


def is_excluded_instrument(name: str, code: str, excluded_codes: Set[str]) -> bool:
    if code in excluded_codes:
        return True
    upper_name = name.strip().upper()
    if not upper_name:
        return True
    # ETF/ETN 운용사 접두어 확인 (단, '삼성전자', '하나금융지주' 등은 공백 뒤 체크로 보호)
    for pref in ETF_BRAND_PREFIXES:
        if upper_name.startswith(pref):
            return True
    if EXCLUDED_NAME_REGEX.search(name):
        return True
    # 우선주(끝자리 0이 아닌 보통주 외 종목 일부는 유지/제외 선택 가능; 스팩/ETN은 위에서 제거)
    return False


def _parse_market_sum_page(html: str, market_label: str) -> Tuple[List[Dict[str, Any]], int]:
    """sise_market_sum.naver 1페이지 파싱 -> (종목 리스트, 마지막 페이지 번호)"""
    if BeautifulSoup is None:
        return [], 1
    soup = BeautifulSoup(html, BS_PARSER)
    last_page = 1
    pg_rr = soup.select_one("td.pgRR a")
    if pg_rr and pg_rr.get("href"):
        m = re.search(r"page=(\d+)", pg_rr["href"])
        if m:
            last_page = int(m.group(1))

    rows_out: List[Dict[str, Any]] = []
    table = soup.select_one("table.type_2")
    if not table:
        return rows_out, last_page

    for tr in table.select("tr"):
        tds = tr.select("td")
        if len(tds) < 10:
            continue
        link = tds[1].select_one("a[href*='code=']")
        if not link:
            continue
        m_code = re.search(r"code=(\d{6})", link.get("href", ""))
        if not m_code:
            continue

        code = m_code.group(1)
        name = link.get_text(strip=True)
        price = parse_number(tds[2].get_text(strip=True)) or 0.0
        raw_chg = parse_number(tds[3].get_text(strip=True)) or 0.0
        chg_pct = parse_number(tds[4].get_text(strip=True)) or 0.0
        # 전일비 부호 보정 (등락률 기준)
        change_amt = -abs(raw_chg) if chg_pct < 0 else abs(raw_chg)
        market_cap_eok = parse_number(tds[6].get_text(strip=True)) or 0.0  # 네이버 시가총액 단위: 억 원
        volume = int(parse_number(tds[9].get_text(strip=True)) or 0)
        trading_value = int(price * volume)

        # 행 내부 관리/정지 뱃지 감지
        row_html = str(tds[1])
        is_flagged = ("관리" in row_html) or ("정지" in row_html) or ("ico_adm" in row_html)

        rows_out.append({
            "code": code,
            "name": name,
            "marketLabel": market_label,
            "price": int(round(price)),
            "changeAmt": int(round(change_amt)),
            "changePct": round(chg_pct, 2),
            "marketCapEok": market_cap_eok,
            "volume": volume,
            "tradingValue": trading_value,
            "isFlagged": is_flagged,
        })
    return rows_out, last_page


def fetch_krx_universe_mobile_api(excluded_codes: Set[str]) -> List[Dict[str, Any]]:
    """해외 IP(GitHub Actions) 등 sise_market_sum 차단 시 네이버 모바일 공식 JSON API 폴백"""
    all_stocks: List[Dict[str, Any]] = []
    seen_codes: Set[str] = set()
    headers = {
        "User-Agent": HTTP_HEADERS["User-Agent"],
        "Referer": "https://m.stock.naver.com/",
        "Accept": "application/json",
    }
    sess = get_session()
    for market in ("KOSPI", "KOSDAQ"):
        page = 1
        while True:
            url = f"https://m.stock.naver.com/api/stocks/marketValue/{market}"
            try:
                time.sleep(DEFAULT_REQUEST_DELAY)
                resp = sess.get(url, params={"page": page, "pageSize": 100}, headers=headers, timeout=10.0)
                if resp.status_code != 200:
                    break
                data = resp.json()
            except Exception:
                break
            stocks = data.get("stocks") or []
            if not stocks:
                break
            for item in stocks:
                code = str(item.get("itemCode", "")).strip()
                if not re.fullmatch(r"\d{6}", code) or code in seen_codes:
                    continue
                seen_codes.add(code)
                name = str(item.get("stockName", "")).strip()
                price = parse_number(item.get("closePrice")) or 0.0
                chg_raw = parse_number(item.get("compareToPreviousClosePrice")) or 0.0
                chg_pct = parse_number(item.get("fluctuationsRatio")) or 0.0
                chg_amt = -abs(chg_raw) if chg_pct < 0 else abs(chg_raw)
                mcap_eok = parse_number(item.get("marketValue")) or 0.0
                vol = int(parse_number(item.get("accumulatedTradingVolume")) or 0)
                val_raw = parse_number(item.get("accumulatedTradingValue"))
                # 네이버 모바일 API accumulatedTradingValue 단위는 백만 원
                trading_val = int(val_raw * 1_000_000) if val_raw is not None else int(price * vol)
                end_type = str(item.get("stockEndType", "")).lower()
                is_flagged = end_type not in ("stock", "") or bool(item.get("managementYn") == "Y")
                all_stocks.append({
                    "code": code,
                    "name": name,
                    "marketLabel": market,
                    "price": int(round(price)),
                    "changeAmt": int(round(chg_amt)),
                    "changePct": round(chg_pct, 2),
                    "marketCapEok": mcap_eok,
                    "volume": vol,
                    "tradingValue": trading_val,
                    "isFlagged": is_flagged,
                })
            total_cnt = int(data.get("totalCount") or 0)
            if page * 100 >= total_cnt or page >= 30:
                break
            page += 1
    return all_stocks


def fetch_krx_universe_and_filter(
    min_trading_value: int = MIN_DAILY_TRADING_VALUE,
) -> List[Dict[str, Any]]:
    """
    [1단계] 코스피(sosok=0) + 코스닥(sosok=1) 마지막 페이지까지 전 종목 수집 후 1차 필터링
           (해외 IP 등에서 HTML 페이지 차단 시 네이버 모바일 공식 JSON API 자동 사용)
    """
    excluded_codes = fetch_excluded_krx_codes()
    all_stocks: List[Dict[str, Any]] = []
    seen_codes: Set[str] = set()

    for sosok, label in ((0, "KOSPI"), (1, "KOSDAQ")):
        first_url = f"https://finance.naver.com/sise/sise_market_sum.naver?sosok={sosok}&page=1"
        resp = safe_get(first_url, delay=DEFAULT_REQUEST_DELAY)
        if not resp:
            print(f"[경고] {label} 1페이지 수집 실패")
            continue

        html = resp.content.decode("cp949", errors="ignore")
        page_rows, last_page = _parse_market_sum_page(html, label)
        for r in page_rows:
            if r["code"] not in seen_codes:
                seen_codes.add(r["code"])
                all_stocks.append(r)

        print(f"[1단계] {label} 총 {last_page}페이지 순회 시작...")
        for page in range(2, last_page + 1):
            url = f"https://finance.naver.com/sise/sise_market_sum.naver?sosok={sosok}&page={page}"
            r_pg = safe_get(url, delay=DEFAULT_REQUEST_DELAY)
            if not r_pg:
                continue
            pg_html = r_pg.content.decode("cp949", errors="ignore")
            rows, _ = _parse_market_sum_page(pg_html, label)
            if not rows:
                break
            for r in rows:
                if r["code"] not in seen_codes:
                    seen_codes.add(r["code"])
                    all_stocks.append(r)

    if len(all_stocks) < 100:
        print("[1단계] HTML 시가총액 페이지 응답 부족 -> 네이버 모바일 공식 JSON API로 전 종목 수집 전환")
        all_stocks = fetch_krx_universe_mobile_api(excluded_codes)

    print(f"[1단계] 코스피·코스닥 전 종목 수집 완료: 총 {len(all_stocks):,}개")

    # 1차 필터: 스팩/ETF/ETN/관리/거래정지 및 일 거래대금 10억 원 미만 초소외주 제외
    candidates: List[Dict[str, Any]] = []
    for s in all_stocks:
        if s["isFlagged"]:
            continue
        if s["price"] <= 0 or s["volume"] <= 0:
            continue
        if s["tradingValue"] < min_trading_value:
            continue
        if is_excluded_instrument(s["name"], s["code"], excluded_codes):
            continue
        candidates.append(s)

    # 거래대금 상위 순 정렬 (로그 가독성 및 안정성)
    candidates.sort(key=lambda x: x["tradingValue"], reverse=True)
    print(
        f"[1단계] 1차 필터 완료 (일 거래대금 ≥ {min_trading_value // 100_000_000:,}억 원, "
        f"스팩·ETF/ETN·관리·정지 제외): 후보군 {len(candidates):,}개 추출"
    )
    return candidates


# =============================================================================
# 2. 기술적 지표 (EMA 8종, 일목균형표, 볼린저밴드 20/2) & 큰 파동 추세선 작도
# =============================================================================
def calc_ema_series(closes: List[float], period: int) -> List[float]:
    n = len(closes)
    if n == 0:
        return []
    alpha = 2.0 / (period + 1.0)
    out = [0.0] * n
    out[0] = closes[0]
    for i in range(1, n):
        out[i] = closes[i] * alpha + out[i - 1] * (1.0 - alpha)
    return out


def calc_sma_last(values: List[float], period: int, offset: int = 0) -> Optional[float]:
    end = len(values) - 1 - offset
    if end < 0:
        return None
    start = max(0, end - period + 1)
    seg = values[start : end + 1]
    if not seg:
        return None
    return sum(seg) / len(seg)


def _round_price(v: float) -> Any:
    if v >= 100:
        return int(round(v))
    if v >= 1:
        return round(v, 2)
    return round(v, 4)


def _round_volume(v: float) -> Any:
    if v >= 10:
        return int(round(v))
    return round(v, 2)


def to_compact_candles(raw_candles: List[Dict[str, Any]]) -> List[List[Any]]:
    """
    HTML 용량 최적화: 캔들 객체를 압축 배열 ["YYYY-MM-DD", o, h, l, c, v] 형태로 변환
    (EMA / 일목균형표 / 볼린저밴드 지표는 브라우저 JS에서 종목 클릭 시 즉시 계산)
    """
    return [
        [
            c["t"],
            _round_price(float(c["o"])),
            _round_price(float(c["h"])),
            _round_price(float(c["l"])),
            _round_price(float(c["c"])),
            _round_volume(float(c["v"])),
        ]
        for c in raw_candles
    ]


def resample_daily_ohlcv(daily_candles: List[Dict[str, Any]], target_tf: str) -> List[Dict[str, Any]]:
    """
    일봉 배열 -> 주봉(ISO 주차) 또는 월봉(YYYY-MM) 리샘플링
    (프론트엔드 index.html의 resampleDailyCandles()와 100% 동일한 버킷 규칙 사용)
    """
    if target_tf == "daily" or not daily_candles:
        return daily_candles

    buckets: List[Dict[str, Any]] = []
    cur_key: Optional[Any] = None
    cur_bar: Optional[Dict[str, Any]] = None

    for c in daily_candles:
        t_str = c["t"]
        if target_tf == "monthly":
            key: Any = t_str[:7]
        else:
            iso = datetime.strptime(t_str, "%Y-%m-%d").isocalendar()
            key = (iso[0], iso[1])

        if key != cur_key:
            if cur_bar is not None:
                buckets.append(cur_bar)
            cur_key = key
            cur_bar = {
                "t": t_str,
                "o": float(c["o"]),
                "h": float(c["h"]),
                "l": float(c["l"]),
                "c": float(c["c"]),
                "v": float(c["v"]),
            }
        else:
            assert cur_bar is not None
            cur_bar["t"] = t_str
            if float(c["h"]) > cur_bar["h"]:
                cur_bar["h"] = float(c["h"])
            if float(c["l"]) < cur_bar["l"]:
                cur_bar["l"] = float(c["l"])
            cur_bar["c"] = float(c["c"])
            cur_bar["v"] += float(c["v"])

    if cur_bar is not None:
        buckets.append(cur_bar)
    return buckets


def compute_last_swing_indicators(raw_candles: List[Dict[str, Any]]) -> Dict[str, float]:
    """
    스윙 조건 판별(E: 선행스팬2, J: 볼린저밴드(20,2) 상한선)을 위해
    마지막 봉의 일목 선행스팬2와 BB 상한선만 초고속으로 계산 (HTML에는 저장하지 않음)
    """
    n = len(raw_candles)
    if n == 0:
        return {"senkouB": 0.0, "bbUpper": 0.0}

    last_idx = n - 1
    shift = max(0, last_idx - 26)
    s52 = max(0, shift - 51)
    seg52 = raw_candles[s52 : shift + 1]
    senkou_b = (max(float(c["h"]) for c in seg52) + min(float(c["l"]) for c in seg52)) / 2.0

    s20 = max(0, last_idx - 19)
    closes20 = [float(c["c"]) for c in raw_candles[s20 : last_idx + 1]]
    mean20 = sum(closes20) / len(closes20)
    var20 = sum((x - mean20) ** 2 for x in closes20) / len(closes20)
    bb_upper = mean20 + 2.0 * math.sqrt(var20)

    return {"senkouB": senkou_b, "bbUpper": bb_upper}


def detect_large_wave_trendlines(
    candles: List[Dict[str, Any]],
    index_offset: int = 0,
) -> Tuple[List[Dict[str, Any]], str]:
    """
    가능한 큰 파동 기준으로 평행 채널 / 수평 평행 박스권 + 내부 삼각 수렴 패턴을 동시 작도하고
    현재 종가 기준 'breakout_up' 또는 'breakout_down' 판별
    (index_offset을 적용해 전체 10년치 배열의 정확한 인덱스에 매핑)
    """
    n = len(candles)
    if n < 12:
        return [], "breakout_up"

    def _r(v: float) -> Any:
        return _round_price(v)

    q1_end = max(2, int(n * 0.42))
    q2_start = max(q1_end + 1, int(n * 0.48))
    q2_end = max(q2_start + 1, n - 3)

    hi1 = max(range(1, q1_end), key=lambda k: candles[k]["h"])
    lo1 = min(range(1, q1_end), key=lambda k: candles[k]["l"])
    hi2 = max(range(q2_start, q2_end), key=lambda k: candles[k]["h"])
    lo2 = min(range(q2_start, q2_end), key=lambda k: candles[k]["l"])

    all_hi = max(c["h"] for c in candles)
    all_lo = min(c["l"] for c in candles)
    span = max(all_hi - all_lo, candles[-1]["c"] * 0.04, 1.0)
    last_close = float(candles[-1]["c"])

    x_start = min(hi1, lo1)
    x_end = n - 1
    patterns: List[Dict[str, Any]] = []

    # 1) 대파동 평행 채널 또는 수평 평행 박스권
    base_slope = (candles[lo2]["l"] - candles[lo1]["l"]) / max(1, (lo2 - lo1))
    slope_ratio = abs(base_slope * (x_end - x_start)) / span

    if slope_ratio < 0.12:
        # 횡보 구간 -> 수평 평행 박스권
        top_y = max(c["h"] for c in candles[x_start : n - 2])
        bot_y = min(c["l"] for c in candles[x_start : n - 2])
        patterns.append({
            "type": "parallel_horizontal",
            "label": "대파동 수평 평행 박스권",
            "upper": {"x1": index_offset + x_start, "y1": _r(top_y), "x2": index_offset + x_end, "y2": _r(top_y)},
            "lower": {"x1": index_offset + x_start, "y1": _r(bot_y), "x2": index_offset + x_end, "y2": _r(bot_y)},
        })
        macro_res_now = top_y
        macro_sup_now = bot_y
    else:
        max_slope = (span * 0.48) / max(1, (x_end - x_start))
        base_slope = max(-max_slope, min(max_slope, base_slope))
        max_diff = -1e18
        min_diff = 1e18
        for k in range(x_start, max(x_start + 1, n - 3)):
            proj = base_slope * (k - x_start)
            max_diff = max(max_diff, candles[k]["h"] - proj)
            min_diff = min(min_diff, candles[k]["l"] - proj)
        u1 = max_diff
        u2 = max_diff + base_slope * (x_end - x_start)
        l1 = min_diff
        l2 = min_diff + base_slope * (x_end - x_start)
        ch_dir = "상승 평행 채널" if base_slope >= 0 else "하락 평행 채널"
        patterns.append({
            "type": "parallel_channel",
            "label": f"대파동 {ch_dir}",
            "upper": {"x1": index_offset + x_start, "y1": _r(u1), "x2": index_offset + x_end, "y2": _r(u2)},
            "lower": {"x1": index_offset + x_start, "y1": _r(l1), "x2": index_offset + x_end, "y2": _r(l2)},
        })
        macro_res_now = u2
        macro_sup_now = l2

    # 2) 내부 삼각 수렴 패턴 (중복 표시)
    tri_start = max(1, int(n * 0.34))
    tri_mid = max(tri_start + 2, int(n * 0.66))
    t_hi1 = max(range(tri_start, tri_mid), key=lambda k: candles[k]["h"])
    t_lo1 = min(range(tri_start, tri_mid), key=lambda k: candles[k]["l"])

    sub_end = max(tri_mid + 1, n - 2)
    t_hi2 = max(range(tri_mid, sub_end), key=lambda k: candles[k]["h"])
    t_lo2 = min(range(tri_mid, sub_end), key=lambda k: candles[k]["l"])

    u_slope = (candles[t_hi2]["h"] - candles[t_hi1]["h"]) / max(1, (t_hi2 - t_hi1))
    l_slope = (candles[t_lo2]["l"] - candles[t_lo1]["l"]) / max(1, (t_lo2 - t_lo1))
    tri_u_end = candles[t_hi1]["h"] + u_slope * (x_end - t_hi1)
    tri_l_end = candles[t_lo1]["l"] + l_slope * (x_end - t_lo1)

    # 수렴 형태가 성립할 때만 삼각 수렴 추가 (상단이 하단보다 높게 유지)
    if tri_u_end > tri_l_end:
        is_up_break = last_close >= tri_u_end * 0.992
        is_dn_break = last_close <= tri_l_end * 1.008
        tri_label = "삼각 수렴 상향 돌파" if is_up_break else ("삼각 수렴 하향 이탈" if is_dn_break else "내부 삼각 수렴")
        patterns.append({
            "type": "triangle",
            "label": tri_label,
            "upper": {"x1": index_offset + t_hi1, "y1": _r(candles[t_hi1]["h"]), "x2": index_offset + x_end, "y2": _r(tri_u_end)},
            "lower": {"x1": index_offset + t_lo1, "y1": _r(candles[t_lo1]["l"]), "x2": index_offset + x_end, "y2": _r(tri_l_end)},
        })

    # 최종 돌파/이탈 방향 판별 (삼각 수렴 상단 돌파 또는 대파동 중심 상단 돌파)
    mid_level = (macro_res_now + macro_sup_now) / 2.0
    if last_close >= min(macro_res_now * 0.985, tri_u_end * 0.992) or (
        last_close > mid_level and last_close >= candles[-2]["c"]
    ):
        trend_signal = "breakout_up"
    else:
        trend_signal = "breakout_down"

    return patterns, trend_signal


def detect_recent_trendlines(full_candles: List[Dict[str, Any]], window_size: int) -> Tuple[List[Dict[str, Any]], str]:
    """전체 10년치 캔들 중 최근 window_size봉을 기준으로 큰 파동 추세선을 작도하고 전체 인덱스로 오프셋"""
    n = len(full_candles)
    if n < 12:
        return [], "breakout_up"
    offset = max(0, n - window_size)
    return detect_large_wave_trendlines(full_candles[offset:], index_offset=offset)


# =============================================================================
# 3. [2단계] 후보군 400~600개 차트 전수 수집 및 장기/스윙 조건 판별
# =============================================================================
def fetch_naver_daily_10y(
    code: str,
    count: int = KRX_DAILY_COUNT,
    delay: float = DEFAULT_REQUEST_DELAY,
) -> List[Dict[str, Any]]:
    """
    네이버 금융 fchart sise.nhn에서 최근 10년치(약 2,500거래일) 일봉 OHLCV 수집
    URL: https://fchart.stock.naver.com/sise.nhn?symbol={code}&timeframe=day&count=2500&requestType=0
    """
    url = "https://fchart.stock.naver.com/sise.nhn"
    params = {
        "symbol": code,
        "timeframe": "day",
        "count": str(count),
        "requestType": "0",
    }
    resp = safe_get(url, params=params, timeout=12.0, retries=2, delay=delay)
    if not resp:
        return fetch_naver_candles(code, "day", lookback_days=3700, delay=delay)

    candles: List[Dict[str, Any]] = []
    parsed_xml = False
    try:
        root = ET.fromstring(resp.content)
        for item in root.iter("item"):
            raw = item.attrib.get("data", "")
            parts = raw.split("|")
            if len(parts) < 6:
                continue
            dt_str = parts[0].strip()
            if len(dt_str) != 8 or not dt_str.isdigit():
                continue
            o, h, l, c, v = float(parts[1]), float(parts[2]), float(parts[3]), float(parts[4]), float(parts[5])
            if c <= 0 or h <= 0 or l <= 0:
                continue
            candles.append({
                "t": f"{dt_str[:4]}-{dt_str[4:6]}-{dt_str[6:8]}",
                "o": o,
                "h": h,
                "l": l,
                "c": c,
                "v": v,
            })
        parsed_xml = True
    except (ET.ParseError, ValueError):
        parsed_xml = False

    if not parsed_xml or not candles:
        text = resp.content.decode("euc-kr", errors="ignore")
        candles = []
        for m in re.finditer(r'data="(\d{8})\|([^|]+)\|([^|]+)\|([^|]+)\|([^|]+)\|([^"]+)"', text):
            dt_str = m.group(1)
            try:
                o, h, l, c, v = (
                    float(m.group(2)),
                    float(m.group(3)),
                    float(m.group(4)),
                    float(m.group(5)),
                    float(m.group(6)),
                )
            except ValueError:
                continue
            if c <= 0 or h <= 0 or l <= 0:
                continue
            candles.append({
                "t": f"{dt_str[:4]}-{dt_str[4:6]}-{dt_str[6:8]}",
                "o": o,
                "h": h,
                "l": l,
                "c": c,
                "v": v,
            })

    if not candles:
        return fetch_naver_candles(code, "day", lookback_days=3700, delay=delay)
    return candles


def fetch_naver_candles(
    code: str,
    timeframe: str = "day",
    lookback_days: int = 3700,
    delay: float = DEFAULT_REQUEST_DELAY,
) -> List[Dict[str, Any]]:
    """폴백용 네이버 금융 fchart siseJson.naver 일/주/월봉 OHLCV 수집"""
    end_dt = datetime.now()
    start_dt = end_dt - timedelta(days=lookback_days)
    url = "https://fchart.stock.naver.com/siseJson.naver"
    params = {
        "symbol": code,
        "requestType": "1",
        "startTime": start_dt.strftime("%Y%m%d"),
        "endTime": end_dt.strftime("%Y%m%d"),
        "timeframe": timeframe,
    }
    resp = safe_get(url, params=params, timeout=10.0, retries=2, delay=delay)
    if not resp:
        return []

    text = resp.text.strip()
    try:
        rows = ast.literal_eval(text)
    except (SyntaxError, ValueError):
        return []

    candles: List[Dict[str, Any]] = []
    for row in rows[1:]:
        if not isinstance(row, (list, tuple)) or len(row) < 6:
            continue
        dt_str = str(row[0]).strip()
        if len(dt_str) != 8 or not dt_str.isdigit():
            continue
        o, h, l, c, v = float(row[1]), float(row[2]), float(row[3]), float(row[4]), int(row[5])
        if c <= 0 or h <= 0 or l <= 0:
            continue
        candles.append({
            "t": f"{dt_str[:4]}-{dt_str[4:6]}-{dt_str[6:8]}",
            "o": o,
            "h": h,
            "l": l,
            "c": c,
            "v": v,
        })
    return candles


def evaluate_krx_long_stage2(
    stock: Dict[str, Any],
    daily_raw: List[Dict[str, Any]],
    weekly_raw: List[Dict[str, Any]],
    weekly_signal: str,
) -> Optional[Dict[str, Any]]:
    """
    국내 주식 [장기] 전략 2단계(차트·시총·거래대금) 조건 판별:
      (A or B or C) and (E or F or G) and H and I and J  (M·N 재무 조건은 3단계에서 최종 검증)
    """
    if len(weekly_raw) < 60 or len(daily_raw) < 25:
        return None

    w_closes = [c["c"] for c in weekly_raw]
    last_w_close = w_closes[-1]

    w_ma112 = calc_sma_last(w_closes, 112)
    w_ma224 = calc_sma_last(w_closes, 224)
    w_ma448 = calc_sma_last(w_closes, 448)

    cond_a = bool(w_ma112 and last_w_close > w_ma112)
    cond_b = bool(w_ma224 and last_w_close > w_ma224)
    cond_c = bool(w_ma448 and last_w_close > w_ma448)

    disp112 = (last_w_close / w_ma112 * 100.0) if w_ma112 else 0.0
    disp224 = (last_w_close / w_ma224 * 100.0) if w_ma224 else 0.0
    disp448 = (last_w_close / w_ma448 * 100.0) if w_ma448 else 0.0

    cond_e = 90.0 <= disp112 <= 110.0
    cond_f = 90.0 <= disp224 <= 110.0
    cond_g = 90.0 <= disp448 <= 110.0

    # H: 시가총액 1,000억 원(100십억 원) 이상
    mcap_eok = stock["marketCapEok"]
    cond_h = mcap_eok >= 1000.0

    # I: 20일 평균거래대금 2,000백만 원(20억) ~ 10,000백만 원(100억) (금일 포함)
    recent20 = daily_raw[-20:]
    avg20_val_million = (sum(c["c"] * c["v"] for c in recent20) / len(recent20)) / 1_000_000.0
    cond_i = 2000.0 <= avg20_val_million <= 10000.0

    # J: 52주 최저가 대비 0% ~ 50%
    recent52w = weekly_raw[-52:]
    low_52w = min(c["l"] for c in recent52w)
    from_52w_low_pct = ((last_w_close - low_52w) / low_52w * 100.0) if low_52w > 0 else 999.0
    cond_j = 0.0 <= from_52w_low_pct <= 50.0

    passed_stage2 = (cond_a or cond_b or cond_c) and (cond_e or cond_f or cond_g) and cond_h and cond_i and cond_j
    if not passed_stage2:
        return None

    checks = [
        {"key": "A", "pass": cond_a, "measured": f"112주 이평 대비 {disp112 - 100:+.1f}%"},
        {"key": "B", "pass": cond_b, "measured": f"224주 이평 대비 {disp224 - 100:+.1f}%"},
        {"key": "C", "pass": cond_c, "measured": f"448주 이평 대비 {disp448 - 100:+.1f}%"},
        {"key": "E", "pass": cond_e, "measured": f"112주 이격도 {disp112:.1f}% (90~110%)"},
        {"key": "F", "pass": cond_f, "measured": f"224주 이격도 {disp224:.1f}% (90~110%)"},
        {"key": "G", "pass": cond_g, "measured": f"448주 이격도 {disp448:.1f}% (90~110%)"},
        {"key": "H", "pass": cond_h, "measured": f"{int(round(mcap_eok / 10)):,}십억 원 (≥100)"},
        {"key": "I", "pass": cond_i, "measured": f"{int(round(avg20_val_million)):,}백만 원 (2,000~10,000)"},
        {"key": "J", "pass": cond_j, "measured": f"52주 최저 대비 {from_52w_low_pct:+.1f}%"},
    ]
    return {
        "strategy": "long",
        "trendSignal": weekly_signal,
        "checks": checks,
        "metrics": {
            "시가총액": fmt_market_cap_kr(mcap_eok),
            "20일거래대금": f"{int(round(avg20_val_million)):,}백만",
            "52주저점대비": f"{from_52w_low_pct:+.1f}%",
        },
    }


def evaluate_krx_swing_stage2(
    stock: Dict[str, Any],
    daily_raw: List[Dict[str, Any]],
    last_ind: Dict[str, float],
    daily_signal: str,
) -> Optional[Dict[str, Any]]:
    """
    국내 주식 [스윙] 전략 조건 판별:
      A and (B or C) and D and E and J
    """
    if len(daily_raw) < 120 or not last_ind:
        return None

    d_closes = [c["c"] for c in daily_raw]
    last_close = d_closes[-1]

    ma112 = calc_sma_last(d_closes, 112)
    ma224 = calc_sma_last(d_closes, 224)
    ma448 = calc_sma_last(d_closes, 448)

    # A: 112이평 < 224이평 < 448이평
    cond_a = bool(ma112 and ma224 and ma448 and (ma112 < ma224 < ma448))

    # B: 1봉전 5봉 평균거래량 >= 50,000
    prev5 = daily_raw[-6:-1]
    avg5_vol = sum(c["v"] for c in prev5) / max(1, len(prev5))
    cond_b = 50_000 <= avg5_vol <= 999_999_999

    # C: 5일 평균거래대금(금일 제외) >= 500백만 원
    avg5_val_million = (sum(c["c"] * c["v"] for c in prev5) / max(1, len(prev5))) / 1_000_000.0
    cond_c = 500.0 <= avg5_val_million <= 999_999_999

    # D: 0봉전 112이평 < 종가
    cond_d = bool(ma112 and last_close > ma112)

    # E: 일목균형표 주가 > 선행스팬2
    senkou_b = float(last_ind["senkouB"])
    cond_e = last_close > senkou_b

    # J: 볼린저밴드(20,2) 종가 >= 상한선
    bb_upper = float(last_ind["bbUpper"])
    cond_j = last_close >= bb_upper

    if not (cond_a and (cond_b or cond_c) and cond_d and cond_e and cond_j):
        return None

    cond_t = daily_signal == "breakout_up"
    checks = [
        {"key": "A", "pass": cond_a, "measured": "112이평 < 224이평 < 448이평 역배열 확인"},
        {"key": "B", "pass": cond_b, "measured": f"5봉 평균거래량 {int(round(avg5_vol)):,}주 (≥50,000)"},
        {"key": "C", "pass": cond_c, "measured": f"5일 평균거래대금 {int(round(avg5_val_million)):,}백만 원 (≥500)"},
        {"key": "D", "pass": cond_d, "measured": f"종가 > 112일 이평 ({(last_close / ma112 - 1) * 100:+.1f}%)"},
        {"key": "E", "pass": cond_e, "measured": f"일목 선행스팬2({int(round(senkou_b)):,}) 상향 돌파"},
        {"key": "J", "pass": cond_j, "measured": f"종가 ≥ BB(20,2) 상한선({int(round(bb_upper)):,})"},
        {"key": "T", "pass": cond_t, "measured": "일봉 큰 파동 추세선 상향 돌파" if cond_t else "일봉 지지 추세선 이탈 경계"},
    ]
    return {
        "strategy": "swing",
        "trendSignal": daily_signal,
        "checks": checks,
        "metrics": {
            "5일거래량": f"{int(round(avg5_vol)):,}주",
            "5일거래대금": f"{int(round(avg5_val_million)):,}백만",
            "이평배열": "112<224<448",
            "선행스팬2": "상향 돌파",
            "BB(20,2)": "상단 돌파",
        },
    }


def analyze_single_krx_candidate(stock: Dict[str, Any], delay: float) -> List[Dict[str, Any]]:
    """
    [2단계 워커] 단일 후보 종목의 최근 10년치(최대 2,500거래일) 일봉 수집
    -> 메모리 내 주봉·월봉 리샘플링 & 장기/스윙 판별
    -> HTML에는 압축 배열 candles.daily만 저장 (이평선·일목·BB는 브라우저 JS가 즉시 계산)
    """
    code = stock["code"]
    daily_raw = fetch_naver_daily_10y(code, count=KRX_DAILY_COUNT, delay=delay)
    if len(daily_raw) < 30:
        return []

    weekly_raw = resample_daily_ohlcv(daily_raw, "weekly")
    if len(weekly_raw) < 30:
        return []

    daily_tl, daily_signal = detect_recent_trendlines(daily_raw, TRENDLINE_WINDOWS["daily"])
    weekly_tl, weekly_signal = detect_recent_trendlines(weekly_raw, TRENDLINE_WINDOWS["weekly"])
    last_ind = compute_last_swing_indicators(daily_raw)

    long_hit = evaluate_krx_long_stage2(stock, daily_raw, weekly_raw, weekly_signal)
    swing_hit = evaluate_krx_swing_stage2(stock, daily_raw, last_ind, daily_signal)

    if not long_hit and not swing_hit:
        return []

    monthly_raw = resample_daily_ohlcv(daily_raw, "monthly")
    monthly_tl, _ = detect_recent_trendlines(monthly_raw, TRENDLINE_WINDOWS["monthly"])

    # 압축 배열 daily 1종만 저장 -> 브라우저에서 일/주/월 리샘플링 & 지표 즉시 계산
    candles_bundle = {
        "daily": to_compact_candles(daily_raw),
    }
    trendlines_bundle = {
        "daily": daily_tl,
        "weekly": weekly_tl,
        "monthly": monthly_tl,
    }

    hits: List[Dict[str, Any]] = []
    for hit in (long_hit, swing_hit):
        if not hit:
            continue
        hits.append({
            "stock": stock,
            "strategy": hit["strategy"],
            "trendSignal": hit["trendSignal"],
            "checks": hit["checks"],
            "metrics": hit["metrics"],
            "candles": candles_bundle,
            "trendlines": trendlines_bundle,
        })
    return hits


def run_stage2_krx_chart_scan(
    candidates: List[Dict[str, Any]],
    max_workers: int = DEFAULT_MAX_WORKERS,
    delay: float = DEFAULT_REQUEST_DELAY,
) -> List[Dict[str, Any]]:
    """[2단계] ThreadPoolExecutor(max_workers=5)로 후보군 400~600개 전수 차트 분석"""
    total = len(candidates)
    print(f"[2단계] 후보군 {total:,}개 차트 전수 분석 시작 (max_workers={max_workers}, delay={delay}s)...")
    captured: List[Dict[str, Any]] = []
    completed = 0

    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = {
            executor.submit(analyze_single_krx_candidate, stock, delay): stock
            for stock in candidates
        }
        for fut in concurrent.futures.as_completed(futures):
            completed += 1
            try:
                hits = fut.result()
                if hits:
                    captured.extend(hits)
            except Exception as exc:
                st = futures[fut]
                print(f"  [경고] {st['name']}({st['code']}) 분석 중 오류: {exc}")
            if completed % 50 == 0 or completed == total:
                print(f"  [2단계 진행] {completed:,} / {total:,} 완료 (포착 후보: {len(captured)}건)")

    print(f"[2단계] 차트 전수 분석 완료: 총 {len(captured)}건(장기+스윙) 포착")
    return captured


# =============================================================================
# 4. [3단계] 최종 포착 종목 상세 재무제표 & 구글 뉴스(호재/악재) 수집
# =============================================================================
def fetch_naver_financials(code: str, delay: float = DEFAULT_REQUEST_DELAY) -> Optional[Dict[str, Any]]:
    """
    네이버 모바일 공식 재무 JSON API(annual + quarter)로 최근 3개년 + 최근 분기 재무제표 수집
    (해외 IP GitHub Actions 안전 동작, HTML 파싱 불필요)
    """
    ann_data = _naver_api_get_json(f"https://m.stock.naver.com/api/stock/{code}/finance/annual")
    qtr_data = _naver_api_get_json(f"https://m.stock.naver.com/api/stock/{code}/finance/quarter")
    if not isinstance(ann_data, dict) or "financeInfo" not in ann_data:
        return None

    ann_info = ann_data.get("financeInfo") or {}
    ann_titles = ann_info.get("trTitleList") or []
    ann_rows = ann_info.get("rowList") or []
    if not ann_titles or not ann_rows:
        return None

    # 최근 3개년 확정 결산(isConsensus != 'Y') 선택
    ann_confirmed = [t for t in ann_titles if str(t.get("isConsensus", "N")).upper() != "Y"]
    if len(ann_confirmed) < 3:
        ann_confirmed = ann_titles[:3]
    ann_selected = ann_confirmed[-3:]

    # 최근 1개 분기 확정 실적 선택
    qtr_selected = None
    qtr_row_map: Dict[str, Dict[str, Any]] = {}
    if isinstance(qtr_data, dict) and "financeInfo" in qtr_data:
        q_info = qtr_data.get("financeInfo") or {}
        q_titles = q_info.get("trTitleList") or []
        q_confirmed = [t for t in q_titles if str(t.get("isConsensus", "N")).upper() != "Y"]
        if q_confirmed:
            qtr_selected = q_confirmed[-1]
        elif q_titles:
            qtr_selected = q_titles[-1]
        for r in (q_info.get("rowList") or []):
            qtr_row_map[str(r.get("title", "")).strip()] = r.get("columns") or {}

    ann_row_map: Dict[str, Dict[str, Any]] = {
        str(r.get("title", "")).strip(): (r.get("columns") or {})
        for r in ann_rows
    }

    periods: List[str] = [str(t.get("title", "")).rstrip(".") for t in ann_selected]
    if qtr_selected:
        periods.append(str(qtr_selected.get("title", "")).rstrip(".") + "(Q)")

    target_rows = [
        ("매출액", "매출액", "억 원", None),
        ("영업이익", "영업이익", "억 원", None),
        ("당기순이익", "당기순이익", "억 원", None),
        ("순이익률", "순이익률", "%", "netMargin"),
        ("부채비율", "부채비율", "%", "debtRatio"),
        ("PER", "PER", "배", None),
        ("PBR", "PBR", "배", None),
        ("ROE", "ROE", "%", None),
    ]

    def _get_col_val(col_dict: Dict[str, Any], key: str) -> str:
        cell = col_dict.get(key)
        if isinstance(cell, dict):
            v = cell.get("value")
            if v is not None and str(v).strip() not in ("", "-", "N/A"):
                return str(v).strip()
        return "-"

    rows_out: List[Dict[str, Any]] = []
    latest_net_margin: Optional[float] = None
    latest_debt_ratio: Optional[float] = None

    for api_key, disp_name, unit, check_key in target_rows:
        ann_cols = ann_row_map.get(api_key, {})
        raw_vals = [_get_col_val(ann_cols, str(t.get("key", ""))) for t in ann_selected]
        if qtr_selected:
            q_cols = qtr_row_map.get(api_key, {})
            raw_vals.append(_get_col_val(q_cols, str(qtr_selected.get("key", ""))))

        formatted_vals: List[str] = []
        for v in raw_vals:
            if unit == "%" and v != "-" and not v.endswith("%"):
                formatted_vals.append(f"{v}%")
            else:
                formatted_vals.append(v)

        row_obj: Dict[str, Any] = {
            "name": disp_name,
            "unit": unit,
            "values": formatted_vals,
        }
        if check_key:
            row_obj["check"] = check_key
            # 최근 결산(마지막 연간 확정치, 비어있으면 최근 분기) 수치 추출
            annual_last_idx = len(ann_selected) - 1
            candidate_str = raw_vals[annual_last_idx] if annual_last_idx >= 0 and raw_vals[annual_last_idx] != "-" else raw_vals[-1]
            num_v = parse_number(candidate_str)
            if check_key == "netMargin":
                latest_net_margin = num_v
            elif check_key == "debtRatio":
                latest_debt_ratio = num_v

        rows_out.append(row_obj)

    if latest_net_margin is None and latest_debt_ratio is None:
        return None

    return {
        "periods": periods,
        "latestNetMargin": round(latest_net_margin, 2) if latest_net_margin is not None else 0.0,
        "latestDebtRatio": round(latest_debt_ratio, 2) if latest_debt_ratio is not None else 999.0,
        "rows": rows_out,
    }


def fetch_google_news_rss(query: str, max_items: int = 8, delay: float = DEFAULT_REQUEST_DELAY) -> List[Dict[str, str]]:
    """구글 뉴스 한국어 RSS 수집"""
    url = (
        "https://news.google.com/rss/search"
        f"?q={urllib.parse.quote(query)}&hl=ko&gl=KR&ceid=KR:ko"
    )
    resp = safe_get(url, timeout=8.0, retries=1, delay=delay)
    if not resp:
        return []

    items: List[Dict[str, str]] = []
    try:
        root = ET.fromstring(resp.content)
    except ET.ParseError:
        return []

    for item in root.findall("./channel/item")[:max_items]:
        title = (item.findtext("title") or "").strip()
        link = (item.findtext("link") or "").strip()
        pub_raw = (item.findtext("pubDate") or "").strip()
        source_el = item.find("source")
        source = source_el.text.strip() if source_el is not None and source_el.text else "Google News"

        # 제목 끝 " - 언론사" 분리
        if " - " in title:
            title_parts = title.rsplit(" - ", 1)
            title = title_parts[0].strip()
            if source == "Google News":
                source = title_parts[1].strip()

        date_short = datetime.now().strftime("%m/%d")
        pub_fmt = datetime.now().strftime("%m-%d %H:%M")
        if pub_raw:
            try:
                from email.utils import parsedate_to_datetime
                dt = parsedate_to_datetime(pub_raw)
                date_short = dt.strftime("%m/%d")
                pub_fmt = dt.strftime("%m-%d %H:%M")
            except Exception:
                pass

        items.append({
            "title": title,
            "source": f"Google News · {source}",
            "date": date_short,
            "publishedAt": pub_fmt,
            "url": link,
        })
    return items


def build_asset_news_summary(name: str, market: str, delay: float = DEFAULT_REQUEST_DELAY) -> Dict[str, Any]:
    """종목별 구글 뉴스 수집 후 상승 요인(호재) / 하락 요인(악재·리스크) 2단 분류"""
    suffix = "주가 OR 실적 OR 공시" if market == "krx" else "코인 OR 시세 OR 전망"
    raw_items = fetch_google_news_rss(f'"{name}" ({suffix})', max_items=10, delay=delay)
    today = datetime.now().strftime("%Y-%m-%d")

    bullish: List[Dict[str, str]] = []
    bearish: List[Dict[str, str]] = []

    for it in raw_items:
        title = it["title"]
        bull_score = sum(1 for kw in BULLISH_KEYWORDS if kw in title)
        bear_score = sum(1 for kw in BEARISH_KEYWORDS if kw in title)
        entry = {
            "tag": "호재" if bull_score >= bear_score else "리스크",
            "date": it["date"],
            "text": title,
        }
        if bear_score > bull_score and len(bearish) < 3:
            bearish.append(entry)
        elif len(bullish) < 3:
            bullish.append(entry)
        elif len(bearish) < 3:
            entry["tag"] = "체크"
            bearish.append(entry)

    if not bullish:
        bullish.append({
            "tag": "이슈",
            "date": datetime.now().strftime("%m/%d"),
            "text": f"{name} 관련 최근 주요 호재 공시/뉴스가 집계 중입니다.",
        })
    if not bearish:
        bearish.append({
            "tag": "리스크",
            "date": datetime.now().strftime("%m/%d"),
            "text": "단기 급등락에 따른 변동성 및 시장 수급 변화 유의 필요",
        })

    return {
        "updatedAt": today,
        "bullish": bullish[:3],
        "bearish": bearish[:3],
    }


def run_stage3_krx_enrichment(
    captured_hits: List[Dict[str, Any]],
    history: Dict[str, Any],
    delay: float = DEFAULT_REQUEST_DELAY,
) -> List[Dict[str, Any]]:
    """
    [3단계] 최종 포착 종목에 대해서만 상세 재무제표 + 구글 뉴스(호재/악재) 수집
            및 장기 전략 재무 조건(M: 순이익률≥0%, N: 부채비율≤100%) 최종 검증
    """
    print(f"[3단계] 최종 포착 후보 {len(captured_hits)}건 상세 재무제표 및 구글 뉴스 수집 시작...")
    fin_cache: Dict[str, Optional[Dict[str, Any]]] = {}
    news_cache: Dict[str, Dict[str, Any]] = {}

    final_stocks: List[Dict[str, Any]] = []
    prev_krx_streaks: Dict[str, int] = history.get("krx", {})

    # 거래대금 상위 순 정렬 (유동성 높은 종목 우선 표시 및 용량 예산 초과 시 하위 종목부터 안전 절삭)
    captured_hits = sorted(
        captured_hits,
        key=lambda h: float(h.get("stock", {}).get("tradingValue", 0)),
        reverse=True,
    )

    for hit in captured_hits:
        st = hit["stock"]
        code = st["code"]
        strat = hit["strategy"]

        if code not in fin_cache:
            fin_cache[code] = fetch_naver_financials(code, delay=delay)
        fin = fin_cache[code]

        checks = list(hit["checks"])
        metrics = dict(hit["metrics"])

        if strat == "long":
            net_margin = fin["latestNetMargin"] if fin else -1.0
            debt_ratio = fin["latestDebtRatio"] if fin else 999.0
            cond_m = fin is not None and net_margin >= 0.0
            cond_n = fin is not None and debt_ratio <= 100.0
            # 장기 전략 재무 필수 조건 M & N 최종 통과 여부 확인
            if not (cond_m and cond_n):
                continue

            cond_t = hit["trendSignal"] == "breakout_up"
            checks.extend([
                {"key": "M", "pass": cond_m, "measured": f"순이익률 {net_margin:.1f}% (≥0%)"},
                {"key": "N", "pass": cond_n, "measured": f"부채비율 {debt_ratio:.1f}% (≤100%)"},
                {"key": "T", "pass": cond_t, "measured": "주봉 큰 파동 추세선 상향 돌파" if cond_t else "주봉 지지 추세선 이탈 경계"},
            ])
            metrics["순이익률"] = f"{net_margin:.1f}%"
            metrics["부채비율"] = f"{debt_ratio:.1f}%"

        if code not in news_cache:
            news_cache[code] = build_asset_news_summary(st["name"], "krx", delay=delay)

        hist_key = f"{strat}:{code}"
        prev_days = prev_krx_streaks.get(hist_key, 0)
        if prev_days <= 0:
            status_type = "NEW"
            streak_days = 1
        else:
            status_type = "STREAK"
            streak_days = prev_days + 1

        asset_obj: Dict[str, Any] = {
            "id": f"krx-{strat}-{code}",
            "market": "krx",
            "strategy": strat,
            "name": st["name"],
            "code": code,
            "price": st["price"],
            "changeAmt": st["changeAmt"],
            "changePct": st["changePct"],
            "statusType": status_type,
            "streakDays": streak_days,
            "trendSignal": hit["trendSignal"],
            "metrics": metrics,
            "checks": checks,
            "newsSummary": news_cache[code],
            "candles": hit["candles"],
            "trendlines": hit["trendlines"],
        }
        if fin is not None:
            asset_obj["financials"] = fin
        final_stocks.append(asset_obj)

    print(f"[3단계] 최종 국내 주식 포착 확정: 총 {len(final_stocks)}건")
    return final_stocks


# =============================================================================
# 5. 업비트(코인) 스캐너 (거래량 조건 제외) & 시장 온도계 & 글로벌 구글 뉴스
# =============================================================================
def fetch_upbit_candles(
    market_code: str,
    unit: str,
    count: int,
    delay: float = 0.12,
    initial_to: Optional[str] = None,
) -> List[Dict[str, Any]]:
    endpoint_map = {
        "daily": "https://api.upbit.com/v1/candles/days",
        "weekly": "https://api.upbit.com/v1/candles/weeks",
        "monthly": "https://api.upbit.com/v1/candles/months",
    }
    url = endpoint_map[unit]
    collected: List[Dict[str, Any]] = []
    to_param: Optional[str] = initial_to
    prev_to: Optional[str] = None

    while len(collected) < count:
        batch = min(200, count - len(collected))
        params: Dict[str, Any] = {"market": market_code, "count": batch}
        if to_param:
            params["to"] = to_param
        resp = safe_get(url, params=params, timeout=10.0, retries=2, delay=delay)
        if not resp:
            break
        try:
            arr = resp.json()
        except Exception:
            break
        if not isinstance(arr, list) or not arr:
            break
        collected.extend(arr)
        next_to = arr[-1].get("candle_date_time_utc")
        if not next_to or next_to == prev_to or len(arr) < batch:
            break
        prev_to = next_to
        to_param = next_to

    by_date: Dict[str, Dict[str, Any]] = {}
    for row in collected:
        dt = str(row.get("candle_date_time_kst", ""))[:10]
        if not dt:
            continue
        by_date[dt] = {
            "t": dt,
            "o": float(row["opening_price"]),
            "h": float(row["high_price"]),
            "l": float(row["low_price"]),
            "c": float(row["trade_price"]),
            "v": float(row["candle_acc_trade_volume"]),
        }
    return [by_date[k] for k in sorted(by_date.keys())]


def extend_upbit_daily_to_10y(
    market_code: str,
    initial_daily: List[Dict[str, Any]],
    max_count: int = UPBIT_DAILY_MAX_COUNT,
    delay: float = 0.13,
) -> List[Dict[str, Any]]:
    """포착된 업비트 코인의 일봉을 상장 시점까지 최대 10년치(최대 3,500일봉) 분할 수집"""
    if not initial_daily or len(initial_daily) >= max_count:
        return initial_daily[-max_count:]

    remaining = max_count - len(initial_daily)
    oldest_dt = initial_daily[0]["t"]
    older = fetch_upbit_candles(
        market_code,
        "daily",
        remaining,
        delay=delay,
        initial_to=f"{oldest_dt}T00:00:00",
    )
    merged: Dict[str, Dict[str, Any]] = {}
    for c in older:
        merged[c["t"]] = c
    for c in initial_daily:
        merged[c["t"]] = c
    keys = sorted(merged.keys())[-max_count:]
    return [merged[k] for k in keys]


def scan_upbit_markets(history: Dict[str, Any], top_n: int = 80) -> List[Dict[str, Any]]:
    """업비트 원화 마켓 스캔 (거래량/거래대금 조건 제외, 포착 코인은 최대 10년치 3,500일봉 수집)"""
    print("[업비트] 원화 마켓 종목 목록 수집 중...")
    resp = safe_get("https://api.upbit.com/v1/market/all", params={"isDetails": "false"}, delay=0.12)
    if not resp:
        return []
    krw_markets = [m for m in resp.json() if str(m.get("market", "")).startswith("KRW-")]
    if not krw_markets:
        return []

    name_map = {m["market"]: m["korean_name"] for m in krw_markets}
    codes_csv = ",".join(m["market"] for m in krw_markets)
    t_resp = safe_get("https://api.upbit.com/v1/ticker", params={"markets": codes_csv}, delay=0.12)
    if not t_resp:
        return []

    tickers = sorted(t_resp.json(), key=lambda x: float(x.get("acc_trade_price_24h", 0)), reverse=True)[:top_n]
    prev_upbit_streaks: Dict[str, int] = history.get("upbit", {})
    results: List[Dict[str, Any]] = []
    scanned = 0

    for tk in tickers:
        m_code = tk["market"]
        k_name = name_map.get(m_code, m_code)
        # 1차 판별용 일봉 500봉 + 주봉 200봉 수집
        daily_raw = fetch_upbit_candles(m_code, "daily", 500, delay=0.13)
        weekly_screen = fetch_upbit_candles(m_code, "weekly", 200, delay=0.13)
        if len(daily_raw) < 60 or len(weekly_screen) < 30:
            continue
        scanned += 1

        last_ind = compute_last_swing_indicators(daily_raw)
        d_closes = [c["c"] for c in daily_raw]
        w_closes = [c["c"] for c in weekly_screen]
        last_c = d_closes[-1]

        # [업비트 장기] (거래량 조건 제외): (A or B or C) and (E or F or G) and J
        w_ma112 = calc_sma_last(w_closes, 112)
        w_ma224 = calc_sma_last(w_closes, 224)
        w_ma448 = calc_sma_last(w_closes, 448)
        la = bool(w_ma112 and last_c > w_ma112)
        lb = bool(w_ma224 and last_c > w_ma224)
        lc = bool(w_ma448 and last_c > w_ma448)
        d112 = (last_c / w_ma112 * 100.0) if w_ma112 else 0.0
        d224 = (last_c / w_ma224 * 100.0) if w_ma224 else 0.0
        d448 = (last_c / w_ma448 * 100.0) if w_ma448 else 0.0
        le, lf, lg = (90.0 <= d112 <= 110.0), (90.0 <= d224 <= 110.0), (90.0 <= d448 <= 110.0)
        low52 = min(c["l"] for c in weekly_screen[-52:])
        from52 = ((last_c - low52) / low52 * 100.0) if low52 > 0 else 999.0
        lj = 0.0 <= from52 <= 50.0
        long_pass = (la or lb or lc) and (le or lf or lg) and lj

        # [업비트 스윙] (거래량 B, C 제외): A and D and E and J
        d_ma112 = calc_sma_last(d_closes, 112)
        d_ma224 = calc_sma_last(d_closes, 224)
        d_ma448 = calc_sma_last(d_closes, 448)
        sa = bool(d_ma112 and d_ma224 and d_ma448 and (d_ma112 < d_ma224 < d_ma448))
        sd = bool(d_ma112 and last_c > d_ma112)
        se = last_c > float(last_ind["senkouB"])
        sj = last_c >= float(last_ind["bbUpper"])
        swing_pass = sa and sd and se and sj

        if not (long_pass or swing_pass):
            continue

        # 포착 코인에 대해서만 상장 이후 최대 10년치(최대 3,500일봉) 분할 수집
        daily_10y = extend_upbit_daily_to_10y(m_code, daily_raw, max_count=UPBIT_DAILY_MAX_COUNT, delay=0.13)
        weekly_10y = resample_daily_ohlcv(daily_10y, "weekly")
        monthly_10y = resample_daily_ohlcv(daily_10y, "monthly")
        print(f"  [업비트 포착] {k_name}({m_code}) -> 일봉 {len(daily_10y):,}개 / 주봉 {len(weekly_10y):,}개 확보")

        daily_tl, daily_sig = detect_recent_trendlines(daily_10y, TRENDLINE_WINDOWS["daily"])
        weekly_tl, weekly_sig = detect_recent_trendlines(weekly_10y, TRENDLINE_WINDOWS["weekly"])
        monthly_tl, _ = detect_recent_trendlines(monthly_10y, TRENDLINE_WINDOWS["monthly"])
        compact_daily = to_compact_candles(daily_10y)

        news_summary = build_asset_news_summary(k_name, "upbit", delay=0.05)

        chg_pct = round(float(tk.get("signed_change_rate", 0.0)) * 100.0, 2)
        chg_amt = float(tk.get("signed_change_price", 0.0))
        price_val = _round_price(last_c)

        for strat, passed in (("long", long_pass), ("swing", swing_pass)):
            if not passed:
                continue
            sig = weekly_sig if strat == "long" else daily_sig
            hkey = f"{strat}:{m_code}"
            prev_d = prev_upbit_streaks.get(hkey, 0)
            status_type = "NEW" if prev_d <= 0 else "STREAK"
            streak_days = 1 if prev_d <= 0 else prev_d + 1

            if strat == "long":
                checks = [
                    {"key": "A", "pass": la, "measured": f"주봉 112이평 대비 {d112 - 100:+.1f}%"},
                    {"key": "B", "pass": lb, "measured": f"주봉 224이평 대비 {d224 - 100:+.1f}%"},
                    {"key": "C", "pass": lc, "measured": f"주봉 448이평 대비 {d448 - 100:+.1f}%"},
                    {"key": "E", "pass": le, "measured": f"112주 이격도 {d112:.1f}%"},
                    {"key": "F", "pass": lf, "measured": f"224주 이격도 {d224:.1f}%"},
                    {"key": "G", "pass": lg, "measured": f"448주 이격도 {d448:.1f}%"},
                    {"key": "J", "pass": lj, "measured": f"52주 최저 대비 {from52:+.1f}%"},
                    {"key": "T", "pass": sig == "breakout_up", "measured": "주봉 추세선 상향 돌파" if sig == "breakout_up" else "주봉 지지선 이탈"},
                ]
                metrics = {"52주저점대비": f"{from52:+.1f}%", "주봉이격(112)": f"{d112:.1f}%", "추세상태": "돌파" if sig == "breakout_up" else "이탈"}
            else:
                checks = [
                    {"key": "A", "pass": sa, "measured": "112 < 224 < 448 역배열 확인"},
                    {"key": "D", "pass": sd, "measured": "일봉 종가 > 112일 이평"},
                    {"key": "E", "pass": se, "measured": "일목균형표 선행스팬2 상향 돌파"},
                    {"key": "J", "pass": sj, "measured": "볼린저밴드(20,2) 상한선 이상"},
                    {"key": "T", "pass": sig == "breakout_up", "measured": "일봉 추세선 상향 돌파" if sig == "breakout_up" else "일봉 지지선 이탈"},
                ]
                metrics = {"이평배열": "112<224<448", "선행스팬2": "상향 돌파", "BB(20,2)": "상단 돌파"}

            results.append({
                "id": f"upbit-{strat}-{m_code}",
                "market": "upbit",
                "strategy": strat,
                "name": k_name,
                "code": m_code,
                "price": price_val,
                "changeAmt": int(round(chg_amt)) if abs(chg_amt) >= 10 else round(chg_amt, 2),
                "changePct": chg_pct,
                "statusType": status_type,
                "streakDays": streak_days,
                "trendSignal": sig,
                "metrics": metrics,
                "checks": checks,
                "newsSummary": news_summary,
                "candles": {"daily": compact_daily},
                "trendlines": {"daily": daily_tl, "weekly": weekly_tl, "monthly": monthly_tl},
            })

    print(f"[업비트] 스캔 완료 ({scanned}개 검사): 총 {len(results)}건 포착")
    return results


def _naver_api_get_json(url: str, params: Optional[Dict[str, Any]] = None) -> Optional[Any]:
    headers = {
        "User-Agent": HTTP_HEADERS["User-Agent"],
        "Referer": "https://m.stock.naver.com/",
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "ko-KR,ko;q=0.9,en-US;q=0.8,en;q=0.7",
    }
    sess = get_session()
    for attempt in range(3):
        try:
            time.sleep(0.05)
            resp = sess.get(url, params=params, headers=headers, timeout=10.0)
            if resp.status_code == 200:
                return resp.json()
        except Exception:
            if attempt < 2:
                time.sleep(0.3 * (attempt + 1))
    return None


def _apply_naver_direction_sign(value: float, direction_obj: Any) -> float:
    """네이버 공식 API compareToPreviousPrice.code ('4','5' = 하락) 기준 부호 보정"""
    code = ""
    if isinstance(direction_obj, dict):
        code = str(direction_obj.get("code", ""))
    elif direction_obj is not None:
        code = str(direction_obj)
    if code in ("4", "5", "FALLING", "LOWER_LIMIT"):
        return -abs(value)
    if code in ("1", "2", "RISING", "UPPER_LIMIT"):
        return abs(value)
    return value


def fetch_market_thermometer() -> Dict[str, Any]:
    """
    해외 서버(GitHub Actions) 차단 방지:
    네이버 공식 JSON API + 업비트/글로벌 API로 실제 실시간 시장 지표만 수집 (샘플 기본값 미사용)
    """
    market: Dict[str, Any] = {}

    # 1. KOSPI & KOSDAQ (네이버 모바일 공식 JSON API)
    for key, code in (("kospi", "KOSPI"), ("kosdaq", "KOSDAQ")):
        url = f"https://m.stock.naver.com/api/index/{code}/basic"
        data = _naver_api_get_json(url)
        if not isinstance(data, dict) or not data.get("closePrice"):
            raise RuntimeError(f"네이버 공식 지수 API({url})에서 {code} 실제 지수를 가져오지 못했습니다.")
        close_val = parse_number(data.get("closePrice"))
        chg_raw = parse_number(data.get("compareToPreviousClosePrice")) or 0.0
        pct_raw = parse_number(data.get("fluctuationsRatio")) or 0.0
        dir_obj = data.get("compareToPreviousPrice")
        chg_val = _apply_naver_direction_sign(chg_raw, dir_obj)
        pct_val = _apply_naver_direction_sign(pct_raw, dir_obj)
        if close_val is None or close_val <= 0:
            raise RuntimeError(f"{code} 지수 파싱 실패: {data}")
        market[key] = {
            "value": round(close_val, 2),
            "change": round(chg_val, 2),
            "changePct": round(pct_val, 2),
        }

    # 2. 원/달러 환율 (네이버 공식 JSON API 1차 + 2차)
    usdkrw_val: Optional[float] = None
    usdkrw_chg = 0.0
    usdkrw_pct = 0.0

    fx_prices = _naver_api_get_json(
        "https://api.stock.naver.com/marketindex/exchange/FX_USDKRW/prices",
        params={"page": 1, "pageSize": 1},
    )
    if isinstance(fx_prices, list) and fx_prices:
        row = fx_prices[0]
        usdkrw_val = parse_number(row.get("closePrice"))
        usdkrw_chg = parse_number(row.get("fluctuations")) or 0.0
        usdkrw_pct = parse_number(row.get("fluctuationsRatio")) or 0.0
        dir_obj = row.get("fluctuationsType")
        usdkrw_chg = _apply_naver_direction_sign(usdkrw_chg, dir_obj)
        usdkrw_pct = _apply_naver_direction_sign(usdkrw_pct, dir_obj)

    if usdkrw_val is None:
        fx_basic = _naver_api_get_json("https://m.stock.naver.com/api/marketindex/exchange/FX_USDKRW")
        if isinstance(fx_basic, dict):
            info = fx_basic.get("exchangeInfo") or fx_basic
            usdkrw_val = parse_number(info.get("closePrice") or info.get("calcPrice"))
            usdkrw_chg = parse_number(info.get("fluctuations")) or 0.0
            usdkrw_pct = parse_number(info.get("fluctuationsRatio")) or 0.0
            dir_obj = info.get("fluctuationsType")
            usdkrw_chg = _apply_naver_direction_sign(usdkrw_chg, dir_obj)
            usdkrw_pct = _apply_naver_direction_sign(usdkrw_pct, dir_obj)

    if usdkrw_val is None or usdkrw_val <= 0:
        raise RuntimeError("네이버 공식 환율 API에서 원/달러(FX_USDKRW) 실제 환율을 가져오지 못했습니다.")

    market["usdkrw"] = {
        "value": round(usdkrw_val, 2),
        "change": round(usdkrw_chg, 2),
        "changePct": round(usdkrw_pct, 2),
    }

    # 3. 업비트 비트코인 원화 시세
    btc_krw: Optional[int] = None
    btc_chg_pct = 0.0
    btc_resp = safe_get("https://api.upbit.com/v1/ticker", params={"markets": "KRW-BTC"}, delay=0.05)
    if btc_resp:
        arr = btc_resp.json()
        if isinstance(arr, list) and arr:
            btc_krw = int(round(float(arr[0]["trade_price"])))
            btc_chg_pct = round(float(arr[0]["signed_change_rate"]) * 100.0, 2)
    if btc_krw is None or btc_krw <= 0:
        raise RuntimeError("업비트 API에서 실제 BTC(KRW-BTC) 시세를 가져오지 못했습니다.")

    # 4. 글로벌 BTC USD 시세 (Coinbase -> CoinGecko -> Binance 순으로 해외 IP 안전 수집)
    btc_usd: Optional[float] = None
    cb_resp = safe_get("https://api.coinbase.com/v2/prices/BTC-USD/spot", delay=0.05)
    if cb_resp:
        btc_usd = parse_number((cb_resp.json().get("data") or {}).get("amount"))
    if btc_usd is None:
        cg_resp = safe_get(
            "https://api.coingecko.com/api/v3/simple/price",
            params={"ids": "bitcoin", "vs_currencies": "usd"},
            delay=0.05,
        )
        if cg_resp:
            btc_usd = parse_number((cg_resp.json().get("bitcoin") or {}).get("usd"))
    if btc_usd is None:
        bn_resp = safe_get("https://api.binance.com/api/v3/ticker/price", params={"symbol": "BTCUSDT"}, delay=0.05)
        if bn_resp:
            btc_usd = parse_number(bn_resp.json().get("price"))

    # 5. BTC 도미넌스 (CoinGecko Global)
    btc_dom = 0.0
    dom_resp = safe_get("https://api.coingecko.com/api/v3/global", delay=0.05)
    if dom_resp:
        dom_val = ((dom_resp.json().get("data") or {}).get("market_cap_percentage") or {}).get("btc")
        if dom_val is not None:
            btc_dom = round(float(dom_val), 1)

    # 6. 업비트 김치프리미엄 계산
    kimchi_premium = 0.0
    if btc_usd and btc_usd > 0 and usdkrw_val > 0:
        global_krw = btc_usd * usdkrw_val
        kimchi_premium = round(((btc_krw / global_krw) - 1.0) * 100.0, 2)

    market["btc"] = {
        "krw": btc_krw,
        "usd": int(round(btc_usd)) if btc_usd else int(round(btc_krw / usdkrw_val)),
        "changePct": btc_chg_pct,
        "dominance": btc_dom,
    }
    market["kimchiPremium"] = kimchi_premium

    # 7. 공포·탐욕 지수 (Alternative.me)
    fg_val = 50
    fg_lbl = "중립"
    fg_resp = safe_get("https://api.alternative.me/fng/?limit=1", delay=0.05)
    if fg_resp:
        data = fg_resp.json().get("data", [])
        if data:
            fg_val = int(data[0]["value"])
            fg_lbl = (
                "극단적 탐욕" if fg_val >= 75 else
                "탐욕" if fg_val >= 55 else
                "중립" if fg_val >= 45 else
                "공포" if fg_val >= 25 else
                "극단적 공포"
            )
    market["fearGreed"] = {"value": fg_val, "label": fg_lbl}

    return market


def fetch_global_google_news(fallback_news: Dict[str, Any], update_morning: bool = False) -> Dict[str, Any]:
    news_out = json.loads(json.dumps(fallback_news))
    stock_feed = fetch_google_news_rss("코스피 OR 코스닥 OR 미국증시 OR 반도체", max_items=6, delay=0.05)
    crypto_feed = fetch_google_news_rss("비트코인 OR 업비트 OR 이더리움 OR 솔라나", max_items=6, delay=0.05)

    realtime: List[Dict[str, str]] = []
    for it in stock_feed[:4]:
        realtime.append({
            "category": "stock",
            "title": it["title"],
            "summary": "",
            "source": it["source"],
            "publishedAt": it["publishedAt"],
            "url": it["url"],
        })
    for it in crypto_feed[:4]:
        realtime.append({
            "category": "crypto",
            "title": it["title"],
            "summary": "",
            "source": it["source"],
            "publishedAt": it["publishedAt"],
            "url": it["url"],
        })
    if realtime:
        news_out["realtimeFallback"] = realtime

    if update_morning:
        ts_kst = now_kst().strftime("%Y-%m-%d 08:00 KST")
        news_out["morningSummary"] = {
            "updatedAt": ts_kst,
            "scheduleNote": "매일 08:00 기준",
            "stocks": [
                {
                    "title": it["title"],
                    "summary": f"{it['source']}에서 집계된 밤사이 주요 증시 헤드라인입니다.",
                    "source": it["source"],
                    "time": "08:00 기준",
                    "url": it["url"],
                }
                for it in stock_feed[:4]
            ] or news_out["morningSummary"]["stocks"],
            "crypto": [
                {
                    "title": it["title"],
                    "summary": f"{it['source']}에서 집계된 밤사이 주요 암호화폐 헤드라인입니다.",
                    "source": it["source"],
                    "time": "08:00 기준",
                    "url": it["url"],
                }
                for it in crypto_feed[:4]
            ] or news_out["morningSummary"]["crypto"],
        }
    return news_out


# =============================================================================
# 6. HTML 대시보드 AGENT_DATA 추출/교체 및 연속 포착 히스토리 관리
# =============================================================================
def load_history() -> Dict[str, Any]:
    if HISTORY_PATH.exists():
        try:
            return json.loads(HISTORY_PATH.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {"krx": {}, "upbit": {}}


def save_history(krx_stocks: List[Dict[str, Any]], upbit_coins: List[Dict[str, Any]], mode: str) -> None:
    payload = {
        "updatedAt": now_kst().isoformat(timespec="seconds"),
        "lastMode": mode,
        "krx": {f"{s['strategy']}:{s['code']}": int(s.get("streakDays", 1)) for s in krx_stocks},
        "upbit": {f"{c['strategy']}:{c['code']}": int(c.get("streakDays", 1)) for c in upbit_coins},
    }
    HISTORY_PATH.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def extract_existing_agent_data(html_text: str) -> Dict[str, Any]:
    m = re.search(
        r"/\* === AGENT_DATA_START === \*/\s*const AGENT_DATA = (\{.*?\});\s*/\* === AGENT_DATA_END === \*/",
        html_text,
        flags=re.S,
    )
    if not m:
        raise ValueError("index.html에서 AGENT_DATA_START ~ AGENT_DATA_END 구간을 찾을 수 없습니다.")
    return json.loads(m.group(1))


def enforce_html_size_budget(
    html_text: str,
    agent_data: Dict[str, Any],
    max_bytes: int = MAX_HTML_BYTES,
) -> str:
    """
    전체 index.html 파일 크기가 5MB 미만(기본 4.85MB 이하)이 되도록 보장.
    초과 시 장기/스윙 균형을 유지하며 거래대금 하위 종목부터 최소한으로 절삭.
    """
    shell_text = re.sub(
        r"/\* === AGENT_DATA_START === \*/.*?/\* === AGENT_DATA_END === \*/",
        "/* === AGENT_DATA_START === */\nconst AGENT_DATA = ;\n/* === AGENT_DATA_END === */",
        html_text,
        count=1,
        flags=re.S,
    )
    overhead = len(shell_text.encode("utf-8"))

    json_str = json.dumps(agent_data, ensure_ascii=False, separators=(",", ":"))
    total_bytes = overhead + len(json_str.encode("utf-8"))
    if total_bytes <= max_bytes:
        return json_str

    orig_krx = len(agent_data.get("krxStocks", []))
    krx_list = list(agent_data.get("krxStocks", []))
    while total_bytes > max_bytes and len(krx_list) > 10:
        long_cnt = sum(1 for s in krx_list if s.get("strategy") == "long")
        swing_cnt = len(krx_list) - long_cnt
        drop_strat = "long" if long_cnt >= swing_cnt else "swing"
        drop_idx = None
        for idx in range(len(krx_list) - 1, -1, -1):
            if krx_list[idx].get("strategy") == drop_strat:
                drop_idx = idx
                break
        if drop_idx is None:
            krx_list.pop()
        else:
            krx_list.pop(drop_idx)
        agent_data["krxStocks"] = krx_list
        json_str = json.dumps(agent_data, ensure_ascii=False, separators=(",", ":"))
        total_bytes = overhead + len(json_str.encode("utf-8"))

    print(
        f"[용량 최적화] index.html 5MB 미만 유지를 위해 국내 주식 {orig_krx} -> {len(krx_list)}종목으로 조정 "
        f"(최종 {total_bytes / (1024 * 1024):.2f} MB)"
    )
    return json_str


def inject_agent_data_into_html(html_path: Path, agent_data: Dict[str, Any]) -> None:
    if not html_path.exists():
        raise FileNotFoundError(f"대상 HTML 파일이 존재하지 않습니다: {html_path}")

    html_text = html_path.read_text(encoding="utf-8")
    if "/* === AGENT_DATA_START === */" not in html_text or "/* === AGENT_DATA_END === */" not in html_text:
        raise RuntimeError(
            f"{html_path.name} 내에 '/* === AGENT_DATA_START === */' 또는 '/* === AGENT_DATA_END === */' 마커가 없습니다."
        )

    json_str = enforce_html_size_budget(html_text, agent_data, max_bytes=MAX_HTML_BYTES)
    new_block = (
        "/* === AGENT_DATA_START === */\n"
        f"const AGENT_DATA = {json_str};\n"
        "/* === AGENT_DATA_END === */"
    )
    updated, count = re.subn(
        r"/\* === AGENT_DATA_START === \*/.*?/\* === AGENT_DATA_END === \*/",
        lambda _: new_block,
        html_text,
        count=1,
        flags=re.S,
    )
    if count != 1:
        raise RuntimeError(f"{html_path.name}의 AGENT_DATA 치환 횟수가 1이 아닙니다 (count={count}).")

    html_path.write_text(updated, encoding="utf-8")

    # 저장 직후 index.html 재검증 (실제 치환 및 JSON 파싱 확인)
    verify_text = html_path.read_text(encoding="utf-8")
    verified_data = extract_existing_agent_data(verify_text)
    if verified_data.get("market", {}).get("kospi", {}).get("value") != agent_data["market"]["kospi"]["value"]:
        raise RuntimeError(f"{html_path.name} 재검증 실패: KOSPI 지수가 정상 반영되지 않았습니다.")
    if len(verified_data.get("krxStocks", [])) != len(agent_data["krxStocks"]):
        raise RuntimeError(f"{html_path.name} 재검증 실패: 국내 주식 종목 수가 일치하지 않습니다.")
    if len(verified_data.get("upbitCoins", [])) != len(agent_data["upbitCoins"]):
        raise RuntimeError(f"{html_path.name} 재검증 실패: 업비트 코인 종목 수가 일치하지 않습니다.")

    size_bytes = html_path.stat().st_size
    if size_bytes >= 5_000_000:
        raise RuntimeError(f"{html_path.name} 용량이 5MB를 초과했습니다 ({size_bytes / (1024 * 1024):.2f} MB).")

    # 동일 폴더에 investment_agent_dashboard.html이 존재하면 동일 내용으로 동기화
    if MIRROR_HTML_PATH != html_path and MIRROR_HTML_PATH.exists():
        MIRROR_HTML_PATH.write_text(updated, encoding="utf-8")

    print(
        f"[검증 완료] {html_path.name} 실제 데이터 치환 및 JSON 파싱 확인 "
        f"({size_bytes / (1024 * 1024):.2f} MB / {size_bytes / 1024:.1f} KB)"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="투자 에이전트 대시보드 실제 데이터 수집 및 index.html 갱신")
    parser.add_argument(
        "--mode",
        choices=("all", "morning", "crypto", "krx"),
        default="all",
        help="실행 모드 (기본: all / morning: 오전 뉴스+코인 / crypto: 코인+뉴스 / krx: 국내주식+뉴스)",
    )
    parser.add_argument("--max-workers", type=int, default=DEFAULT_MAX_WORKERS, help="2단계 스레드 수 (기본: 5)")
    parser.add_argument("--delay", type=float, default=DEFAULT_REQUEST_DELAY, help="요청 간 딜레이 초 (기본: 0.05)")
    parser.add_argument(
        "--min-trading-value",
        type=int,
        default=MIN_DAILY_TRADING_VALUE,
        help="1단계 최소 일 거래대금 원 (기본: 10억 원)",
    )
    parser.add_argument("--dry-run", action="store_true", help="index.html을 덮어쓰지 않고 수집 결과만 출력")
    args = parser.parse_args()

    # 대상 파일은 index.html로 고정
    target_html = DEFAULT_HTML_PATH
    if not target_html.exists():
        raise FileNotFoundError(f"대상 HTML 파일을 찾을 수 없습니다: {target_html}")

    t0 = time.time()
    html_text = target_html.read_text(encoding="utf-8")
    agent_data = extract_existing_agent_data(html_text)
    history = load_history()

    # state.json이 비어 있으면(초기 실행) 어떤 모드/시각이든 전체(all) 즉시 수집
    effective_mode = args.mode
    if not history.get("updatedAt"):
        print("[안내] state.json이 비어 있어 초기 전체 수집 모드(--mode all)로 실행합니다.")
        effective_mode = "all"

    run_krx = effective_mode in ("all", "krx")
    run_upbit = effective_mode in ("all", "morning", "crypto")
    update_morning_news = effective_mode in ("all", "morning")

    print(f"[시작] 실행 모드: {effective_mode} | 시각(KST): {now_kst().strftime('%Y-%m-%d %H:%M:%S')}")

    # 1. 최상단 실제 시장 온도계 갱신 (네이버 공식 JSON API + 업비트/글로벌)
    agent_data["market"] = fetch_market_thermometer()

    # 2. 국내 주식 3단계 전 종목 스캔
    if run_krx:
        candidates = fetch_krx_universe_and_filter(min_trading_value=args.min_trading_value)
        stage2_hits = run_stage2_krx_chart_scan(
            candidates,
            max_workers=args.max_workers,
            delay=args.delay,
        )
        final_krx = run_stage3_krx_enrichment(stage2_hits, history, delay=args.delay)
        agent_data["krxStocks"] = final_krx
        agent_data["meta"]["krxUpdatedAt"] = now_kst().strftime("%Y-%m-%d %H:%M")

    # 3. 업비트 원화 마켓 스캔
    if run_upbit:
        final_upbit = scan_upbit_markets(history)
        agent_data["upbitCoins"] = final_upbit
        agent_data["meta"]["upbitUpdatedAt"] = now_kst().strftime("%Y-%m-%d %H:%M")

    # 4. 구글 뉴스 요약/실시간 폴백 갱신
    agent_data["news"] = fetch_global_google_news(agent_data["news"], update_morning=update_morning_news)

    elapsed = time.time() - t0
    m = agent_data["market"]
    krx_long = sum(1 for s in agent_data["krxStocks"] if s["strategy"] == "long")
    krx_swing = sum(1 for s in agent_data["krxStocks"] if s["strategy"] == "swing")
    upbit_long = sum(1 for c in agent_data["upbitCoins"] if c["strategy"] == "long")
    upbit_swing = sum(1 for c in agent_data["upbitCoins"] if c["strategy"] == "swing")

    print("\n" + "=" * 68)
    print(f"[실제 수집 완료] 소요 시간: {elapsed:.1f}초 | 실행 모드: {effective_mode}")
    print(
        f"  • KOSPI : {m['kospi']['value']:,.2f} ({m['kospi']['changePct']:+.2f}%) | "
        f"KOSDAQ : {m['kosdaq']['value']:,.2f} ({m['kosdaq']['changePct']:+.2f}%)"
    )
    print(
        f"  • USD/KRW : {m['usdkrw']['value']:,.2f}원 ({m['usdkrw']['change']:+.2f}) | "
        f"김치프리미엄 : {m['kimchiPremium']:+.2f}%"
    )
    print(
        f"  • BTC : {m['btc']['krw']:,}원 (${m['btc']['usd']:,}, {m['btc']['changePct']:+.2f}%) | "
        f"DOM : {m['btc']['dominance']:.1f}% | 공포·탐욕 : {m['fearGreed']['value']} ({m['fearGreed']['label']})"
    )
    krx_max_bars = max((len((s.get("candles") or {}).get("daily", [])) for s in agent_data["krxStocks"]), default=0)
    upbit_max_bars = max((len((c.get("candles") or {}).get("daily", [])) for c in agent_data["upbitCoins"]), default=0)
    print(f"  • 포착 국내 주식 : 총 {len(agent_data['krxStocks'])}종목 (장기 {krx_long} / 스윙 {krx_swing}, 최대 {krx_max_bars:,}일봉)")
    print(f"  • 포착 업비트 코인 : 총 {len(agent_data['upbitCoins'])}종목 (장기 {upbit_long} / 스윙 {upbit_swing}, 최대 {upbit_max_bars:,}일봉)")
    print("=" * 68 + "\n")

    if args.dry_run:
        print("[Dry-Run] index.html 및 state.json은 수정하지 않았습니다.")
        return

    inject_agent_data_into_html(target_html, agent_data)
    save_history(agent_data["krxStocks"], agent_data["upbitCoins"], effective_mode)


if __name__ == "__main__":
    main()
