#!/usr/bin/env python3
"""
QuantScope Pro — 全世界10,000〜12,000+銘柄 実データ並列取得スクリプト

【シャード構成（GitHub Actions で4並列実行）】
  --shard jp        : JPX公式Excel（東証全上場内国株式 約4,000銘柄）
  --shard us_nasdaq : Nasdaq Trader公式 nasdaqlisted.txt（NASDAQ全普通株 約3,000+銘柄）
  --shard us_other  : Nasdaq Trader公式 otherlisted.txt（NYSE/AMEX全普通株 約2,500+銘柄）
  --shard global    : 欧州(FTSE100/250, DAX, MDAX, CAC40, IBEX35, FTSE MIB, AEX, SMI, OMX30)
                      + アジア(Hang Seng, Nifty50/Next50, ASX200, STI, TW15, KR15)
                      + 米州(TSX60, Ibovespa)
  --merge-dir DIR   : 出力された shard_*.json を1つの quantscope_real_universe.json に統合

架空値・乱数は一切使用しません。
"""

from __future__ import annotations

import argparse
import json
import math
import pathlib
import re
import sys
import time
from typing import Callable, Dict, List, Optional

import numpy as np
import pandas as pd
import requests
import yfinance as yf

USER_AGENT = "Mozilla/5.0 (compatible; QuantScopeFetcher/3.0)"
JPX_LIST_PAGE = "https://www.jpx.co.jp/markets/statistics-equities/misc/01.html"
NASDAQ_LISTED_URL = "https://www.nasdaqtrader.com/dynamic/symdir/nasdaqlisted.txt"
OTHER_LISTED_URL = "https://www.nasdaqtrader.com/dynamic/symdir/otherlisted.txt"
FRANKFURTER_V2 = (
    "https://api.frankfurter.dev/v2/rates"
    "?base=jpy&quotes=usd,eur,gbp,chf,twd,krw,hkd,cny,inr,sgd,aud,cad,sek,dkk,brl"
)

GLOBAL_CORE_EXTRA: List[Dict[str, str]] = [
    # TW (15)
    {"ticker": "2330.TW", "name": "TSMC", "region": "TW", "sector": "Semis", "currency": "TWD"},
    {"ticker": "2317.TW", "name": "Hon Hai Precision", "region": "TW", "sector": "Industrials", "currency": "TWD"},
    {"ticker": "2454.TW", "name": "MediaTek", "region": "TW", "sector": "Semis", "currency": "TWD"},
    {"ticker": "2308.TW", "name": "Delta Electronics", "region": "TW", "sector": "PowerGrid", "currency": "TWD"},
    {"ticker": "2382.TW", "name": "Quanta Computer", "region": "TW", "sector": "Industrials", "currency": "TWD"},
    {"ticker": "3711.TW", "name": "ASE Technology", "region": "TW", "sector": "Semis", "currency": "TWD"},
    {"ticker": "2303.TW", "name": "UMC", "region": "TW", "sector": "Semis", "currency": "TWD"},
    {"ticker": "2881.TW", "name": "Fubon Financial", "region": "TW", "sector": "FinTech", "currency": "TWD"},
    {"ticker": "2882.TW", "name": "Cathay Financial", "region": "TW", "sector": "FinTech", "currency": "TWD"},
    {"ticker": "2891.TW", "name": "CTBC Financial", "region": "TW", "sector": "FinTech", "currency": "TWD"},
    {"ticker": "2886.TW", "name": "Mega Financial", "region": "TW", "sector": "FinTech", "currency": "TWD"},
    {"ticker": "2412.TW", "name": "Chunghwa Telecom", "region": "TW", "sector": "PowerGrid", "currency": "TWD"},
    {"ticker": "1301.TW", "name": "Formosa Plastics", "region": "TW", "sector": "Materials", "currency": "TWD"},
    {"ticker": "2002.TW", "name": "China Steel", "region": "TW", "sector": "Materials", "currency": "TWD"},
    {"ticker": "6669.TW", "name": "Wiwynn", "region": "TW", "sector": "Semis", "currency": "TWD"},
    # KR (15)
    {"ticker": "005930.KS", "name": "Samsung Electronics", "region": "KR", "sector": "Semis", "currency": "KRW"},
    {"ticker": "000660.KS", "name": "SK Hynix", "region": "KR", "sector": "Semis", "currency": "KRW"},
    {"ticker": "373220.KS", "name": "LG Energy Solution", "region": "KR", "sector": "PowerGrid", "currency": "KRW"},
    {"ticker": "207940.KS", "name": "Samsung Biologics", "region": "KR", "sector": "Healthcare", "currency": "KRW"},
    {"ticker": "005380.KS", "name": "Hyundai Motor", "region": "KR", "sector": "Industrials", "currency": "KRW"},
    {"ticker": "000270.KS", "name": "Kia Corp", "region": "KR", "sector": "Industrials", "currency": "KRW"},
    {"ticker": "068270.KS", "name": "Celltrion", "region": "KR", "sector": "Healthcare", "currency": "KRW"},
    {"ticker": "035420.KS", "name": "NAVER", "region": "KR", "sector": "FinTech", "currency": "KRW"},
    {"ticker": "035720.KS", "name": "Kakao", "region": "KR", "sector": "Consumer", "currency": "KRW"},
    {"ticker": "005490.KS", "name": "POSCO Holdings", "region": "KR", "sector": "Materials", "currency": "KRW"},
    {"ticker": "105560.KS", "name": "KB Financial", "region": "KR", "sector": "FinTech", "currency": "KRW"},
    {"ticker": "055550.KS", "name": "Shinhan Financial", "region": "KR", "sector": "FinTech", "currency": "KRW"},
    {"ticker": "012330.KS", "name": "Hyundai Mobis", "region": "KR", "sector": "Industrials", "currency": "KRW"},
    {"ticker": "066570.KS", "name": "LG Electronics", "region": "KR", "sector": "Consumer", "currency": "KRW"},
    {"ticker": "051910.KS", "name": "LG Chem", "region": "KR", "sector": "Materials", "currency": "KRW"},
    # EU core guarantee
    {"ticker": "ASML.AS", "name": "ASML Holding", "region": "EU", "sector": "Semis", "currency": "EUR"},
    {"ticker": "NOVO-B.CO", "name": "Novo Nordisk", "region": "EU", "sector": "Healthcare", "currency": "DKK"},
    {"ticker": "RACE.MI", "name": "Ferrari", "region": "EU", "sector": "Consumer", "currency": "EUR"},
    {"ticker": "ENEL.MI", "name": "Enel", "region": "EU", "sector": "PowerGrid", "currency": "EUR"},
    {"ticker": "SAN.MC", "name": "Banco Santander", "region": "EU", "sector": "FinTech", "currency": "EUR"},
    {"ticker": "IBE.MC", "name": "Iberdrola", "region": "EU", "sector": "PowerGrid", "currency": "EUR"},
    {"ticker": "ATCO-A.ST", "name": "Atlas Copco", "region": "EU", "sector": "Industrials", "currency": "SEK"},
]


def clamp(v: float, lo: float = -1.0, hi: float = 1.0) -> float:
    return max(lo, min(hi, v))


def safe_float(v) -> Optional[float]:
    try:
        f = float(v)
        return f if math.isfinite(f) else None
    except Exception:
        return None


def fetch_html_tables(url: str) -> List[pd.DataFrame]:
    r = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=25)
    r.raise_for_status()
    return pd.read_html(r.text)


def scrape_wiki_index(
    label: str,
    url: str,
    ticker_cols: List[str],
    name_cols: List[str],
    sector_cols: List[str],
    region: str,
    currency: str,
    normalize_fn: Callable[[str], str],
) -> List[Dict[str, str]]:
    try:
        tables = fetch_html_tables(url)
        target_df = None
        t_col = None
        for df in tables:
            cols_lower = {str(c).strip().lower(): c for c in df.columns}
            for cand in ticker_cols:
                if cand.lower() in cols_lower and len(df) >= 15:
                    target_df = df
                    t_col = cols_lower[cand.lower()]
                    break
            if target_df is not None:
                break
        if target_df is None or t_col is None:
            print(f"[{label}] 対象テーブルなし")
            return []

        cols_lower = {str(c).strip().lower(): c for c in target_df.columns}
        n_col = next((cols_lower[c.lower()] for c in name_cols if c.lower() in cols_lower), None)
        s_col = next((cols_lower[c.lower()] for c in sector_cols if c.lower() in cols_lower), None)

        rows: List[Dict[str, str]] = []
        for _, row in target_df.iterrows():
            raw = str(row.get(t_col, "")).strip()
            if not raw or raw.lower() == "nan":
                continue
            sym = normalize_fn(raw)
            if not sym:
                continue
            name = str(row.get(n_col, sym)).strip() if n_col is not None else sym
            sec = str(row.get(s_col, "Unknown")).strip() if s_col is not None else "Unknown"
            rows.append({
                "ticker": sym,
                "name": sym if name.lower() == "nan" else name,
                "region": region,
                "sector": "Unknown" if sec.lower() == "nan" else sec,
                "currency": currency,
            })
        print(f"[{label}] 実在 {len(rows)} 銘柄取得")
        return rows
    except Exception as e:
        print(f"[{label}] スキップ ({e})")
        return []


def norm_with_suffix(suffix: str) -> Callable[[str], str]:
    def _fn(s: str) -> str:
        s = re.sub(r"\s*\[.*?\]\s*", "", s).strip().upper()
        if ":" in s:
            s = s.split(":")[-1].strip()
        s = s.replace(" ", "")
        if not s:
            return ""
        if suffix == ".L":
            s = s.rstrip(".")
        if suffix in (".TO", ".SA"):
            s = s.replace(".", "-")
        return s if s.endswith(suffix) else f"{s}{suffix}"
    return _fn


def norm_hk(s: str) -> str:
    m = re.search(r"(\d{1,5})", s)
    if not m:
        return ""
    return f"{(m.group(1).lstrip('0') or '0').zfill(4)}.HK"


def norm_asx(s: str) -> str:
    s = re.sub(r"\s*\[.*?\]\s*", "", s).strip().upper()
    if ":" in s:
        s = s.split(":")[-1].strip()
    m = re.fullmatch(r"([A-Z0-9]{2,5})", s)
    return f"{m.group(1)}.AX" if m else ""


def fetch_nasdaq_listed() -> List[Dict[str, str]]:
    """Nasdaq Trader公式 nasdaqlisted.txt から全普通株を取得（ETF/テスト/ワラント除外）"""
    try:
        r = requests.get(NASDAQ_LISTED_URL, headers={"User-Agent": USER_AGENT}, timeout=25)
        r.raise_for_status()
        lines = r.text.splitlines()
        rows: List[Dict[str, str]] = []
        for line in lines[1:]:
            if line.startswith("File Creation Time"):
                break
            parts = line.split("|")
            if len(parts) < 8:
                continue
            sym, sec_name, _, test_issue, _, _, etf = (
                parts[0].strip(), parts[1].strip(), parts[2], parts[3].strip(), parts[4], parts[5], parts[6].strip()
            )
            if test_issue == "Y" or etf == "Y":
                continue
            if not re.fullmatch(r"[A-Z]{1,5}", sym):
                continue
            rows.append({
                "ticker": sym,
                "name": sec_name.split(" - ")[0][:60].strip() or sym,
                "region": "US",
                "sector": "NASDAQ",
                "currency": "USD",
            })
        print(f"[US:NASDAQ] 公式一覧から実在 {len(rows)} 銘柄取得")
        return rows
    except Exception as e:
        print(f"[US:NASDAQ] 取得失敗 ({e})")
        return []


def fetch_other_listed() -> List[Dict[str, str]]:
    """Nasdaq Trader公式 otherlisted.txt からNYSE/AMEX全普通株を取得（ETF/テスト除外）"""
    try:
        r = requests.get(OTHER_LISTED_URL, headers={"User-Agent": USER_AGENT}, timeout=25)
        r.raise_for_status()
        lines = r.text.splitlines()
        rows: List[Dict[str, str]] = []
        for line in lines[1:]:
            if line.startswith("File Creation Time"):
                break
            parts = line.split("|")
            if len(parts) < 8:
                continue
            sym, sec_name, exch, _, etf, _, test_issue = (
                parts[0].strip(), parts[1].strip(), parts[2].strip(), parts[3], parts[4].strip(), parts[5], parts[6].strip()
            )
            if test_issue == "Y" or etf == "Y":
                continue
            if not re.fullmatch(r"[A-Z]{1,5}(\.[A-Z])?", sym):
                continue
            yf_sym = sym.replace(".", "-")
            rows.append({
                "ticker": yf_sym,
                "name": sec_name.split(" - ")[0][:60].strip() or yf_sym,
                "region": "US",
                "sector": "NYSE" if exch == "N" else "AMEX" if exch == "A" else "US_OTHER",
                "currency": "USD",
            })
        print(f"[US:OTHER] 公式一覧から実在 {len(rows)} 銘柄取得")
        return rows
    except Exception as e:
        print(f"[US:OTHER] 取得失敗 ({e})")
        return []


def fetch_jpx_tickers(max_jp: int = 5000) -> List[Dict[str, str]]:
    try:
        page = requests.get(JPX_LIST_PAGE, headers={"User-Agent": USER_AGENT}, timeout=20)
        page.raise_for_status()
        m = re.search(r'href="([^"]*data_j\.xls[^"]*)"', page.text)
        if not m:
            raise RuntimeError("JPX Excelリンクが見つかりませんでした。")
        xls_url = m.group(1)
        if xls_url.startswith("/"):
            xls_url = "https://www.jpx.co.jp" + xls_url
        xls_res = requests.get(xls_url, headers={"User-Agent": USER_AGENT}, timeout=30)
        xls_res.raise_for_status()

        tmp = pathlib.Path("_jpx_data_j_tmp.xls")
        tmp.write_bytes(xls_res.content)
        try:
            df = pd.read_excel(tmp)
        finally:
            tmp.unlink(missing_ok=True)

        rows = []
        for _, r in df.iterrows():
            market = str(r.get("市場・商品区分", ""))
            if "内国株式" not in market:
                continue
            code = str(r.get("コード", "")).strip()
            if not code:
                continue
            name = str(r.get("銘柄名", code)).strip()
            sector = str(r.get("33業種区分", "Unknown")).strip()
            rows.append({
                "ticker": f"{code}.T",
                "name": name,
                "region": "JP",
                "sector": sector if sector and sector != "-" else "Unknown",
                "currency": "JPY",
            })
            if len(rows) >= max_jp:
                break
        print(f"[JP:JPX] 公式リストから実在 {len(rows)} 銘柄取得")
        return rows
    except Exception as e:
        print(f"[JP:JPX] 一覧取得失敗 ({e})")
        return []



CHINA_CORE_EXTRA: List[Dict[str, str]] = [
    {"ticker": "600519.SS", "name": "Kweichow Moutai", "region": "CN", "sector": "Consumer", "currency": "CNY"},
    {"ticker": "300750.SZ", "name": "CATL", "region": "CN", "sector": "PowerGrid", "currency": "CNY"},
    {"ticker": "002594.SZ", "name": "BYD A-Share", "region": "CN", "sector": "Industrials", "currency": "CNY"},
    {"ticker": "601398.SS", "name": "ICBC", "region": "CN", "sector": "FinTech", "currency": "CNY"},
    {"ticker": "601318.SS", "name": "Ping An Insurance", "region": "CN", "sector": "FinTech", "currency": "CNY"},
    {"ticker": "600036.SS", "name": "China Merchants Bank", "region": "CN", "sector": "FinTech", "currency": "CNY"},
    {"ticker": "601939.SS", "name": "China Construction Bank", "region": "CN", "sector": "FinTech", "currency": "CNY"},
    {"ticker": "601288.SS", "name": "Agricultural Bank of China", "region": "CN", "sector": "FinTech", "currency": "CNY"},
    {"ticker": "601988.SS", "name": "Bank of China", "region": "CN", "sector": "FinTech", "currency": "CNY"},
    {"ticker": "601857.SS", "name": "PetroChina", "region": "CN", "sector": "Energy", "currency": "CNY"},
    {"ticker": "600900.SS", "name": "China Yangtze Power", "region": "CN", "sector": "PowerGrid", "currency": "CNY"},
    {"ticker": "600276.SS", "name": "Jiangsu Hengrui Pharma", "region": "CN", "sector": "Healthcare", "currency": "CNY"},
    {"ticker": "000333.SZ", "name": "Midea Group", "region": "CN", "sector": "Consumer", "currency": "CNY"},
    {"ticker": "000858.SZ", "name": "Wuliangye Yibin", "region": "CN", "sector": "Consumer", "currency": "CNY"},
    {"ticker": "688981.SS", "name": "SMIC A-Share", "region": "CN", "sector": "Semis", "currency": "CNY"},
    {"ticker": "601012.SS", "name": "LONGi Green Energy", "region": "CN", "sector": "PowerGrid", "currency": "CNY"},
    {"ticker": "600028.SS", "name": "Sinopec", "region": "CN", "sector": "Energy", "currency": "CNY"},
    {"ticker": "601088.SS", "name": "China Shenhua Energy", "region": "CN", "sector": "Energy", "currency": "CNY"},
    {"ticker": "601899.SS", "name": "Zijin Mining", "region": "CN", "sector": "Materials", "currency": "CNY"},
    {"ticker": "002415.SZ", "name": "Hikvision", "region": "CN", "sector": "Industrials", "currency": "CNY"},
    {"ticker": "000651.SZ", "name": "Gree Electric", "region": "CN", "sector": "Consumer", "currency": "CNY"},
    {"ticker": "600887.SS", "name": "Yili Industrial", "region": "CN", "sector": "Consumer", "currency": "CNY"},
    {"ticker": "603259.SS", "name": "WuXi AppTec", "region": "CN", "sector": "Healthcare", "currency": "CNY"},
    {"ticker": "601166.SS", "name": "Industrial Bank", "region": "CN", "sector": "FinTech", "currency": "CNY"},
    {"ticker": "600309.SS", "name": "Wanhua Chemical", "region": "CN", "sector": "Materials", "currency": "CNY"},
]


def norm_cn_ashare(s: str) -> str:
    m = re.search(r"(\d{6})", s)
    if not m:
        return ""
    code = m.group(1)
    if code.startswith(("6", "9")):
        return f"{code}.SS"
    if code.startswith(("0", "3", "2")):
        return f"{code}.SZ"
    return ""


def fetch_china_indices() -> List[Dict[str, str]]:
    out: List[Dict[str, str]] = []
    # Mainland China A-shares: CSI 300 & SSE 50
    out.extend(scrape_wiki_index("CN:CSI300", "https://en.wikipedia.org/wiki/CSI_300_Index",
        ["Ticker", "Symbol", "Code"], ["Company", "Name", "Security"], ["Sector", "Industry", "GICS Sector"],
        "CN", "CNY", norm_cn_ashare))
    out.extend(scrape_wiki_index("CN:SSE50", "https://en.wikipedia.org/wiki/SSE_50_Index",
        ["Ticker", "Symbol", "Code"], ["Company", "Name"], ["Sector", "Industry"],
        "CN", "CNY", norm_cn_ashare))
    # Hong Kong China/Tech: Hang Seng, HSCEI, Hang Seng Tech
    out.extend(scrape_wiki_index("HK:HSI", "https://en.wikipedia.org/wiki/Hang_Seng_Index",
        ["Ticker", "Code"], ["Name", "Company"], ["Industry", "Sector"],
        "HK", "HKD", norm_hk))
    out.extend(scrape_wiki_index("HK:HSCEI", "https://en.wikipedia.org/wiki/Hang_Seng_China_Enterprises_Index",
        ["Ticker", "Code"], ["Name", "Company"], ["Industry", "Sector"],
        "HK", "HKD", norm_hk))
    out.extend(scrape_wiki_index("HK:HSTECH", "https://en.wikipedia.org/wiki/Hang_Seng_Tech_Index",
        ["Ticker", "Code"], ["Name", "Company"], ["Industry", "Sector"],
        "HK", "HKD", norm_hk))
    out.extend(CHINA_CORE_EXTRA)
    return out


def fetch_global_indices() -> List[Dict[str, str]]:
    out: List[Dict[str, str]] = []
    # Europe
    out.extend(scrape_wiki_index("EU:FTSE100", "https://en.wikipedia.org/wiki/FTSE_100_Index",
        ["Ticker", "EPIC"], ["Company"], ["FTSE industry classification benchmark sector", "Sector"], "EU", "GBP", norm_with_suffix(".L")))
    out.extend(scrape_wiki_index("EU:FTSE250", "https://en.wikipedia.org/wiki/FTSE_250_Index",
        ["Ticker", "EPIC"], ["Company"], ["Sector"], "EU", "GBP", norm_with_suffix(".L")))
    out.extend(scrape_wiki_index("EU:DAX40", "https://en.wikipedia.org/wiki/DAX",
        ["Ticker"], ["Company", "Name"], ["Prime Standard sector", "Sector"], "EU", "EUR", norm_with_suffix(".DE")))
    out.extend(scrape_wiki_index("EU:MDAX", "https://en.wikipedia.org/wiki/MDAX",
        ["Ticker symbol", "Ticker"], ["Name", "Company"], ["Industry", "Sector"], "EU", "EUR", norm_with_suffix(".DE")))
    out.extend(scrape_wiki_index("EU:CAC40", "https://en.wikipedia.org/wiki/CAC_40",
        ["Ticker"], ["Company"], ["Sector"], "EU", "EUR", norm_with_suffix(".PA")))
    out.extend(scrape_wiki_index("EU:IBEX35", "https://en.wikipedia.org/wiki/IBEX_35",
        ["Ticker"], ["Company", "Name"], ["Sector"], "EU", "EUR", norm_with_suffix(".MC")))
    out.extend(scrape_wiki_index("EU:FTSEMIB", "https://en.wikipedia.org/wiki/FTSE_MIB",
        ["Ticker"], ["Company", "Name"], ["Sector"], "EU", "EUR", norm_with_suffix(".MI")))
    out.extend(scrape_wiki_index("EU:AEX25", "https://en.wikipedia.org/wiki/AEX_index",
        ["Ticker symbol", "Ticker"], ["Company"], ["Sector"], "EU", "EUR", norm_with_suffix(".AS")))
    out.extend(scrape_wiki_index("EU:SMI20", "https://en.wikipedia.org/wiki/Swiss_Market_Index",
        ["Ticker"], ["Name", "Company"], ["Industry", "Sector"], "EU", "CHF", norm_with_suffix(".SW")))
    out.extend(scrape_wiki_index("EU:OMX30", "https://en.wikipedia.org/wiki/OMX_Stockholm_30",
        ["Ticker symbol", "Ticker"], ["Company"], ["Industry", "Sector"], "EU", "SEK", norm_with_suffix(".ST")))
    # Asia-Pacific
    out.extend(scrape_wiki_index("IN:NIFTY50", "https://en.wikipedia.org/wiki/NIFTY_50",
        ["Symbol"], ["Company name", "Company"], ["Sector"], "IN", "INR", norm_with_suffix(".NS")))
    out.extend(scrape_wiki_index("IN:NIFTYNEXT50", "https://en.wikipedia.org/wiki/NIFTY_Next_50",
        ["Symbol"], ["Company name", "Company"], ["Sector"], "IN", "INR", norm_with_suffix(".NS")))
    out.extend(scrape_wiki_index("ASIA:ASX200", "https://en.wikipedia.org/wiki/S%26P/ASX_200",
        ["Code", "Ticker"], ["Company"], ["Sector"], "ASIA", "AUD", norm_asx))
    out.extend(scrape_wiki_index("ASIA:STI", "https://en.wikipedia.org/wiki/Straits_Times_Index",
        ["Stock symbol", "Ticker", "Symbol"], ["Company"], ["Sector"], "ASIA", "SGD", norm_with_suffix(".SI")))
    # Americas (Canada & Brazil)
    out.extend(scrape_wiki_index("CA:TSX60", "https://en.wikipedia.org/wiki/S%26P/TSX_60",
        ["Symbol"], ["Company"], ["Sector"], "CA", "CAD", norm_with_suffix(".TO")))
    out.extend(scrape_wiki_index("BR:IBOV", "https://en.wikipedia.org/wiki/List_of_companies_in_the_Ibovespa",
        ["Ticker", "Symbol", "Code"], ["Company", "Name"], ["Sector", "Industry"], "BR", "BRL", norm_with_suffix(".SA")))
    out.extend(GLOBAL_CORE_EXTRA)
    return out


def fetch_fx_rates() -> Dict[str, float]:
    rates = {"JPY": 1.0}
    try:
        r = requests.get(FRANKFURTER_V2, headers={"User-Agent": USER_AGENT}, timeout=15)
        r.raise_for_status()
        for row in r.json():
            q = str(row.get("quote", "")).upper()
            rate = safe_float(row.get("rate"))
            if q and rate and rate > 0:
                rates[q] = round(1.0 / rate, 4)
        print(f"[FX] Frankfurter v2 から {len(rates)} 通貨の実為替取得")
    except Exception as e:
        print(f"[FX] 為替API取得失敗 ({e})")
    return rates


def compute_real_indicators(df: pd.DataFrame, fx_to_jpy: Optional[float] = None) -> Optional[Dict[str, float]]:
    if df is None or df.empty:
        return None
    df = df.dropna(subset=["Close"])
    if len(df) < 25:
        return None

    close = df["Close"].astype(float)
    high = df["High"].astype(float) if "High" in df else close
    low = df["Low"].astype(float) if "Low" in df else close
    latest_close = safe_float(close.iloc[-1])
    if latest_close is None or latest_close <= 0:
        return None

    out: Dict[str, float] = {"price": round(latest_close, 4), "asOf": str(df.index[-1])[:10]}

    if len(df) >= 15:
        prev_c = close.shift(1)
        tr = pd.concat([(high - low), (high - prev_c).abs(), (low - prev_c).abs()], axis=1).max(axis=1)
        atr14 = safe_float(tr.rolling(14).mean().iloc[-1])
        if atr14 is not None and atr14 >= 0:
            out["atrPct"] = round((atr14 / latest_close) * 100.0, 2)

    if len(close) >= 60:
        w60 = close.iloc[-60:]
        std60 = safe_float(w60.std(ddof=0))
        mean60 = safe_float(w60.mean())
        if std60 is not None and std60 > 0 and mean60 is not None:
            z = (latest_close - mean60) / std60
            out["zScore"] = round(z, 2)
            out["statArb"] = round(clamp(-z / 2.2), 3)

    rets = close.pct_change().dropna()
    if len(rets) >= 40:
        q5 = float(np.quantile(rets.values, 0.05))
        tail = rets.values[rets.values <= q5]
        if len(tail) > 0:
            cvar5_pct = abs(float(np.mean(tail))) * 100.0
            out["cvar5"] = round(cvar5_pct, 2)
            out["cvarGuard"] = round(clamp(1.0 - cvar5_pct / 9.0), 3)

    if len(close) >= 64:
        c63 = safe_float(close.iloc[-64])
        if c63 and c63 > 0:
            ret3m = ((latest_close / c63) - 1.0) * 100.0
            out["actual3m"] = round(ret3m, 2)
            out["momentum"] = round(clamp(ret3m / 25.0), 3)

    if len(rets) >= 15:
        gain = rets.clip(lower=0).rolling(14).mean().iloc[-1]
        loss = (-rets.clip(upper=0)).rolling(14).mean().iloc[-1]
        if math.isfinite(gain) and math.isfinite(loss):
            rs = gain / loss if loss > 0 else 100.0
            rsi = 100.0 - (100.0 / (1.0 + rs))
            out["antiAlgo"] = round(clamp((50.0 - rsi) / 30.0), 3)

    if len(close) >= 60:
        ma20 = close.rolling(20).mean()
        sd20 = close.rolling(20).std(ddof=0)
        bbw = (sd20 * 2) / ma20.replace(0, np.nan)
        cur_bbw = safe_float(bbw.iloc[-1])
        med_bbw = safe_float(bbw.iloc[-60:].median())
        if cur_bbw is not None and med_bbw is not None and med_bbw > 0:
            out["volSqueeze"] = round(clamp((1.0 - (cur_bbw / med_bbw)) * 1.5), 3)

    # 6. sortino: 下方偏差ベースのリターン効率 (60〜120営業日)
    if len(rets) >= 40:
        r_win = rets.iloc[-120:].values
        mean_r = float(np.mean(r_win)) * 252.0
        down = np.minimum(r_win, 0.0)
        down_dev = float(np.sqrt(np.mean(down * down))) * math.sqrt(252.0)
        if math.isfinite(mean_r):
            if down_dev > 1e-6:
                sortino_raw = mean_r / down_dev
                out["sortino"] = round(clamp(sortino_raw / 2.5), 3)
            elif mean_r > 0:
                out["sortino"] = 1.0

    # 7. mtf: マルチタイムフレーム整合性 (終値 / MA20 / MA60 / MA120)
    if len(close) >= 120:
        ma20_v = safe_float(close.rolling(20).mean().iloc[-1])
        ma60_v = safe_float(close.rolling(60).mean().iloc[-1])
        ma120_v = safe_float(close.rolling(120).mean().iloc[-1])
        if ma20_v and ma60_v and ma120_v and ma20_v > 0 and ma60_v > 0 and ma120_v > 0:
            pts = 0.0
            pts += 1.0 if latest_close > ma20_v else -1.0
            pts += 1.0 if ma20_v > ma60_v else -1.0
            pts += 1.0 if ma60_v > ma120_v else -1.0
            out["mtf"] = round(clamp(pts / 3.0), 3)

    # 8. liqGuard: 直近20営業日の中央値売買代金（円換算可能なら円基準）
    if "Volume" in df.columns and len(df) >= 20:
        vol = pd.to_numeric(df["Volume"], errors="coerce")
        dv = (close * vol).iloc[-20:].dropna()
        if len(dv) >= 10:
            med_dv = safe_float(dv.median())
            if med_dv is not None and med_dv > 0:
                dv_jpy = med_dv * fx_to_jpy if (fx_to_jpy is not None and fx_to_jpy > 0) else med_dv
                # 1億円(1e8)を0付近、100億円(1e10)以上を+1、100万円(1e6)以下を-1に正規化
                if dv_jpy > 0:
                    out["liqGuard"] = round(clamp((math.log10(dv_jpy) - 8.0) / 2.0), 3)

    # 9. flow: 出来高加重の資金流入傾向 (20日OBV傾き)
    if "Volume" in df.columns and len(df) >= 25:
        vol = pd.to_numeric(df["Volume"], errors="coerce").fillna(0.0)
        d_close = close.diff().fillna(0.0)
        signed_vol = (np.sign(d_close) * vol).iloc[-20:]
        tot_vol = float(vol.iloc[-20:].sum())
        if tot_vol > 0:
            flow_ratio = float(signed_vol.sum()) / tot_vol
            out["flow"] = round(clamp(flow_ratio * 2.2), 3)

    return out


def fetch_batch(meta_list: List[Dict[str, str]], batch_size: int = 150, pause_sec: float = 0.35, fx_map: Optional[Dict[str, float]] = None) -> List[Dict]:
    results: List[Dict] = []
    total = len(meta_list)
    for start in range(0, total, batch_size):
        chunk = meta_list[start : start + batch_size]
        tickers = [c["ticker"] for c in chunk]
        print(f"[DL] {start + 1}〜{min(start + batch_size, total)} / {total} 銘柄取得中...")
        try:
            data = yf.download(
                tickers=tickers,
                period="1y",
                interval="1d",
                group_by="ticker",
                auto_adjust=True,
                threads=True,
                progress=False,
            )
        except Exception as e:
            print(f"[DL] バッチエラー: {e}")
            continue

        for meta in chunk:
            sym = meta["ticker"]
            try:
                if isinstance(data.columns, pd.MultiIndex):
                    if sym not in data.columns.get_level_values(0):
                        continue
                    sub = data[sym]
                else:
                    sub = data
                ind = compute_real_indicators(sub, (fx_map or {}).get(meta.get("currency", ""), None))
                if not ind:
                    continue
                rec = dict(meta)
                rec.update(ind)
                results.append(rec)
            except Exception:
                continue

        if pause_sec > 0 and start + batch_size < total:
            time.sleep(pause_sec)
    return results


def dedupe(meta: List[Dict[str, str]]) -> List[Dict[str, str]]:
    seen = set()
    out = []
    for m in meta:
        k = str(m.get("ticker", "")).upper()
        if k and k not in seen:
            seen.add(k)
            out.append(m)
    return out


def merge_shards(merge_dir: str, out_file: str) -> None:
    p = pathlib.Path(merge_dir)
    merged: List[Dict] = []
    seen = set()
    for f in sorted(p.rglob("shard_*.json")):
        try:
            arr = json.loads(f.read_text(encoding="utf-8"))
            print(f"[MERGE] {f.name}: {len(arr)} 銘柄")
            for rec in arr:
                k = str(rec.get("ticker", "")).upper()
                if k and k not in seen:
                    seen.add(k)
                    merged.append(rec)
        except Exception as e:
            print(f"[MERGE] 読み込みスキップ {f}: {e}")
    # 10. crossSec: 全銘柄マージ後の地域×セクター（件数不足時は地域内）3M相対強度パーセンタイル
    from collections import defaultdict
    grp_rs = defaultdict(list)
    reg_rs = defaultdict(list)
    for rec in merged:
        a3 = rec.get("actual3m")
        if isinstance(a3, (int, float)) and math.isfinite(a3):
            grp_rs[(rec.get("region", ""), rec.get("sector", ""))].append(a3)
            reg_rs[rec.get("region", "")].append(a3)
    for k in grp_rs:
        grp_rs[k].sort()
    for k in reg_rs:
        reg_rs[k].sort()
    import bisect
    for rec in merged:
        a3 = rec.get("actual3m")
        if not (isinstance(a3, (int, float)) and math.isfinite(a3)):
            continue
        arr = grp_rs[(rec.get("region", ""), rec.get("sector", ""))]
        if len(arr) < 10:
            arr = reg_rs[rec.get("region", "")]
        if len(arr) >= 5:
            rank = bisect.bisect_right(arr, a3) / len(arr)
            rec["crossSec"] = round(clamp(rank * 2.0 - 1.0), 3)

    out_path = pathlib.Path(out_file)
    out_path.write_text(json.dumps(merged, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    size_mb = round(out_path.stat().st_size / (1024 * 1024), 2)
    print(f"[MERGE] 完了: 合計 {len(merged)} 実在銘柄を {out_path} に出力 ({size_mb} MB)")


def main() -> None:
    ap = argparse.ArgumentParser(description="QuantScope Pro 10,000+実在銘柄 並列取得ツール")
    ap.add_argument("--shard", choices=["jp", "us_nasdaq", "us_other", "cn", "global", "all"], default="all")
    ap.add_argument("--merge-dir", type=str, default="", help="シャードJSONを統合するディレクトリ")
    ap.add_argument("--batch-size", type=int, default=150)
    ap.add_argument("--out", type=str, default="quantscope_real_universe.json")
    args = ap.parse_args()

    if args.merge_dir:
        merge_shards(args.merge_dir, args.out)
        return

    meta: List[Dict[str, str]] = []
    if args.shard in ("jp", "all"):
        meta.extend(fetch_jpx_tickers(5000))
    if args.shard in ("us_nasdaq", "all"):
        meta.extend(fetch_nasdaq_listed())
    if args.shard in ("us_other", "all"):
        meta.extend(fetch_other_listed())
    if args.shard in ("cn", "all"):
        meta.extend(fetch_china_indices())
    if args.shard in ("global", "all"):
        meta.extend(fetch_global_indices())

    uniq = dedupe(meta)
    if not uniq:
        print("取得対象のティッカーがありませんでした。", file=sys.stderr)
        sys.exit(1)

    print(f"[TOTAL:{args.shard}] 重複除去後: 実在 {len(uniq)} 銘柄を取得開始")
    t0 = time.time()
    fx_map = fetch_fx_rates()
    results = fetch_batch(uniq, batch_size=max(20, args.batch_size), fx_map=fx_map)

    out_path = pathlib.Path(args.out)
    out_path.write_text(json.dumps(results, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    elapsed = round(time.time() - t0, 1)
    size_mb = round(out_path.stat().st_size / (1024 * 1024), 2)
    print(f"\n完了[{args.shard}]: 実データ {len(results)} / {len(uniq)} 銘柄を {out_path} に出力 ({size_mb} MB, {elapsed}秒)")


if __name__ == "__main__":
    main()
