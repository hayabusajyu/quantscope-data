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
from io import StringIO
from typing import Callable, Dict, List, Optional

import numpy as np
import pandas as pd
import requests
import yfinance as yf

USER_AGENT = "QuantScopeFetcher/3.0 (+https://github.com/hayabusajyu/quantscope-data) requests"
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
    last_err = None
    for attempt in range(3):
        try:
            r = requests.get(url, headers={"User-Agent": USER_AGENT, "Accept-Language": "en-US,en;q=0.9"}, timeout=25)
            if r.status_code == 429 or r.status_code >= 500:
                time.sleep(1.5 * (attempt + 1))
                last_err = RuntimeError(f"HTTP {r.status_code}")
                continue
            r.raise_for_status()
            return pd.read_html(StringIO(r.text))
        except Exception as e:
            last_err = e
            time.sleep(1.0 * (attempt + 1))
    raise last_err if last_err else RuntimeError(f"Failed to fetch {url}")


def scrape_wiki_index(
    label: str,
    url: str,
    ticker_cols: List[str],
    name_cols,
    sector_cols,
    region: str,
    currency: Optional[str] = None,
    normalize_fn: Optional[Callable[[str], str]] = None,
) -> List[Dict[str, str]]:
    # 6引数形式 (label, url, ticker_cols, normalize_fn, region, currency) を自動判定して互換処理
    if callable(name_cols) and normalize_fn is None:
        normalize_fn = name_cols
        real_region = str(sector_cols)
        real_currency = str(region)
        region = real_region
        currency = real_currency
        name_cols = ["Company", "Company name", "Name", "Security", "Constituent", "Stock"]
        sector_cols = ["Sector", "Industry", "GICS Sector", "ICB Sector", "Prime Standard sector"]
    if currency is None:
        currency = "USD"
    if normalize_fn is None:
        normalize_fn = lambda s: s.strip().upper()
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


def fetch_global_ex_indices() -> List[Dict[str, str]]:
    """追加シャード global_ex: 欧州中堅・北欧・カナダ拡大・韓国/台湾/インド/ASEAN/メキシコ主力指数"""
    out: List[Dict[str, str]] = []
    # Europe expansion
    out.extend(scrape_wiki_index("EU:SDAX", "https://en.wikipedia.org/wiki/SDAX",
                                 ["ticker", "symbol"], norm_with_suffix(".DE"), "EU", "EUR"))
    out.extend(scrape_wiki_index("EU:TECDAX", "https://en.wikipedia.org/wiki/TecDAX",
                                 ["ticker", "symbol"], norm_with_suffix(".DE"), "EU", "EUR"))
    out.extend(scrape_wiki_index("EU:EUROSTOXX50", "https://en.wikipedia.org/wiki/EURO_STOXX_50",
                                 ["ticker", "symbol"], lambda s: s.strip().upper(), "EU", "EUR"))
    out.extend(scrape_wiki_index("EU:OMXC25", "https://en.wikipedia.org/wiki/OMX_Copenhagen_25",
                                 ["ticker", "symbol"], norm_with_suffix(".CO"), "EU", "DKK"))
    out.extend(scrape_wiki_index("EU:OBX", "https://en.wikipedia.org/wiki/OBX_Index",
                                 ["ticker", "symbol"], norm_with_suffix(".OL"), "EU", "EUR"))
    out.extend(scrape_wiki_index("EU:BEL20", "https://en.wikipedia.org/wiki/BEL_20",
                                 ["ticker", "symbol"], norm_with_suffix(".BR"), "EU", "EUR"))
    out.extend(scrape_wiki_index("EU:OMXH25", "https://en.wikipedia.org/wiki/OMX_Helsinki_25",
                                 ["ticker", "symbol"], norm_with_suffix(".HE"), "EU", "EUR"))
    out.extend(scrape_wiki_index("EU:ATX", "https://en.wikipedia.org/wiki/Austrian_Traded_Index",
                                 ["ticker", "symbol"], norm_with_suffix(".VI"), "EU", "EUR"))
    out.extend(scrape_wiki_index("EU:CACMID60", "https://en.wikipedia.org/wiki/CAC_Mid_60",
                                 ["ticker", "symbol"], norm_with_suffix(".PA"), "EU", "EUR"))
    # Canada Composite (~220+ stocks)
    out.extend(scrape_wiki_index("CA:TSX_COMP", "https://en.wikipedia.org/wiki/S%26P/TSX_Composite_Index",
                                 ["ticker", "symbol"], norm_with_suffix(".TO"), "CA", "CAD"))
    # Taiwan & Korea & India
    out.extend(scrape_wiki_index("TW:TW50", "https://en.wikipedia.org/wiki/Taiwan_50_Index",
                                 ["ticker", "code", "symbol"], norm_with_suffix(".TW"), "TW", "TWD"))
    out.extend(scrape_wiki_index("KR:KOSPI200", "https://en.wikipedia.org/wiki/KOSPI_200",
                                 ["ticker", "code", "symbol"], norm_with_suffix(".KS"), "KR", "KRW"))
    out.extend(scrape_wiki_index("IN:SENSEX", "https://en.wikipedia.org/wiki/BSE_SENSEX",
                                 ["ticker", "symbol"], norm_with_suffix(".NS"), "IN", "INR"))
    out.extend(scrape_wiki_index("IN:NIFTY200", "https://en.wikipedia.org/wiki/NIFTY_200",
                                 ["ticker", "symbol"], norm_with_suffix(".NS"), "IN", "INR"))
    # China expansion (safe fallback if page structure differs)
    out.extend(scrape_wiki_index("CN:SSE180", "https://en.wikipedia.org/wiki/SSE_180_Index",
                                 ["ticker", "code", "symbol"], norm_with_suffix(".SS"), "CN", "CNY"))
    out.extend(scrape_wiki_index("CN:CHINEXT", "https://en.wikipedia.org/wiki/ChiNext",
                                 ["ticker", "code", "symbol"], norm_with_suffix(".SZ"), "CN", "CNY"))
    # ASEAN / Australia / Mexico
    out.extend(scrape_wiki_index("ASIA:SET50", "https://en.wikipedia.org/wiki/SET50_Index_and_SET100_Index",
                                 ["ticker", "symbol"], norm_with_suffix(".BK"), "ASIA", "USD"))
    out.extend(scrape_wiki_index("ASIA:KLCI", "https://en.wikipedia.org/wiki/FTSE_Bursa_Malaysia_KLCI",
                                 ["ticker", "code", "symbol"], norm_with_suffix(".KL"), "ASIA", "USD"))
    out.extend(scrape_wiki_index("ASIA:LQ45", "https://en.wikipedia.org/wiki/LQ45",
                                 ["ticker", "symbol"], norm_with_suffix(".JK"), "ASIA", "USD"))
    out.extend(scrape_wiki_index("ASIA:PSEI", "https://en.wikipedia.org/wiki/PSE_Composite_Index",
                                 ["ticker", "symbol"], norm_with_suffix(".PS"), "ASIA", "USD"))
    out.extend(scrape_wiki_index("BR:IBRX100", "https://en.wikipedia.org/wiki/IBrX",
                                 ["ticker", "symbol"], norm_with_suffix(".SA"), "BR", "BRL"))
    out.extend(scrape_wiki_index("MX:IPC", "https://en.wikipedia.org/wiki/S%26P/BMV_IPC",
                                 ["ticker", "symbol"], norm_with_suffix(".MX"), "BR", "USD"))
    # Guarantee core regional leaders (in case Wikipedia layout changes)
    fallback_extra = [
        ("ASML.AS","ASML Holding","EU","Semis","EUR"), ("MC.PA","LVMH","EU","Consumer","EUR"), ("SAP.DE","SAP SE","EU","FinTech","EUR"),
        ("SHEL.L","Shell","EU","Energy","GBP"), ("AZN.L","AstraZeneca","EU","Healthcare","GBP"),
        ("HSBA.L","HSBC Holdings","EU","FinTech","GBP"), ("NOVO-B.CO","Novo Nordisk","EU","Healthcare","DKK"),
        ("2330.TW","TSMC","TW","Semis","TWD"), ("2317.TW","Hon Hai","TW","Industrials","TWD"),
        ("2454.TW","MediaTek","TW","Semis","TWD"), ("2308.TW","Delta Electronics","TW","PowerGrid","TWD"),
        ("005930.KS","Samsung Electronics","KR","Semis","KRW"), ("000660.KS","SK Hynix","KR","Semis","KRW"),
        ("005380.KS","Hyundai Motor","KR","Industrials","KRW"), ("035420.KS","NAVER","KR","FinTech","KRW"),
        ("RELIANCE.NS","Reliance","IN","Energy","INR"), ("TCS.NS","TCS","IN","FinTech","INR"),
        ("HDFCBANK.NS","HDFC Bank","IN","FinTech","INR"), ("INFY.NS","Infosys","IN","FinTech","INR"),
        ("RY.TO","Royal Bank of Canada","CA","FinTech","CAD"), ("TD.TO","TD Bank","CA","FinTech","CAD"),
        ("SHOP.TO","Shopify","CA","FinTech","CAD"), ("CNQ.TO","Canadian Natural","CA","Energy","CAD"),
    ]
    for tk, nm, rg, sc, cur in fallback_extra:
        out.append({"ticker": tk, "name": nm, "region": rg, "sector": sc, "currency": cur})
    return out


def fetch_china_a_all() -> List[Dict[str, str]]:
    """追加シャード cn_all: AkShare が利用可能なら上海/深圳A株全銘柄を取得（不可時は主要指数へフォールバック）"""
    rows: List[Dict[str, str]] = []
    try:
        import akshare as ak  # type: ignore
        df = ak.stock_info_a_code_name()
        if df is not None and not df.empty:
            for _, r in df.iterrows():
                code = str(r.get("code", "")).strip()
                name = str(r.get("name", code)).strip()[:40] or code
                if not re.fullmatch(r"\d{6}", code):
                    continue
                if code.startswith(("60", "68")):
                    sym = f"{code}.SS"
                elif code.startswith(("00", "30")):
                    sym = f"{code}.SZ"
                else:
                    continue
                rows.append({
                    "ticker": sym,
                    "name": name,
                    "region": "CN",
                    "sector": "A_SHARE",
                    "currency": "CNY",
                })
            # Cap at 1,800 per run to stay well within GitHub Actions timeout
            if len(rows) > 5000:
                rows = rows[:5000]
            print(f"[CN:ALL] AkShare から実在A株 {len(rows)} 銘柄取得")
            return rows
    except Exception as e:
        print(f"[CN:ALL] AkShare未利用/失敗、既存中国指数へフォールバック ({e})")
    return fetch_china_indices()


def fetch_taiwan_all() -> List[Dict[str, str]]:
    """追加シャード tw_all: 台湾証券取引所(TWSE)公式OpenAPIから全上場普通株を取得"""
    url = "https://openapi.twse.com.tw/v1/exchangeReport/STOCK_DAY_ALL"
    try:
        r = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=25)
        r.raise_for_status()
        data = r.json()
        rows: List[Dict[str, str]] = []
        if isinstance(data, list):
            for item in data:
                code = str(item.get("Code", "")).strip()
                name = str(item.get("Name", code)).strip()[:40] or code
                if re.fullmatch(r"\d{4}", code):
                    rows.append({
                        "ticker": f"{code}.TW",
                        "name": name,
                        "region": "TW",
                        "sector": "TWSE",
                        "currency": "TWD",
                    })
        if rows:
            print(f"[TW:TWSE_ALL] 公式OpenAPIから実在 {len(rows)} 銘柄取得")
            return rows
    except Exception as e:
        print(f"[TW:TWSE_ALL] 公式OpenAPI失敗、Taiwan50へフォールバック ({e})")
    return scrape_wiki_index("TW:TW50", "https://en.wikipedia.org/wiki/Taiwan_50_Index",
                             ["ticker", "code", "symbol"], norm_with_suffix(".TW"), "TW", "TWD")


def fetch_korea_all() -> List[Dict[str, str]]:
    """追加シャード kr_all: KOSPI200 / KOSDAQ150（Wikipedia＋主要株フォールバック）"""
    out: List[Dict[str, str]] = []
    out.extend(scrape_wiki_index("KR:KOSPI200", "https://en.wikipedia.org/wiki/KOSPI_200",
                                 ["ticker", "code", "symbol"], norm_with_suffix(".KS"), "KR", "KRW"))
    out.extend(scrape_wiki_index("KR:KOSDAQ150", "https://en.wikipedia.org/wiki/KOSDAQ",
                                 ["ticker", "code", "symbol"], norm_with_suffix(".KQ"), "KR", "KRW"))
    for tk, nm, sc in [
        ("005930.KS","Samsung Electronics","Semis"), ("000660.KS","SK Hynix","Semis"),
        ("373220.KS","LG Energy Solution","PowerGrid"), ("207940.KS","Samsung Biologics","Healthcare"),
        ("005380.KS","Hyundai Motor","Industrials"), ("000270.KS","Kia","Industrials"),
        ("068270.KS","Celltrion","Healthcare"), ("005490.KS","POSCO Holdings","Materials"),
        ("035420.KS","NAVER","FinTech"), ("035720.KS","Kakao","FinTech"),
        ("105560.KS","KB Financial","FinTech"), ("055550.KS","Shinhan Financial","FinTech"),
    ]:
        out.append({"ticker": tk, "name": nm, "region": "KR", "sector": sc, "currency": "KRW"})
    return out


def fetch_eu_more() -> List[Dict[str, str]]:
    """追加シャード eu_more: 欧州広域・新興欧州・中東・南アフリカ主力指数"""
    out: List[Dict[str, str]] = []
    out.extend(scrape_wiki_index("EU:FTSE_AIM100", "https://en.wikipedia.org/wiki/FTSE_AIM_100_Index",
                                 ["ticker", "epic", "symbol"], norm_with_suffix(".L"), "EU", "GBP"))
    out.extend(scrape_wiki_index("EU:WIG20", "https://en.wikipedia.org/wiki/WIG20",
                                 ["ticker", "symbol"], norm_with_suffix(".WA"), "EU", "EUR"))
    out.extend(scrape_wiki_index("EU:BIST30", "https://en.wikipedia.org/wiki/BIST_30",
                                 ["ticker", "symbol"], norm_with_suffix(".IS"), "EU", "USD"))
    out.extend(scrape_wiki_index("EU:TA35", "https://en.wikipedia.org/wiki/TA-35_Index",
                                 ["ticker", "symbol"], norm_with_suffix(".TA"), "EU", "USD"))
    out.extend(scrape_wiki_index("EU:STOXX50", "https://en.wikipedia.org/wiki/EURO_STOXX_50",
                                 ["ticker", "symbol"], lambda s: s.strip().upper(), "EU", "EUR"))
    out.extend(scrape_wiki_index("EU:MID_ITALY", "https://en.wikipedia.org/wiki/FTSE_Italia_Mid_Cap",
                                 ["ticker", "symbol"], norm_with_suffix(".MI"), "EU", "EUR"))
    out.extend(scrape_wiki_index("EU:IBEX_MED", "https://en.wikipedia.org/wiki/IBEX_Medium_Cap",
                                 ["ticker", "symbol"], norm_with_suffix(".MC"), "EU", "EUR"))
    out.extend(scrape_wiki_index("EU:PSI", "https://en.wikipedia.org/wiki/PSI_(stock_market_index)",
                                 ["ticker", "symbol"], norm_with_suffix(".LS"), "EU", "EUR"))
    return out


def fetch_latam_apac() -> List[Dict[str, str]]:
    """追加シャード latam_apac: 台湾TPEx(OTC)公式OpenAPI + 中南米・ASX拡大"""
    out: List[Dict[str, str]] = []
    # Taiwan TPEx official OpenAPI (~800+ .TWO stocks) with retry
    tpex_url = "https://www.tpex.org.tw/openapi/v1/tpex_mainboard_daily_close_quotes"
    tpex_cnt = 0
    for attempt in range(2):
        try:
            r = requests.get(tpex_url, headers={"User-Agent": USER_AGENT}, timeout=40)
            r.raise_for_status()
            data = r.json()
            if isinstance(data, list):
                for item in data:
                    code = str(item.get("SecuritiesCompanyCode", "")).strip()
                    name = str(item.get("CompanyName", code)).strip()[:40] or code
                    if re.fullmatch(r"\d{4}", code):
                        out.append({
                            "ticker": f"{code}.TWO",
                            "name": name,
                            "region": "TW",
                            "sector": "TPEx",
                            "currency": "TWD",
                        })
                        tpex_cnt += 1
            print(f"[TW:TPEX_ALL] 公式OpenAPIから実在 {tpex_cnt} 銘柄取得")
            break
        except Exception as e:
            if attempt == 1:
                print(f"[TW:TPEX_ALL] スキップ ({e})")
            else:
                time.sleep(2.0)

    # Working Wikipedia index URLs (404 URLs replaced)
    out.extend(scrape_wiki_index("BR:IBOV_EX", "https://en.wikipedia.org/wiki/List_of_companies_in_the_Ibovespa",
                                 ["ticker", "symbol", "code"], norm_with_suffix(".SA"), "BR", "BRL"))
    out.extend(scrape_wiki_index("MX:IPC_EX", "https://en.wikipedia.org/wiki/%C3%8Dndice_de_Precios_y_Cotizaciones",
                                 ["ticker", "symbol"], norm_with_suffix(".MX"), "BR", "MXN"))
    out.extend(scrape_wiki_index("AU:ASX200_LA", "https://en.wikipedia.org/wiki/S%26P/ASX_200",
                                 ["code", "ticker", "symbol"], norm_asx, "ASIA", "AUD"))
    # Core real LATAM fallback so a TPEx timeout never fails the whole shard
    for tk, nm, rg, sc, cur in [
        ("PETR4.SA", "Petrobras", "BR", "Energy", "BRL"),
        ("VALE3.SA", "Vale", "BR", "Materials", "BRL"),
        ("ITUB4.SA", "Itau Unibanco", "BR", "FinTech", "BRL"),
        ("BBDC4.SA", "Banco Bradesco", "BR", "FinTech", "BRL"),
        ("WEGE3.SA", "WEG", "BR", "Industrials", "BRL"),
        ("ABEV3.SA", "Ambev", "BR", "Consumer", "BRL"),
        ("FEMSAUBD.MX", "FEMSA", "BR", "Consumer", "MXN"),
        ("WALMEX.MX", "Walmart de Mexico", "BR", "Consumer", "MXN"),
        ("AMXB.MX", "America Movil", "BR", "PowerGrid", "MXN"),
        ("GFNORTEO.MX", "Grupo Financiero Banorte", "BR", "FinTech", "MXN"),
    ]:
        out.append({"ticker": tk, "name": nm, "region": rg, "sector": sc, "currency": cur})
    return out


def fetch_us_adr_etf() -> List[Dict[str, str]]:
    """追加シャード us_otc_adr: 主要グローバルADR＋セクター/国別ETF（マクロ比較・分散運用用）"""
    items = [
        # Core Benchmark & Sector ETFs
        ("SPY","SPDR S&P 500 ETF","US","ETF","USD"), ("QQQ","Invesco QQQ","US","ETF","USD"),
        ("IWM","iShares Russell 2000","US","ETF","USD"), ("DIA","SPDR Dow Jones","US","ETF","USD"),
        ("VOO","Vanguard S&P 500","US","ETF","USD"), ("VTI","Vanguard Total Stock","US","ETF","USD"),
        ("VT","Vanguard Total World","US","ETF","USD"), ("EEM","iShares Emerging Markets","US","ETF","USD"),
        ("EWJ","iShares MSCI Japan","JP","ETF","USD"), ("FXI","iShares China Large-Cap","CN","ETF","USD"),
        ("KWEB","KraneShares China Internet","CN","ETF","USD"), ("INDA","iShares MSCI India","IN","ETF","USD"),
        ("EWT","iShares MSCI Taiwan","TW","ETF","USD"), ("EWY","iShares MSCI South Korea","KR","ETF","USD"),
        ("VGK","Vanguard FTSE Europe","EU","ETF","USD"), ("GLD","SPDR Gold Shares","US","ETF","USD"),
        ("SLV","iShares Silver Trust","US","ETF","USD"), ("TLT","iShares 20+ Year Treasury","US","ETF","USD"),
        ("HYG","iShares High Yield Bond","US","ETF","USD"), ("SMH","VanEck Semiconductor ETF","US","ETF","USD"),
        ("SOXX","iShares Semiconductor ETF","US","ETF","USD"),
        ("XLK","Tech Select Sector","US","ETF","USD"), ("XLF","Financial Select Sector","US","ETF","USD"),
        ("XLV","Health Care Select Sector","US","ETF","USD"), ("XLE","Energy Select Sector","US","ETF","USD"),
        ("XLI","Industrial Select Sector","US","ETF","USD"), ("XLP","Consumer Staples Sector","US","ETF","USD"),
        ("XLY","Consumer Discret Sector","US","ETF","USD"), ("XLU","Utilities Select Sector","US","ETF","USD"),
        ("XLB","Materials Select Sector","US","ETF","USD"), ("XLC","Comm Services Sector","US","ETF","USD"),
        ("XLRE","Real Estate Select Sector","US","ETF","USD"),
        # Major Global ADRs
        ("TSM","TSMC ADR","TW","Semis","USD"), ("ASML","ASML ADR","EU","Semis","USD"),
        ("NVO","Novo Nordisk ADR","EU","Healthcare","USD"), ("SAP","SAP ADR","EU","FinTech","USD"),
        ("AZN","AstraZeneca ADR","EU","Healthcare","USD"), ("SHEL","Shell ADR","EU","Energy","USD"),
        ("BABA","Alibaba ADR","CN","Consumer","USD"), ("PDD","PDD Holdings ADR","CN","Consumer","USD"),
        ("JD","JD.com ADR","CN","Consumer","USD"), ("BIDU","Baidu ADR","CN","FinTech","USD"),
        ("NTES","NetEase ADR","CN","Consumer","USD"), ("LI","Li Auto ADR","CN","Industrials","USD"),
        ("NIO","NIO ADR","CN","Industrials","USD"), ("XPEV","XPeng ADR","CN","Industrials","USD"),
        ("SE","Sea Limited ADR","ASIA","FinTech","USD"), ("GRAB","Grab Holdings","ASIA","FinTech","USD"),
        ("MELI","MercadoLibre","BR","Consumer","USD"), ("NU","Nu Holdings","BR","FinTech","USD"),
        ("VALE","Vale ADR","BR","Materials","USD"), ("PBR","Petrobras ADR","BR","Energy","USD"),
        ("HDB","HDFC Bank ADR","IN","FinTech","USD"), ("IBN","ICICI Bank ADR","IN","FinTech","USD"),
        ("INFY","Infosys ADR","IN","FinTech","USD"), ("TM","Toyota ADR","JP","Industrials","USD"),
        ("SONY","Sony ADR","JP","Consumer","USD"), ("MUFG","MUFG ADR","JP","FinTech","USD"),
    ]
    return [{"ticker": t, "name": n, "region": rg, "sector": sc, "currency": c} for t, n, rg, sc, c in items]


def fetch_eu_nordic_adr() -> List[Dict[str, str]]:
    """追加シャード eu_nordic_adr: 北欧・スイス・オランダ・ベルギー中堅指数拡大"""
    out: List[Dict[str, str]] = []
    out.extend(scrape_wiki_index("EU:AMX", "https://en.wikipedia.org/wiki/AMX_index",
                                 ["ticker", "symbol"], norm_with_suffix(".AS"), "EU", "EUR"))
    out.extend(scrape_wiki_index("EU:SMI_MID", "https://en.wikipedia.org/wiki/SMIM",
                                 ["ticker", "symbol"], norm_with_suffix(".SW"), "EU", "CHF"))
    out.extend(scrape_wiki_index("EU:OMX_S30", "https://en.wikipedia.org/wiki/OMX_Stockholm_30",
                                 ["ticker", "symbol"], norm_with_suffix(".ST"), "EU", "SEK"))
    out.extend(scrape_wiki_index("EU:OMX_H25", "https://en.wikipedia.org/wiki/OMX_Helsinki_25",
                                 ["ticker", "symbol"], norm_with_suffix(".HE"), "EU", "EUR"))
    out.extend(scrape_wiki_index("EU:ATX", "https://en.wikipedia.org/wiki/Austrian_Traded_Index",
                                 ["ticker", "symbol"], norm_with_suffix(".VI"), "EU", "EUR"))
    out.extend(scrape_wiki_index("EU:OBX", "https://en.wikipedia.org/wiki/OBX_Index",
                                 ["ticker", "symbol"], norm_with_suffix(".OL"), "EU", "EUR"))
    return out


def fetch_hk_expand() -> List[Dict[str, str]]:
    """追加シャード hk_expand: 香港ハンセン総合・H株・大型テック/医薬/REIT拡大"""
    out: List[Dict[str, str]] = []
    out.extend(scrape_wiki_index("HK:HSI_EX", "https://en.wikipedia.org/wiki/Hang_Seng_Index",
                                 ["ticker", "code", "stock code"], norm_hk, "HK", "HKD"))
    out.extend(scrape_wiki_index("HK:HSCEI_EX", "https://en.wikipedia.org/wiki/Hang_Seng_China_Enterprises_Index",
                                 ["ticker", "code", "stock code"], norm_hk, "HK", "HKD"))
    out.extend(scrape_wiki_index("HK:HSTECH_EX", "https://en.wikipedia.org/wiki/Hang_Seng_Tech_Index",
                                 ["ticker", "code", "stock code"], norm_hk, "HK", "HKD"))
    for tk, nm, sc in [
        ("0700.HK","Tencent","FinTech"), ("9988.HK","Alibaba","Consumer"), ("3690.HK","Meituan","Consumer"),
        ("1810.HK","Xiaomi","Consumer"), ("1211.HK","BYD","Industrials"), ("1299.HK","AIA Group","FinTech"),
        ("0941.HK","China Mobile","PowerGrid"), ("0005.HK","HSBC HK","FinTech"), ("0388.HK","HKEX","FinTech"),
        ("0883.HK","CNOOC","Energy"), ("0939.HK","CCB","FinTech"), ("1398.HK","ICBC","FinTech"),
        ("3988.HK","BOC","FinTech"), ("2318.HK","Ping An","FinTech"), ("9618.HK","JD.com","Consumer"),
        ("9888.HK","Baidu","FinTech"), ("9999.HK","NetEase","Consumer"), ("9626.HK","Bilibili","Consumer"),
        ("2015.HK","Li Auto","Industrials"), ("9868.HK","XPeng","Industrials"), ("9866.HK","NIO","Industrials"),
        ("0981.HK","SMIC","Semis"), ("1024.HK","Kuaishou","Consumer"), ("2269.HK","WuXi Bio","Healthcare"),
        ("2382.HK","Sunny Optical","Industrials"), ("0823.HK","Link REIT","RealEstate"),
        ("0016.HK","SHK Properties","RealEstate"), ("0001.HK","CK Hutchison","Industrials"),
        ("0002.HK","CLP Holdings","PowerGrid"), ("0003.HK","HK & China Gas","PowerGrid"),
    ]:
        out.append({"ticker": tk, "name": nm, "region": "HK", "sector": sc, "currency": "HKD"})
    return out


def fetch_sea_me_af() -> List[Dict[str, str]]:
    """追加シャード sea_me_af: 東南アジア・南アフリカ・中東の主力指数拡大"""
    out: List[Dict[str, str]] = []
    out.extend(scrape_wiki_index("ASIA:SET100", "https://en.wikipedia.org/wiki/SET50_Index_and_SET100_Index",
                                 ["ticker", "symbol"], norm_with_suffix(".BK"), "ASIA", "USD"))
    out.extend(scrape_wiki_index("ASIA:KLCI", "https://en.wikipedia.org/wiki/FTSE_Bursa_Malaysia_KLCI",
                                 ["ticker", "code", "symbol"], norm_with_suffix(".KL"), "ASIA", "USD"))
    out.extend(scrape_wiki_index("ASIA:STI", "https://en.wikipedia.org/wiki/Straits_Times_Index",
                                 ["ticker", "symbol"], norm_with_suffix(".SI"), "ASIA", "SGD"))
    out.extend(scrape_wiki_index("EU:JSE40", "https://en.wikipedia.org/wiki/FTSE/JSE_Top_40_Index",
                                 ["ticker", "code", "symbol"], norm_with_suffix(".JO"), "EU", "USD"))
    out.extend(scrape_wiki_index("EU:TASI", "https://en.wikipedia.org/wiki/Tadawul",
                                 ["ticker", "symbol"], norm_with_suffix(".SR"), "EU", "USD"))
    return out


def fetch_ca_mid() -> List[Dict[str, str]]:
    """追加シャード ca_mid: カナダ TSX Composite / 資源・金融中堅拡大"""
    out: List[Dict[str, str]] = []
    out.extend(scrape_wiki_index("CA:TSX_COMP_EX", "https://en.wikipedia.org/wiki/S%26P/TSX_Composite_Index",
                                 ["ticker", "symbol"], norm_with_suffix(".TO"), "CA", "CAD"))
    for tk, nm, sc in [
        ("RY.TO","Royal Bank of Canada","FinTech"), ("TD.TO","TD Bank","FinTech"),
        ("BNS.TO","Scotiabank","FinTech"), ("BMO.TO","Bank of Montreal","FinTech"),
        ("CM.TO","CIBC","FinTech"), ("ENB.TO","Enbridge","Energy"),
        ("CNQ.TO","Canadian Natural","Energy"), ("SU.TO","Suncor Energy","Energy"),
        ("CP.TO","Canadian Pacific KC","Industrials"), ("CNR.TO","CN Railway","Industrials"),
        ("SHOP.TO","Shopify","FinTech"), ("CSU.TO","Constellation Software","FinTech"),
        ("AEM.TO","Agnico Eagle","Materials"), ("ABX.TO","Barrick Gold","Materials"),
        ("NTR.TO","Nutrien","Materials"), ("ATD.TO","Alimentation Couche-Tard","Consumer"),
    ]:
        out.append({"ticker": tk, "name": nm, "region": "CA", "sector": sc, "currency": "CAD"})
    return out


def fetch_in_mid() -> List[Dict[str, str]]:
    """追加シャード in_bse_more: インド BSE SENSEX / NIFTY主要銘柄 (.BO/.NS補完)"""
    out: List[Dict[str, str]] = []
    out.extend(scrape_wiki_index("IN:BSE_SENSEX", "https://en.wikipedia.org/wiki/BSE_SENSEX",
                                 ["symbol", "ticker", "bse code", "code"], norm_with_suffix(".BO"), "IN", "INR"))
    out.extend(scrape_wiki_index("IN:NIFTY50_BO", "https://en.wikipedia.org/wiki/NIFTY_50",
                                 ["symbol", "ticker"], norm_with_suffix(".NS"), "IN", "INR"))
    out.extend(scrape_wiki_index("IN:NIFTYNEXT50_BO", "https://en.wikipedia.org/wiki/NIFTY_Next_50",
                                 ["symbol", "ticker"], norm_with_suffix(".NS"), "IN", "INR"))
    return out


def fetch_au_nz_all() -> List[Dict[str, str]]:
    """追加シャード au_nz_all: 豪州 S&P/ASX 200・300 / NZ NZX 50 拡大"""
    out: List[Dict[str, str]] = []
    out.extend(scrape_wiki_index("AU:ASX200_EX", "https://en.wikipedia.org/wiki/S%26P/ASX_200",
                                 ["code", "ticker", "symbol"], norm_asx, "AU", "AUD"))
    out.extend(scrape_wiki_index("AU:ASX300", "https://en.wikipedia.org/wiki/S%26P/ASX_300",
                                 ["code", "ticker", "symbol"], norm_asx, "AU", "AUD"))
    out.extend(scrape_wiki_index("NZ:NZX50", "https://en.wikipedia.org/wiki/S%26P/NZX_50_Index",
                                 ["ticker", "symbol", "code"], norm_with_suffix(".NZ"), "AU", "NZD"))
    return out


def fetch_eu_small_adr() -> List[Dict[str, str]]:
    """追加シャード eu_small_adr: 欧州・中東・新興国主要指数拡大"""
    out: List[Dict[str, str]] = []
    out.extend(scrape_wiki_index("EU:IBEX35", "https://en.wikipedia.org/wiki/IBEX_35",
                                 ["ticker", "symbol"], norm_with_suffix(".MC"), "EU", "EUR"))
    out.extend(scrape_wiki_index("EU:FTSEMIB", "https://en.wikipedia.org/wiki/FTSE_MIB",
                                 ["ticker", "symbol"], norm_with_suffix(".MI"), "EU", "EUR"))
    out.extend(scrape_wiki_index("EU:WIG20", "https://en.wikipedia.org/wiki/WIG20",
                                 ["ticker", "symbol"], norm_with_suffix(".WA"), "EU", "PLN"))
    out.extend(scrape_wiki_index("EU:TA35", "https://en.wikipedia.org/wiki/TA-35_Index",
                                 ["ticker", "symbol"], norm_with_suffix(".TA"), "EU", "ILS"))
    out.extend(scrape_wiki_index("EU:BIST30", "https://en.wikipedia.org/wiki/BIST_30",
                                 ["ticker", "symbol"], norm_with_suffix(".IS"), "EU", "TRY"))
    return out


def fetch_us_sp_all() -> List[Dict[str, str]]:
    """追加シャード us_sp_all: 米国 S&P 500/400/600 & Nasdaq-100 中核補完"""
    out: List[Dict[str, str]] = []
    out.extend(scrape_wiki_index("US:SP500_EX", "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies",
                                 ["symbol", "ticker"], lambda s: s.upper().replace(".", "-"), "US", "USD"))
    out.extend(scrape_wiki_index("US:SP400", "https://en.wikipedia.org/wiki/List_of_S%26P_400_companies",
                                 ["symbol", "ticker"], lambda s: s.upper().replace(".", "-"), "US", "USD"))
    out.extend(scrape_wiki_index("US:SP600", "https://en.wikipedia.org/wiki/List_of_S%26P_600_companies",
                                 ["symbol", "ticker"], lambda s: s.upper().replace(".", "-"), "US", "USD"))
    out.extend(scrape_wiki_index("US:NDX100", "https://en.wikipedia.org/wiki/Nasdaq-100",
                                 ["ticker", "symbol"], lambda s: s.upper().replace(".", "-"), "US", "USD"))
    return out


def fetch_asia_em_more() -> List[Dict[str, str]]:
    """追加シャード asia_em_more: 東南アジア・南ア・中南米主要指数拡大"""
    out: List[Dict[str, str]] = []
    out.extend(scrape_wiki_index("SEA:STI", "https://en.wikipedia.org/wiki/Straits_Times_Index",
                                 ["ticker", "symbol", "stock code"], norm_with_suffix(".SI"), "HK", "SGD"))
    out.extend(scrape_wiki_index("SEA:KLCI", "https://en.wikipedia.org/wiki/FTSE_Bursa_Malaysia_KLCI",
                                 ["ticker", "symbol", "code"], norm_with_suffix(".KL"), "HK", "MYR"))
    out.extend(scrape_wiki_index("SEA:SET50", "https://en.wikipedia.org/wiki/SET50_Index_and_SET100_Index",
                                 ["symbol", "ticker"], norm_with_suffix(".BK"), "HK", "THB"))
    out.extend(scrape_wiki_index("SEA:LQ45", "https://en.wikipedia.org/wiki/LQ45",
                                 ["ticker", "symbol", "code"], norm_with_suffix(".JK"), "HK", "IDR"))
    out.extend(scrape_wiki_index("EM:IPC", "https://en.wikipedia.org/wiki/%C3%8Dndice_de_Precios_y_Cotizaciones",
                                 ["ticker", "symbol"], norm_with_suffix(".MX"), "US", "MXN"))
    out.extend(scrape_wiki_index("EM:JSE40", "https://en.wikipedia.org/wiki/FTSE/JSE_Top_40_Index",
                                 ["ticker", "symbol", "code"], norm_with_suffix(".JO"), "EU", "ZAR"))
    return out


def fetch_eu_core_all() -> List[Dict[str, str]]:
    """追加シャード eu_core_all: 欧州中核・中型株指数拡大"""
    out: List[Dict[str, str]] = []
    out.extend(scrape_wiki_index("EU:FTSE250", "https://en.wikipedia.org/wiki/FTSE_250_Index",
                                 ["ticker", "epic", "symbol"], norm_with_suffix(".L"), "EU", "GBP"))
    out.extend(scrape_wiki_index("EU:MDAX", "https://en.wikipedia.org/wiki/MDAX",
                                 ["ticker", "symbol"], norm_with_suffix(".DE"), "EU", "EUR"))
    out.extend(scrape_wiki_index("EU:AEX", "https://en.wikipedia.org/wiki/AEX_index",
                                 ["ticker", "symbol"], norm_with_suffix(".AS"), "EU", "EUR"))
    out.extend(scrape_wiki_index("EU:BEL20", "https://en.wikipedia.org/wiki/BEL_20",
                                 ["ticker", "symbol"], norm_with_suffix(".BR"), "EU", "EUR"))
    out.extend(scrape_wiki_index("EU:SMI", "https://en.wikipedia.org/wiki/Swiss_Market_Index",
                                 ["ticker", "symbol"], norm_with_suffix(".SW"), "EU", "CHF"))
    out.extend(scrape_wiki_index("EU:OMXS30", "https://en.wikipedia.org/wiki/OMX_Stockholm_30",
                                 ["ticker", "symbol"], norm_with_suffix(".ST"), "EU", "SEK"))
    return out


def fetch_global_etf_macro() -> List[Dict[str, str]]:
    """追加シャード global_etf_macro: 世界の主要セクター・国別・資産クラスETF"""
    etfs = [
        ("SPY", "SPDR S&P 500 ETF", "US", "USD"), ("QQQ", "Invesco QQQ Trust", "US", "USD"),
        ("IWM", "iShares Russell 2000", "US", "USD"), ("DIA", "SPDR Dow Jones", "US", "USD"),
        ("VTI", "Vanguard Total Stock", "US", "USD"), ("VOO", "Vanguard S&P 500", "US", "USD"),
        ("EFA", "iShares MSCI EAFE", "EU", "USD"), ("EEM", "iShares MSCI EM", "HK", "USD"),
        ("TLT", "iShares 20+ Year Treasury", "US", "USD"), ("IEF", "iShares 7-10 Year Treasury", "US", "USD"),
        ("SHY", "iShares 1-3 Year Treasury", "US", "USD"), ("LQD", "iShares Inv Grade Corp Bond", "US", "USD"),
        ("HYG", "iShares High Yield Corp Bond", "US", "USD"), ("GLD", "SPDR Gold Shares", "US", "USD"),
        ("SLV", "iShares Silver Trust", "US", "USD"), ("USO", "United States Oil Fund", "US", "USD"),
        ("VNQ", "Vanguard Real Estate ETF", "US", "USD"), ("SCHD", "Schwab US Dividend Equity", "US", "USD"),
        ("VIG", "Vanguard Dividend Apprec", "US", "USD"), ("SMH", "VanEck Semiconductor ETF", "US", "USD"),
        ("SOXX", "iShares Semiconductor ETF", "US", "USD"), ("XLK", "Tech Select Sector SPDR", "US", "USD"),
        ("XLF", "Financial Select SPDR", "US", "USD"), ("XLV", "Health Care Select SPDR", "US", "USD"),
        ("XLE", "Energy Select SPDR", "US", "USD"), ("XLI", "Industrial Select SPDR", "US", "USD"),
        ("XLP", "Consumer Staples SPDR", "US", "USD"), ("XLY", "Consumer Discret SPDR", "US", "USD"),
        ("XLU", "Utilities Select SPDR", "US", "USD"), ("XLB", "Materials Select SPDR", "US", "USD"),
        ("XLRE", "Real Estate Select SPDR", "US", "USD"), ("XLC", "Comm Services SPDR", "US", "USD"),
        ("EWJ", "iShares MSCI Japan", "JP", "USD"), ("FXI", "iShares China Large-Cap", "HK", "USD"),
        ("INDA", "iShares MSCI India", "IN", "USD"), ("EWT", "iShares MSCI Taiwan", "TW", "USD"),
        ("EWY", "iShares MSCI South Korea", "KR", "USD"), ("EWG", "iShares MSCI Germany", "EU", "USD"),
        ("EWU", "iShares MSCI UK", "EU", "USD"), ("EWC", "iShares MSCI Canada", "CA", "USD"),
        ("EWA", "iShares MSCI Australia", "AU", "USD"), ("EWZ", "iShares MSCI Brazil", "US", "USD"),
        ("1306.T", "TOPIX連動型上場投信", "JP", "JPY"), ("1321.T", "日経225連動型上場投信", "JP", "JPY"),
        ("1489.T", "NF日経高配当50 ETF", "JP", "JPY"), ("1540.T", "純金上場信託", "JP", "JPY"),
        ("2558.T", "MAXIS米国株式(S&P500)", "JP", "JPY"), ("2631.T", "MAXISナスダック100", "JP", "JPY"),
    ]
    return [{"ticker": tk, "name": nm, "region": rg, "sector": "ETF", "currency": cur} for tk, nm, rg, cur in etfs]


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



def fetch_macro_returns() -> Dict[str, pd.Series]:
    """マクロ4指標（ドル円・米10年債・原油・半導体指数）の1年日次リターンを取得"""
    symbols = {
        "fxTail": "JPY=X",
        "rateSens": "^TNX",
        "oilSens": "CL=F",
        "semiCycle": "^SOX",
        "__spy": "^GSPC",
    }
    out: Dict[str, pd.Series] = {}
    try:
        data = yf.download(
            tickers=list(symbols.values()),
            period="1y",
            interval="1d",
            group_by="ticker",
            auto_adjust=True,
            threads=True,
            progress=False,
        )
        for key, sym in symbols.items():
            try:
                sub = data[sym] if isinstance(data.columns, pd.MultiIndex) else data
                if sub is None or sub.empty or "Close" not in sub.columns:
                    continue
                r = pd.to_numeric(sub["Close"], errors="coerce").dropna().pct_change().dropna()
                if len(r) >= 40:
                    # Normalize tz-aware index to date strings for safe alignment across timezones
                    r.index = pd.Index([str(ix)[:10] for ix in r.index])
                    r = r[~r.index.duplicated(keep="last")]
                    out[key] = r
            except Exception:
                continue
        print(f"[MACRO] 取得成功: {list(out.keys())}")
    except Exception as e:
        print(f"[MACRO] 取得スキップ ({e})")
    return out


def fetch_india_nse_all() -> List[Dict[str, str]]:
    """インドNSE公式 EQUITY_L.csv から上場普通株（約2,000銘柄）を取得"""
    url = "https://archives.nseindia.com/content/equities/EQUITY_L.csv"
    try:
        r = requests.get(url, headers={
            "User-Agent": USER_AGENT,
            "Accept": "text/csv,*/*",
            "Referer": "https://www.nseindia.com/",
        }, timeout=25)
        r.raise_for_status()
        df = pd.read_csv(StringIO(r.text))
        df.columns = [str(c).strip().upper() for c in df.columns]
        if "SYMBOL" not in df.columns:
            raise RuntimeError("SYMBOL column missing")
        rows: List[Dict[str, str]] = []
        for _, row in df.iterrows():
            series = str(row.get("SERIES", "EQ")).strip().upper()
            if series and series != "EQ":
                continue
            sym = str(row.get("SYMBOL", "")).strip().upper()
            if not re.fullmatch(r"[A-Z0-9&\-]+", sym):
                continue
            name = str(row.get("NAME OF COMPANY", sym)).strip()[:60] or sym
            rows.append({
                "ticker": f"{sym}.NS",
                "name": name,
                "region": "IN",
                "sector": "NSE",
                "currency": "INR",
            })
        print(f"[IN:NSE_ALL] 公式CSVから実在 {len(rows)} 銘柄取得")
        return rows
    except Exception as e:
        print(f"[IN:NSE_ALL] 公式CSV取得失敗、NIFTY主要銘柄へフォールバック ({e})")
        fb = []
        fb.extend(scrape_wiki_index("IN:NIFTY50", "https://en.wikipedia.org/wiki/NIFTY_50",
                                    ["ticker", "symbol"], norm_with_suffix(".NS"), "IN", "INR"))
        fb.extend(scrape_wiki_index("IN:NIFTYNEXT50", "https://en.wikipedia.org/wiki/NIFTY_Next_50",
                                    ["ticker", "symbol"], norm_with_suffix(".NS"), "IN", "INR"))
        return fb


def enrich_top_fundamentals(merged: List[Dict], limit: int = 300) -> int:
    """スコア上位の流動銘柄に限り yfinance .info から実ファンダメンタルを補完 (+4ファクター + 配当)"""
    def rank_key(rec: Dict) -> float:
        m = rec.get("momentum") or 0.0
        s = rec.get("sortino") or 0.0
        l = rec.get("liqGuard") or -1.0
        return float(m) * 0.4 + float(s) * 0.4 + float(l) * 0.2

    cands = [r for r in merged if r.get("price") and r.get("liqGuard") is not None]
    cands.sort(key=rank_key, reverse=True)
    targets = cands[:limit]
    ok = 0
    for rec in targets:
        tk = rec.get("ticker", "")
        if not tk:
            continue
        try:
            info = yf.Ticker(tk).info
            if not isinstance(info, dict):
                continue
            updated = False
            pe = safe_float(info.get("forwardPE") or info.get("trailingPE"))
            if pe is not None and 0 < pe < 200:
                rec["value"] = round(clamp((22.0 - pe) / 18.0), 3)
                updated = True
            rg = safe_float(info.get("revenueGrowth"))
            eg = safe_float(info.get("earningsGrowth"))
            g_vals = [v for v in (rg, eg) if v is not None and -1.0 < v < 5.0]
            if g_vals:
                rec["growth"] = round(clamp((sum(g_vals) / len(g_vals)) / 0.25), 3)
                updated = True
            roe = safe_float(info.get("returnOnEquity"))
            if roe is not None and -1.0 < roe < 3.0:
                rec["roeStab"] = round(clamp((roe - 0.08) / 0.18), 3)
                updated = True
            fcf = safe_float(info.get("freeCashflow"))
            mc = safe_float(info.get("marketCap"))
            if fcf is not None and mc is not None and mc > 0:
                fcf_y = fcf / mc
                rec["fcf"] = round(clamp(fcf_y / 0.08), 3)
                updated = True
            # 22. esgQual: 財務健全性・収益質スコア (自己資本利益率/利益率/負債比率の実数値から算出)
            pm = safe_float(info.get("profitMargins"))
            dte = safe_float(info.get("debtToEquity"))
            if pm is not None or dte is not None:
                eq_parts = []
                if pm is not None and -1.0 < pm < 1.0:
                    eq_parts.append(clamp((pm - 0.05) / 0.20))
                if dte is not None and 0 <= dte < 600:
                    eq_parts.append(clamp((100.0 - dte) / 120.0))
                if eq_parts:
                    rec["esgQual"] = round(sum(eq_parts) / len(eq_parts), 3)
                    updated = True
            dy = safe_float(info.get("dividendYield"))
            if dy is not None and 0 <= dy < 0.30:
                rec["divYield"] = round(dy * 100.0, 2)
            elif dy is not None and 0.30 <= dy < 30:
                rec["divYield"] = round(dy, 2)
            if updated:
                ok += 1
        except Exception:
            continue
    print(f"[FUNDAMENTALS] 上位 {len(targets)} 銘柄中 {ok} 銘柄の実業績データを補完")
    return ok


def compute_real_indicators(df: pd.DataFrame, fx_to_jpy: Optional[float] = None, macro_rets: Optional[Dict[str, pd.Series]] = None) -> Optional[Dict[str, float]]:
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
            out["rsi14"] = round(rsi, 1)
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

    # 11-14. マクロ感応度4ファクター (実リターンとの120日ピアソン相関係数)
    if macro_rets and len(rets) >= 40:
        sr = rets.iloc[-120:].copy()
        sr.index = pd.Index([str(ix)[:10] for ix in sr.index])
        sr = sr[~sr.index.duplicated(keep="last")]
        for mk, mr in macro_rets.items():
            if mk == "__spy":
                continue
            try:
                aligned = pd.concat([sr, mr], axis=1, join="inner").dropna()
                if len(aligned) >= 30:
                    c = safe_float(aligned.iloc[:, 0].corr(aligned.iloc[:, 1]))
                    if c is not None:
                        out[mk] = round(clamp(c), 3)
            except Exception:
                continue
        # Real Beta & Alpha vs S&P 500 (^GSPC)
        spy_r = macro_rets.get("__spy")
        if spy_r is not None:
            try:
                al = pd.concat([sr, spy_r], axis=1, join="inner").dropna()
                if len(al) >= 30:
                    var_m = float(np.var(al.iloc[:, 1].values, ddof=0))
                    if var_m > 1e-9:
                        cov_im = float(np.cov(al.iloc[:, 0].values, al.iloc[:, 1].values, ddof=0)[0, 1])
                        beta = cov_im / var_m
                        if math.isfinite(beta):
                            out["betaSpy"] = round(max(-3.0, min(4.0, beta)), 2)
                    if "actual3m" in out and len(al) >= 60:
                        m_3m = (float(np.prod(1.0 + al.iloc[-63:, 1].values)) - 1.0) * 100.0
                        if math.isfinite(m_3m):
                            out["alpha3m"] = round(out["actual3m"] - m_3m, 2)
                    if len(al) >= 40:
                        al_120 = al.iloc[-120:]
                        up_mask = al_120.iloc[:, 1] > 0.0
                        dn_mask = al_120.iloc[:, 1] < 0.0
                        if int(up_mask.sum()) >= 10:
                            m_up = float(al_120.loc[up_mask].iloc[:, 1].mean())
                            if abs(m_up) > 1e-6:
                                uc = float(al_120.loc[up_mask].iloc[:, 0].mean()) / m_up * 100.0
                                if math.isfinite(uc):
                                    out["upCapture"] = round(max(-300.0, min(500.0, uc)), 1)
                        if int(dn_mask.sum()) >= 10:
                            m_dn = float(al_120.loc[dn_mask].iloc[:, 1].mean())
                            if abs(m_dn) > 1e-6:
                                dc = float(al_120.loc[dn_mask].iloc[:, 0].mean()) / m_dn * 100.0
                                if math.isfinite(dc):
                                    out["downCapture"] = round(max(-300.0, min(500.0, dc)), 1)
                    if len(al) >= 40:
                        al_ir = al.iloc[-120:]
                        diff_ir = (al_ir.iloc[:, 0] - al_ir.iloc[:, 1]).values
                        te = float(np.std(diff_ir, ddof=0)) * math.sqrt(252.0)
                        if te > 1e-6:
                            act_ret = float(np.mean(diff_ir)) * 252.0
                            ir_val = act_ret / te
                            if math.isfinite(ir_val):
                                out["infoRatio"] = round(max(-5.0, min(8.0, ir_val)), 2)
                    if "betaSpy" in out and abs(out["betaSpy"]) >= 0.15 and len(close) >= 120:
                        c0_tr = safe_float(close.iloc[max(0, len(close) - 252)])
                        if c0_tr and c0_tr > 0:
                            r1y_tr = ((latest_close / c0_tr) - 1.0) * 100.0
                            tr_val = r1y_tr / out["betaSpy"]
                            if math.isfinite(tr_val):
                                out["treynor"] = round(max(-200.0, min(300.0, tr_val)), 1)
            except Exception:
                pass

    # 15. pead: 決算・イベントドリフト近似 (直近60営業日の出来高スパイク後の価格ドリフト)
    if "Volume" in df.columns and len(df) >= 60:
        vol = pd.to_numeric(df["Volume"], errors="coerce")
        v_med = safe_float(vol.iloc[-60:].median())
        if v_med is not None and v_med > 0:
            v_ratio = (vol.iloc[-60:-2] / v_med).dropna()
            if not v_ratio.empty and float(v_ratio.max()) >= 2.2:
                ev_idx = v_ratio.idxmax()
                pos = df.index.get_loc(ev_idx)
                if isinstance(pos, slice):
                    pos = pos.start
                if isinstance(pos, int) and pos < len(close) - 2:
                    c_ev = safe_float(close.iloc[pos])
                    if c_ev and c_ev > 0:
                        drift = ((latest_close / c_ev) - 1.0) * 100.0
                        out["pead"] = round(clamp(drift / 18.0), 3)

    # 16. vrp: ボラティリティ期間構造 (短期20日実現ボラ vs 中期120日実現ボラ)
    if len(rets) >= 120:
        vol20 = safe_float(rets.iloc[-20:].std(ddof=0))
        vol120 = safe_float(rets.iloc[-120:].std(ddof=0))
        if vol20 is not None and vol120 is not None and vol120 > 1e-6:
            # 短期ボラが中期より落ち着いていればプラス（低恐怖）、急拡大中ならマイナス
            out["vrp"] = round(clamp((1.0 - (vol20 / vol120)) * 2.0), 3)

    # 17a. volRatio: 異常出来高倍率 (直近5日平均出来高 / 直近60日平均出来高)
    if "Volume" in df.columns and len(df) >= 60:
        vol_s = pd.to_numeric(df["Volume"], errors="coerce").dropna()
        if len(vol_s) >= 60:
            v5 = safe_float(vol_s.iloc[-5:].mean())
            v60 = safe_float(vol_s.iloc[-60:].mean())
            if v5 is not None and v60 is not None and v60 > 0:
                out["volRatio"] = round(v5 / v60, 2)

    # 17b. ddFromHigh: 直近1年高値からの下落率(%)
    if len(close) >= 25:
        hi_1y = safe_float(high.iloc[-252:].max())
        if hi_1y is not None and hi_1y > 0:
            out["ddFromHigh"] = round(((latest_close / hi_1y) - 1.0) * 100.0, 2)

    # 17c. maxDd1y: 過去1年の最大ドローダウン(%)
    if len(close) >= 25:
        c_win = close.iloc[-252:]
        run_max = c_win.cummax()
        dd_s = ((c_win / run_max.replace(0, np.nan)) - 1.0) * 100.0
        mdd = safe_float(dd_s.min())
        if mdd is not None:
            out["maxDd1y"] = round(mdd, 2)
            c0 = safe_float(c_win.iloc[0])
            if c0 and c0 > 0 and abs(mdd) > 0.5:
                ret1y = ((latest_close / c0) - 1.0) * 100.0
                cal = ret1y / abs(mdd)
                if math.isfinite(cal):
                    out["calmar"] = round(max(-5.0, min(15.0, cal)), 2)
        if len(rets) >= 30:
            r60 = rets.iloc[-60:]
            out["upDayPct"] = round(float((r60 > 0).mean()) * 100.0, 1)
        # 18. sharpe1y: 1年年率換算シャープレシオ
        if len(rets) >= 60:
            r_1y = rets.iloc[-252:].values
            mr = float(np.mean(r_1y)) * 252.0
            sd = float(np.std(r_1y, ddof=0)) * math.sqrt(252.0)
            if sd > 1e-6 and math.isfinite(mr):
                out["sharpe1y"] = round(max(-5.0, min(8.0, mr / sd)), 2)
        # 19. omega: 120日オメガ比率 (利益合計 / 損失合計の絶対値)
        if len(rets) >= 40:
            r_om = rets.iloc[-120:].values
            g_sum = float(np.sum(r_om[r_om > 0]))
            l_sum = abs(float(np.sum(r_om[r_om < 0])))
            if l_sum > 1e-6:
                out["omega"] = round(max(0.1, min(8.0, g_sum / l_sum)), 2)
        # 20. r2Trend: 直近120営業日 log(Close) の線形トレンド決定係数 R^2 (滑らかさ)
        if len(close) >= 60:
            y = np.log(np.maximum(close.iloc[-120:].values, 1e-9))
            x = np.arange(len(y), dtype=float)
            if len(y) >= 30:
                corr_xy = float(np.corrcoef(x, y)[0, 1])
                if math.isfinite(corr_xy):
                    out["r2Trend"] = round(corr_xy * corr_xy, 3)
        # 21. ulcerIdx: 120日 Ulcer Index（ドローダウンの深さ×持続期間）
        if len(close) >= 40:
            c_u = close.iloc[-120:]
            dd_u = (c_u / c_u.cummax() - 1.0) * 100.0
            ui = float(np.sqrt(np.mean(np.square(dd_u.values))))
            if math.isfinite(ui):
                out["ulcerIdx"] = round(max(0.0, min(100.0, ui)), 2)
        # 22. recoveryFactor: 1Yリターン / 最大ドローダウン
        if "maxDd1y" in out and abs(out["maxDd1y"]) > 0.5 and len(close) >= 120:
            c0_rf = safe_float(close.iloc[max(0, len(close) - 252)])
            if c0_rf and c0_rf > 0:
                ret1y_rf = ((latest_close / c0_rf) - 1.0) * 100.0
                rf = ret1y_rf / abs(out["maxDd1y"])
                if math.isfinite(rf):
                    out["recoveryFactor"] = round(max(-5.0, min(20.0, rf)), 2)
        # 23. var95: ヒストリカル1日VaR(95%) (%) & 24. tailRatio: 95%利益 / |5%損失|
        if len(rets) >= 40:
            r_tr = rets.iloc[-120:].values
            q05 = float(np.quantile(r_tr, 0.05))
            q95 = float(np.quantile(r_tr, 0.95))
            if math.isfinite(q05):
                out["var95"] = round(max(0.0, min(30.0, -q05 * 100.0)), 2)
            if math.isfinite(q05) and math.isfinite(q95) and abs(q05) > 1e-6:
                out["tailRatio"] = round(max(0.2, min(5.0, max(0.0, q95) / abs(q05))), 2)
        # 25. gainToPain: Schwager Gain-to-Pain比率 (120日)
        if len(rets) >= 40:
            r_gp = rets.iloc[-120:].values
            neg_abs = abs(float(np.sum(r_gp[r_gp < 0])))
            if neg_abs > 1e-6:
                gp = float(np.sum(r_gp)) / neg_abs
                if math.isfinite(gp):
                    out["gainToPain"] = round(max(-3.0, min(10.0, gp)), 2)
        # 26. hurst: 多期間分散比ベースの簡易Hurst指数 (120日対数終値, H>0.55トレンド持続 / H<0.45平均回帰)
        if len(close) >= 80:
            try:
                log_p = np.log(np.maximum(close.iloc[-120:].values, 1e-9))
                lags = [2, 4, 8, 16]
                tau = []
                used_lags = []
                for lag in lags:
                    if lag < len(log_p) - 5:
                        d = log_p[lag:] - log_p[:-lag]
                        sd_d = float(np.std(d, ddof=0))
                        if sd_d > 1e-9:
                            tau.append(math.log(sd_d))
                            used_lags.append(math.log(lag))
                if len(tau) >= 3:
                    slope = float(np.polyfit(used_lags, tau, 1)[0])
                    if math.isfinite(slope):
                        out["hurst"] = round(max(0.05, min(0.95, slope)), 3)
            except Exception:
                pass
        # 27. amihud: Amihud非流動性指標 (直近20日, 1e6*|r|/(P*V))
        if vol is not None and len(rets) >= 20 and len(vol) >= 20:
            try:
                r20 = rets.iloc[-20:].values
                c20a = close.iloc[-20:].values
                v20a = vol.iloc[-20:].values
                dv = c20a * v20a
                valid = dv > 1.0
                if int(np.sum(valid)) >= 10:
                    ami = float(np.mean(np.abs(r20[valid]) / dv[valid])) * 1e6
                    if math.isfinite(ami):
                        out["amihud"] = round(max(0.0, min(1000.0, ami)), 4)
            except Exception:
                pass

    # 17d. skew: 過去120営業日リターンの歪度（負が大きいほど暴落リスク高）
    if len(rets) >= 40:
        r_sk = rets.iloc[-120:]
        sk = safe_float(r_sk.skew())
        if sk is not None:
            out["skew"] = round(max(-5.0, min(5.0, sk)), 2)
        kt = safe_float(r_sk.kurt())
        if kt is not None:
            out["kurt"] = round(max(-3.0, min(30.0, kt)), 2)

    # 17. shortCrow: 過熱・踏み上げ/混雑回避 (20日急騰+ボリンジャー上限超過を警告)
    if len(close) >= 25:
        c20 = safe_float(close.iloc[-21])
        ma20_c = safe_float(close.rolling(20).mean().iloc[-1])
        sd20_c = safe_float(close.rolling(20).std(ddof=0).iloc[-1])
        if c20 and c20 > 0 and ma20_c and sd20_c and sd20_c > 0:
            ret20 = ((latest_close / c20) - 1.0) * 100.0
            bb_z = (latest_close - ma20_c) / (2.0 * sd20_c)
            crowd = (ret20 / 28.0) * 0.55 + bb_z * 0.45
            out["shortCrow"] = round(clamp(-crowd), 3)

    return out


def fetch_batch(meta_list: List[Dict[str, str]], batch_size: int = 150, pause_sec: float = 0.35, fx_map: Optional[Dict[str, float]] = None, macro_rets: Optional[Dict[str, pd.Series]] = None) -> List[Dict]:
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
                ind = compute_real_indicators(sub, (fx_map or {}).get(meta.get("currency", ""), None), macro_rets=macro_rets)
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

    enrich_top_fundamentals(merged, limit=2600)
    out_path = pathlib.Path(out_file)
    out_path.write_text(json.dumps(merged, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    size_mb = round(out_path.stat().st_size / (1024 * 1024), 2)
    print(f"[MERGE] 完了: 合計 {len(merged)} 実在銘柄を {out_path} に出力 ({size_mb} MB)")


def main() -> None:
    ap = argparse.ArgumentParser(description="QuantScope Pro 10,000+実在銘柄 並列取得ツール")
    ap.add_argument("--shard", choices=["jp", "us_nasdaq", "us_other", "cn", "cn_all", "global", "global_ex", "in_nse", "tw_all", "kr_all", "eu_more", "latam_apac", "us_otc_adr", "eu_nordic_adr", "hk_expand", "sea_me_af", "ca_mid", "in_bse_more", "au_nz_all", "eu_small_adr", "us_sp_all", "asia_em_more", "eu_core_all", "global_etf_macro", "all"], default="all")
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
    if args.shard in ("global_ex", "all"):
        meta.extend(fetch_global_ex_indices())
    if args.shard in ("in_nse", "all"):
        meta.extend(fetch_india_nse_all())
    if args.shard in ("cn_all", "all"):
        meta.extend(fetch_china_a_all())
    if args.shard in ("tw_all", "all"):
        meta.extend(fetch_taiwan_all())
    if args.shard in ("kr_all", "all"):
        meta.extend(fetch_korea_all())
    if args.shard in ("eu_more", "all"):
        meta.extend(fetch_eu_more())
    if args.shard in ("latam_apac", "all"):
        meta.extend(fetch_latam_apac())
    if args.shard in ("us_otc_adr", "all"):
        meta.extend(fetch_us_adr_etf())
    if args.shard in ("eu_nordic_adr", "all"):
        meta.extend(fetch_eu_nordic_adr())
    if args.shard in ("hk_expand", "all"):
        meta.extend(fetch_hk_expand())
    if args.shard in ("sea_me_af", "all"):
        meta.extend(fetch_sea_me_af())
    if args.shard in ("ca_mid", "all"):
        meta.extend(fetch_ca_mid())
    if args.shard in ("in_bse_more", "all"):
        meta.extend(fetch_in_mid())
    if args.shard in ("au_nz_all", "all"):
        meta.extend(fetch_au_nz_all())
    if args.shard in ("eu_small_adr", "all"):
        meta.extend(fetch_eu_small_adr())
    if args.shard in ("us_sp_all", "all"):
        meta.extend(fetch_us_sp_all())
    if args.shard in ("asia_em_more", "all"):
        meta.extend(fetch_asia_em_more())
    if args.shard in ("eu_core_all", "all"):
        meta.extend(fetch_eu_core_all())
    if args.shard in ("global_etf_macro", "all"):
        meta.extend(fetch_global_etf_macro())

    uniq = dedupe(meta)
    if not uniq:
        print("取得対象のティッカーがありませんでした。", file=sys.stderr)
        sys.exit(1)

    print(f"[TOTAL:{args.shard}] 重複除去後: 実在 {len(uniq)} 銘柄を取得開始")
    t0 = time.time()
    fx_map = fetch_fx_rates()
    macro_rets = fetch_macro_returns()
    results = fetch_batch(uniq, batch_size=max(20, args.batch_size), fx_map=fx_map, macro_rets=macro_rets)

    out_path = pathlib.Path(args.out)
    out_path.write_text(json.dumps(results, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    elapsed = round(time.time() - t0, 1)
    size_mb = round(out_path.stat().st_size / (1024 * 1024), 2)
    print(f"\n完了[{args.shard}]: 実データ {len(results)} / {len(uniq)} 銘柄を {out_path} に出力 ({size_mb} MB, {elapsed}秒)")


if __name__ == "__main__":
    main()
