#!/usr/bin/env python3
"""
QuantScope Pro — 軽量・高頻度アップデート (方法B)
日・米・中/香港・欧・アジアの主力約1,000〜1,200銘柄の「直近終値・前日比」だけを
5日分データ(period='5d')で高速取得し、quantscope_realtime_top.json に出力します。
※ 架空値・乱数ゼロ。yfinanceから取得できた実データのみ保存します。
"""

import argparse
import datetime
import json
import re
import time
from io import StringIO

import numpy as np
import pandas as pd
import requests
import yfinance as yf

USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"

FALLBACK_JP = [
    "7203.T", "8035.T", "6857.T", "6758.T", "9984.T", "8306.T", "8316.T", "8411.T",
    "6501.T", "7011.T", "7012.T", "7013.T", "4063.T", "6098.T", "9432.T", "9433.T",
    "9434.T", "8058.T", "8001.T", "8031.T", "8002.T", "8053.T", "4568.T", "4519.T",
    "6861.T", "6954.T", "6367.T", "7974.T", "9983.T", "8766.T", "6146.T", "6920.T",
    "9503.T", "9501.T", "9502.T", "7741.T", "6762.T", "6981.T", "6723.T", "6503.T",
    "6504.T", "6301.T", "6326.T", "6273.T", "7267.T", "7269.T", "7201.T", "6902.T",
    "2914.T", "4502.T", "4503.T", "4578.T", "4661.T", "5108.T", "5401.T", "5411.T",
    "8801.T", "8802.T", "8830.T", "9020.T", "9021.T", "9022.T", "9101.T", "9104.T",
    "9107.T", "9201.T", "9202.T", "3382.T", "8267.T", "4901.T", "4911.T", "4452.T",
    "6701.T", "6702.T", "6752.T", "6971.T", "7751.T", "7733.T", "4307.T", "4689.T",
]

FALLBACK_US = [
    "NVDA", "AAPL", "MSFT", "AMZN", "GOOGL", "META", "AVGO", "TSLA", "AMD", "NFLX",
    "COST", "LLY", "JPM", "BRK-B", "XOM", "CVX", "UNH", "V", "MA", "PG", "JNJ",
    "WMT", "HD", "GE", "ETN", "LMT", "CAT", "ORCL", "CRM", "PLTR", "QCOM", "MU",
    "INTC", "TXN", "AMAT", "LRCX", "KLAC", "PANW", "CRWD", "NOW", "ABBV", "MRK",
    "TMO", "ABT", "KO", "PEP", "MCD", "DIS", "BAC", "GS", "MS", "RTX", "NOC",
    "BA", "DE", "UPS", "NEE", "SO", "DUK", "CEG", "VST", "SMCI", "ARM", "TSM",
]

FALLBACK_CN_HK = [
    "0700.HK", "9988.HK", "3690.HK", "1810.HK", "1211.HK", "1299.HK", "0941.HK",
    "0005.HK", "0939.HK", "1398.HK", "3988.HK", "2318.HK", "0883.HK", "0388.HK",
    "9618.HK", "9888.HK", "9999.HK", "9626.HK", "2015.HK", "9868.HK", "9866.HK",
    "0981.HK", "1024.HK", "0669.HK", "2269.HK", "2382.HK", "0027.HK", "1928.HK",
    "600519.SS", "601318.SS", "600036.SS", "601398.SS", "601939.SS", "601288.SS",
    "600900.SS", "601857.SS", "600028.SS", "601088.SS", "601899.SS", "600276.SS",
    "601012.SS", "603259.SS", "600030.SS", "601166.SS", "600887.SS", "600309.SS",
    "601668.SS", "600104.SS", "300750.SZ", "002594.SZ", "000858.SZ", "000333.SZ",
    "000651.SZ", "002415.SZ", "300059.SZ", "000001.SZ", "002475.SZ", "300760.SZ",
]

FALLBACK_GLOBAL = [
    # EU
    "ASML.AS", "MC.PA", "OR.PA", "TTE.PA", "SAN.PA", "SU.PA", "AIR.PA",
    "SAP.DE", "SIE.DE", "ALV.DE", "IFX.DE", "DTE.DE", "RHM.DE", "BMW.DE",
    "NOVO-B.CO", "AZN.L", "SHEL.L", "HSBA.L", "ULVR.L", "RIO.L", "BP.L",
    "NESN.SW", "ROG.SW", "NOVN.SW", "RACE.MI", "IBE.MC", "SAN.MC",
    # TW
    "2330.TW", "2317.TW", "2454.TW", "2308.TW", "2382.TW", "3711.TW", "2881.TW", "2891.TW",
    # KR
    "005930.KS", "000660.KS", "373220.KS", "005380.KS", "000270.KS", "035420.KS", "005490.KS", "105560.KS",
    # IN
    "RELIANCE.NS", "TCS.NS", "HDFCBANK.NS", "INFY.NS", "ICICIBANK.NS", "BHARTIARTL.NS", "LT.NS",
    # AU / SG / CA / BR
    "BHP.AX", "CBA.AX", "CSL.AX", "NAB.AX", "D05.SI", "O39.SI", "U11.SI",
    "RY.TO", "SHOP.TO", "ENB.TO", "TD.TO", "PETR4.SA", "VALE3.SA", "ITUB4.SA",
]


def fetch_html_tables(url):
    res = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=20)
    res.raise_for_status()
    return pd.read_html(StringIO(res.text))


def get_sp500_and_ndx():
    out = set(FALLBACK_US)
    try:
        tables = fetch_html_tables("https://en.wikipedia.org/wiki/List_of_S%26P_500_companies")
        for col in ["Symbol", "Ticker"]:
            if col in tables[0].columns:
                for raw in tables[0][col].dropna().astype(str):
                    sym = raw.strip().replace(".", "-")
                    if re.match(r"^[A-Z0-9\-]+$", sym):
                        out.add(sym)
                break
    except Exception as e:
        print(f"[WARN] S&P500 scrape failed: {e}")

    try:
        tables = fetch_html_tables("https://en.wikipedia.org/wiki/Nasdaq-100")
        for tbl in tables:
            for col in ["Ticker", "Symbol"]:
                if col in tbl.columns and len(tbl) >= 80:
                    for raw in tbl[col].dropna().astype(str):
                        sym = raw.strip().replace(".", "-")
                        if re.match(r"^[A-Z0-9\-]+$", sym):
                            out.add(sym)
                    break
    except Exception as e:
        print(f"[WARN] NDX scrape failed: {e}")
    return sorted(out)


def get_nikkei225():
    out = set(FALLBACK_JP)
    try:
        tables = fetch_html_tables("https://en.wikipedia.org/wiki/Nikkei_225")
        for tbl in tables:
            text_blob = " ".join(tbl.astype(str).values.flatten())
            codes = re.findall(r"\b([1-9]\d{3})\b", text_blob)
            if len(codes) >= 150:
                for c in codes:
                    out.add(f"{c}.T")
                break
    except Exception as e:
        print(f"[WARN] Nikkei225 scrape failed: {e}")
    return sorted(out)


def get_hk_cn_core():
    out = set(FALLBACK_CN_HK)
    try:
        tables = fetch_html_tables("https://en.wikipedia.org/wiki/Hang_Seng_Index")
        for tbl in tables:
            for col in ["Ticker", "Code", "Stock code"]:
                matches = [c for c in tbl.columns if col.lower() in str(c).lower()]
                if matches:
                    for raw in tbl[matches[0]].dropna().astype(str):
                        m = re.search(r"(\d{4,5})", raw)
                        if m:
                            out.add(f"{m.group(1).zfill(4)}.HK")
                    break
    except Exception as e:
        print(f"[WARN] HSI scrape failed: {e}")

    try:
        tables = fetch_html_tables("https://en.wikipedia.org/wiki/SSE_50_Index")
        for tbl in tables:
            for col in tbl.columns:
                if "ticker" in str(col).lower() or "code" in str(col).lower():
                    for raw in tbl[col].dropna().astype(str):
                        m = re.search(r"(60\d{4}|68\d{4})", raw)
                        if m:
                            out.add(f"{m.group(1)}.SS")
    except Exception as e:
        print(f"[WARN] SSE50 scrape failed: {e}")
    return sorted(out)


def get_eu_core():
    out = set(FALLBACK_GLOBAL)
    specs = [
        ("https://en.wikipedia.org/wiki/DAX", ".DE"),
        ("https://en.wikipedia.org/wiki/CAC_40", ".PA"),
        ("https://en.wikipedia.org/wiki/FTSE_100_Index", ".L"),
    ]
    for url, suffix in specs:
        try:
            tables = fetch_html_tables(url)
            for tbl in tables:
                matches = [c for c in tbl.columns if "ticker" in str(c).lower() or "epic" in str(c).lower()]
                if matches and len(tbl) >= 30:
                    for raw in tbl[matches[0]].dropna().astype(str):
                        sym = raw.strip().split()[-1].upper()
                        sym = re.sub(r"\.(DE|PA|L|F)$", "", sym)
                        if re.match(r"^[A-Z0-9\-]+$", sym):
                            out.add(f"{sym}{suffix}")
                    break
        except Exception as e:
            print(f"[WARN] {url} scrape failed: {e}")
    return sorted(out)


def build_fast_universe():
    seen = set()
    tickers = []
    for grp in [get_jp := get_nikkei225(), get_sp500_and_ndx(), get_hk_cn_core(), get_eu_core()]:
        for t in grp:
            if t not in seen:
                seen.add(t)
                tickers.append(t)
    print(f"[INFO] Fast universe prepared: {len(tickers)} tickers")
    return tickers


def download_batch_5d(batch):
    rows = []
    try:
        df = yf.download(
            tickers=batch,
            period="5d",
            interval="1d",
            group_by="ticker",
            auto_adjust=False,
            progress=False,
            threads=True,
        )
    except Exception as e:
        print(f"[WARN] yf.download error for batch of {len(batch)}: {e}")
        return rows

    if df is None or df.empty:
        return rows

    single = len(batch) == 1
    for t in batch:
        try:
            sub = df if single else df[t]
            if sub is None or sub.empty or "Close" not in sub.columns:
                continue
            closes = pd.to_numeric(sub["Close"], errors="coerce").dropna()
            if closes.empty:
                continue
            price = float(closes.iloc[-1])
            if not np.isfinite(price) or price <= 0:
                continue
            as_of = str(closes.index[-1])[:10]
            change_pct = None
            if len(closes) >= 2:
                prev = float(closes.iloc[-2])
                if np.isfinite(prev) and prev > 0:
                    change_pct = round(((price - prev) / prev) * 100.0, 2)
            rec = {
                "ticker": t,
                "price": round(price, 4),
                "asOf": as_of,
            }
            if change_pct is not None:
                rec["changePct"] = change_pct
            rows.append(rec)
        except Exception:
            continue
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--batch-size", type=int, default=150)
    ap.add_argument("--out", type=str, default="quantscope_realtime_top.json")
    args = ap.parse_args()

    tickers = build_fast_universe()
    all_rows = []
    for i in range(0, len(tickers), args.batch_size):
        batch = tickers[i : i + args.batch_size]
        got = download_batch_5d(batch)
        all_rows.extend(got)
        print(f"[FAST] {min(i + args.batch_size, len(tickers))}/{len(tickers)} -> valid {len(got)} (total {len(all_rows)})")
        if i + args.batch_size < len(tickers):
            time.sleep(0.5)

    # Deduplicate by ticker
    dedup = {}
    for r in all_rows:
        dedup[r["ticker"]] = r
    stocks = sorted(dedup.values(), key=lambda x: x["ticker"])

    now_jst = (datetime.datetime.utcnow() + datetime.timedelta(hours=9)).strftime("%Y-%m-%d %H:%M")
    payload = {
        "source": "GITHUB_FAST_TOP",
        "asOf": now_jst,
        "count": len(stocks),
        "stocks": stocks,
    }
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, separators=(",", ":"))
    print(f"[DONE] Wrote {len(stocks)} stocks to {args.out}")


if __name__ == "__main__":
    main()
