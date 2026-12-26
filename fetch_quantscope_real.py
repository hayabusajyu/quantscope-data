#!/usr/bin/env python3
"""
QuantScope Pro — 大規模実データ一括取得スクリプト (500〜4,500+ 実在銘柄対応)

東証全銘柄(JPX公式Excel) + S&P500(Wikipedia) を自動取得し、
yfinance で実際の過去1年OHLCV日足データをバッチダウンロード。
架空値・乱数は一切使わず、実測データから指標を計算して
QuantScope Pro v27.2 のタブ6「CSV/JSON一括インポート」でそのまま読み込める JSON を出力します。

【必要なパッケージ】
  pip install yfinance pandas numpy requests openpyxl lxml

【実行例】
  # 米国S&P500 全約500銘柄
  python fetch_quantscope_real.py --preset sp500

  # 日本株（東証プライム/全上場から上限1,000銘柄）
  python fetch_quantscope_real.py --preset jpx --max-jp 1000

  # 米国S&P500 + 日本株（東証全約4,000銘柄）すべて一括取得
  python fetch_quantscope_real.py --preset all --max-jp 4500

  # 自前のティッカーCSV（1列目に 7203.T / NVDA など）を使う
  python fetch_quantscope_real.py --tickers-csv my_tickers.csv
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import pathlib
import sys
import time
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import requests
import yfinance as yf

USER_AGENT = "Mozilla/5.0 (compatible; QuantScopeFetcher/1.0)"
JPX_LIST_PAGE = "https://www.jpx.co.jp/markets/statistics-equities/misc/01.html"
SP500_WIKI_URL = "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies"
FRANKFURTER_V2 = "https://api.frankfurter.dev/v2/rates?base=jpy&quotes=usd,eur,twd,krw,inr,sgd,aud"


def clamp(v: float, lo: float = -1.0, hi: float = 1.0) -> float:
    return max(lo, min(hi, v))


def safe_float(v) -> Optional[float]:
    try:
        f = float(v)
        return f if math.isfinite(f) else None
    except Exception:
        return None


def fetch_fx_rates() -> Dict[str, float]:
    """Frankfurter v2 から実為替レート(対JPY)を取得"""
    rates = {"JPY": 1.0}
    try:
        r = requests.get(FRANKFURTER_V2, headers={"User-Agent": USER_AGENT}, timeout=15)
        r.raise_for_status()
        for row in r.json():
            q = str(row.get("quote", "")).upper()
            rate = safe_float(row.get("rate"))
            if q and rate and rate > 0:
                rates[q] = round(1.0 / rate, 4)
        print(f"[FX] Frankfurter v2 から {len(rates)} 通貨の実為替を取得しました。")
    except Exception as e:
        print(f"[FX] 警告: 為替API取得に失敗しました ({e})。HTML側で別途取得してください。")
    return rates


def fetch_sp500_tickers() -> List[Dict[str, str]]:
    """Wikipedia の S&P500 構成銘柄テーブルから実在ティッカー一覧を取得"""
    try:
        r = requests.get(SP500_WIKI_URL, headers={"User-Agent": USER_AGENT}, timeout=20)
        r.raise_for_status()
        tables = pd.read_html(r.text)
        df = tables[0]
        rows = []
        for _, row in df.iterrows():
            sym = str(row.get("Symbol", "")).strip().replace(".", "-")
            if not sym:
                continue
            rows.append({
                "ticker": sym,
                "name": str(row.get("Security", sym)).strip(),
                "region": "US",
                "sector": str(row.get("GICS Sector", "Unknown")).strip(),
                "currency": "USD",
            })
        print(f"[US] S&P500 実在 {len(rows)} 銘柄リストを取得しました。")
        return rows
    except Exception as e:
        print(f"[US] S&P500 一覧取得失敗: {e}")
        return []


def fetch_jpx_tickers(max_jp: int = 1000, prime_only: bool = False) -> List[Dict[str, str]]:
    """JPX公式サイトの東証上場銘柄一覧 Excel から実在ティッカー一覧を取得"""
    try:
        import re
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
            if prime_only and "プライム" not in market:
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
        print(f"[JP] JPX公式リストから実在 {len(rows)} 銘柄を取得しました。")
        return rows
    except Exception as e:
        print(f"[JP] JPX一覧取得失敗: {e}")
        return []


def load_custom_csv(path: str) -> List[Dict[str, str]]:
    df = pd.read_csv(path)
    col = df.columns[0]
    rows = []
    for _, r in df.iterrows():
        t = str(r[col]).strip()
        if not t or t.lower() == "nan":
            continue
        region = "JP" if t.endswith(".T") else str(r.get("region", "US")).strip().upper()
        cur = "JPY" if t.endswith(".T") else str(r.get("currency", "USD")).strip().upper()
        rows.append({
            "ticker": t,
            "name": str(r.get("name", t)).strip(),
            "region": region,
            "sector": str(r.get("sector", "Unknown")).strip(),
            "currency": cur,
        })
    return rows


def compute_real_indicators(df: pd.DataFrame) -> Optional[Dict[str, float]]:
    """実測OHLCV日足 DataFrame から指標を計算（不足時はNone）"""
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

    out: Dict[str, float] = {"price": round(latest_close, 4)}
    out["asOf"] = str(df.index[-1])[:10]

    # 1. Real ATR(14) %
    if len(df) >= 15:
        prev_c = close.shift(1)
        tr = pd.concat([
            (high - low),
            (high - prev_c).abs(),
            (low - prev_c).abs(),
        ], axis=1).max(axis=1)
        atr14 = safe_float(tr.rolling(14).mean().iloc[-1])
        if atr14 is not None and atr14 >= 0:
            out["atrPct"] = round((atr14 / latest_close) * 100.0, 2)

    # 2. Real 60-day Z-score & StatArb factor
    if len(close) >= 60:
        w60 = close.iloc[-60:]
        std60 = safe_float(w60.std(ddof=0))
        mean60 = safe_float(w60.mean())
        if std60 is not None and std60 > 0 and mean60 is not None:
            z = (latest_close - mean60) / std60
            out["zScore"] = round(z, 2)
            out["statArb"] = round(clamp(-z / 2.2), 3)

    # 3. Real 5% Historical CVaR (tail loss magnitude %)
    rets = close.pct_change().dropna()
    if len(rets) >= 40:
        q5 = float(np.quantile(rets.values, 0.05))
        tail = rets.values[rets.values <= q5]
        if len(tail) > 0:
            cvar5_pct = abs(float(np.mean(tail))) * 100.0
            out["cvar5"] = round(cvar5_pct, 2)
            out["cvarGuard"] = round(clamp(1.0 - cvar5_pct / 9.0), 3)

    # 4. Real 3M (63 trading days) realized return -> actual3m (for genuine OOS backtest)
    if len(close) >= 64:
        c63 = safe_float(close.iloc[-64])
        if c63 and c63 > 0:
            ret3m = ((latest_close / c63) - 1.0) * 100.0
            out["actual3m"] = round(ret3m, 2)
            out["momentum"] = round(clamp(ret3m / 25.0), 3)

    # 5. Real RSI(14) -> antiAlgo mean-reversion signal
    if len(rets) >= 15:
        gain = rets.clip(lower=0).rolling(14).mean().iloc[-1]
        loss = (-rets.clip(upper=0)).rolling(14).mean().iloc[-1]
        if math.isfinite(gain) and math.isfinite(loss):
            rs = gain / loss if loss > 0 else 100.0
            rsi = 100.0 - (100.0 / (1.0 + rs))
            out["antiAlgo"] = round(clamp((50.0 - rsi) / 30.0), 3)

    # 6. Real Bollinger Band Width compression -> volSqueeze factor
    if len(close) >= 60:
        ma20 = close.rolling(20).mean()
        sd20 = close.rolling(20).std(ddof=0)
        bbw = (sd20 * 2) / ma20.replace(0, np.nan)
        cur_bbw = safe_float(bbw.iloc[-1])
        med_bbw = safe_float(bbw.iloc[-60:].median())
        if cur_bbw is not None and med_bbw is not None and med_bbw > 0:
            ratio = cur_bbw / med_bbw
            out["volSqueeze"] = round(clamp((1.0 - ratio) * 1.5), 3)

    return out


def fetch_batch(meta_list: List[Dict[str, str]], batch_size: int = 100, pause_sec: float = 0.8) -> List[Dict]:
    results: List[Dict] = []
    total = len(meta_list)
    for start in range(0, total, batch_size):
        chunk = meta_list[start : start + batch_size]
        tickers = [c["ticker"] for c in chunk]
        print(f"[DL] {start + 1}〜{min(start + batch_size, total)} / {total} 銘柄を取得中...")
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
            print(f"[DL] バッチ取得エラー: {e}")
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
                ind = compute_real_indicators(sub)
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


def main() -> None:
    ap = argparse.ArgumentParser(description="QuantScope Pro 大規模実データ一括取得ツール")
    ap.add_argument("--preset", choices=["sp500", "jpx", "all"], default="sp500", help="取得対象プリセット")
    ap.add_argument("--max-jp", type=int, default=1000, help="日本株の最大取得数（全銘柄なら 4500）")
    ap.add_argument("--prime-only", action="store_true", help="日本株を東証プライム市場に絞る")
    ap.add_argument("--tickers-csv", type=str, default="", help="自前ティッカーCSVのパス")
    ap.add_argument("--batch-size", type=int, default=100, help="1バッチあたりの銘柄数")
    ap.add_argument("--out", type=str, default="quantscope_real_universe.json", help="出力JSONファイル名")
    args = ap.parse_args()

    meta: List[Dict[str, str]] = []
    if args.tickers_csv:
        meta = load_custom_csv(args.tickers_csv)
    else:
        if args.preset in ("sp500", "all"):
            meta.extend(fetch_sp500_tickers())
        if args.preset in ("jpx", "all"):
            meta.extend(fetch_jpx_tickers(max_jp=args.max_jp, prime_only=args.prime_only))

    if not meta:
        print("取得対象のティッカーがありませんでした。", file=sys.stderr)
        sys.exit(1)

    # Deduplicate by ticker
    seen = set()
    uniq_meta = []
    for m in meta:
        k = m["ticker"].upper()
        if k not in seen:
            seen.add(k)
            uniq_meta.append(m)

    t0 = time.time()
    _ = fetch_fx_rates()
    results = fetch_batch(uniq_meta, batch_size=max(10, args.batch_size))
    out_path = pathlib.Path(args.out)
    out_path.write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")
    elapsed = round(time.time() - t0, 1)
    print(f"\n完了: 実データ {len(results)} / {len(uniq_meta)} 銘柄を {out_path} に出力しました ({elapsed}秒)。")
    print("QuantScope Pro v27.2 のタブ6「CSV/JSON一括インポート」でこのJSONを読み込んでください。")


if __name__ == "__main__":
    main()