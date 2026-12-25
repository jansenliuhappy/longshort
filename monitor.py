#!/usr/bin/env python3
"""
NDX-Perp 美股 Top300 & 主流加密货币「全账户多空人数比」自动发现、双源 OI 加权合并与告警脚本
- 数据源：Binance USD-M + OKX V5 同时采集，按持仓量 (OI) 加权合并
- 标的覆盖：
  1) 美股 Top300 & 指数 ETF：自动纳管 Binance TRADIFI_PERPETUAL 与 OKX instCategory=3 全部美股合约（自动排除贵金属/大宗商品/外汇）
  2) 主流加密货币：自动合并 OKX 批量高持仓合约 (OI >= $5M) 与内置大市值主流币名单
- 统一门槛：无论股票还是币，合计持仓量 OI < $10,000,000（1000 万美元）一律不纳入
- 时间周期：4H 趋势 + 1D 日线（默认以 1D 日线为主）
"""

import json
import os
import re
import smtplib
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import requests

ROOT = Path(__file__).resolve().parent
CONFIG_PATH = ROOT / "config.json"
STATE_PATH = ROOT / "data" / "alert_state.json"
PUBLIC_DATA_PATH = ROOT / "public" / "data" / "latest_data.json"
HISTORY_DIR = ROOT / "data" / "history"


def archive_symbol_history(symbol: str, hist_map: Dict[str, Dict[str, list]]) -> Dict[str, Dict[str, list]]:
    """将最新拉取的 1D/4H/1H 历史点位去重追加至 data/history/<SYMBOL>.json 永久归档，并返回看板展示切片。"""
    HISTORY_DIR.mkdir(parents=True, exist_ok=True)
    hpath = HISTORY_DIR / f"{symbol}.json"
    stored: Dict[str, Dict[str, list]] = {}
    if hpath.exists():
        try:
            stored = json.loads(hpath.read_text(encoding="utf-8"))
        except Exception:
            stored = {}

    keep_limits = {"1d": 1095, "4h": 720, "1h": 720}
    view_limits = {"1d": 365, "4h": 180, "1h": 168}
    out_views: Dict[str, Dict[str, list]] = {}

    for tf_k, h in hist_map.items():
        if not h or not isinstance(h, dict):
            continue
        prev = stored.get(tf_k, {}) if isinstance(stored.get(tf_k), dict) else {}
        merged_pts: Dict[str, tuple] = {}
        prev_labels = prev.get("labels", [])
        prev_prices = prev.get("price", [])
        prev_oi = prev.get("oi", [])
        if len(prev_oi) != len(prev_labels):
            prev_oi = [0.0] * len(prev_labels)
        prev_ohlc = prev.get("ohlc", [])
        if len(prev_ohlc) != len(prev_labels):
            prev_ohlc = [[pr, pr, pr, pr] for pr in prev_prices]

        cur_labels = h.get("labels", [])
        cur_prices = h.get("price", [])
        cur_oi = h.get("oi", [])
        if len(cur_oi) != len(cur_labels):
            cur_oi = [0.0] * len(cur_labels)
        cur_ohlc = h.get("ohlc", [])
        if len(cur_ohlc) != len(cur_labels):
            cur_ohlc = [[pr, pr, pr, pr] for pr in cur_prices]

        for lbl, ls_v, pr_v, oi_v, ohlc_v in zip(prev_labels, prev.get("ls", []), prev_prices, prev_oi, prev_ohlc):
            merged_pts[str(lbl)] = (ls_v, pr_v, oi_v, ohlc_v)
        for lbl, ls_v, pr_v, oi_v, ohlc_v in zip(cur_labels, h.get("ls", []), cur_prices, cur_oi, cur_ohlc):
            merged_pts[str(lbl)] = (ls_v, pr_v, oi_v, ohlc_v)

        items = list(merged_pts.items())[-keep_limits.get(tf_k, 720):]
        stored[tf_k] = {
            "labels": [k for k, _ in items],
            "ls": [v[0] for _, v in items],
            "price": [v[1] for _, v in items],
            "oi": [v[2] for _, v in items],
            "ohlc": [v[3] for _, v in items],
        }
        vlim = view_limits.get(tf_k, 180)
        out_views[tf_k] = {
            "labels": stored[tf_k]["labels"][-vlim:],
            "ls": stored[tf_k]["ls"][-vlim:],
            "price": stored[tf_k]["price"][-vlim:],
            "oi": stored[tf_k]["oi"][-vlim:],
            "ohlc": stored[tf_k]["ohlc"][-vlim:],
        }

    try:
        hpath.write_text(json.dumps(stored, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    except Exception as exc:
        print(f"[History] 写入 {hpath.name} 失败: {exc}", file=sys.stderr)
    return out_views

BINANCE_FAPI = "https://fapi.binance.com"
BINANCE_PROXY_URL = ""
BYBIT_API = "https://api.bybit.com"
BYBIT_PROXY_URL = ""
OKX_DOMAINS = [
    "https://www.okx.com",
    "https://aws.okx.com",
    "https://openapi.okx.com",
]
ACTIVE_OKX_API = OKX_DOMAINS[0]
HTTP_TIMEOUT = 15

OKX_TICKER_ALIASES = {
    "ANTHROPIC": "ANT",
    "SPACEX": "SPCX",
}

SECTOR_TICKER_MAP = {
    "ai_hw": {"NVDA", "AMD", "INTC", "AVGO", "MU", "SNDK", "TSM", "ASML", "ARM", "MRVL", "QCOM", "AMAT", "LRCX", "KLAC", "TXN", "ADI", "STX", "WDC", "SMCI", "DELL", "HPE", "ANET", "ON"},
    "ai_app": {"ANT", "PLTR", "APP", "MSFT", "GOOGL", "GOOG", "META", "ORCL", "CRM", "NOW", "SNOW", "DDOG", "CRWD", "PANW", "FTNT", "TAO", "FET", "RENDER", "WLD", "IO", "NEAR", "ARKM", "VIRTUAL", "AI16Z", "ACT"},
    "mag7": {"AAPL", "MSFT", "GOOGL", "GOOG", "AMZN", "NVDA", "META", "TSLA"},
    "crypto_stock": {"MSTR", "COIN", "CRCL", "HOOD", "MARA", "RIOT", "CLSK", "HUT", "SQ", "PYPL"},
    "major_crypto": {"BTC", "ETH", "SOL", "BNB", "XRP", "ADA", "AVAX", "TON", "TRX", "LTC", "BCH", "LINK", "DOT"},
    "meme": {"DOGE", "PEPE", "WIF", "BONK", "SHIB", "FLOKI", "PENGU", "TRUMP", "FARTCOIN", "POPCAT", "BOME", "NEIRO", "PNUT", "MEME", "TURBO", "BRETT", "SPX", "MOODENG", "GOAT"},
    "l1_defi": {"HYPE", "SUI", "APT", "ARB", "OP", "SEI", "TIA", "INJ", "AAVE", "UNI", "ONDO", "ENA", "MKR", "LDO", "PENDLE", "JUP", "EIGEN", "RAY", "DYDX", "GMX", "CRV", "COMP", "SNX", "SUSHI"},
    "etf": {"QQQ", "SPY", "IWM", "DIA", "TQQQ", "SQQQ", "SOXX", "SMH"},
}

def infer_sectors(ticker: str, asset_class: str) -> list:
    t = str(ticker or "").upper()
    tags = [sec for sec, tset in SECTOR_TICKER_MAP.items() if t in tset]
    if asset_class == "ETF" and "etf" not in tags:
        tags.append("etf")
    return tags

NDX_TICKERS_SET = {'LIN', 'ARM', 'MU', 'APP', 'STX', 'SPCX', 'INTC', 'PLTR', 'REGN', 'LRCX', 'QCOM', 'GILD', 'CSCO', 'PANW', 'ISRG', 'GOOGL', 'TSLA', 'BKNG', 'MAR', 'ASML', 'MRVL', 'ADP', 'MRNA', 'FTNT', 'PDD', 'MSTR', 'WDC', 'TXN', 'VRTX', 'MSFT', 'AAPL', 'GOOG', 'ADI', 'ABNB', 'TMUS', 'NVDA', 'SNDK', 'QQQ', 'AMAT', 'ANT', 'PEP', 'SBUX', 'AVGO', 'AMGN', 'META', 'NFLX', 'AMD', 'KLAC', 'AMZN', 'WMT', 'COST', 'SHOP', 'CRWD'}

DEFAULT_EXCLUDED_TRADFI = {
    "XAU", "XAG", "GOLD", "SILVER", "WTI", "BRENT", "OIL", "CL", "NG",
    "COPPER", "PLATINUM", "PALLADIUM", "EUR", "GBP", "JPY", "AUD", "CAD", "CHF", "DXY", "USOIL", "UKOIL",
}

SESSION = requests.Session()
SESSION.headers.update({
    "User-Agent": "Mozilla/5.0 (compatible; NDXPerpMonitor/2.0)",
    "Accept": "application/json",
})


def load_json(path: Path, default: Any) -> Any:
    if path.exists():
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            return default
    return default


def save_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")


def is_us_market_weekend_quiet(now_utc: datetime) -> bool:
    """美股周末休市静默判断：周六 01:00 UTC 至 周日 22:00 UTC"""
    wd = now_utc.weekday()
    if wd == 5 and now_utc.hour >= 1:
        return True
    if wd == 6 and now_utc.hour < 22:
        return True
    return False


def fmt_ts(ts_ms: int, is_daily: bool = False) -> str:
    dt = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc)
    return dt.strftime("%m-%d") if is_daily else dt.strftime("%m-%d %H:%M")


def normalize_okx_period(period: str) -> str:
    p = period.strip()
    if p.lower().endswith("m"):
        return p.lower()
    return p.upper()


def binance_get(path: str, params: Optional[Dict[str, Any]] = None) -> requests.Response:
    if BINANCE_PROXY_URL:
        q = {"path": path}
        if params:
            q.update(params)
        return SESSION.get(BINANCE_PROXY_URL, params=q, timeout=HTTP_TIMEOUT)
    return SESSION.get(f"{BINANCE_FAPI}{path}", params=params, timeout=HTTP_TIMEOUT)


def bybit_get(path: str, params: Optional[Dict[str, Any]] = None) -> requests.Response:
    if BYBIT_PROXY_URL:
        q = {"path": path}
        if params:
            q.update(params)
        return SESSION.get(BYBIT_PROXY_URL, params=q, timeout=HTTP_TIMEOUT)
    return SESSION.get(f"{BYBIT_API}{path}", params=params, timeout=HTTP_TIMEOUT)


# -------------------------
# 1. 自动发现：美股 Top300 永续合约 + 大市值加密货币永续合约
# -------------------------

def discover_all_targets(cfg: Dict[str, Any]) -> Tuple[Dict[str, Dict[str, Any]], Dict[str, float]]:
    """
    返回:
      targets[ticker] = {
          "binance_symbol": str | None,
          "okx_id": str | None,
          "assetClass": "US_STOCK" | "ETF" | "CRYPTO",
      }
      okx_oi_map[instId] = oiUsd  (通过 OKX 1 次批量接口拿到全站 OI)
    """
    global ACTIVE_OKX_API
    excluded_tradfi = set(cfg.get("exclude_non_equity_tradfi", list(DEFAULT_EXCLUDED_TRADFI)))
    major_crypto_set = set(cfg.get("major_crypto_candidates", []))
    meta_map = cfg.get("ticker_metadata", {}) or cfg.get("candidate_universe", {})
    include_crypto = cfg.get("auto_discover_major_crypto", True)

    targets: Dict[str, Dict[str, Any]] = {}
    okx_oi_map: Dict[str, float] = {}
    okx_crypto_instruments: Dict[str, str] = {}
    binance_crypto_instruments: Dict[str, str] = {}

    def ensure_target(ticker: str, asset_class: str) -> Dict[str, Any]:
        if ticker not in targets:
            meta_cls = meta_map.get(ticker, {}).get("assetClass")
            targets[ticker] = {
                "binance_symbol": None,
                "okx_id": None,
                "assetClass": meta_cls or asset_class,
            }
        return targets[ticker]

    # 1A. OKX 全站 SWAP 列表 + 批量 OI
    for domain in OKX_DOMAINS:
        try:
            r = SESSION.get(f"{domain}/api/v5/public/instruments", params={"instType": "SWAP"}, timeout=HTTP_TIMEOUT)
            if r.status_code == 200 and r.json().get("code") == "0":
                ACTIVE_OKX_API = domain
                instruments = r.json().get("data", [])

                # 批量拉取 OKX 全站 OI（1 次请求）
                try:
                    r_oi = SESSION.get(
                        f"{domain}/api/v5/public/open-interest",
                        params={"instType": "SWAP"},
                        timeout=HTTP_TIMEOUT,
                    )
                    if r_oi.status_code == 200 and r_oi.json().get("code") == "0":
                        for row in r_oi.json().get("data", []):
                            okx_oi_map[row.get("instId", "")] = float(row.get("oiUsd", 0) or 0)
                except Exception as exc:
                    print(f"[Discovery] OKX 批量 OI 失败: {exc}", file=sys.stderr)

                eq_cnt, crypto_cnt = 0, 0
                for inst in instruments:
                    if inst.get("state") != "live" or inst.get("settleCcy") != "USDT":
                        continue
                    inst_id = inst.get("instId", "")
                    raw_ticker = inst_id.split("-")[0]
                    ticker = OKX_TICKER_ALIASES.get(raw_ticker, raw_ticker)
                    cat = str(inst.get("instCategory", ""))

                    if cat == "3":
                        if ticker in excluded_tradfi:
                            continue
                        t = ensure_target(ticker, "US_STOCK")
                        t["okx_id"] = inst_id
                        eq_cnt += 1
                    elif include_crypto and cat in ("1", ""):
                        okx_crypto_instruments[ticker] = inst_id
                        t = ensure_target(ticker, "CRYPTO")
                        t["okx_id"] = inst_id
                        crypto_cnt += 1

                print(f"[Discovery] OKX ({domain}): 美股={eq_cnt} 只, 候选大市值加密={crypto_cnt} 只")
                break
        except Exception as exc:
            print(f"[Discovery] OKX {domain} 失败: {exc}", file=sys.stderr)

    # 1B. Binance USD-M exchangeInfo（美股 TRADIFI_PERPETUAL + 加密 PERPETUAL）
    try:
        r = binance_get("/fapi/v1/exchangeInfo")
        if r.status_code == 200:
            eq_cnt, crypto_cnt = 0, 0
            for s in r.json().get("symbols", []):
                if s.get("status") != "TRADING" or s.get("quoteAsset") != "USDT":
                    continue
                ctype = s.get("contractType", "")
                ticker = s.get("baseAsset", "")
                symbol = s.get("symbol", "")
                if ctype == "TRADIFI_PERPETUAL":
                    if ticker in excluded_tradfi:
                        continue
                    t = ensure_target(ticker, "US_STOCK")
                    t["binance_symbol"] = symbol
                    eq_cnt += 1
                elif include_crypto and ctype == "PERPETUAL":
                    binance_crypto_instruments[ticker] = symbol
                    t = ensure_target(ticker, "CRYPTO")
                    t["binance_symbol"] = symbol
                    if not t["okx_id"] and ticker in okx_crypto_instruments:
                        t["okx_id"] = okx_crypto_instruments[ticker]
                    crypto_cnt += 1
            print(f"[Discovery] Binance: 美股={eq_cnt} 只, 候选大市值加密={crypto_cnt} 只")
        else:
            print(f"[Discovery] Binance exchangeInfo HTTP {r.status_code}")
    except Exception as exc:
        print(f"[Discovery] Binance exchangeInfo 失败: {exc}", file=sys.stderr)

    # 补全：若某加密标的仅在 OKX 被高 OI 命中，尝试把对应的 Binance 合约也补上
    for ticker, info in targets.items():
        if info["assetClass"] == "CRYPTO" and not info["binance_symbol"] and ticker in binance_crypto_instruments:
            info["binance_symbol"] = binance_crypto_instruments[ticker]

    # 1C. Bybit V5 Linear Perpetuals + 批量 Tickers (1次请求拿全站价格与OI)
    bybit_tickers_map: Dict[str, Tuple[float, float]] = {}
    try:
        r_bt = bybit_get("/v5/market/tickers", {"category": "linear"})
        if r_bt.status_code == 200 and r_bt.json().get("retCode") == 0:
            for row in r_bt.json().get("result", {}).get("list", []):
                sym = row.get("symbol", "")
                p = float(row.get("lastPrice", 0) or 0)
                oi_v = float(row.get("openInterestValue", 0) or 0)
                bybit_tickers_map[sym] = (round(p, 4), round(oi_v, 2))
        else:
            print(f"[Discovery] Bybit tickers HTTP {r_bt.status_code}")
    except Exception as exc:
        print(f"[Discovery] Bybit tickers 失败: {exc}", file=sys.stderr)

    try:
        r_bi = bybit_get("/v5/market/instruments-info", {"category": "linear", "limit": "1000"})
        if r_bi.status_code == 200 and r_bi.json().get("retCode") == 0:
            by_eq, by_cr = 0, 0
            for inst in r_bi.json().get("result", {}).get("list", []):
                if inst.get("status") != "Trading" or inst.get("quoteCoin") != "USDT":
                    continue
                if inst.get("contractType") != "LinearPerpetual":
                    continue
                sym = inst.get("symbol", "")
                raw_base = inst.get("underlyingTicker") or inst.get("baseCoin") or sym.replace("USDT", "")
                ticker = OKX_TICKER_ALIASES.get(raw_base.upper(), raw_base.upper())
                if ticker in excluded_tradfi:
                    continue
                is_us_rwa = bool(inst.get("marketRegion") == "US" or inst.get("isRwa") or (ticker in meta_map and meta_map[ticker].get("assetClass") in ("US_STOCK", "ETF")))
                cls = "US_STOCK" if is_us_rwa else "CRYPTO"
                t = ensure_target(ticker, cls)
                t["bybit_symbol"] = sym
                if is_us_rwa:
                    by_eq += 1
                else:
                    by_cr += 1
            print(f"[Discovery] Bybit: 美股={by_eq} 只, 加密={by_cr} 只")
        else:
            print(f"[Discovery] Bybit instruments-info HTTP {r_bi.status_code}")
    except Exception as exc:
        print(f"[Discovery] Bybit instruments-info 失败: {exc}", file=sys.stderr)

    print(f"[Discovery] 合并候选总数: {len(targets)} 只（将在采集时严格过滤 OI >= ${cfg.get('thresholds', {}).get('minOiUsd', 30000000):,.0f}）")
    return targets, okx_oi_map, bybit_tickers_map


# -------------------------
# 2. 快速预检 OI + 拉取 4H / 1D 全账户多空人数比与价格 K 线
# -------------------------

def fetch_binance_all_prices_and_vol() -> Tuple[Dict[str, float], Dict[str, float]]:
    prices, vols = {}, {}
    try:
        r = binance_get("/fapi/v1/ticker/24hr")
        if r.status_code == 200 and isinstance(r.json(), list):
            for row in r.json():
                sym = row.get("symbol", "")
                prices[sym] = float(row.get("lastPrice", 0) or 0)
                vols[sym] = float(row.get("quoteVolume", 0) or 0)
    except Exception:
        pass
    return prices, vols


def fetch_binance_price_oi(symbol: str, cached_price: float = 0.0) -> Tuple[float, float]:
    try:
        price = cached_price
        if price <= 0:
            r_p = binance_get("/fapi/v1/ticker/price", {"symbol": symbol})
            price = float(r_p.json().get("price", 0)) if r_p.status_code == 200 else 0.0
        if price <= 0:
            return 0.0, 0.0
        r_oi = binance_get("/fapi/v1/openInterest", {"symbol": symbol})
        oi_qty = float(r_oi.json().get("openInterest", 0)) if r_oi.status_code == 200 else 0.0
        return round(price, 4), round(oi_qty * price, 2)
    except Exception:
        return 0.0, 0.0


def fetch_binance_klines_ohlc(symbol: str, interval: str, limit: int = 14) -> List[List[float]]:
    try:
        r = binance_get("/fapi/v1/klines", {"symbol": symbol, "interval": interval, "limit": limit})
        if r.status_code == 200:
            return [[round(float(k[1]), 4), round(float(k[2]), 4), round(float(k[3]), 4), round(float(k[4]), 4)] for k in r.json()]
    except Exception:
        pass
    return []


def fetch_binance_oi_hist(symbol: str, period: str, limit: int = 30) -> Dict[str, float]:
    is_daily = period.lower() == "1d"
    out: Dict[str, float] = {}
    try:
        r = binance_get("/futures/data/openInterestHist", {"symbol": symbol, "period": period, "limit": limit})
        if r.status_code == 200:
            rows = r.json()
            if isinstance(rows, list):
                for x in rows:
                    ts = int(x.get("timestamp", 0))
                    val = float(x.get("sumOpenInterestValue", 0.0))
                    if ts > 0 and val > 0:
                        out[fmt_ts(ts, is_daily)] = round(val, 2)
    except Exception:
        pass
    return out


def align_oi_series(labels: List[str], oi_map: Dict[str, float], live_oi: float) -> List[float]:
    first_real = next((oi_map[lbl] for lbl in labels if oi_map.get(lbl, 0.0) > 0), 0.0)
    last_val = first_real if first_real > 0 else (live_oi if live_oi > 0 else 0.0)
    series: List[float] = []
    n = len(labels)
    for idx, lbl in enumerate(labels):
        raw = oi_map.get(lbl, 0.0)
        if raw > 0:
            last_val = raw
            series.append(raw)
        elif idx == n - 1 and live_oi > 0:
            series.append(round(live_oi, 2))
        else:
            series.append(round(last_val, 2) if last_val > 0 else 0.0)
    return series


def fetch_okx_oi_hist(inst_id: str, period: str, limit: int = 30, price_by_label: Optional[Dict[str, float]] = None, fallback_price: float = 0.0) -> Dict[str, float]:
    is_daily = period.upper() == "1D"
    norm_p = normalize_okx_period(period)
    out: Dict[str, float] = {}
    try:
        r = SESSION.get(
            f"{ACTIVE_OKX_API}/api/v5/rubik/stat/contracts/open-interest-history",
            params={"instId": inst_id, "period": norm_p, "limit": str(min(limit, 100))},
            timeout=HTTP_TIMEOUT,
        )
        if r.status_code == 200:
            j = r.json()
            if j.get("code") == "0":
                for x in reversed(j.get("data", [])):
                    ts = int(x[0])
                    lbl = fmt_ts(ts, is_daily)
                    val = float(x[3]) if len(x) >= 4 and x[3] not in ("", None) else 0.0
                    if val <= 0 and len(x) >= 3 and x[2] not in ("", None):
                        oi_ccy = float(x[2])
                        px = (price_by_label or {}).get(lbl, fallback_price)
                        if oi_ccy > 0 and px > 0:
                            val = oi_ccy * px
                    if ts > 0 and val > 0:
                        out[lbl] = round(val, 2)
    except Exception:
        pass
    return out


def fetch_bybit_oi_hist(symbol: str, period: str, price_by_label: Dict[str, float], fallback_price: float, limit: int = 30) -> Dict[str, float]:
    is_daily = period.lower() == "1d"
    iv = {"1d": "1d", "4h": "4h", "1h": "1h", "15m": "15min", "5m": "5min"}.get(period.lower(), "1d")
    out: Dict[str, float] = {}
    try:
        r = bybit_get("/v5/market/open-interest", {"category": "linear", "symbol": symbol, "intervalTime": iv, "limit": str(min(limit, 200))})
        if r.status_code == 200 and r.json().get("retCode") == 0:
            for x in reversed(r.json().get("result", {}).get("list", [])):
                ts = int(x.get("timestamp", 0))
                coins = float(x.get("openInterest", 0.0))
                if ts > 0 and coins > 0:
                    lbl = fmt_ts(ts, is_daily)
                    px = price_by_label.get(lbl, fallback_price)
                    if px > 0:
                        out[lbl] = round(coins * px, 2)
    except Exception:
        pass
    return out


def fetch_binance_period(symbol: str, period: str, price: float, oi_usd: float, limit: int = 14) -> Optional[Dict[str, Any]]:
    try:
        r_ls = binance_get(
            "/futures/data/globalLongShortAccountRatio",
            {"symbol": symbol, "period": period, "limit": limit},
        )
        if r_ls.status_code != 200:
            return None
        rows = r_ls.json()
        if not isinstance(rows, list) or len(rows) < 2:
            return None

        ratio_now = float(rows[-1]["longShortRatio"])
        ratio_prev = float(rows[-2]["longShortRatio"])
        change_pct = ((ratio_now - ratio_prev) / ratio_prev * 100.0) if ratio_prev > 0 else 0.0

        ohlc = fetch_binance_klines_ohlc(symbol, period, len(rows))
        if len(ohlc) != len(rows):
            p_fb = round(price, 4)
            ohlc = [[p_fb, p_fb, p_fb, p_fb]] * len(rows)
        closes = [c[3] for c in ohlc]

        is_daily = period.lower() == "1d"
        labels = [fmt_ts(int(x["timestamp"]), is_daily) for x in rows]
        oi_map = fetch_binance_oi_hist(symbol, period, max(len(rows), 30))
        raw_real_oi = [oi_map[lbl] for lbl in labels if oi_map.get(lbl, 0.0) > 0]
        oi_series = align_oi_series(labels, oi_map, oi_usd)
        real_oi = raw_real_oi if len(raw_real_oi) >= 2 else [v for v in oi_series if v > 0]
        oi_chg = ((real_oi[-1] - real_oi[-2]) / real_oi[-2] * 100.0) if len(real_oi) >= 2 and real_oi[-2] > 0 else 0.0
        return {
            "source": "Binance",
            "price": price,
            "oiUsd": oi_usd,
            "oiChangePct": round(oi_chg, 1),
            "lsRatio": round(ratio_now, 2),
            "longPct": round(float(rows[-1].get("longAccount", ratio_now / (1 + ratio_now))) * 100, 1),
            "shortPct": round(float(rows[-1].get("shortAccount", 1 / (1 + ratio_now))) * 100, 1),
            "changePct": round(change_pct, 1),
            "hist": {
                "labels": labels,
                "ls": [round(float(x["longShortRatio"]), 2) for x in rows],
                "price": closes,
                "ohlc": ohlc,
                "oi": oi_series,
                "oiMap": oi_map,
            },
        }
    except Exception as exc:
        print(f"[Binance] {symbol} ({period}) 失败: {exc}", file=sys.stderr)
        return None


def fetch_okx_candles_ohlc(inst_id: str, bar: str, limit: int = 14) -> List[List[float]]:
    try:
        r = SESSION.get(
            f"{ACTIVE_OKX_API}/api/v5/market/candles",
            params={"instId": inst_id, "bar": normalize_okx_period(bar), "limit": str(min(limit, 100))},
            timeout=HTTP_TIMEOUT,
        )
        if r.status_code == 200:
            payload = r.json()
            if payload.get("code") == "0" and payload.get("data"):
                return [[round(float(k[1]), 4), round(float(k[2]), 4), round(float(k[3]), 4), round(float(k[4]), 4)] for k in reversed(payload["data"])]
    except Exception:
        pass
    return []


def fetch_okx_price(inst_id: str) -> float:
    try:
        r_tk = SESSION.get(f"{ACTIVE_OKX_API}/api/v5/market/ticker", params={"instId": inst_id}, timeout=HTTP_TIMEOUT)
        if r_tk.status_code == 200:
            data = r_tk.json().get("data", [])
            if data:
                return round(float(data[0].get("last", 0) or 0), 4)
    except Exception:
        pass
    return 0.0


def fetch_okx_period(inst_id: str, periods: List[str], price: float, oi_usd: float, limit: int = 14) -> Optional[Dict[str, Any]]:
    raw_rows = []
    used_period = ""
    for p in periods:
        norm_p = normalize_okx_period(p)
        try:
            r_ls = SESSION.get(
                f"{ACTIVE_OKX_API}/api/v5/rubik/stat/contracts/long-short-account-ratio-contract",
                params={"instId": inst_id, "period": norm_p, "limit": str(min(limit, 100))},
                timeout=HTTP_TIMEOUT,
            )
            if r_ls.status_code != 200:
                continue
            payload = r_ls.json()
            if payload.get("code") == "0" and len(payload.get("data", [])) >= 2:
                raw_rows = payload["data"]
                used_period = norm_p
                break
        except Exception:
            continue

    if len(raw_rows) < 2:
        return None

    try:
        rows = list(reversed(raw_rows))
        ratio_now = float(rows[-1][1])
        ratio_prev = float(rows[-2][1])
        change_pct = ((ratio_now - ratio_prev) / ratio_prev * 100.0) if ratio_prev > 0 else 0.0

        ohlc = fetch_okx_candles_ohlc(inst_id, used_period, len(rows))
        if len(ohlc) != len(rows):
            p_fb = round(price, 4)
            ohlc = [[p_fb, p_fb, p_fb, p_fb]] * len(rows)
        closes = [c[3] for c in ohlc]

        long_pct = round((ratio_now / (1 + ratio_now)) * 100, 1)
        is_daily = used_period == "1D"
        labels = [fmt_ts(int(x[0]), is_daily) for x in rows]
        px_map = dict(zip(labels, closes))
        oi_map = fetch_okx_oi_hist(inst_id, used_period, max(len(rows), 30), px_map, price)
        raw_real_oi = [oi_map[lbl] for lbl in labels if oi_map.get(lbl, 0.0) > 0]
        oi_series = align_oi_series(labels, oi_map, oi_usd)
        real_oi = raw_real_oi if len(raw_real_oi) >= 2 else [v for v in oi_series if v > 0]
        oi_chg = ((real_oi[-1] - real_oi[-2]) / real_oi[-2] * 100.0) if len(real_oi) >= 2 and real_oi[-2] > 0 else 0.0
        return {
            "source": "OKX",
            "price": price,
            "oiUsd": oi_usd,
            "oiChangePct": round(oi_chg, 1),
            "lsRatio": round(ratio_now, 2),
            "longPct": long_pct,
            "shortPct": round(100 - long_pct, 1),
            "changePct": round(change_pct, 1),
            "hist": {
                "labels": labels,
                "ls": [round(float(x[1]), 2) for x in rows],
                "price": closes,
                "ohlc": ohlc,
                "oi": oi_series,
                "oiMap": oi_map,
            },
        }
    except Exception:
        return None


def fetch_bybit_klines_ohlc(symbol: str, interval: str, limit: int = 14) -> List[List[float]]:
    by_int = {"1d": "D", "4h": "240", "1h": "60", "15m": "15", "5m": "5"}.get(interval.lower(), "240")
    try:
        r = bybit_get("/v5/market/kline", {"category": "linear", "symbol": symbol, "interval": by_int, "limit": str(limit)})
        if r.status_code == 200 and r.json().get("retCode") == 0:
            rows = r.json().get("result", {}).get("list", [])
            return [[round(float(k[1]), 4), round(float(k[2]), 4), round(float(k[3]), 4), round(float(k[4]), 4)] for k in reversed(rows)]
    except Exception:
        pass
    return []


def fetch_bybit_period(symbol: str, period: str, price: float, oi_usd: float, limit: int = 14) -> Optional[Dict[str, Any]]:
    try:
        r_ls = bybit_get(
            "/v5/market/account-ratio",
            {"category": "linear", "symbol": symbol, "period": {"1d": "1d", "4h": "4h", "1h": "1h", "15m": "15min", "5m": "5min"}.get(period.lower(), period.lower()), "limit": str(limit)},
        )
        if r_ls.status_code != 200 or r_ls.json().get("retCode") != 0:
            return None
        raw_rows = r_ls.json().get("result", {}).get("list", [])
        if len(raw_rows) < 2:
            return None

        rows = list(reversed(raw_rows))
        buy_now = float(rows[-1].get("buyRatio", 0.5))
        sell_now = max(0.001, float(rows[-1].get("sellRatio", 0.5)))
        buy_prev = float(rows[-2].get("buyRatio", 0.5))
        sell_prev = max(0.001, float(rows[-2].get("sellRatio", 0.5)))

        ratio_now = buy_now / sell_now
        ratio_prev = buy_prev / sell_prev
        change_pct = ((ratio_now - ratio_prev) / ratio_prev * 100.0) if ratio_prev > 0 else 0.0

        ohlc = fetch_bybit_klines_ohlc(symbol, period, len(rows))
        if len(ohlc) != len(rows):
            p_fb = round(price, 4)
            ohlc = [[p_fb, p_fb, p_fb, p_fb]] * len(rows)
        closes = [c[3] for c in ohlc]

        is_daily = period.lower() == "1d"
        labels = [fmt_ts(int(x["timestamp"]), is_daily) for x in rows]
        px_map = dict(zip(labels, closes))
        oi_map = fetch_bybit_oi_hist(symbol, period, px_map, price, max(len(rows), 30))
        raw_real_oi = [oi_map[lbl] for lbl in labels if oi_map.get(lbl, 0.0) > 0]
        oi_series = align_oi_series(labels, oi_map, oi_usd)
        real_oi = raw_real_oi if len(raw_real_oi) >= 2 else [v for v in oi_series if v > 0]
        oi_chg = ((real_oi[-1] - real_oi[-2]) / real_oi[-2] * 100.0) if len(real_oi) >= 2 and real_oi[-2] > 0 else 0.0
        return {
            "source": "Bybit",
            "price": price,
            "oiUsd": oi_usd,
            "oiChangePct": round(oi_chg, 1),
            "lsRatio": round(ratio_now, 2),
            "longPct": round(buy_now * 100, 1),
            "shortPct": round(sell_now * 100, 1),
            "changePct": round(change_pct, 1),
            "hist": {
                "labels": labels,
                "ls": [round(float(x["buyRatio"]) / max(0.001, float(x["sellRatio"])), 2) for x in rows],
                "price": closes,
                "ohlc": ohlc,
                "oi": oi_series,
                "oiMap": oi_map,
            },
        }
    except Exception:
        return None


def merge_period_list(items: List[Tuple[str, Dict[str, Any], float]]) -> Optional[Dict[str, Any]]:
    """items: [(venue_name, period_dict, oi_usd), ...]"""
    valid = [(name, d, oi) for name, d, oi in items if d is not None]
    if not valid:
        return None
    if len(valid) == 1:
        return valid[0][1]

    total_oi = sum(oi for _, _, oi in valid)
    weights = [(oi / total_oi if total_oi > 0 else 1.0 / len(valid)) for _, _, oi in valid]

    long_pct = round(sum(w * d["longPct"] for w, (_, d, _) in zip(weights, valid)), 1)
    short_pct = round(100.0 - long_pct, 1)
    ls_ratio = round(long_pct_to_ratio(long_pct), 2)
    chg_pct = round(sum(w * d["changePct"] for w, (_, d, _) in zip(weights, valid)), 1)

    p_valid = [(w, d["price"]) for w, (_, d, _) in zip(weights, valid) if d["price"] > 0]
    p_w_sum = sum(w for w, _ in p_valid)
    price = round(sum((w / p_w_sum) * p for w, p in p_valid), 4) if p_w_sum > 0 else 0.0

    base_hist = valid[0][1]["hist"]
    n_pts = len(base_hist["ls"])
    if n_pts > 0 and all(len(d["hist"]["ls"]) == n_pts for _, d, _ in valid):
        blended_ls = []
        for idx in range(n_pts):
            lp_i = sum(w * ratio_to_long_pct(d["hist"]["ls"][idx]) for w, (_, d, _) in zip(weights, valid))
            blended_ls.append(round(long_pct_to_ratio(lp_i), 2))
    else:
        blended_ls = base_hist["ls"]

    base_labels = base_hist["labels"]
    n_bars = len(base_labels)
    per_venue_oi = []
    for _, d, oi_now in valid:
        omap = d["hist"].get("oiMap", {})
        if not isinstance(omap, dict) or not omap:
            if oi_now > 0:
                per_venue_oi.append([float(oi_now)] * n_bars)
            continue
        # 先找出该交易所在 base_labels 中首个与最后一个真实历史值，避免最新一根因交易所延迟或 OKX 100根上限导致断崖暴跌
        raw_vals = [float(omap[lbl]) if omap.get(lbl, 0) > 0 else 0.0 for lbl in base_labels]
        first_real = next((v for v in raw_vals if v > 0), float(oi_now) if oi_now > 0 else 0.0)
        if first_real <= 0:
            continue
        aligned = []
        last_real = first_real
        for idx, v in enumerate(raw_vals):
            if v > 0:
                last_real = v
                aligned.append(v)
            elif idx == n_bars - 1 and oi_now > 0:
                # 最新一根尚未出历史快照时，用该所实时 OI 补齐，避免只剩单所造成 -80% 假暴跌
                aligned.append(float(oi_now))
            else:
                aligned.append(last_real)
        per_venue_oi.append(aligned)

    blended_oi = []
    for i in range(n_bars):
        s_val = sum(arr[i] for arr in per_venue_oi)
        blended_oi.append(round(s_val, 2))
    real_pairs = [v for v in blended_oi if v > 0]
    if len(real_pairs) >= 2 and real_pairs[-2] > 0:
        oi_chg_pct = round(((real_pairs[-1] - real_pairs[-2]) / real_pairs[-2] * 100.0), 1)
    else:
        oi_chg_valid = [(w, d.get("oiChangePct", 0.0)) for w, (_, d, _) in zip(weights, valid) if d.get("hist", {}).get("oiMap")]
        ow = sum(w for w, _ in oi_chg_valid)
        oi_chg_pct = round(sum((w / ow) * c for w, c in oi_chg_valid), 1) if ow > 0 else 0.0

    return {
        "source": "+".join(name for name, _, _ in valid),
        "price": price,
        "oiUsd": round(total_oi, 2),
        "oiChangePct": oi_chg_pct,
        "lsRatio": ls_ratio,
        "longPct": long_pct,
        "shortPct": short_pct,
        "changePct": chg_pct,
        "hist": {
            "labels": base_hist["labels"],
            "ls": blended_ls,
            "price": base_hist["price"],
            "ohlc": base_hist.get("ohlc", [[p, p, p, p] for p in base_hist["price"]]),
            "oi": blended_oi,
        },
    }


def ratio_to_long_pct(ratio: float) -> float:
    r = max(0.01, float(ratio))
    return (r / (1.0 + r)) * 100.0


def long_pct_to_ratio(long_pct: float) -> float:
    lp = min(99.5, max(0.5, float(long_pct)))
    return lp / (100.0 - lp)


def merge_period_data(
    b: Optional[Dict[str, Any]],
    o: Optional[Dict[str, Any]],
    w_b: float,
    w_o: float,
) -> Optional[Dict[str, Any]]:
    if b and not o:
        return b
    if o and not b:
        return o
    if not b and not o:
        return None

    long_pct = round(w_b * b["longPct"] + w_o * o["longPct"], 1)
    short_pct = round(100.0 - long_pct, 1)
    ls_ratio = round(long_pct_to_ratio(long_pct), 2)
    chg_pct = round(w_b * b["changePct"] + w_o * o["changePct"], 1)
    price = round(w_b * b["price"] + w_o * o["price"], 4) if (b["price"] > 0 and o["price"] > 0) else (b["price"] or o["price"])

    b_ls = b["hist"]["ls"]
    o_ls = o["hist"]["ls"]
    if len(b_ls) == len(o_ls) and len(b_ls) > 0:
        blended_ls = [
            round(long_pct_to_ratio(w_b * ratio_to_long_pct(x) + w_o * ratio_to_long_pct(y)), 2)
            for x, y in zip(b_ls, o_ls)
        ]
    else:
        blended_ls = b_ls

    return {
        "source": "Binance+OKX",
        "price": price,
        "oiUsd": round(b["oiUsd"] + o["oiUsd"], 2),
        "lsRatio": ls_ratio,
        "longPct": long_pct,
        "shortPct": short_pct,
        "changePct": chg_pct,
        "hist": {
            "labels": b["hist"]["labels"],
            "ls": blended_ls,
            "price": b["hist"]["price"],
        },
    }


def process_single_ticker(
    ticker: str,
    info: Dict[str, Any],
    okx_oi_map: Dict[str, float],
    bybit_tickers_map: Dict[str, Tuple[float, float]],
    bn_prices: Dict[str, float],
    bn_vols: Dict[str, float],
    meta_map: Dict[str, Dict[str, str]],
    min_oi_usd: float,
) -> Optional[Dict[str, Any]]:
    b_sym = info.get("binance_symbol")
    o_id = info.get("okx_id")
    by_sym = info.get("bybit_symbol")

    o_oi = okx_oi_map.get(o_id, 0.0) if o_id else 0.0
    by_price, by_oi = bybit_tickers_map.get(by_sym, (0.0, 0.0)) if by_sym else (0.0, 0.0)

    # 对非股票且 24h 成交额极低 (< $2M) 且 OKX/Bybit 无高 OI 的小币种快速跳过
    if b_sym and info.get("assetClass") == "CRYPTO" and bn_vols and bn_vols.get(b_sym, 0.0) < 2_000_000 and (o_oi + by_oi) < 5_000_000:
        b_price, b_oi = 0.0, 0.0
    else:
        b_price, b_oi = fetch_binance_price_oi(b_sym, bn_prices.get(b_sym, 0.0)) if b_sym else (0.0, 0.0)

    # 严格预筛：三家合计持仓量 < min_oi_usd 一律直接跳过
    if (b_oi + o_oi + by_oi) < min_oi_usd:
        return None

    o_price = fetch_okx_price(o_id) if (o_id and o_oi > 0) else 0.0

    # 后台定时任务仅拉取 1D / 4H / 1H，15m / 5m 改由前端按需实时拉取以降低限流风险
    # 1D 拉取 30 天、4H 拉取 180 根(30天)、1H 拉取 168 根(7天)，再自动归档到 data/history/
    tf_specs = [
        ("1d", ["1D", "4H"], 30),
        ("4h", ["4H", "1H"], 180),
        ("1h", ["1H", "15m"], 168),
    ]
    b_map, o_map, by_map = {}, {}, {}
    for tf_k, okx_cands, lim in tf_specs:
        if b_sym and b_oi > 0:
            b_map[tf_k] = fetch_binance_period(b_sym, tf_k, b_price, b_oi, limit=lim)
        if o_id and o_oi > 0:
            o_map[tf_k] = fetch_okx_period(o_id, okx_cands, o_price, o_oi, limit=min(lim, 100))
        if by_sym and by_oi > 0:
            by_map[tf_k] = fetch_bybit_period(by_sym, tf_k, by_price, by_oi, limit=lim)

    has_b = any(b_map.values())
    has_o = any(o_map.values())
    has_by = any(by_map.values())
    if not (has_b or has_o or has_by):
        return None

    eff_b_oi = b_oi if has_b else 0.0
    eff_o_oi = o_oi if has_o else 0.0
    eff_by_oi = by_oi if has_by else 0.0
    total_oi = eff_b_oi + eff_o_oi + eff_by_oi
    if total_oi < min_oi_usd:
        return None

    merged = {}
    for tf_k, _, _ in tf_specs:
        merged[tf_k] = merge_period_list([
            ("Binance", b_map.get(tf_k), eff_b_oi),
            ("OKX", o_map.get(tf_k), eff_o_oi),
            ("Bybit", by_map.get(tf_k), eff_by_oi),
        ])
    fallback_d = merged.get("1d") or merged.get("4h") or merged.get("1h")
    if not fallback_d:
        return None
    for tf_k, _, _ in tf_specs:
        if not merged[tf_k]:
            merged[tf_k] = fallback_d

    def compact_venue_hist(d: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
        if not d or not isinstance(d.get("hist"), dict):
            return None
        h = d["hist"]
        return {
            "labels": h.get("labels", []),
            "ls": h.get("ls", []),
            "price": h.get("price", []),
            "oi": [round(float(x)) for x in h.get("oi", [])],
        }

    def build_venue_entry(v_map: Dict[str, Any], v_oi: float, v_price: float) -> Dict[str, Any]:
        fb = v_map.get("1d") or v_map.get("4h") or next((v for v in v_map.values() if v), None)
        entry: Dict[str, Any] = {
            "longPct": fb["longPct"],
            "shortPct": fb["shortPct"],
            "oiUsd": round(v_oi, 2),
            "price": v_price,
        }
        for tf_k in ("1d", "4h", "1h"):
            dm = v_map.get(tf_k) or fb
            entry[f"lsRatio{tf_k}"] = dm["lsRatio"]
            entry[f"change{tf_k}"] = dm.get("changePct", 0.0)
            entry[f"oiChange{tf_k}"] = dm.get("oiChangePct", 0.0)
            ch = compact_venue_hist(v_map.get(tf_k))
            if ch:
                entry[f"hist{tf_k}"] = ch
        return entry

    venues: Dict[str, Any] = {}
    if has_b:
        venues["binance"] = build_venue_entry(b_map, eff_b_oi, b_price)
    if has_o:
        venues["okx"] = build_venue_entry(o_map, eff_o_oi, o_price)
    if has_by:
        venues["bybit"] = build_venue_entry(by_map, eff_by_oi, by_price)

    d1d = merged["1d"]
    meta = meta_map.get(ticker, {})
    asset_class = meta.get("assetClass") or info.get("assetClass") or "US_STOCK"
    rec = {
        "symbol": b_sym or f"{ticker}USDT",
        "okxId": o_id or f"{ticker}-USDT-SWAP",
        "name": meta.get("name", ticker),
        "assetClass": asset_class,
        "isNdx": bool(meta.get("isNdx") or (ticker in NDX_TICKERS_SET)),
        "sectors": meta.get("sectors") or infer_sectors(ticker, asset_class),
        "marketCap": meta.get("marketCap", "Crypto" if asset_class == "CRYPTO" else "US Equity"),
        "source": d1d["source"],
        "price": d1d["price"],
        "oiUsd": round(total_oi, 2),
        "venues": venues,
    }
    archived_views = archive_symbol_history(
        rec["symbol"],
        {tf_k: merged[tf_k]["hist"] for tf_k, _, _ in tf_specs},
    )
    for tf_k, _, _ in tf_specs:
        dm = merged[tf_k]
        suf = tf_k
        rec[f"lsRatio{suf}"] = dm["lsRatio"]
        rec[f"longPct{suf}"] = dm["longPct"]
        rec[f"shortPct{suf}"] = dm["shortPct"]
        rec[f"change{suf}"] = dm["changePct"]
        rec[f"oiChange{suf}"] = dm.get("oiChangePct", 0.0)
        rec[f"hist{suf}"] = archived_views.get(tf_k, dm["hist"])
    return rec


# -------------------------
# 3. 告警判定与推送
# -------------------------

def evaluate_signal(record: Dict[str, Any], cfg: Dict[str, Any]) -> Tuple[str, str]:
    tf = cfg.get("timeframe", "4h").lower()
    t = cfg["thresholds"]
    ratio = record["lsRatio1d"] if tf == "1d" else record["lsRatio4h"]
    chg = record["change1d"] if tf == "1d" else record["change4h"]

    over_long = ratio >= t["longMax"]
    over_short = ratio <= t["shortMin"]
    spike = abs(chg) >= t["spikePct"]

    if over_long and spike:
        return "L2", "散户做多，主力做空 + 异动"
    if over_long:
        return "L2", "散户做多，主力做空"
    if over_short and spike:
        return "L2", "散户做空，主力做多 + 异动"
    if over_short:
        return "L2", "散户做空，主力做多"
    if spike:
        return "L1", "单周期异动"
    return "NONE", "正常区间"


def should_send_alert(state: Dict[str, float], key: str, cooldown_hours: float, now_ts: float) -> bool:
    return (now_ts - state.get(key, 0.0)) >= cooldown_hours * 3600


def parse_webhook_urls(raw: str) -> List[str]:
    return [u.strip() for u in re.split(r"[,;\n]+", raw or "") if u.strip()]


def send_feishu(webhook_url: str, title: str, lines: List[str], is_urgent: bool = False, template: Optional[str] = None) -> None:
    urls = parse_webhook_urls(webhook_url)
    if not urls:
        print("[Feishu] 跳过推送：未检测到环境变量 FEISHU_WEBHOOK")
        return
    payload = {
        "msg_type": "interactive",
        "card": {
            "header": {
                "title": {"tag": "plain_text", "content": title},
                "template": template or ("red" if is_urgent else "orange"),
            },
            "elements": [{"tag": "markdown", "content": "\n".join(lines)}],
        },
    }
    for idx, url in enumerate(urls, 1):
        try:
            r = SESSION.post(url, json=payload, timeout=HTTP_TIMEOUT)
            try:
                body = r.json()
                code = body.get("code", body.get("StatusCode"))
                msg = body.get("msg", body.get("StatusMessage", ""))
                print(f"[Feishu #{idx}/{len(urls)}] status={r.status_code} code={code} msg={msg}")
            except Exception:
                print(f"[Feishu #{idx}/{len(urls)}] status={r.status_code} body={r.text[:200]}")
        except Exception as exc:
            print(f"[Feishu #{idx}/{len(urls)}] 发送失败: {exc}", file=sys.stderr)


def send_wecom(webhook_url: str, title: str, lines: List[str]) -> None:
    if not webhook_url:
        return
    payload = {"msgtype": "markdown", "markdown": {"content": f"### {title}\n" + "\n".join(lines)}}
    r = SESSION.post(webhook_url, json=payload, timeout=HTTP_TIMEOUT)
    print(f"[WeCom] status={r.status_code}")




def send_email(subject: str, html_body: str) -> None:
    host = (os.getenv("SMTP_HOST") or "").strip()
    user = (os.getenv("SMTP_USER") or "").strip()
    password = (os.getenv("SMTP_PASS") or "").strip()
    to_addr = (os.getenv("EMAIL_TO") or "").strip()
    if not all([host, user, password, to_addr]):
        return
    port_raw = (os.getenv("SMTP_PORT") or "").strip()
    port = int(port_raw) if port_raw.isdigit() else 465

    msg = MIMEMultipart("alternative")
    msg["Subject"] = subject
    msg["From"] = user
    msg["To"] = to_addr
    msg.attach(MIMEText(html_body, "html", "utf-8"))

    with smtplib.SMTP_SSL(host, port, timeout=15) as server:
        server.login(user, password)
        server.sendmail(user, [a.strip() for a in to_addr.split(",")], msg.as_string())
    print(f"[Email] sent to {to_addr}")


def build_digest_html(records: List[Dict[str, Any]], tf: str) -> str:
    key = "lsRatio1d" if tf.lower() == "1d" else "lsRatio4h"
    sorted_desc = sorted(records, key=lambda x: x[key], reverse=True)
    top_long = sorted_desc[:5]
    top_short = sorted(records, key=lambda x: x[key])[:5]

    def rows_html(items: List[Dict[str, Any]]) -> str:
        return "".join(
            f"<tr><td style='padding:6px 10px;border:1px solid #ddd;'>{r['symbol']} ({r['name']})</td>"
            f"<td style='padding:6px 10px;border:1px solid #ddd;'><b>{r[key]:.2f}</b></td>"
            f"<td style='padding:6px 10px;border:1px solid #ddd;'>${r['oiUsd']:,.0f}</td>"
            f"<td style='padding:6px 10px;border:1px solid #ddd;'>{r['source']}</td></tr>"
            for r in items
        )

    return f"""
    <html><body style="font-family:Arial,sans-serif;color:#222;">
      <h2>美股 Top300 &amp; 主流币全账户多空人数比早报 ({tf.upper()} · 币圈期货持仓量≥$30M)</h2>
      <p>生成时间 (UTC): {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M')} · 共覆盖 {len(records)} 只合约</p>
      <h3 style="color:#d93025;">散户做多，主力做空 Top 5（从大到小）</h3>
      <table style="border-collapse:collapse;font-size:13px;">
        <tr><th style="padding:6px 10px;border:1px solid #ddd;">标的</th><th>多空人数比</th><th>币圈期货持仓量</th><th>来源</th></tr>
        {rows_html(top_long)}
      </table>
      <h3 style="color:#188038;">散户做空，主力做多 Top 5（从小到大）</h3>
      <table style="border-collapse:collapse;font-size:13px;">
        <tr><th style="padding:6px 10px;border:1px solid #ddd;">标的</th><th>多空人数比</th><th>币圈期货持仓量</th><th>来源</th></tr>
        {rows_html(top_short)}
      </table>
    </body></html>
    """


def main() -> None:
    global BINANCE_PROXY_URL
    cfg = load_json(CONFIG_PATH, {})
    BINANCE_PROXY_URL = (os.getenv("BINANCE_PROXY_URL") or cfg.get("binance_proxy_url") or "").strip().rstrip("/")
    if BINANCE_PROXY_URL:
        print(f"[Config] 已启用币安非美中转节点: {BINANCE_PROXY_URL}")
    global BYBIT_PROXY_URL
    BYBIT_PROXY_URL = (os.getenv("BYBIT_PROXY_URL") or cfg.get("bybit_proxy_url") or "").strip().rstrip("/")
    if not BYBIT_PROXY_URL and BINANCE_PROXY_URL.endswith("/api/binance"):
        BYBIT_PROXY_URL = BINANCE_PROXY_URL[:-len("/api/binance")] + "/api/bybit"
    if BYBIT_PROXY_URL:
        print(f"[Config] 已启用 Bybit 非美中转节点: {BYBIT_PROXY_URL}")

    state = load_json(STATE_PATH, {})
    meta_map = cfg.get("ticker_metadata", {}) or cfg.get("candidate_universe", {})
    min_oi = float(cfg.get("thresholds", {}).get("minOiUsd", 30_000_000))
    mode = (os.getenv("RUN_MODE") or "alert").strip()
    now_utc = datetime.now(timezone.utc)
    now_ts = time.time()

    targets, okx_oi_map, bybit_tickers_map = discover_all_targets(cfg)
    bn_prices, bn_vols = fetch_binance_all_prices_and_vol()
    records: List[Dict[str, Any]] = []

    with ThreadPoolExecutor(max_workers=12) as pool:
        futures = {
            pool.submit(process_single_ticker, ticker, info, okx_oi_map, bybit_tickers_map, bn_prices, bn_vols, meta_map, min_oi): ticker
            for ticker, info in targets.items()
        }
        for fut in as_completed(futures):
            try:
                rec = fut.result()
                if rec:
                    records.append(rec)
            except Exception as exc:
                print(f"[Worker] {futures[fut]} 异常: {exc}", file=sys.stderr)

    records.sort(key=lambda x: x["oiUsd"], reverse=True)

    if not records:
        print(f"本次未拉取到任何满足 OI >= ${min_oi:,.0f} 的真实合约数据，保留旧快照。")
        return

    # 判断是否“刚进入极值区间”（近 24h 内存在非极值点，排除早已极化只是刚突破 5000万 持仓量门槛的标的）
    def is_fresh_extreme_entry(rec: Dict[str, Any], side: str, l_max: float, s_min: float) -> bool:
        h4 = rec.get("hist4h") or {}
        ls4 = h4.get("ls") if isinstance(h4, dict) else None
        if isinstance(ls4, list) and len(ls4) >= 3:
            prev_bars = [float(x) for x in ls4[:-1][-6:] if x is not None]
            if prev_bars:
                return any(v < l_max for v in prev_bars) if side == "long" else any(v > s_min for v in prev_bars)
        h1d = rec.get("hist1d") or {}
        ls1d = h1d.get("ls") if isinstance(h1d, dict) else None
        if isinstance(ls1d, list) and len(ls1d) >= 2:
            prev_bars = [float(x) for x in ls1d[:-1][-2:] if x is not None]
            if prev_bars:
                return any(v < l_max for v in prev_bars) if side == "long" else any(v > s_min for v in prev_bars)
        return False

    # 追踪极值榜新入榜标的（仅刚跨入极值区间的标的在 24 小时内标记 NEW，排除因 OI 刚过 5000万 进来的老极值标的）
    tf_key = "lsRatio1d" if cfg.get("timeframe", "4h").lower() == "1d" else "lsRatio4h"
    long_max = float(cfg.get("thresholds", {}).get("longMax", 3.5))
    short_min = float(cfg.get("thresholds", {}).get("shortMin", 0.5))
    rec_lookup = {r["symbol"]: r for r in records}
    board_long_syms = [r["symbol"] for r in sorted([x for x in records if x[tf_key] >= long_max], key=lambda x: x[tf_key], reverse=True)]
    board_short_syms = [r["symbol"] for r in sorted([x for x in records if x[tf_key] <= short_min], key=lambda x: x[tf_key])]
    top5_state = state.get("top5_seen")
    is_bootstrap = not isinstance(top5_state, dict)
    prev_long = top5_state.get("long", {}) if isinstance(top5_state, dict) else {}
    prev_short = top5_state.get("short", {}) if isinstance(top5_state, dict) else {}
    new_long_map, new_short_map = {}, {}
    for sym in board_long_syms:
        if sym in prev_long:
            new_long_map[sym] = prev_long[sym]
        elif (not is_bootstrap) and is_fresh_extreme_entry(rec_lookup[sym], "long", long_max, short_min):
            new_long_map[sym] = now_ts
        else:
            new_long_map[sym] = 0.0
    for sym in board_short_syms:
        if sym in prev_short:
            new_short_map[sym] = prev_short[sym]
        elif (not is_bootstrap) and is_fresh_extreme_entry(rec_lookup[sym], "short", long_max, short_min):
            new_short_map[sym] = now_ts
        else:
            new_short_map[sym] = 0.0
    state["top5_seen"] = {"long": new_long_map, "short": new_short_map}

    new_window_sec = 24 * 3600
    for r in records:
        sym = r["symbol"]
        r["isNewTop5Long"] = (sym in new_long_map) and (new_long_map[sym] > 0) and ((now_ts - new_long_map[sym]) <= new_window_sec)
        r["isNewTop5Short"] = (sym in new_short_map) and (new_short_map[sym] > 0) and ((now_ts - new_short_map[sym]) <= new_window_sec)

    stock_count = sum(1 for r in records if r["assetClass"] != "CRYPTO")
    crypto_count = sum(1 for r in records if r["assetClass"] == "CRYPTO")
    snapshot = {
        "updatedAt": now_utc.isoformat(),
        "totalMatched": len(records),
        "stockCount": stock_count,
        "cryptoCount": crypto_count,
        "minOiUsd": min_oi,
        "binanceCount": sum(1 for r in records if "Binance" in r["source"]),
        "okxCount": sum(1 for r in records if "OKX" in r["source"]),
        "bybitCount": sum(1 for r in records if "Bybit" in r["source"]),
        "multiCount": sum(1 for r in records if "+" in r["source"]),
        "assets": records,
    }
    save_json(PUBLIC_DATA_PATH, snapshot)
    print(
        f"已写入真实快照 {PUBLIC_DATA_PATH}（共 {len(records)} 只：美股/ETF={stock_count}, 主流币={crypto_count} | "
        f"Binance={snapshot['binanceCount']}, OKX={snapshot['okxCount']}, Bybit={snapshot['bybitCount']}, 多源合并={snapshot['multiCount']}）"
    )

    if mode == "digest":
        html = build_digest_html(records, cfg.get("timeframe", "1d"))
        try:
            send_email("【多空雷达早报】美股 Top300 & 主流币全账户多空人数比汇总", html)
        except Exception as exc:
            print(f"[Digest] 邮件发送跳过或失败: {exc}", file=sys.stderr)
        return

    is_weekend_quiet = bool(cfg.get("quiet_hours_enabled", True) and is_us_market_weekend_quiet(now_utc))
    if is_weekend_quiet:
        print("美股周末休市静默时段：仅静默股票/ETF 告警，加密货币保持 7×24 全天候监控。")

    feishu_url = (os.getenv("FEISHU_WEBHOOK") or "").strip()
    wecom_url = (os.getenv("WECOM_WEBHOOK") or "").strip()
    tf = cfg.get("timeframe", "1d").lower()
    dashboard_base = "https://jansenliuhappy.github.io/longshort/"
    t_cfg = cfg.get("thresholds", {})
    surge_pct = float(t_cfg.get("spikePct", 20.0))
    surge_cd_cfg = t_cfg.get("surgeCooldownHours") if isinstance(t_cfg.get("surgeCooldownHours"), dict) else {}
    surge_cd_map = {
        "1h": float(surge_cd_cfg.get("1h", 2)),
        "4h": float(surge_cd_cfg.get("4h", 4)),
        "1d": float(surge_cd_cfg.get("1d", 12)),
    }

    def fmt_oi_cn(v: float) -> str:
        if v >= 1e8:
            return f"${v / 1e8:.2f}亿"
        if v >= 1e6:
            return f"${v / 1e6:.1f}M"
        return f"${v:,.0f}"

    def short_sym(sym: str) -> str:
        return sym[:-4] if sym.upper().endswith("USDT") else sym

    # 1. 计算当前极值榜名单（散户做空主力做多 <= shortMin / 散户做多主力做空 >= longMax）
    curr_long_syms: List[str] = []
    curr_short_syms: List[str] = []
    rec_by_sym: Dict[str, Dict[str, Any]] = {}
    for r in records:
        rec_by_sym[r["symbol"]] = r
        ratio = r["lsRatio1d"] if tf == "1d" else r["lsRatio4h"]
        if ratio >= long_max:
            curr_long_syms.append(r["symbol"])
        elif ratio <= short_min:
            curr_short_syms.append(r["symbol"])

    prev_board = state.get("board_members")
    is_board_bootstrap = not isinstance(prev_board, dict)
    prev_long_set = set(prev_board.get("long", [])) if isinstance(prev_board, dict) else set()
    prev_short_set = set(prev_board.get("short", [])) if isinstance(prev_board, dict) else set()

    fresh_long_syms = [] if is_board_bootstrap else [
        s for s in curr_long_syms
        if s not in prev_long_set and is_fresh_extreme_entry(rec_by_sym[s], "long", long_max, short_min)
    ]
    fresh_short_syms = [] if is_board_bootstrap else [
        s for s in curr_short_syms
        if s not in prev_short_set and is_fresh_extreme_entry(rec_by_sym[s], "short", long_max, short_min)
    ]
    state["board_members"] = {"long": curr_long_syms, "short": curr_short_syms}

    # 2. 推送类型一：新进极值榜
    board_new_alerts: List[str] = []
    for sym, side_tag in [(s, "散户做空，主力做多") for s in fresh_short_syms] + [(s, "散户做多，主力做空") for s in fresh_long_syms]:
        r = rec_by_sym.get(sym)
        if not r or (is_weekend_quiet and r.get("assetClass") != "CRYPTO"):
            continue
        ratio = r["lsRatio1d"] if tf == "1d" else r["lsRatio4h"]
        chg = r["change1d"] if tf == "1d" else r["change4h"]
        lp = r.get("longPct1d", r["longPct4h"]) if tf == "1d" else r["longPct4h"]
        sp = r.get("shortPct1d", r["shortPct4h"]) if tf == "1d" else r["shortPct4h"]
        oi_chg = float(r.get("oiChange1d", 0.0))
        link = f"{dashboard_base}?symbol={r['symbol']}&tf=1h"
        board_new_alerts.append(
            f"- **[{side_tag}] {short_sym(r['symbol'])} ({r['name']})** | "
            f"价格 ${r['price']:.2f} | 多空比 **{ratio:.2f}** ({chg:+.1f}% · 多 {lp}% / 空 {sp}%) | "
            f"持仓量 **{fmt_oi_cn(r['oiUsd'])}** ({oi_chg:+.1f}%) · [看图]({link})"
        )

    if board_new_alerts:
        title = f"🆕 [新进榜] 极值多空榜新增 {len(board_new_alerts)} 只标的"
        for fn in (
            lambda: send_feishu(feishu_url, title, board_new_alerts, is_urgent=False, template="blue"),
            lambda: send_wecom(wecom_url, title, board_new_alerts),
            lambda: send_email(title, "<h3>极值多空榜新进榜通知</h3><ul>" + "".join(f"<li>{x.lstrip('- ')}</li>" for x in board_new_alerts) + "</ul>"),
        ):
            try:
                fn()
            except Exception as exc:
                print(f"[Alert] 新进榜通知跳过或失败（不影响站点发布）: {exc}", file=sys.stderr)

    # 3. 推送类型二：在榜标的（含刚进榜与已在榜）持仓量或多空比在 1H / 4H / 1D 任一周期波动 >= 20%
    board_surge_alerts: List[str] = []
    board_union = [(s, "散户做空，主力做多") for s in curr_short_syms] + [(s, "散户做多，主力做空") for s in curr_long_syms]
    for sym, side_tag in board_union:
        r = rec_by_sym.get(sym)
        if not r or (is_weekend_quiet and r.get("assetClass") != "CRYPTO"):
            continue
        hits: List[str] = []
        hit_keys: List[str] = []
        for p_tf, p_label in (("1h", "1H"), ("4h", "4H"), ("1d", "1D")):
            cd_h = surge_cd_map[p_tf]
            oi_val = float(r.get(f"oiChange{p_tf}", 0.0) or 0.0)
            oi_key = f"{sym}_SURGE_OI_{p_tf}"
            if abs(oi_val) >= surge_pct and should_send_alert(state, oi_key, cd_h, now_ts):
                hits.append(f"{p_label}持仓量 {oi_val:+.1f}%")
                hit_keys.append(oi_key)
            ls_val = float(r.get(f"change{p_tf}", 0.0) or 0.0)
            ls_key = f"{sym}_SURGE_LS_{p_tf}"
            if abs(ls_val) >= surge_pct and should_send_alert(state, ls_key, cd_h, now_ts):
                hits.append(f"{p_label}多空比 {ls_val:+.1f}%")
                hit_keys.append(ls_key)

        if hits:
            for k in hit_keys:
                state[k] = now_ts
            ratio = r["lsRatio1d"] if tf == "1d" else r["lsRatio4h"]
            lp = r.get("longPct1d", r["longPct4h"]) if tf == "1d" else r["longPct4h"]
            sp = r.get("shortPct1d", r["shortPct4h"]) if tf == "1d" else r["shortPct4h"]
            link = f"{dashboard_base}?symbol={r['symbol']}&tf=1h"
            board_surge_alerts.append(
                f"- **[{side_tag}] {short_sym(r['symbol'])} ({r['name']})** | "
                f"异动：**{' / '.join(hits)}** | "
                f"现价 ${r['price']:.2f} | 多空比 {ratio:.2f} (多 {lp}% / 空 {sp}%) | "
                f"持仓量 {fmt_oi_cn(r['oiUsd'])} · [看图]({link})"
            )

    if board_surge_alerts:
        title = f"⚡ [在榜异动 ≥{surge_pct:.0f}%] {len(board_surge_alerts)} 只在榜标的持仓量/多空比大幅波动"
        for fn in (
            lambda: send_feishu(feishu_url, title, board_surge_alerts, is_urgent=True, template="orange"),
            lambda: send_wecom(wecom_url, title, board_surge_alerts),
            lambda: send_email(title, "<h3>在榜标的剧烈波动告警</h3><ul>" + "".join(f"<li>{x.lstrip('- ')}</li>" for x in board_surge_alerts) + "</ul>"),
        ):
            try:
                fn()
            except Exception as exc:
                print(f"[Alert] 在榜异动通知跳过或失败（不影响站点发布）: {exc}", file=sys.stderr)

    save_json(STATE_PATH, state)
    print(
        f"检测完成：当前在榜(做空拥挤={len(curr_short_syms)}, 做多拥挤={len(curr_long_syms)}) | "
        f"新进榜推送={len(board_new_alerts)} | 在榜波动≥{surge_pct:.0f}%推送={len(board_surge_alerts)} | "
        f"FEISHU_WEBHOOK={len(parse_webhook_urls(feishu_url))}个"
    )


if __name__ == "__main__":
    main()