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

BINANCE_FAPI = "https://fapi.binance.com"
BINANCE_PROXY_URL = ""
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

    print(f"[Discovery] 合并候选总数: {len(targets)} 只（将在采集时严格过滤 OI >= ${cfg.get('thresholds', {}).get('minOiUsd', 10000000):,.0f}）")
    return targets, okx_oi_map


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


def fetch_binance_klines_close(symbol: str, interval: str, limit: int = 14) -> List[float]:
    try:
        r = binance_get("/fapi/v1/klines", {"symbol": symbol, "interval": interval, "limit": limit})
        if r.status_code == 200:
            return [round(float(k[4]), 4) for k in r.json()]
    except Exception:
        pass
    return []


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

        closes = fetch_binance_klines_close(symbol, period, len(rows))
        if len(closes) != len(rows):
            closes = [round(price, 4)] * len(rows)

        is_daily = period.lower() == "1d"
        return {
            "source": "Binance",
            "price": price,
            "oiUsd": oi_usd,
            "lsRatio": round(ratio_now, 2),
            "longPct": round(float(rows[-1].get("longAccount", ratio_now / (1 + ratio_now))) * 100, 1),
            "shortPct": round(float(rows[-1].get("shortAccount", 1 / (1 + ratio_now))) * 100, 1),
            "changePct": round(change_pct, 1),
            "hist": {
                "labels": [fmt_ts(int(x["timestamp"]), is_daily) for x in rows],
                "ls": [round(float(x["longShortRatio"]), 2) for x in rows],
                "price": closes,
            },
        }
    except Exception as exc:
        print(f"[Binance] {symbol} ({period}) 失败: {exc}", file=sys.stderr)
        return None


def fetch_okx_candles_close(inst_id: str, bar: str, limit: int = 14) -> List[float]:
    try:
        r = SESSION.get(
            f"{ACTIVE_OKX_API}/api/v5/market/candles",
            params={"instId": inst_id, "bar": normalize_okx_period(bar), "limit": str(limit)},
            timeout=HTTP_TIMEOUT,
        )
        if r.status_code == 200:
            payload = r.json()
            if payload.get("code") == "0" and payload.get("data"):
                return [round(float(k[4]), 4) for k in reversed(payload["data"])]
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
                params={"instId": inst_id, "period": norm_p, "limit": str(limit)},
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

        closes = fetch_okx_candles_close(inst_id, used_period, len(rows))
        if len(closes) != len(rows):
            closes = [round(price, 4)] * len(rows)

        long_pct = round((ratio_now / (1 + ratio_now)) * 100, 1)
        is_daily = used_period == "1D"
        return {
            "source": "OKX",
            "price": price,
            "oiUsd": oi_usd,
            "lsRatio": round(ratio_now, 2),
            "longPct": long_pct,
            "shortPct": round(100 - long_pct, 1),
            "changePct": round(change_pct, 1),
            "hist": {
                "labels": [fmt_ts(int(x[0]), is_daily) for x in rows],
                "ls": [round(float(x[1]), 2) for x in rows],
                "price": closes,
            },
        }
    except Exception:
        return None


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
    bn_prices: Dict[str, float],
    bn_vols: Dict[str, float],
    meta_map: Dict[str, Dict[str, str]],
    min_oi_usd: float,
) -> Optional[Dict[str, Any]]:
    b_sym = info.get("binance_symbol")
    o_id = info.get("okx_id")
    o_oi = okx_oi_map.get(o_id, 0.0) if o_id else 0.0

    # 对非股票且 24h 成交额极低 (< $1M) 且 OKX 无高 OI 的小币种快速跳过，避免无效请求
    if b_sym and info.get("assetClass") == "CRYPTO" and bn_vols and bn_vols.get(b_sym, 0.0) < 1_000_000 and o_oi < 2_000_000:
        b_price, b_oi = 0.0, 0.0
    else:
        b_price, b_oi = fetch_binance_price_oi(b_sym, bn_prices.get(b_sym, 0.0)) if b_sym else (0.0, 0.0)

    # 严格预筛：合计持仓量 < $10M 一律直接跳过，节省大量请求
    if (b_oi + o_oi) < min_oi_usd:
        return None

    o_price = fetch_okx_price(o_id) if (o_id and o_oi > 0) else 0.0

    b4h, b1d = None, None
    if b_sym and b_oi > 0:
        b4h = fetch_binance_period(b_sym, "4h", b_price, b_oi)
        b1d = fetch_binance_period(b_sym, "1d", b_price, b_oi)

    o4h, o1d = None, None
    if o_id and o_oi > 0:
        o4h = fetch_okx_period(o_id, ["4H", "1H"], o_price, o_oi)
        o1d = fetch_okx_period(o_id, ["1D", "4H"], o_price, o_oi)

    if not b4h and not o4h and not b1d and not o1d:
        return None

    eff_b_oi = b_oi if (b4h or b1d) else 0.0
    eff_o_oi = o_oi if (o4h or o1d) else 0.0
    total_oi = eff_b_oi + eff_o_oi
    if total_oi < min_oi_usd:
        return None

    if eff_b_oi > 0 and eff_o_oi > 0:
        w_b = eff_b_oi / total_oi
        w_o = 1.0 - w_b
    elif eff_b_oi > 0:
        w_b, w_o = 1.0, 0.0
    else:
        w_b, w_o = 0.0, 1.0

    d4h = merge_period_data(b4h, o4h, w_b, w_o)
    d1d = merge_period_data(b1d, o1d, w_b, w_o)
    if not d4h and not d1d:
        return None
    d4h = d4h or d1d
    d1d = d1d or d4h

    venues: Dict[str, Any] = {}
    if b4h or b1d:
        venues["binance"] = {
            "lsRatio4h": (b4h or b1d)["lsRatio"],
            "lsRatio1d": (b1d or b4h)["lsRatio"],
            "longPct": (b1d or b4h)["longPct"],
            "shortPct": (b1d or b4h)["shortPct"],
            "oiUsd": eff_b_oi,
            "price": b_price,
        }
    if o4h or o1d:
        venues["okx"] = {
            "lsRatio4h": (o4h or o1d)["lsRatio"],
            "lsRatio1d": (o1d or o4h)["lsRatio"],
            "longPct": (o1d or o4h)["longPct"],
            "shortPct": (o1d or o4h)["shortPct"],
            "oiUsd": eff_o_oi,
            "price": o_price,
        }

    meta = meta_map.get(ticker, {})
    asset_class = meta.get("assetClass") or info.get("assetClass") or "US_STOCK"
    return {
        "symbol": b_sym or f"{ticker}USDT",
        "okxId": o_id or f"{ticker}-USDT-SWAP",
        "name": meta.get("name", ticker),
        "assetClass": asset_class,
        "isNdx": bool(meta.get("isNdx") or (ticker in NDX_TICKERS_SET)),
        "marketCap": meta.get("marketCap", "Crypto" if asset_class == "CRYPTO" else "US Equity"),
        "source": d1d["source"],
        "price": d1d["price"],
        "oiUsd": round(total_oi, 2),
        "lsRatio4h": d4h["lsRatio"],
        "longPct4h": d4h["longPct"],
        "shortPct4h": d4h["shortPct"],
        "change4h": d4h["changePct"],
        "lsRatio1d": d1d["lsRatio"],
        "longPct1d": d1d["longPct"],
        "shortPct1d": d1d["shortPct"],
        "change1d": d1d["changePct"],
        "hist4h": d4h["hist"],
        "hist1d": d1d["hist"],
        "venues": venues,
    }


# -------------------------
# 3. 告警判定与推送
# -------------------------

def evaluate_signal(record: Dict[str, Any], cfg: Dict[str, Any]) -> Tuple[str, str]:
    tf = cfg.get("timeframe", "1d").lower()
    t = cfg["thresholds"]
    ratio = record["lsRatio1d"] if tf == "1d" else record["lsRatio4h"]
    chg = record["change1d"] if tf == "1d" else record["change4h"]

    over_long = ratio >= t["longMax"]
    over_short = ratio <= t["shortMin"]
    spike = abs(chg) >= t["spikePct"]

    if over_long and spike:
        return "L2", "散户拥挤做多 + 异动"
    if over_long:
        return "L2", "散户拥挤做多"
    if over_short and spike:
        return "L2", "散户拥挤做空 + 异动"
    if over_short:
        return "L2", "散户拥挤做空"
    if spike:
        return "L1", "单周期异动"
    return "NONE", "正常区间"


def should_send_alert(state: Dict[str, float], key: str, cooldown_hours: float, now_ts: float) -> bool:
    return (now_ts - state.get(key, 0.0)) >= cooldown_hours * 3600


def send_feishu(webhook_url: str, title: str, lines: List[str], is_urgent: bool = False) -> None:
    if not webhook_url:
        return
    payload = {
        "msg_type": "interactive",
        "card": {
            "header": {
                "title": {"tag": "plain_text", "content": title},
                "template": "red" if is_urgent else "orange",
            },
            "elements": [{"tag": "markdown", "content": "\n".join(lines)}],
        },
    }
    r = SESSION.post(webhook_url, json=payload, timeout=HTTP_TIMEOUT)
    print(f"[Feishu] status={r.status_code}")


def send_wecom(webhook_url: str, title: str, lines: List[str]) -> None:
    if not webhook_url:
        return
    payload = {"msgtype": "markdown", "markdown": {"content": f"### {title}\n" + "\n".join(lines)}}
    r = SESSION.post(webhook_url, json=payload, timeout=HTTP_TIMEOUT)
    print(f"[WeCom] status={r.status_code}")


def send_slack(webhook_url: str, title: str, lines: List[str]) -> None:
    if not webhook_url:
        return
    text = f"*{title}*\n" + "\n".join(lines).replace("**", "*")
    r = SESSION.post(webhook_url, json={"text": text}, timeout=HTTP_TIMEOUT)
    print(f"[Slack] status={r.status_code}")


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
      <h2>美股 Top300 &amp; 主流币全账户多空人数比早报 ({tf.upper()} · OI≥$10M)</h2>
      <p>生成时间 (UTC): {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M')} · 共覆盖 {len(records)} 只合约</p>
      <h3 style="color:#d93025;">散户拥挤做多 Top 5（从大到小）</h3>
      <table style="border-collapse:collapse;font-size:13px;">
        <tr><th style="padding:6px 10px;border:1px solid #ddd;">标的</th><th>多空人数比</th><th>持仓量(OI)</th><th>来源</th></tr>
        {rows_html(top_long)}
      </table>
      <h3 style="color:#188038;">散户拥挤做空 Top 5（从小到大）</h3>
      <table style="border-collapse:collapse;font-size:13px;">
        <tr><th style="padding:6px 10px;border:1px solid #ddd;">标的</th><th>多空人数比</th><th>持仓量(OI)</th><th>来源</th></tr>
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

    state = load_json(STATE_PATH, {})
    meta_map = cfg.get("ticker_metadata", {}) or cfg.get("candidate_universe", {})
    min_oi = float(cfg.get("thresholds", {}).get("minOiUsd", 10_000_000))
    mode = (os.getenv("RUN_MODE") or "alert").strip()
    now_utc = datetime.now(timezone.utc)
    now_ts = time.time()

    targets, okx_oi_map = discover_all_targets(cfg)
    bn_prices, bn_vols = fetch_binance_all_prices_and_vol()
    records: List[Dict[str, Any]] = []

    with ThreadPoolExecutor(max_workers=12) as pool:
        futures = {
            pool.submit(process_single_ticker, ticker, info, okx_oi_map, bn_prices, bn_vols, meta_map, min_oi): ticker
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
        print("本次未拉取到任何满足 OI >= $10M 的真实合约数据，保留旧快照。")
        return

    # 追踪 Top 5 散户做多 / 散户做空新入榜标的（24 小时内新进入 Top 5 标记为 NEW）
    tf_key = "lsRatio1d" if cfg.get("timeframe", "1d").lower() == "1d" else "lsRatio4h"
    long_max = float(cfg.get("thresholds", {}).get("longMax", 2.5))
    short_min = float(cfg.get("thresholds", {}).get("shortMin", 0.6))
    top5_long_syms = [r["symbol"] for r in sorted(records, key=lambda x: x[tf_key], reverse=True)[:5]]
    top5_short_syms = [r["symbol"] for r in sorted(records, key=lambda x: x[tf_key])[:5]]
    top5_state = state.get("top5_seen")
    is_bootstrap = not isinstance(top5_state, dict)
    prev_long = top5_state.get("long", {}) if isinstance(top5_state, dict) else {}
    prev_short = top5_state.get("short", {}) if isinstance(top5_state, dict) else {}
    new_long_map, new_short_map = {}, {}
    for sym in top5_long_syms:
        new_long_map[sym] = prev_long.get(sym, now_ts if not is_bootstrap else 0.0)
    for sym in top5_short_syms:
        new_short_map[sym] = prev_short.get(sym, now_ts if not is_bootstrap else 0.0)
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
        "bothCount": sum(1 for r in records if r["source"] == "Binance+OKX"),
        "assets": records,
    }
    save_json(PUBLIC_DATA_PATH, snapshot)
    print(
        f"已写入真实快照 {PUBLIC_DATA_PATH}（共 {len(records)} 只：美股/ETF={stock_count}, 主流币={crypto_count} | "
        f"Binance={snapshot['binanceCount']}, OKX={snapshot['okxCount']}, 双源合并={snapshot['bothCount']}）"
    )

    if mode == "digest":
        html = build_digest_html(records, cfg.get("timeframe", "1d"))
        try:
            send_email("【多空雷达早报】美股 Top300 & 主流币全账户多空人数比汇总", html)
        except Exception as exc:
            print(f"[Digest] 邮件发送跳过或失败: {exc}", file=sys.stderr)
        return

    if cfg.get("quiet_hours_enabled", True) and is_us_market_weekend_quiet(now_utc):
        save_json(STATE_PATH, state)
        print("美股周末休市静默时段，仅更新站点数据，跳过告警推送。")
        return

    feishu_url = os.getenv("FEISHU_WEBHOOK", "")
    wecom_url = os.getenv("WECOM_WEBHOOK", "")
    slack_url = os.getenv("SLACK_WEBHOOK", "")
    cooldown = cfg.get("thresholds", {}).get("cooldownHours", 2)
    tf = cfg.get("timeframe", "1d").lower()

    l2_alerts, l1_alerts = [], []
    for r in records:
        level, label = evaluate_signal(r, cfg)
        if level == "NONE":
            continue
        alert_key = f"{r['symbol']}_{level}"
        if not should_send_alert(state, alert_key, cooldown, now_ts):
            continue

        ratio = r["lsRatio1d"] if tf == "1d" else r["lsRatio4h"]
        chg = r["change1d"] if tf == "1d" else r["change4h"]
        lp = r.get("longPct1d", r["longPct4h"]) if tf == "1d" else r["longPct4h"]
        sp = r.get("shortPct1d", r["shortPct4h"]) if tf == "1d" else r["shortPct4h"]
        line = (
            f"- **{r['symbol']} ({r['name']})** [{label}] | "
            f"全账户多空比: **{ratio:.2f}** (多 {lp}% / 空 {sp}%) | "
            f"变化: {chg:+.1f}% | OI: ${r['oiUsd']:,.0f} ({r['source']})"
        )
        (l2_alerts if level == "L2" else l1_alerts).append(line)
        state[alert_key] = now_ts

    if l2_alerts:
        title = f"🚨 [L2 极值告警] 美股/主流币全账户多空比越界 ({tf.upper()})"
        for fn in (
            lambda: send_feishu(feishu_url, title, l2_alerts, is_urgent=True),
            lambda: send_wecom(wecom_url, title, l2_alerts),
            lambda: send_slack(slack_url, title, l2_alerts),
            lambda: send_email(title, "<h3>L2 全账户多空人数比极值告警</h3><ul>" + "".join(f"<li>{x.lstrip('- ')}</li>" for x in l2_alerts) + "</ul>"),
        ):
            try:
                fn()
            except Exception as exc:
                print(f"[Alert] L2 通知跳过或失败（不影响站点发布）: {exc}", file=sys.stderr)

    if l1_alerts:
        title = f"⚡ [L1 异动提示] 美股/主流币全账户多空比陡变 ({tf.upper()})"
        for fn in (
            lambda: send_feishu(feishu_url, title, l1_alerts, is_urgent=False),
            lambda: send_wecom(wecom_url, title, l1_alerts),
            lambda: send_slack(slack_url, title, l1_alerts),
        ):
            try:
                fn()
            except Exception as exc:
                print(f"[Alert] L1 通知跳过或失败（不影响站点发布）: {exc}", file=sys.stderr)

    save_json(STATE_PATH, state)
    print(f"检测完成：L2={len(l2_alerts)}, L1={len(l1_alerts)}")


if __name__ == "__main__":
    main()
