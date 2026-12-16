#!/usr/bin/env python3
"""
NDX-Perp 纳斯达克100 & 美股前100 合约「全账户多空人数比」自动发现、采集、告警与静态站点数据生成脚本
- 数据源：Binance USD-M 公共 API（TRADIFI_PERPETUAL）为主，OKX V5 公共 API（instCategory=3）为辅
- 自动适配 OKX 多域名与周期回退，解决 GitHub Actions 美国节点被 Binance HTTP 451 拦截的问题
- 仅纳管交易所实际在交易的永续合约，没有合约的标的自动跳过
- 推送通道：飞书 Webhook / 企业微信 Webhook / 电子邮箱 (SMTP)
- 前端输出：自动写入 public/data/latest_data.json，由 GitHub Pages 自动发布
"""

import json
import os
import smtplib
import sys
import time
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

SESSION = requests.Session()
SESSION.headers.update({
    "User-Agent": "Mozilla/5.0 (compatible; NDXPerpMonitor/1.0)",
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
    return dt.strftime("%m-%d %H:%M") if not is_daily else dt.strftime("%m-%d")


def normalize_okx_period(period: str) -> str:
    """OKX V5 周期规范：分钟必须小写 (5m/15m/30m)，小时和天必须大写 (1H/4H/1D)"""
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
# 1. 自动发现两大交易所实际在售的美股永续合约（无合约不加入）
# -------------------------

def discover_listed_contracts(candidate_tickers: set) -> Tuple[Dict[str, str], Dict[str, str]]:
    global ACTIVE_OKX_API
    binance_map: Dict[str, str] = {}
    okx_map: Dict[str, str] = {}

    # Binance USD-M: contractType == TRADIFI_PERPETUAL
    try:
        r = binance_get("/fapi/v1/exchangeInfo")
        if r.status_code == 200:
            for s in r.json().get("symbols", []):
                if (
                    s.get("status") == "TRADING"
                    and s.get("contractType") == "TRADIFI_PERPETUAL"
                    and s.get("quoteAsset") == "USDT"
                ):
                    ticker = s.get("baseAsset", "")
                    if ticker in candidate_tickers:
                        binance_map[ticker] = s["symbol"]
        else:
            print(f"[Discovery] Binance exchangeInfo HTTP {r.status_code}（GitHub Actions 美国节点通常受地区限制，将自动使用 OKX）")
    except Exception as exc:
        print(f"[Discovery] Binance exchangeInfo 失败: {exc}", file=sys.stderr)

    # OKX V5 SWAP: instCategory == '3' (Equity)
    for domain in OKX_DOMAINS:
        try:
            r = SESSION.get(
                f"{domain}/api/v5/public/instruments",
                params={"instType": "SWAP"},
                timeout=HTTP_TIMEOUT,
            )
            if r.status_code == 200:
                payload = r.json()
                data = payload.get("data", [])
                if payload.get("code") == "0" and data:
                    ACTIVE_OKX_API = domain
                    total_equity = 0
                    for inst in data:
                        if (
                            inst.get("state") == "live"
                            and str(inst.get("instCategory")) == "3"
                            and inst.get("settleCcy") == "USDT"
                        ):
                            total_equity += 1
                            raw_ticker = inst.get("instId", "").split("-")[0]
                            ticker = {"ANTHROPIC": "ANT", "SPACEX": "SPCX"}.get(raw_ticker, raw_ticker)
                            if ticker in candidate_tickers:
                                okx_map[ticker] = inst["instId"]
                    print(f"[Discovery] OKX 节点 {domain} 可用，全站美股永续={total_equity} 只，命中候选池={len(okx_map)} 只")
                    break
            else:
                print(f"[Discovery] OKX {domain} HTTP {r.status_code}")
        except Exception as exc:
            print(f"[Discovery] OKX {domain} 失败: {exc}", file=sys.stderr)

    print(f"[Discovery] 交集匹配完成：Binance={len(binance_map)} 只, OKX={len(okx_map)} 只")
    return binance_map, okx_map


# -------------------------
# 2. 拉取全账户多空人数比（12期历史 + 价格 + OI）
# -------------------------

def fetch_binance_klines_close(symbol: str, interval: str, limit: int = 12) -> List[float]:
    try:
        r = binance_get("/fapi/v1/klines", {"symbol": symbol, "interval": interval, "limit": limit})
        if r.status_code == 200:
            return [round(float(k[4]), 2) for k in r.json()]
    except Exception:
        pass
    return []


def fetch_binance_symbol(symbol: str, period: str = "30m", limit: int = 12) -> Optional[Dict[str, Any]]:
    try:
        r_ls = binance_get("/futures/data/globalLongShortAccountRatio", {"symbol": symbol, "period": period, "limit": limit})
        if r_ls.status_code != 200:
            return None
        rows = r_ls.json()
        if not isinstance(rows, list) or len(rows) < 2:
            return None

        ratio_now = float(rows[-1]["longShortRatio"])
        ratio_prev = float(rows[-2]["longShortRatio"])
        change_pct = ((ratio_now - ratio_prev) / ratio_prev * 100.0) if ratio_prev > 0 else 0.0

        r_price = binance_get("/fapi/v1/ticker/price", {"symbol": symbol})
        price = float(r_price.json().get("price", 0)) if r_price.status_code == 200 else 0.0

        r_oi = binance_get("/fapi/v1/openInterest", {"symbol": symbol})
        oi_qty = float(r_oi.json().get("openInterest", 0)) if r_oi.status_code == 200 else 0.0
        oi_usd = oi_qty * price

        closes = fetch_binance_klines_close(symbol, period, len(rows))
        if len(closes) != len(rows):
            closes = [round(price, 2)] * len(rows)

        is_daily = period.lower() == "1d"
        return {
            "source": "Binance",
            "price": round(price, 2),
            "oiUsd": round(oi_usd, 2),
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


def fetch_okx_candles_close(inst_id: str, bar: str, limit: int = 12) -> List[float]:
    try:
        r = SESSION.get(
            f"{ACTIVE_OKX_API}/api/v5/market/candles",
            params={"instId": inst_id, "bar": normalize_okx_period(bar), "limit": str(limit)},
            timeout=HTTP_TIMEOUT,
        )
        if r.status_code == 200:
            payload = r.json()
            if payload.get("code") == "0" and payload.get("data"):
                return [round(float(k[4]), 2) for k in reversed(payload["data"])]
    except Exception:
        pass
    return []


def fetch_okx_symbol(inst_id: str, periods: List[str], limit: int = 12) -> Optional[Dict[str, Any]]:
    raw_rows = []
    used_period = ""
    last_err = ""

    for p in periods:
        norm_p = normalize_okx_period(p)
        try:
            r_ls = SESSION.get(
                f"{ACTIVE_OKX_API}/api/v5/rubik/stat/contracts/long-short-account-ratio-contract",
                params={"instId": inst_id, "period": norm_p, "limit": str(limit)},
                timeout=HTTP_TIMEOUT,
            )
            if r_ls.status_code != 200:
                last_err = f"HTTP {r_ls.status_code}"
                continue
            payload = r_ls.json()
            if payload.get("code") == "0" and len(payload.get("data", [])) >= 2:
                raw_rows = payload["data"]
                used_period = norm_p
                break
            last_err = f"code={payload.get('code')} msg={payload.get('msg')}"
        except Exception as exc:
            last_err = str(exc)

    if len(raw_rows) < 2:
        print(f"[OKX] {inst_id} ({periods}) 未获取到多空比: {last_err}", file=sys.stderr)
        return None

    try:
        rows = list(reversed(raw_rows))  # 转为时间正序
        ratio_now = float(rows[-1][1])
        ratio_prev = float(rows[-2][1])
        change_pct = ((ratio_now - ratio_prev) / ratio_prev * 100.0) if ratio_prev > 0 else 0.0

        r_tk = SESSION.get(f"{ACTIVE_OKX_API}/api/v5/market/ticker", params={"instId": inst_id}, timeout=HTTP_TIMEOUT)
        tk_data = r_tk.json().get("data", [{}])[0] if r_tk.status_code == 200 else {}
        price = float(tk_data.get("last", 0) or 0)

        r_oi = SESSION.get(
            f"{ACTIVE_OKX_API}/api/v5/public/open-interest",
            params={"instType": "SWAP", "instId": inst_id},
            timeout=HTTP_TIMEOUT,
        )
        oi_data = r_oi.json().get("data", [{}])[0] if r_oi.status_code == 200 else {}
        oi_usd = float(oi_data.get("oiUsd", 0) or 0)

        closes = fetch_okx_candles_close(inst_id, used_period, len(rows))
        if len(closes) != len(rows):
            closes = [round(price, 2)] * len(rows)

        long_pct = round((ratio_now / (1 + ratio_now)) * 100, 1)
        is_daily = used_period == "1D"
        return {
            "source": "OKX",
            "price": round(price, 2),
            "oiUsd": round(oi_usd, 2),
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
    except Exception as exc:
        print(f"[OKX] {inst_id} 解析失败: {exc}", file=sys.stderr)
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
    price = round(w_b * b["price"] + w_o * o["price"], 2) if (b["price"] > 0 and o["price"] > 0) else (b["price"] or o["price"])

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


# -------------------------
# 3. 告警判定与推送
# -------------------------

def evaluate_signal(record: Dict[str, Any], cfg: Dict[str, Any]) -> Tuple[str, str]:
    tf = cfg.get("timeframe", "30m")
    t = cfg["thresholds"]
    ratio = record["lsRatio4h"] if tf == "30m" else record["lsRatio1d"]
    chg = record["change4h"] if tf == "30m" else record["change1d"]

    over_long = ratio >= t["longMax"]
    over_short = ratio <= t["shortMin"]
    spike = abs(chg) >= t["spikePct"]

    if over_long and spike:
        return "L2", "极度拥挤做多 + 单周期异动"
    if over_long:
        return "L2", "极度拥挤做多"
    if over_short and spike:
        return "L2", "极度拥挤做空 + 单周期异动"
    if over_short:
        return "L2", "极度拥挤做空"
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
    key = "lsRatio4h" if tf == "30m" else "lsRatio1d"
    sorted_desc = sorted(records, key=lambda x: x[key], reverse=True)
    top_long = sorted_desc[:5]
    top_short = sorted_desc[-5:][::-1]

    def rows_html(items: List[Dict[str, Any]]) -> str:
        return "".join(
            f"<tr><td style='padding:6px 10px;border:1px solid #ddd;'>{r['symbol']} ({r['name']})</td>"
            f"<td style='padding:6px 10px;border:1px solid #ddd;'><b>{r[key]:.2f}</b></td>"
            f"<td style='padding:6px 10px;border:1px solid #ddd;'>多 {r['longPct4h']}% / 空 {r['shortPct4h']}%</td>"
            f"<td style='padding:6px 10px;border:1px solid #ddd;'>${r['oiUsd']:,.0f}</td>"
            f"<td style='padding:6px 10px;border:1px solid #ddd;'>{r['source']}</td></tr>"
            for r in items
        )

    return f"""
    <html><body style="font-family:Arial,sans-serif;color:#222;">
      <h2>NDX-Perp 纳斯达克100 &amp; 美股前100 合约全账户多空人数比早报 ({tf.upper()})</h2>
      <p>生成时间 (UTC): {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M')} · 共覆盖 {len(records)} 只已上线合约</p>
      <h3 style="color:#d93025;">全账户拥挤做多 Top 5</h3>
      <table style="border-collapse:collapse;font-size:13px;">
        <tr><th style="padding:6px 10px;border:1px solid #ddd;">标的</th><th>多空人数比</th><th>多空占比</th><th>持仓量(OI)</th><th>来源</th></tr>
        {rows_html(top_long)}
      </table>
      <h3 style="color:#188038;">全账户偏空 / 拥挤做空 Top 5</h3>
      <table style="border-collapse:collapse;font-size:13px;">
        <tr><th style="padding:6px 10px;border:1px solid #ddd;">标的</th><th>多空人数比</th><th>多空占比</th><th>持仓量(OI)</th><th>来源</th></tr>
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
    universe: Dict[str, Dict[str, str]] = cfg.get("candidate_universe", {})
    mode = os.getenv("RUN_MODE", "alert")
    now_utc = datetime.now(timezone.utc)
    now_ts = time.time()

    binance_map, okx_map = discover_listed_contracts(set(universe.keys()))
    matched_tickers = sorted(set(binance_map.keys()) | set(okx_map.keys()))

    records: List[Dict[str, Any]] = []
    for ticker in matched_tickers:
        meta = universe[ticker]
        b30m, b4h = None, None
        o30m, o4h = None, None
        symbol = binance_map.get(ticker, f"{ticker}USDT")
        okx_id = okx_map.get(ticker, f"{ticker}-USDT-SWAP")

        if ticker in binance_map:
            b30m = fetch_binance_symbol(symbol, "30m")
            b4h = fetch_binance_symbol(symbol, "4h") if b30m else None

        if ticker in okx_map:
            o30m = fetch_okx_symbol(okx_id, ["30m", "5m", "1H"])
            o4h = fetch_okx_symbol(okx_id, ["4H", "1H", "1D"]) if o30m else None

        if not b30m and not o30m:
            time.sleep(0.05)
            continue

        oi_b = b30m["oiUsd"] if b30m else 0.0
        oi_o = o30m["oiUsd"] if o30m else 0.0
        total_oi = oi_b + oi_o
        if b30m and o30m:
            w_b = (oi_b / total_oi) if total_oi > 0 else 0.5
            w_o = 1.0 - w_b
        elif b30m:
            w_b, w_o = 1.0, 0.0
        else:
            w_b, w_o = 0.0, 1.0

        d30m = merge_period_data(b30m, o30m, w_b, w_o)
        d4h = merge_period_data(b4h, o4h, w_b, w_o) or d30m

        venues: Dict[str, Any] = {}
        if b30m:
            venues["binance"] = {
                "lsRatio30m": b30m["lsRatio"],
                "lsRatio4h": b4h["lsRatio"] if b4h else b30m["lsRatio"],
                "longPct": b30m["longPct"],
                "shortPct": b30m["shortPct"],
                "oiUsd": b30m["oiUsd"],
                "price": b30m["price"],
            }
        if o30m:
            venues["okx"] = {
                "lsRatio30m": o30m["lsRatio"],
                "lsRatio4h": o4h["lsRatio"] if o4h else o30m["lsRatio"],
                "longPct": o30m["longPct"],
                "shortPct": o30m["shortPct"],
                "oiUsd": o30m["oiUsd"],
                "price": o30m["price"],
            }

        records.append({
            "symbol": symbol,
            "okxId": okx_id,
            "name": meta["name"],
            "universe": meta["universe"],
            "marketCap": meta["marketCap"],
            "source": d30m["source"],
            "price": d30m["price"],
            "oiUsd": d30m["oiUsd"],
            "lsRatio4h": d30m["lsRatio"],
            "longPct4h": d30m["longPct"],
            "shortPct4h": d30m["shortPct"],
            "change4h": d30m["changePct"],
            "lsRatio1d": d4h["lsRatio"],
            "change1d": d4h["changePct"],
            "hist4h": d30m["hist"],
            "hist1d": d4h["hist"],
            "venues": venues,
        })
        time.sleep(0.08)

    if not records:
        print("本次未拉取到任何真实合约数据，保留旧快照。")
        return

    snapshot = {
        "updatedAt": now_utc.isoformat(),
        "totalMatched": len(records),
        "binanceCount": sum(1 for r in records if "Binance" in r["source"]),
        "okxCount": sum(1 for r in records if "OKX" in r["source"]),
        "bothCount": sum(1 for r in records if r["source"] == "Binance+OKX"),
        "assets": records,
    }
    save_json(PUBLIC_DATA_PATH, snapshot)
    print(f"已写入真实行情快照 {PUBLIC_DATA_PATH}（共 {len(records)} 只合约：Binance={snapshot['binanceCount']}, OKX={snapshot['okxCount']}, 双源合并={snapshot['bothCount']}）")

    if mode == "digest":
        html = build_digest_html(records, cfg.get("timeframe", "30m"))
        send_email("【NDX-Perp 情绪早报】纳斯达克100 & 美股前100 合约全账户多空人数比汇总", html)
        return

    if cfg.get("quiet_hours_enabled", True) and is_us_market_weekend_quiet(now_utc):
        print("美股周末休市静默时段，仅更新站点数据，跳过告警推送。")
        return

    feishu_url = os.getenv("FEISHU_WEBHOOK", "")
    wecom_url = os.getenv("WECOM_WEBHOOK", "")
    min_oi = cfg["thresholds"]["minOiUsd"]
    cooldown = cfg["thresholds"]["cooldownHours"]
    tf = cfg.get("timeframe", "30m")

    l2_alerts, l1_alerts = [], []
    for r in records:
        if cfg.get("oi_filter_enabled", True) and r["oiUsd"] < min_oi:
            continue
        level, label = evaluate_signal(r, cfg)
        if level == "NONE":
            continue
        alert_key = f"{r['symbol']}_{level}"
        if not should_send_alert(state, alert_key, cooldown, now_ts):
            continue

        ratio = r["lsRatio4h"] if tf == "30m" else r["lsRatio1d"]
        chg = r["change4h"] if tf == "30m" else r["change1d"]
        line = (
            f"- **{r['symbol']} ({r['name']} · {r['universe']})** [{label}] | "
            f"全账户多空比: **{ratio:.2f}** (多 {r['longPct4h']}% / 空 {r['shortPct4h']}%) | "
            f"变化: {chg:+.1f}% | OI: ${r['oiUsd']:,.0f} ({r['source']})"
        )
        (l2_alerts if level == "L2" else l1_alerts).append(line)
        state[alert_key] = now_ts

    if l2_alerts:
        title = f"🚨 [L2 极值告警] 美股合约全账户多空人数比越界 ({tf.upper()})"
        for fn in (
            lambda: send_feishu(feishu_url, title, l2_alerts, is_urgent=True),
            lambda: send_wecom(wecom_url, title, l2_alerts),
            lambda: send_email(title, "<h3>L2 全账户多空人数比极值告警</h3><ul>" + "".join(f"<li>{x.lstrip('- ')}</li>" for x in l2_alerts) + "</ul>"),
        ):
            try:
                fn()
            except Exception as exc:
                print(f"[Alert] L2 通知跳过或失败（不影响站点发布）: {exc}", file=sys.stderr)

    if l1_alerts:
        title = f"⚡ [L1 异动提示] 美股合约全账户多空人数比单周期陡变 ({tf.upper()})"
        for fn in (
            lambda: send_feishu(feishu_url, title, l1_alerts, is_urgent=False),
            lambda: send_wecom(wecom_url, title, l1_alerts),
        ):
            try:
                fn()
            except Exception as exc:
                print(f"[Alert] L1 通知跳过或失败（不影响站点发布）: {exc}", file=sys.stderr)

    save_json(STATE_PATH, state)
    print(f"检测完成：L2={len(l2_alerts)}, L1={len(l1_alerts)}")


if __name__ == "__main__":
    main()
