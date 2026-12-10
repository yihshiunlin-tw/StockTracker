#!/usr/bin/env python3
"""Core library for StockTracker (zero third-party Python dependencies).

Provides:
- PortfolioStore: atomic read/write of portfolio.json
- YFMCPClient: persistent stdio JSON-RPC 2.0 client calling `uvx yfmcp@latest`
- Technical indicators: SMA (20/50/200), EMA, BIAS, RSI(14), MACD(12,26,9), Volume MA20
- Granville's 8 Rules detection engine with noise filtering, warmup handling, and 20-day backtest
"""

from __future__ import annotations

import copy
import json
import math
import os
import re
import statistics
import subprocess
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

DEFAULT_PORTFOLIO_PATH = Path(__file__).resolve().parent / "portfolio.json"

CATEGORY_LABELS: dict[str, str] = {
    "etf": "ETF (MA200)",
    "thematic_etf": "主題 ETF (MA50)",
    "stock": "個股 (MA50)",
}

GRANVILLE_RULE_META: dict[str, dict[str, str]] = {
    "B1": {
        "code": "B1",
        "side": "buy",
        "name": "突破買點",
        "short": "均線翻揚突破",
        "description": "均線由跌轉平或上揚，股價由下往上有效突破均線。",
    },
    "B2": {
        "code": "B2",
        "side": "buy",
        "name": "假跌破買點",
        "short": "上揚假跌破站回",
        "description": "均線持續上揚，股價短暫跌破均線後迅速站回上方。",
    },
    "B3": {
        "code": "B3",
        "side": "buy",
        "name": "回測支撐買點",
        "short": "回檔不破均線",
        "description": "均線上揚中，股價回測接近均線獲得支撐並止跌翻紅。",
    },
    "B4": {
        "code": "B4",
        "side": "buy",
        "name": "負乖離反彈買點",
        "short": "負乖離過大反彈",
        "description": "股價遠低於均線形成極端負乖離，出現止跌收斂反彈。",
    },
    "S1": {
        "code": "S1",
        "side": "sell",
        "name": "跌破賣點",
        "short": "均線轉弱跌破",
        "description": "均線由升轉平或下彎，股價由上往下有效跌破均線。",
    },
    "S2": {
        "code": "S2",
        "side": "sell",
        "name": "假突破賣點",
        "short": "下彎假突破跌回",
        "description": "均線持續下彎，股價短暫反彈突破後無力站穩再度跌破。",
    },
    "S3": {
        "code": "S3",
        "side": "sell",
        "name": "反彈遇壓賣點",
        "short": "反彈不過均線",
        "description": "均線下彎中，股價反彈逼近均線遇壓轉弱收黑（預設關閉）。",
    },
    "S4": {
        "code": "S4",
        "side": "sell",
        "name": "正乖離獲利賣點",
        "short": "正乖離過大拉回",
        "description": "股價遠高於均線形成極端正乖離，動能轉弱出現高檔拉回。",
    },
}

ALL_RULES = ("B1", "B2", "B3", "B4", "S1", "S2", "S3", "S4")

DEFAULT_ENABLED_RULES: dict[str, bool] = {
    "B1": True,
    "B2": True,
    "B3": True,
    "B4": True,
    "S1": True,
    "S2": True,
    "S3": False,
    "S4": True,
}

ALL_FILTERS = (
    "adaptive_bias",
    "ma200_trend_filter",
    "volume_momentum_confirm",
    "extended_backtest_metrics",
)

DEFAULT_GRANVILLE_FILTERS: dict[str, bool] = {
    "adaptive_bias": False,
    "ma200_trend_filter": False,
    "volume_momentum_confirm": True,
    "extended_backtest_metrics": True,
}

GRANVILLE_FILTER_META: dict[str, dict[str, str]] = {
    "adaptive_bias": {
        "key": "adaptive_bias",
        "name": "波動率自適應乖離 (Z-Score)",
        "short": "以近 60 日乖離標準差取代固定百分比",
        "description": "針對高波動科技股自動放寬 B4/S4 極端乖離門檻（±2σ），避免強勢主升段過早賣飛或過早接刀。",
    },
    "ma200_trend_filter": {
        "key": "ma200_trend_filter",
        "name": "MA200 大趨勢濾網",
        "short": "順勢買點需站上多頭格局，避開空頭接刀",
        "description": "MA50 標的在 MA200 可用時，B2/B3 需處於長多頭（收盤 > MA200 或 MA50 > MA200），S2/S3 需處於長空頭或轉弱格局。",
    },
    "volume_momentum_confirm": {
        "key": "volume_momentum_confirm",
        "name": "量能＋RSI/MACD 動能確認",
        "short": "B1/S1 需帶量，S4 等高檔 RSI/MACD 轉弱",
        "description": "突破／跌破需搭配 20 日均量放大與動能方向確認；S4 正乖離賣點需等 RSI 超買回落或 MACD 柱縮窄再觸發。",
    },
    "extended_backtest_metrics": {
        "key": "extended_backtest_metrics",
        "name": "盈虧比＋20/60 日雙視窗回測",
        "short": "顯示 Profit Factor、均賺÷均賠與 60 日趨勢績效",
        "description": "同時呈現盈虧比（Profit Factor）、賺賠比（均賺÷均賠）與 60 交易日波段回測，避免低估高盈虧比趨勢策略。",
    },
}

NOISE_PRESETS: dict[str, dict[str, Any]] = {
    "sensitive": {
        "label": "靈敏模式",
        "description": "較短冷卻期與較窄門檻，訊號較早出現但雜訊略多。",
        "cooldown_days": 4,
        "slope_lookback": 5,
        "slope_flat_tol": 0.08,
        "breakout_buffer": 0.20,
        "pullback_band": 2.2,
        "false_break_window": 7,
        "false_break_max_depth": 4.5,
        "bias_extreme_neg_50": -8.0,
        "bias_extreme_pos_50": 11.0,
        "bias_extreme_neg_200": -12.0,
        "bias_extreme_pos_200": 18.0,
        "bias_z_threshold": 1.75,
        "require_candle_confirm": False,
    },
    "standard": {
        "label": "標準降噪",
        "description": "平衡靈敏度與雜訊過濾（預設），搭配緩衝帶與 7 日同向冷卻。",
        "cooldown_days": 7,
        "slope_lookback": 10,
        "slope_flat_tol": 0.15,
        "breakout_buffer": 0.50,
        "pullback_band": 2.5,
        "false_break_window": 8,
        "false_break_max_depth": 5.5,
        "bias_extreme_neg_50": -10.0,
        "bias_extreme_pos_50": 14.0,
        "bias_extreme_neg_200": -15.0,
        "bias_extreme_pos_200": 22.0,
        "bias_z_threshold": 2.0,
        "require_candle_confirm": True,
    },
    "strict": {
        "label": "嚴格降噪",
        "description": "大幅過濾盤整鋸齒與假訊號，僅保留高確信度轉折。",
        "cooldown_days": 12,
        "slope_lookback": 15,
        "slope_flat_tol": 0.25,
        "breakout_buffer": 1.00,
        "pullback_band": 2.0,
        "false_break_window": 8,
        "false_break_max_depth": 4.0,
        "bias_extreme_neg_50": -13.0,
        "bias_extreme_pos_50": 18.0,
        "bias_extreme_neg_200": -20.0,
        "bias_extreme_pos_200": 28.0,
        "bias_z_threshold": 2.3,
        "require_candle_confirm": True,
    },
}


def default_portfolio_data() -> dict[str, Any]:
    return {
        "version": 1,
        "portfolio_name": "StockTracker 美股觀察組合",
        "holdings": [
            {"symbol": "VOO", "name": "Vanguard S&P 500 ETF", "category": "etf", "ma_period": 200, "enabled": True, "notes": "大盤核心 ETF"},
            {"symbol": "VT", "name": "Vanguard Total World Stock ETF", "category": "etf", "ma_period": 200, "enabled": True, "notes": "全球股市 ETF"},
            {"symbol": "GRID", "name": "First Trust NASDAQ Clean Edge Smart Grid Infrastructure ETF", "category": "etf", "ma_period": 200, "enabled": True, "notes": "電網基礎建設 ETF"},
            {"symbol": "PPH", "name": "VanEck Pharmaceutical ETF", "category": "etf", "ma_period": 200, "enabled": True, "notes": "製藥產業 ETF"},
            {"symbol": "XLP", "name": "Consumer Staples Select Sector SPDR Fund", "category": "etf", "ma_period": 200, "enabled": True, "notes": "必需消費防禦 ETF"},
            {"symbol": "KOID", "name": "KraneShares Global Humanoid and Embodied Intelligence Index ETF", "category": "thematic_etf", "ma_period": 50, "enabled": True, "notes": "主題 ETF（MA50）"},
            {"symbol": "AVGO", "name": "Broadcom Inc.", "category": "stock", "ma_period": 50, "enabled": True, "notes": ""},
            {"symbol": "NVDA", "name": "NVIDIA Corporation", "category": "stock", "ma_period": 50, "enabled": True, "notes": ""},
            {"symbol": "TSM", "name": "Taiwan Semiconductor Manufacturing Co.", "category": "stock", "ma_period": 50, "enabled": True, "notes": ""},
            {"symbol": "AMZN", "name": "Amazon.com, Inc.", "category": "stock", "ma_period": 50, "enabled": True, "notes": ""},
            {"symbol": "GOOG", "name": "Alphabet Inc.", "category": "stock", "ma_period": 50, "enabled": True, "notes": ""},
            {"symbol": "ANT", "name": "ANT", "category": "stock", "ma_period": 50, "enabled": True, "notes": "新股資料累積中（Warmup）"},
            {"symbol": "HONA", "name": "HONA", "category": "stock", "ma_period": 50, "enabled": True, "notes": ""},
            {"symbol": "IONQ", "name": "IonQ, Inc.", "category": "stock", "ma_period": 50, "enabled": True, "notes": ""},
            {"symbol": "NOW", "name": "ServiceNow, Inc.", "category": "stock", "ma_period": 50, "enabled": True, "notes": ""},
            {"symbol": "MU", "name": "Micron Technology, Inc.", "category": "stock", "ma_period": 50, "enabled": True, "notes": ""},
        ],
        "granville": {
            "enabled_rules": dict(DEFAULT_ENABLED_RULES),
            "noise_mode": "standard",
            "backtest_horizon_days": 20,
            "filters": dict(DEFAULT_GRANVILLE_FILTERS),
        },
        "notifications": {
            "enabled": False,
            "webhook_type": "generic",
            "webhook_url": "",
            "dedupe_market_closed": True,
            "notify_on_warmup": False,
        },
        "ui": {
            "default_period": "2y",
            "default_chart_type": "candlestick",
            "default_subchart": "bias",
            "show_ma20": True,
            "show_ma50": True,
            "show_ma200": True,
        },
    }


def normalize_symbol(symbol: str) -> str:
    return re.sub(r"[^A-Za-z0-9.\-^=]", "", (symbol or "").strip().upper())


def normalize_portfolio(raw: dict[str, Any] | None) -> dict[str, Any]:
    base = default_portfolio_data()
    if not isinstance(raw, dict):
        return base

    out = copy.deepcopy(base)
    if isinstance(raw.get("version"), int):
        out["version"] = raw["version"]
    if isinstance(raw.get("portfolio_name"), str) and raw["portfolio_name"].strip():
        out["portfolio_name"] = raw["portfolio_name"].strip()

    if isinstance(raw.get("holdings"), list):
        cleaned_holdings: list[dict[str, Any]] = []
        seen: set[str] = set()
        for item in raw["holdings"]:
            if not isinstance(item, dict):
                continue
            sym = normalize_symbol(str(item.get("symbol", "")))
            if not sym or sym in seen:
                continue
            seen.add(sym)
            cat = str(item.get("category", "stock")).strip()
            if cat not in ("etf", "thematic_etf", "stock"):
                cat = "stock"
            default_ma = 200 if cat == "etf" else 50
            try:
                ma_period = int(item.get("ma_period", default_ma))
            except (TypeError, ValueError):
                ma_period = default_ma
            if ma_period not in (20, 50, 200):
                ma_period = max(5, min(250, ma_period))
            cleaned_holdings.append({
                "symbol": sym,
                "name": str(item.get("name") or sym).strip(),
                "category": cat,
                "ma_period": ma_period,
                "enabled": bool(item.get("enabled", True)),
                "notes": str(item.get("notes") or "").strip(),
            })
        out["holdings"] = cleaned_holdings

    raw_gran = raw.get("granville")
    if isinstance(raw_gran, dict):
        rules = dict(DEFAULT_ENABLED_RULES)
        if isinstance(raw_gran.get("enabled_rules"), dict):
            for code in ALL_RULES:
                if code in raw_gran["enabled_rules"]:
                    rules[code] = bool(raw_gran["enabled_rules"][code])
        out["granville"]["enabled_rules"] = rules

        mode = str(raw_gran.get("noise_mode", "standard")).strip().lower()
        if mode in NOISE_PRESETS:
            out["granville"]["noise_mode"] = mode

        try:
            horizon = int(raw_gran.get("backtest_horizon_days", 20))
            if 5 <= horizon <= 120:
                out["granville"]["backtest_horizon_days"] = horizon
        except (TypeError, ValueError):
            pass

        filters = dict(DEFAULT_GRANVILLE_FILTERS)
        if isinstance(raw_gran.get("filters"), dict):
            for fkey in ALL_FILTERS:
                if fkey in raw_gran["filters"]:
                    filters[fkey] = bool(raw_gran["filters"][fkey])
        out["granville"]["filters"] = filters

    raw_notif = raw.get("notifications")
    if isinstance(raw_notif, dict):
        out["notifications"]["enabled"] = bool(raw_notif.get("enabled", False))
        wtype = str(raw_notif.get("webhook_type", "generic")).strip().lower()
        if wtype in ("generic", "discord", "slack", "telegram"):
            out["notifications"]["webhook_type"] = wtype
        out["notifications"]["webhook_url"] = str(raw_notif.get("webhook_url") or "").strip()
        out["notifications"]["dedupe_market_closed"] = bool(raw_notif.get("dedupe_market_closed", True))
        out["notifications"]["notify_on_warmup"] = bool(raw_notif.get("notify_on_warmup", False))

    raw_ui = raw.get("ui")
    if isinstance(raw_ui, dict):
        if raw_ui.get("default_period") in ("3mo", "6mo", "1y", "2y", "5y", "max"):
            out["ui"]["default_period"] = raw_ui["default_period"]
        if raw_ui.get("default_chart_type") in ("candlestick", "line"):
            out["ui"]["default_chart_type"] = raw_ui["default_chart_type"]
        if raw_ui.get("default_subchart") in ("bias", "rsi", "macd"):
            out["ui"]["default_subchart"] = raw_ui["default_subchart"]
        for key in ("show_ma20", "show_ma50", "show_ma200"):
            if key in raw_ui:
                out["ui"][key] = bool(raw_ui[key])

    return out


class PortfolioStore:
    """Thread-safe atomic JSON store for portfolio.json."""

    def __init__(self, path: str | Path = DEFAULT_PORTFOLIO_PATH) -> None:
        self.path = Path(path)
        self._lock = threading.RLock()

    def load(self) -> dict[str, Any]:
        with self._lock:
            if not self.path.exists():
                data = default_portfolio_data()
                self.save(data)
                return data
            with self.path.open("r", encoding="utf-8") as fh:
                raw = json.load(fh)
            return normalize_portfolio(raw)

    def save(self, data: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            normalized = normalize_portfolio(data)
            self.path.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = self.path.with_suffix(".json.tmp")
            with tmp_path.open("w", encoding="utf-8") as fh:
                json.dump(normalized, fh, ensure_ascii=False, indent=2)
                fh.write("\n")
            os.replace(tmp_path, self.path)
            return normalized

    def update(self, patch: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            current = self.load()
            for top_key in ("portfolio_name", "holdings"):
                if top_key in patch:
                    current[top_key] = patch[top_key]
            for nested_key in ("granville", "notifications", "ui"):
                if isinstance(patch.get(nested_key), dict):
                    merged = dict(current.get(nested_key, {}))
                    for k, v in patch[nested_key].items():
                        if k == "enabled_rules" and isinstance(v, dict):
                            rules = dict(merged.get("enabled_rules", {}))
                            rules.update(v)
                            merged["enabled_rules"] = rules
                        elif k == "filters" and isinstance(v, dict):
                            flt = dict(merged.get("filters", {}))
                            flt.update(v)
                            merged["filters"] = flt
                        else:
                            merged[k] = v
                    current[nested_key] = merged
            return self.save(current)

    def upsert_holding(self, holding: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            current = self.load()
            sym = normalize_symbol(str(holding.get("symbol", "")))
            if not sym:
                raise ValueError("無效的股票代號")
            cat = str(holding.get("category", "stock")).strip()
            if cat not in ("etf", "thematic_etf", "stock"):
                cat = "stock"
            default_ma = 200 if cat == "etf" else 50
            try:
                ma_period = int(holding.get("ma_period", default_ma))
            except (TypeError, ValueError):
                ma_period = default_ma
            new_item = {
                "symbol": sym,
                "name": str(holding.get("name") or sym).strip(),
                "category": cat,
                "ma_period": ma_period,
                "enabled": bool(holding.get("enabled", True)),
                "notes": str(holding.get("notes") or "").strip(),
            }
            holdings = current["holdings"]
            for idx, existing in enumerate(holdings):
                if existing["symbol"] == sym:
                    holdings[idx] = {**existing, **new_item}
                    break
            else:
                holdings.append(new_item)
            return self.save(current)

    def remove_holding(self, symbol: str) -> dict[str, Any]:
        with self._lock:
            current = self.load()
            sym = normalize_symbol(symbol)
            current["holdings"] = [h for h in current["holdings"] if h["symbol"] != sym]
            return self.save(current)


class YFMCPError(RuntimeError):
    """Structured error from Yahoo Finance MCP calls."""

    def __init__(self, message: str, error_code: str = "MCP_ERROR", details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.error_code = error_code
        self.details = details or {}


def _safe_float(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, (int, float)):
        f = float(val)
        return None if (math.isnan(f) or math.isinf(f)) else f
    if isinstance(val, str):
        cleaned = val.strip().replace(",", "").replace("%", "")
        if not cleaned or cleaned.lower() in ("nan", "none", "null", "n/a", "-", "inf", "-inf"):
            return None
        try:
            f = float(cleaned)
            return None if (math.isnan(f) or math.isinf(f)) else f
        except ValueError:
            return None
    return None


def parse_price_history_markdown(markdown_text: str) -> list[dict[str, Any]]:
    """Parse pandas DataFrame.to_markdown() output returned by yfmcp yfinance_get_price_history."""
    if not markdown_text or not markdown_text.strip():
        return []

    stripped = markdown_text.strip()
    if stripped.startswith("{"):
        try:
            err_obj = json.loads(stripped)
            if isinstance(err_obj, dict) and err_obj.get("error"):
                raise YFMCPError(
                    str(err_obj["error"]),
                    error_code=str(err_obj.get("error_code") or "API_ERROR"),
                    details=err_obj.get("details") if isinstance(err_obj.get("details"), dict) else {},
                )
        except json.JSONDecodeError:
            pass

    lines = [line.strip() for line in stripped.splitlines() if line.strip()]
    header_cols: list[str] | None = None
    col_map: dict[str, int] = {}
    bars_by_date: dict[str, dict[str, Any]] = {}

    for line in lines:
        if "|" not in line:
            continue
        raw_parts = [cell.strip() for cell in line.strip("|").split("|")]
        if not raw_parts:
            continue

        # Skip markdown separator row like |:---|---:|
        if all(re.fullmatch(r":?-{2,}:?", part) for part in raw_parts if part):
            continue

        if header_cols is None:
            lowered = [c.lower() for c in raw_parts]
            if any(k in lowered for k in ("open", "close", "high", "low")):
                header_cols = lowered
                for idx, name in enumerate(header_cols):
                    col_map[name] = idx
                continue
            else:
                continue

        date_idx = col_map.get("date", col_map.get("datetime", 0))
        open_idx = col_map.get("open")
        high_idx = col_map.get("high")
        low_idx = col_map.get("low")
        close_idx = col_map.get("close")
        vol_idx = col_map.get("volume")

        if close_idx is None or max(i for i in (date_idx, close_idx) if i is not None) >= len(raw_parts):
            continue

        raw_date = raw_parts[date_idx].strip()
        m_date = re.match(r"(\d{4}-\d{2}-\d{2})", raw_date)
        if not m_date:
            continue
        date_str = m_date.group(1)

        close_val = _safe_float(raw_parts[close_idx])
        if close_val is None or close_val <= 0:
            continue

        open_val = _safe_float(raw_parts[open_idx]) if (open_idx is not None and open_idx < len(raw_parts)) else close_val
        high_val = _safe_float(raw_parts[high_idx]) if (high_idx is not None and high_idx < len(raw_parts)) else close_val
        low_val = _safe_float(raw_parts[low_idx]) if (low_idx is not None and low_idx < len(raw_parts)) else close_val
        vol_val = _safe_float(raw_parts[vol_idx]) if (vol_idx is not None and vol_idx < len(raw_parts)) else 0.0

        o = open_val if open_val is not None else close_val
        h = high_val if high_val is not None else max(o, close_val)
        l = low_val if low_val is not None else min(o, close_val)
        v = int(round(vol_val)) if vol_val is not None and vol_val >= 0 else 0

        bars_by_date[date_str] = {
            "date": date_str,
            "open": round(o, 4),
            "high": round(max(h, o, close_val), 4),
            "low": round(min(l, o, close_val), 4),
            "close": round(close_val, 4),
            "volume": v,
        }

    return [bars_by_date[d] for d in sorted(bars_by_date.keys())]


class YFMCPClient:
    """Thread-safe stdio JSON-RPC 2.0 client for `uvx yfmcp@latest`."""

    def __init__(
        self,
        command: list[str] | None = None,
        cache_ttl_seconds: int = 120,
        call_timeout: float = 45.0,
        max_retries: int = 2,
    ) -> None:
        env_cmd = os.environ.get("YFMCP_COMMAND", "").strip()
        if command is not None:
            self.command = list(command)
        elif env_cmd:
            self.command = env_cmd.split()
        else:
            self.command = ["uvx", "yfmcp@latest"]

        self.cache_ttl_seconds = cache_ttl_seconds
        self.call_timeout = call_timeout
        self.max_retries = max_retries

        self._lock = threading.RLock()
        self._proc: subprocess.Popen[str] | None = None
        self._req_id = 0
        self._initialized = False
        self._server_info: dict[str, Any] = {}
        self._cache: dict[str, tuple[float, Any]] = {}

    def _start_locked(self) -> None:
        if self._proc is not None and self._proc.poll() is None and self._initialized:
            return
        self._stop_locked()
        try:
            self._proc = subprocess.Popen(
                self.command,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                bufsize=1,
            )
        except FileNotFoundError as exc:
            raise YFMCPError(
                f"找不到指令 `{self.command[0]}`，請先安裝 uv（含 uvx）並確認在 PATH 中。",
                error_code="UVX_NOT_FOUND",
                details={"command": self.command, "exception": str(exc)},
            ) from exc

        init_resp = self._rpc_locked(
            "initialize",
            {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "StockTracker", "version": "1.0.0"},
            },
        )
        self._server_info = init_resp.get("result", {}).get("serverInfo", {})
        self._send_notification_locked("notifications/initialized")
        self._initialized = True

    def _stop_locked(self) -> None:
        self._initialized = False
        if self._proc is not None:
            try:
                self._proc.terminate()
                self._proc.wait(timeout=3)
            except Exception:
                try:
                    self._proc.kill()
                except Exception:
                    pass
            finally:
                self._proc = None

    def close(self) -> None:
        with self._lock:
            self._stop_locked()

    def status(self) -> dict[str, Any]:
        with self._lock:
            running = self._proc is not None and self._proc.poll() is None and self._initialized
            return {
                "command": " ".join(self.command),
                "running": running,
                "server_info": self._server_info,
                "cache_entries": len(self._cache),
            }

    def _send_notification_locked(self, method: str, params: dict[str, Any] | None = None) -> None:
        assert self._proc is not None and self._proc.stdin is not None
        payload: dict[str, Any] = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            payload["params"] = params
        self._proc.stdin.write(json.dumps(payload) + "\n")
        self._proc.stdin.flush()

    def _rpc_locked(self, method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        assert self._proc is not None and self._proc.stdin is not None and self._proc.stdout is not None
        self._req_id += 1
        req_id = self._req_id
        payload: dict[str, Any] = {"jsonrpc": "2.0", "id": req_id, "method": method}
        if params is not None:
            payload["params"] = params

        try:
            self._proc.stdin.write(json.dumps(payload) + "\n")
            self._proc.stdin.flush()
        except BrokenPipeError as exc:
            self._stop_locked()
            raise YFMCPError("yfmcp 子行程管道中斷", error_code="MCP_PIPE_BROKEN") from exc

        deadline = time.monotonic() + self.call_timeout
        while True:
            if time.monotonic() > deadline:
                self._stop_locked()
                raise YFMCPError(f"呼叫 yfmcp `{method}` 逾時（>{self.call_timeout:.0f}s）", error_code="MCP_TIMEOUT")
            line = self._proc.stdout.readline()
            if not line:
                stderr_text = ""
                if self._proc.stderr is not None:
                    try:
                        stderr_text = self._proc.stderr.read()
                    except Exception:
                        pass
                self._stop_locked()
                raise YFMCPError(
                    f"yfmcp 行程意外結束：{stderr_text.strip()[:400] or 'EOF'}",
                    error_code="MCP_EOF",
                )
            line = line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except json.JSONDecodeError:
                continue
            if msg.get("id") == req_id:
                if "error" in msg:
                    err = msg["error"]
                    raise YFMCPError(
                        str(err.get("message", err)),
                        error_code=f"RPC_{err.get('code', 'ERROR')}",
                    )
                return msg

    def call_tool_raw(self, tool_name: str, arguments: dict[str, Any]) -> str:
        last_exc: Exception | None = None
        for attempt in range(self.max_retries + 1):
            try:
                with self._lock:
                    self._start_locked()
                    resp = self._rpc_locked(
                        "tools/call",
                        {"name": tool_name, "arguments": arguments},
                    )
                result = resp.get("result", {})
                if result.get("isError"):
                    content = result.get("content") or []
                    msg = content[0].get("text", "MCP tool error") if content else "MCP tool error"
                    raise YFMCPError(msg, error_code="MCP_TOOL_ERROR")
                text = ""
                content_list = result.get("content") or []
                if content_list and isinstance(content_list[0], dict):
                    text = str(content_list[0].get("text", ""))
                elif isinstance(result.get("structuredContent"), dict):
                    text = str(result["structuredContent"].get("result", ""))

                # Detect transient NETWORK_ERROR payload from yfmcp
                stripped = text.strip()
                if stripped.startswith("{"):
                    try:
                        parsed = json.loads(stripped)
                        if isinstance(parsed, dict) and parsed.get("error_code") == "NETWORK_ERROR":
                            raise YFMCPError(
                                str(parsed.get("error", "Yahoo Finance 網路連線失敗")),
                                error_code="NETWORK_ERROR",
                                details=parsed.get("details") if isinstance(parsed.get("details"), dict) else {},
                            )
                    except json.JSONDecodeError:
                        pass
                return text
            except YFMCPError as exc:
                last_exc = exc
                retryable = exc.error_code in ("NETWORK_ERROR", "MCP_PIPE_BROKEN", "MCP_EOF", "MCP_TIMEOUT")
                if retryable and attempt < self.max_retries:
                    time.sleep(0.8 * (attempt + 1))
                    continue
                raise
        assert last_exc is not None
        raise last_exc

    def _cache_get(self, key: str, ttl: int | None = None) -> Any | None:
        max_age = self.cache_ttl_seconds if ttl is None else ttl
        with self._lock:
            entry = self._cache.get(key)
            if not entry:
                return None
            ts, val = entry
            if time.monotonic() - ts <= max_age:
                return copy.deepcopy(val)
            self._cache.pop(key, None)
            return None

    def _cache_set(self, key: str, value: Any) -> None:
        with self._lock:
            self._cache[key] = (time.monotonic(), copy.deepcopy(value))

    def clear_cache(self, symbol: str | None = None) -> None:
        with self._lock:
            if symbol is None:
                self._cache.clear()
            else:
                sym = normalize_symbol(symbol)
                for k in [k for k in self._cache if f":{sym}:" in k or k.endswith(f":{sym}")]:
                    self._cache.pop(k, None)

    def get_ticker_info(self, symbol: str, force_refresh: bool = False) -> dict[str, Any]:
        sym = normalize_symbol(symbol)
        cache_key = f"info:{sym}"
        if not force_refresh:
            cached = self._cache_get(cache_key, ttl=self.cache_ttl_seconds)
            if cached is not None:
                return cached

        raw = self.call_tool_raw("yfinance_get_ticker_info", {"symbol": sym})
        try:
            data = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise YFMCPError(f"無法解析 {sym} 報價資訊", error_code="PARSE_ERROR") from exc

        if isinstance(data, dict) and data.get("error"):
            raise YFMCPError(
                str(data["error"]),
                error_code=str(data.get("error_code") or "API_ERROR"),
                details=data.get("details") if isinstance(data.get("details"), dict) else {},
            )
        if not isinstance(data, dict):
            raise YFMCPError(f"{sym} 回傳格式非預期", error_code="PARSE_ERROR")

        self._cache_set(cache_key, data)
        return data

    def get_analyst_price_targets(self, symbol: str, force_refresh: bool = False) -> dict[str, Any] | None:
        sym = normalize_symbol(symbol)
        cache_key = f"targets:{sym}"
        if not force_refresh:
            cached = self._cache_get(cache_key, ttl=max(300, self.cache_ttl_seconds))
            if cached is not None:
                return cached if cached else None

        try:
            raw = self.call_tool_raw("yfinance_get_analyst_price_targets", {"symbol": sym})
            data = json.loads(raw)
        except YFMCPError:
            return None
        except json.JSONDecodeError:
            return None

        if not isinstance(data, dict) or data.get("error"):
            self._cache_set(cache_key, {})
            return None

        cleaned = {
            "current": _safe_float(data.get("current")),
            "low": _safe_float(data.get("low")),
            "high": _safe_float(data.get("high")),
            "mean": _safe_float(data.get("mean")),
            "median": _safe_float(data.get("median")),
        }
        if all(v is None for k, v in cleaned.items() if k != "current"):
            self._cache_set(cache_key, {})
            return None
        self._cache_set(cache_key, cleaned)
        return cleaned

    def get_price_history(
        self,
        symbol: str,
        period: str = "2y",
        interval: str = "1d",
        force_refresh: bool = False,
    ) -> list[dict[str, Any]]:
        sym = normalize_symbol(symbol)
        cache_key = f"hist:{sym}:{period}:{interval}"
        if not force_refresh:
            cached = self._cache_get(cache_key, ttl=self.cache_ttl_seconds)
            if cached is not None:
                return cached

        raw = self.call_tool_raw(
            "yfinance_get_price_history",
            {"symbol": sym, "period": period, "interval": interval},
        )
        bars = parse_price_history_markdown(raw)
        self._cache_set(cache_key, bars)
        return bars

    def search_tickers(self, query: str) -> list[dict[str, Any]]:
        q = (query or "").strip()
        if not q:
            return []
        cache_key = f"search:{q.lower()}"
        cached = self._cache_get(cache_key, ttl=300)
        if cached is not None:
            return cached

        raw = self.call_tool_raw("yfinance_search", {"query": q, "search_type": "quotes"})
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            return []
        if isinstance(data, dict) and data.get("error"):
            return []
        quotes = data if isinstance(data, list) else data.get("quotes", [])
        results: list[dict[str, Any]] = []
        for item in quotes:
            if not isinstance(item, dict):
                continue
            sym = item.get("symbol")
            if not sym:
                continue
            results.append({
                "symbol": str(sym),
                "name": str(item.get("longname") or item.get("shortname") or sym),
                "quoteType": str(item.get("quoteType") or ""),
                "exchange": str(item.get("exchange") or ""),
                "sector": str(item.get("sector") or ""),
            })
        self._cache_set(cache_key, results[:12])
        return results[:12]

    def get_stock_bundle(
        self,
        symbol: str,
        period: str = "2y",
        include_targets: bool = True,
        force_refresh: bool = False,
    ) -> dict[str, Any]:
        """Fetch price history, ticker info, and analyst targets with graceful warmup fallback."""
        sym = normalize_symbol(symbol)
        bars: list[dict[str, Any]] = []
        history_error: str | None = None
        history_error_code: str | None = None

        # Fetch at least 2y for MA200 / backtest computation; fall back to max for newly listed stocks
        fetch_period = period if period in ("2y", "5y", "10y", "max") else "2y"
        try:
            bars = self.get_price_history(sym, period=fetch_period, interval="1d", force_refresh=force_refresh)
        except YFMCPError as exc:
            if exc.error_code == "NO_DATA" and fetch_period != "max":
                try:
                    bars = self.get_price_history(sym, period="max", interval="1d", force_refresh=force_refresh)
                except YFMCPError as exc2:
                    history_error = str(exc2)
                    history_error_code = exc2.error_code
            else:
                history_error = str(exc)
                history_error_code = exc.error_code

        info: dict[str, Any] = {}
        info_error: str | None = None
        try:
            info = self.get_ticker_info(sym, force_refresh=force_refresh)
        except YFMCPError as exc:
            info_error = str(exc)

        targets: dict[str, Any] | None = None
        if include_targets:
            targets = self.get_analyst_price_targets(sym, force_refresh=force_refresh)

        return {
            "symbol": sym,
            "bars": bars,
            "info": info,
            "targets": targets,
            "history_error": history_error,
            "history_error_code": history_error_code,
            "info_error": info_error,
            "fetched_at": datetime.now(timezone.utc).isoformat(),
        }


# ---------------------------------------------------------------------------
# Technical Indicators (Pure Python)
# ---------------------------------------------------------------------------

def calc_sma(values: list[float], period: int) -> list[float | None]:
    n = len(values)
    result: list[float | None] = [None] * n
    if period <= 0 or n < period:
        return result
    window_sum = sum(values[:period])
    result[period - 1] = round(window_sum / period, 4)
    for i in range(period, n):
        window_sum += values[i] - values[i - period]
        result[i] = round(window_sum / period, 4)
    return result


def calc_ema(values: list[float], period: int) -> list[float | None]:
    n = len(values)
    result: list[float | None] = [None] * n
    if period <= 0 or n < period:
        return result
    k = 2.0 / (period + 1)
    ema = sum(values[:period]) / period
    result[period - 1] = round(ema, 4)
    for i in range(period, n):
        ema = values[i] * k + ema * (1.0 - k)
        result[i] = round(ema, 4)
    return result


def calc_bias(closes: list[float], ma_series: list[float | None]) -> list[float | None]:
    out: list[float | None] = []
    for c, m in zip(closes, ma_series):
        if m is None or m == 0:
            out.append(None)
        else:
            out.append(round((c - m) / m * 100.0, 2))
    return out


def calc_rsi(closes: list[float], period: int = 14) -> list[float | None]:
    n = len(closes)
    result: list[float | None] = [None] * n
    if n <= period:
        return result

    gains: list[float] = []
    losses: list[float] = []
    for i in range(1, period + 1):
        diff = closes[i] - closes[i - 1]
        gains.append(max(diff, 0.0))
        losses.append(max(-diff, 0.0))

    avg_gain = sum(gains) / period
    avg_loss = sum(losses) / period

    def _rsi_val(ag: float, al: float) -> float:
        if al == 0:
            return 100.0 if ag > 0 else 50.0
        rs = ag / al
        return round(100.0 - (100.0 / (1.0 + rs)), 2)

    result[period] = _rsi_val(avg_gain, avg_loss)
    for i in range(period + 1, n):
        diff = closes[i] - closes[i - 1]
        g = max(diff, 0.0)
        l = max(-diff, 0.0)
        avg_gain = (avg_gain * (period - 1) + g) / period
        avg_loss = (avg_loss * (period - 1) + l) / period
        result[i] = _rsi_val(avg_gain, avg_loss)
    return result


def calc_macd(
    closes: list[float],
    fast: int = 12,
    slow: int = 26,
    signal_period: int = 9,
) -> dict[str, list[float | None]]:
    n = len(closes)
    ema_fast = calc_ema(closes, fast)
    ema_slow = calc_ema(closes, slow)
    dif: list[float | None] = [None] * n
    valid_dif_indices: list[int] = []
    valid_dif_values: list[float] = []

    for i in range(n):
        if ema_fast[i] is not None and ema_slow[i] is not None:
            val = round(ema_fast[i] - ema_slow[i], 4)
            dif[i] = val
            valid_dif_indices.append(i)
            valid_dif_values.append(val)

    dea: list[float | None] = [None] * n
    hist: list[float | None] = [None] * n
    if len(valid_dif_values) >= signal_period:
        dea_compact = calc_ema(valid_dif_values, signal_period)
        for idx_pos, bar_idx in enumerate(valid_dif_indices):
            d_val = dea_compact[idx_pos]
            if d_val is not None and dif[bar_idx] is not None:
                dea[bar_idx] = d_val
                hist[bar_idx] = round(dif[bar_idx] - d_val, 4)

    return {"dif": dif, "dea": dea, "hist": hist}


def calc_rolling_zscore(
    values: list[float | None],
    window: int = 60,
    min_periods: int = 30,
) -> list[float | None]:
    """Compute rolling Z-score of a numeric series using only standard library."""
    n = len(values)
    out: list[float | None] = [None] * n
    for i in range(n):
        v = values[i]
        if v is None:
            continue
        start = max(0, i - window + 1)
        sample = [x for x in values[start : i + 1] if x is not None]
        if len(sample) < min_periods:
            continue
        mean = sum(sample) / len(sample)
        var = sum((x - mean) ** 2 for x in sample) / (len(sample) - 1)
        std = math.sqrt(var)
        if std > 1e-6:
            out[i] = round((v - mean) / std, 2)
    return out


# ---------------------------------------------------------------------------
# Granville's 8 Rules Engine & 20/60-Day Backtest
# ---------------------------------------------------------------------------

def detect_granville_signals(
    bars: list[dict[str, Any]],
    ma_period: int = 50,
    enabled_rules: dict[str, bool] | None = None,
    noise_mode: str = "standard",
    horizon_days: int = 20,
    filters: dict[str, bool] | None = None,
    secondary_horizon_days: int = 60,
) -> dict[str, Any]:
    """Detect Granville's 8 rules signals with optional toggleable filters and dual-horizon backtest."""
    rules_cfg = dict(DEFAULT_ENABLED_RULES)
    if enabled_rules:
        for code in ALL_RULES:
            if code in enabled_rules:
                rules_cfg[code] = bool(enabled_rules[code])

    filters_cfg = dict(DEFAULT_GRANVILLE_FILTERS)
    if filters:
        for fkey in ALL_FILTERS:
            if fkey in filters:
                filters_cfg[fkey] = bool(filters[fkey])

    use_adaptive_bias = filters_cfg["adaptive_bias"]
    use_ma200_trend = filters_cfg["ma200_trend_filter"]
    use_vol_mom = filters_cfg["volume_momentum_confirm"]

    preset = NOISE_PRESETS.get(noise_mode, NOISE_PRESETS["standard"])
    slope_lb = int(preset["slope_lookback"])
    required_bars = ma_period + slope_lb + 2
    total_bars = len(bars)

    closes = [float(b["close"]) for b in bars]
    volumes = [float(b.get("volume") or 0.0) for b in bars]
    ma_series = calc_sma(closes, ma_period)
    ma200_series = calc_sma(closes, 200)
    bias_series = calc_bias(closes, ma_series)
    bias_z_series = calc_rolling_zscore(bias_series, window=60, min_periods=30)
    rsi14_series = calc_rsi(closes, 14)
    macd_series = calc_macd(closes, 12, 26, 9)
    vol_ma20_series = calc_sma(volumes, 20)

    if total_bars < required_bars:
        progress = round(min(100.0, total_bars / required_bars * 100.0), 1) if required_bars > 0 else 0.0
        return {
            "status": "warmup",
            "ma_period": ma_period,
            "noise_mode": noise_mode if noise_mode in NOISE_PRESETS else "standard",
            "filters": filters_cfg,
            "bars_available": total_bars,
            "bars_required": required_bars,
            "warmup_remaining": max(0, required_bars - total_bars),
            "warmup_progress_pct": progress,
            "warmup_message": f"資料累積中（目前 {total_bars} / 需 {required_bars} 個交易日以計算 MA{ma_period} 葛蘭碧訊號）",
            "signals": [],
            "latest_signal": None,
            "today_signals": [],
            "recent_signals_5d": [],
            "backtest": _empty_backtest(horizon_days, secondary_horizon_days),
        }

    is_long_ma = ma_period >= 150
    neg_extreme = float(preset["bias_extreme_neg_200"] if is_long_ma else preset["bias_extreme_neg_50"])
    pos_extreme = float(preset["bias_extreme_pos_200"] if is_long_ma else preset["bias_extreme_pos_50"])
    z_thresh = float(preset.get("bias_z_threshold", 2.0))
    flat_tol = float(preset["slope_flat_tol"])
    buf_pct = float(preset["breakout_buffer"])
    pullback_band = float(preset["pullback_band"])
    fb_win = int(preset["false_break_window"])
    fb_max_depth = float(preset["false_break_max_depth"])
    cooldown = int(preset["cooldown_days"])
    req_candle = bool(preset["require_candle_confirm"])

    # Compute MA slope (%) over slope_lookback bars
    slopes: list[float | None] = [None] * total_bars
    for i in range(ma_period - 1 + slope_lb, total_bars):
        prev_ma = ma_series[i - slope_lb]
        curr_ma = ma_series[i]
        if prev_ma and curr_ma:
            slopes[i] = (curr_ma - prev_ma) / prev_ma * 100.0

    # Compute MA200 slope (%) for long-term trend filter
    ma200_slopes: list[float | None] = [None] * total_bars
    for i in range(200 - 1 + 10, total_bars):
        p200 = ma200_series[i - 10]
        c200 = ma200_series[i]
        if p200 and c200:
            ma200_slopes[i] = (c200 - p200) / p200 * 100.0

    signals: list[dict[str, Any]] = []
    last_side_idx: dict[str, int] = {"buy": -10**9, "sell": -10**9}
    last_rule_idx: dict[str, int] = {r: -10**9 for r in ALL_RULES}

    start_i = ma_period + slope_lb + 1
    for i in range(start_i, total_bars):
        ma = ma_series[i]
        prev_ma = ma_series[i - 1]
        slope = slopes[i]
        prev_slope = slopes[i - 1]
        bias = bias_series[i]
        prev_bias = bias_series[i - 1]
        if None in (ma, prev_ma, slope, prev_slope, bias, prev_bias):
            continue

        assert ma is not None and prev_ma is not None
        assert slope is not None and prev_slope is not None
        assert bias is not None and prev_bias is not None

        bar = bars[i]
        prev_bar = bars[i - 1]
        c = float(bar["close"])
        o = float(bar["open"])
        h = float(bar["high"])
        l = float(bar["low"])
        pc = float(prev_bar["close"])
        vol = volumes[i]
        vma20 = vol_ma20_series[i]
        vol_ratio = (vol / vma20) if (vma20 and vma20 > 0 and vol > 0) else None

        rsi = rsi14_series[i]
        prev_rsi = rsi14_series[i - 1]
        m_hist = macd_series["hist"][i]
        prev_m_hist = macd_series["hist"][i - 1]
        prev2_m_hist = macd_series["hist"][i - 2] if i >= 2 else None

        prev_z = bias_z_series[i - 1]
        curr_z = bias_z_series[i]
        ma200_val = ma200_series[i]
        ma200_slp = ma200_slopes[i]

        ma_rising = slope > flat_tol
        ma_falling = slope < -flat_tol
        ma_turning_up = (slope >= -flat_tol) and (slope > prev_slope)
        ma_turning_down = (slope <= flat_tol) and (slope < prev_slope)

        bull_candle = (c > pc) and (not req_candle or c >= o)
        bear_candle = (c < pc) and (not req_candle or c <= o)

        # Long-term MA200 trend helpers (gracefully neutral when MA200 not yet available)
        ma200_bull_ok = True
        ma200_bear_ok = True
        ma200_b4_ok = True
        if use_ma200_trend and ma200_val is not None:
            if not is_long_ma:
                ma200_bull_ok = (c > ma200_val) or (ma > ma200_val)
                ma200_bear_ok = (c < ma200_val) or (ma < ma200_val)
                ma200_b4_ok = (c >= ma200_val * 0.85) or (ma200_slp is not None and ma200_slp > -3.0)
            else:
                ma200_bull_ok = slope >= 0.0
                ma200_bear_ok = slope <= 0.0

        # Volume & Momentum confirmation helpers
        macd_turning_up = (m_hist is not None and prev_m_hist is not None and m_hist >= prev_m_hist)
        macd_turning_down = (m_hist is not None and prev_m_hist is not None and m_hist <= prev_m_hist)
        macd_fading_high = (
            m_hist is not None
            and prev_m_hist is not None
            and m_hist < prev_m_hist
            and (prev2_m_hist is None or prev_m_hist <= prev2_m_hist or prev_m_hist > 0)
        )

        # Recent position context
        recent_start = max(ma_period - 1, i - fb_win)
        recent_below = [
            j for j in range(recent_start, i)
            if ma_series[j] is not None and float(bars[j]["close"]) < float(ma_series[j])
        ]
        recent_above = [
            j for j in range(recent_start, i)
            if ma_series[j] is not None and float(bars[j]["close"]) > float(ma_series[j])
        ]
        longer_start = max(ma_period - 1, i - 15)
        longer_below_count = sum(
            1 for j in range(longer_start, i)
            if ma_series[j] is not None and float(bars[j]["close"]) < float(ma_series[j])
        )
        longer_above_count = sum(
            1 for j in range(longer_start, i)
            if ma_series[j] is not None and float(bars[j]["close"]) > float(ma_series[j])
        )

        triggered_code: str | None = None
        reason = ""
        filter_notes: list[str] = []

        # --- BUY RULES (priority: B2 -> B1 -> B3 -> B4) ---
        # B2: Rising MA + brief false breakdown below MA + reclaim above MA
        if (
            rules_cfg["B2"]
            and ma_rising
            and ma200_bull_ok
            and pc <= prev_ma * (1.0 + buf_pct / 200.0)
            and c > ma * (1.0 + buf_pct / 100.0)
            and 1 <= len(recent_below) <= max(3, fb_win - 2)
            and len(recent_above) >= 2
            and bull_candle
        ):
            min_recent_bias = min(
                (bias_series[j] for j in recent_below if bias_series[j] is not None),
                default=0.0,
            )
            mom_ok = (not use_vol_mom) or ((rsi is None or rsi >= 45.0) and (m_hist is None or macd_turning_up))
            if min_recent_bias >= -fb_max_depth and mom_ok:
                triggered_code = "B2"
                reason = f"MA{ma_period} 上揚（斜率 {slope:+.2f}%），短暫假跌破後站回均線上方（乖離 {bias:+.2f}%）"

        # B1: MA flattening/turning up + sustained prior below MA + breakout above MA
        if (
            triggered_code is None
            and rules_cfg["B1"]
            and ma_turning_up
            and pc <= prev_ma * (1.0 + buf_pct / 100.0)
            and c > ma * (1.0 + buf_pct / 100.0)
            and longer_below_count >= 5
            and bull_candle
        ):
            vol_ok = (not use_vol_mom) or (vol_ratio is None or vol_ratio >= 1.15)
            mom_ok = (not use_vol_mom) or ((rsi is None or rsi >= 50.0) or macd_turning_up)
            if vol_ok and mom_ok:
                triggered_code = "B1"
                reason = f"MA{ma_period} 轉平翻揚（斜率 {slope:+.2f}%），股價由下突破均線（乖離 {bias:+.2f}%）"

        # B3: Rising MA + pullback near MA without breaking down + rebound
        if (
            triggered_code is None
            and rules_cfg["B3"]
            and ma_rising
            and ma200_bull_ok
            and c > ma
            and pc >= prev_ma * 0.997
            and len(recent_below) == 0
            and bull_candle
        ):
            low_dist_pct = (min(l, float(prev_bar["low"]), pc) - ma) / ma * 100.0
            recent_max_bias = max(
                (bias_series[j] for j in range(max(ma_period - 1, i - 10), i) if bias_series[j] is not None),
                default=0.0,
            )
            mom_ok = (not use_vol_mom) or ((rsi is None or rsi >= 45.0) and (m_hist is None or macd_turning_up))
            if (
                -0.5 <= low_dist_pct <= pullback_band
                and recent_max_bias >= pullback_band + 1.0
                and bias <= pullback_band + 2.5
                and mom_ok
            ):
                triggered_code = "B3"
                reason = f"MA{ma_period} 上揚中回測均線支撐不破（近均線 {low_dist_pct:+.2f}%），當日止跌轉強"

        # B4: Extreme negative BIAS rebound (Fixed or Adaptive Z-Score)
        if triggered_code is None and rules_cfg["B4"] and ma200_b4_ok and bias > prev_bias and bull_candle:
            if use_adaptive_bias and prev_z is not None:
                b4_extreme_ok = (prev_z <= -z_thresh) and (prev_bias <= neg_extreme * 0.6)
            else:
                b4_extreme_ok = prev_bias <= neg_extreme
            mom_ok = (not use_vol_mom) or (
                prev_rsi is None or rsi is None or (prev_rsi <= 38.0 and rsi > prev_rsi)
            )
            if b4_extreme_ok and mom_ok:
                triggered_code = "B4"
                z_txt = f"・Z-Score {prev_z:+.2f}σ" if (use_adaptive_bias and prev_z is not None) else ""
                reason = f"相對 MA{ma_period} 負乖離過大（前日 {prev_bias:+.2f}% → 今日 {bias:+.2f}%{z_txt}），出現止跌反彈"

        # --- SELL RULES (priority: S2 -> S1 -> S3 -> S4) ---
        if triggered_code is None:
            # S2: Falling MA + brief false breakout above MA + fall back below MA
            if (
                rules_cfg["S2"]
                and ma_falling
                and ma200_bear_ok
                and pc >= prev_ma * (1.0 - buf_pct / 200.0)
                and c < ma * (1.0 - buf_pct / 100.0)
                and 1 <= len(recent_above) <= max(3, fb_win - 2)
                and len(recent_below) >= 2
                and bear_candle
            ):
                max_recent_bias = max(
                    (bias_series[j] for j in recent_above if bias_series[j] is not None),
                    default=0.0,
                )
                mom_ok = (not use_vol_mom) or ((rsi is None or rsi <= 55.0) and (m_hist is None or macd_turning_down))
                if max_recent_bias <= fb_max_depth and mom_ok:
                    triggered_code = "S2"
                    reason = f"MA{ma_period} 下彎（斜率 {slope:+.2f}%），假突破後再度跌回均線下方（乖離 {bias:+.2f}%）"

        if triggered_code is None:
            # S1: MA flattening/turning down + sustained prior above MA + breakdown below MA
            if (
                rules_cfg["S1"]
                and ma_turning_down
                and pc >= prev_ma * (1.0 - buf_pct / 100.0)
                and c < ma * (1.0 - buf_pct / 100.0)
                and longer_above_count >= 5
                and bear_candle
            ):
                vol_ok = (not use_vol_mom) or (vol_ratio is None or vol_ratio >= 1.10)
                mom_ok = (not use_vol_mom) or ((rsi is None or rsi <= 50.0) or macd_turning_down)
                if vol_ok and mom_ok:
                    triggered_code = "S1"
                    reason = f"MA{ma_period} 轉平下彎（斜率 {slope:+.2f}%），股價有效跌破均線（乖離 {bias:+.2f}%）"

        if triggered_code is None:
            # S3: Falling MA + rebound approaching MA without breaking above + rejection (disabled by default)
            if (
                rules_cfg["S3"]
                and ma_falling
                and ma200_bear_ok
                and c < ma
                and pc <= prev_ma * 1.003
                and len(recent_above) == 0
                and bear_candle
            ):
                high_dist_pct = (max(h, float(prev_bar["high"]), pc) - ma) / ma * 100.0
                recent_min_bias = min(
                    (bias_series[j] for j in range(max(ma_period - 1, i - 10), i) if bias_series[j] is not None),
                    default=0.0,
                )
                mom_ok = (not use_vol_mom) or ((rsi is None or rsi <= 55.0) and (m_hist is None or macd_turning_down))
                if (
                    -pullback_band <= high_dist_pct <= 0.5
                    and recent_min_bias <= -(pullback_band + 1.0)
                    and bias >= -(pullback_band + 2.5)
                    and mom_ok
                ):
                    triggered_code = "S3"
                    reason = f"MA{ma_period} 下彎中反彈逼近均線遇壓（近均線 {high_dist_pct:+.2f}%），當日轉弱收黑"

        if triggered_code is None:
            # S4: Extreme positive BIAS pullback (Fixed or Adaptive Z-Score + optional RSI/MACD exhaustion)
            if rules_cfg["S4"] and bias < prev_bias and bear_candle:
                if use_adaptive_bias and prev_z is not None:
                    s4_extreme_ok = (prev_z >= z_thresh) and (prev_bias >= pos_extreme * 0.6)
                else:
                    s4_extreme_ok = prev_bias >= pos_extreme
                mom_ok = (not use_vol_mom) or (
                    (prev_rsi is not None and rsi is not None and prev_rsi >= 68.0 and rsi < prev_rsi)
                    or macd_fading_high
                )
                if s4_extreme_ok and mom_ok:
                    triggered_code = "S4"
                    z_txt = f"・Z-Score {prev_z:+.2f}σ" if (use_adaptive_bias and prev_z is not None) else ""
                    reason = f"相對 MA{ma_period} 正乖離過大（前日 {prev_bias:+.2f}% → 今日 {bias:+.2f}%{z_txt}），高檔轉弱拉回"

        if triggered_code is None:
            continue

        meta = GRANVILLE_RULE_META[triggered_code]
        side = meta["side"]

        # Cooldown denoising: avoid rapid repeated signals on same side / same rule
        if (i - last_side_idx[side]) < cooldown:
            continue
        if (i - last_rule_idx[triggered_code]) < max(cooldown, 10):
            continue

        last_side_idx[side] = i
        last_rule_idx[triggered_code] = i

        if use_ma200_trend and ma200_val is not None and triggered_code in ("B2", "B3", "S2", "S3"):
            filter_notes.append("MA200多頭" if side == "buy" else "MA200偏空")
        if use_vol_mom:
            if vol_ratio is not None and triggered_code in ("B1", "S1"):
                filter_notes.append(f"量比 {vol_ratio:.2f}x")
            if rsi is not None:
                filter_notes.append(f"RSI {rsi:.1f}")
        if filter_notes:
            reason = f"{reason} [{' / '.join(filter_notes)}]"

        # Primary horizon forward evaluation (default 20 trading days)
        future_idx = i + horizon_days
        matured = future_idx < total_bars
        if matured:
            eval_close = float(bars[future_idx]["close"])
            eval_date = bars[future_idx]["date"]
        else:
            eval_close = float(bars[-1]["close"])
            eval_date = bars[-1]["date"]

        ret_pct = round((eval_close - c) / c * 100.0, 2)
        if side == "buy":
            win = (ret_pct > 0.0) if matured else None
            hedge_pct = None
        else:
            win = (ret_pct < 0.0) if matured else None
            hedge_pct = round(-ret_pct, 2)

        # Secondary 60-day trend horizon forward evaluation
        future60_idx = i + secondary_horizon_days
        matured_60d = future60_idx < total_bars
        if matured_60d:
            eval60_close = float(bars[future60_idx]["close"])
            eval60_date = bars[future60_idx]["date"]
        else:
            eval60_close = float(bars[-1]["close"])
            eval60_date = bars[-1]["date"]
        ret_60d_pct = round((eval60_close - c) / c * 100.0, 2)
        if side == "buy":
            win_60d = (ret_60d_pct > 0.0) if matured_60d else None
            hedge_60d_pct = None
        else:
            win_60d = (ret_60d_pct < 0.0) if matured_60d else None
            hedge_60d_pct = round(-ret_60d_pct, 2)

        signals.append({
            "index": i,
            "date": bar["date"],
            "rule": triggered_code,
            "side": side,
            "name": meta["name"],
            "short": meta["short"],
            "price": round(c, 4),
            "ma_value": round(ma, 4),
            "bias_pct": round(bias, 2),
            "bias_z": curr_z,
            "slope_pct": round(slope, 2),
            "rsi14": rsi,
            "vol_ratio": round(vol_ratio, 2) if vol_ratio is not None else None,
            "reason": reason,
            "horizon_days": horizon_days,
            "matured": matured,
            "eval_date": eval_date,
            "eval_close": round(eval_close, 4),
            "return_20d_pct": ret_pct,
            "hedge_avoided_pct": hedge_pct,
            "win": win,
            "secondary_horizon_days": secondary_horizon_days,
            "matured_60d": matured_60d,
            "eval_60d_date": eval60_date,
            "eval_60d_close": round(eval60_close, 4),
            "return_60d_pct": ret_60d_pct,
            "hedge_avoided_60d_pct": hedge_60d_pct,
            "win_60d": win_60d,
        })

    backtest = _compute_backtest_summary(signals, horizon_days, secondary_horizon_days)
    latest_bar_date = bars[-1]["date"] if bars else None
    today_signals = [s for s in signals if s["date"] == latest_bar_date]
    recent_cutoff = max(0, total_bars - 5)
    recent_signals_5d = [s for s in signals if s["index"] >= recent_cutoff]

    return {
        "status": "ready",
        "ma_period": ma_period,
        "noise_mode": noise_mode if noise_mode in NOISE_PRESETS else "standard",
        "filters": filters_cfg,
        "bars_available": total_bars,
        "bars_required": required_bars,
        "warmup_remaining": 0,
        "warmup_progress_pct": 100.0,
        "warmup_message": "",
        "signals": signals,
        "latest_signal": signals[-1] if signals else None,
        "today_signals": today_signals,
        "recent_signals_5d": recent_signals_5d,
        "backtest": backtest,
    }


def _calc_profit_metrics(signed_outcomes: list[float]) -> dict[str, Any]:
    """Compute profit factor, avg win, avg loss, payoff ratio from signed strategy outcomes (%)."""
    if not signed_outcomes:
        return {
            "avg_win_pct": None,
            "avg_loss_pct": None,
            "payoff_ratio": None,
            "profit_factor": None,
            "expectancy_pct": None,
        }
    wins = [x for x in signed_outcomes if x > 0]
    losses = [abs(x) for x in signed_outcomes if x < 0]
    avg_win = round(sum(wins) / len(wins), 2) if wins else None
    avg_loss = round(sum(losses) / len(losses), 2) if losses else None
    payoff = round(avg_win / avg_loss, 2) if (avg_win is not None and avg_loss and avg_loss > 0) else (99.0 if avg_win and not losses else None)
    gross_profit = sum(wins)
    gross_loss = sum(losses)
    if gross_loss > 0:
        pf = round(gross_profit / gross_loss, 2)
    elif gross_profit > 0:
        pf = 99.0
    else:
        pf = None
    expectancy = round(sum(signed_outcomes) / len(signed_outcomes), 2)
    return {
        "avg_win_pct": avg_win,
        "avg_loss_pct": avg_loss,
        "payoff_ratio": payoff,
        "profit_factor": pf,
        "expectancy_pct": expectancy,
    }


def _empty_backtest(horizon_days: int, secondary_horizon_days: int = 60) -> dict[str, Any]:
    return {
        "horizon_days": horizon_days,
        "secondary_horizon_days": secondary_horizon_days,
        "total_signals": 0,
        "matured_signals": 0,
        "buy": {
            "count": 0,
            "matured": 0,
            "wins": 0,
            "win_rate_pct": None,
            "avg_return_pct": None,
            "median_return_pct": None,
            "avg_win_pct": None,
            "avg_loss_pct": None,
            "payoff_ratio": None,
            "profit_factor": None,
            "expectancy_pct": None,
        },
        "sell": {
            "count": 0,
            "matured": 0,
            "hedge_wins": 0,
            "hedge_win_rate_pct": None,
            "avg_stock_return_pct": None,
            "avg_avoided_drop_pct": None,
            "avg_win_pct": None,
            "avg_loss_pct": None,
            "payoff_ratio": None,
            "profit_factor": None,
            "expectancy_pct": None,
        },
        "horizon_60d": {
            "days": secondary_horizon_days,
            "buy": {
                "matured": 0,
                "wins": 0,
                "win_rate_pct": None,
                "avg_return_pct": None,
                "payoff_ratio": None,
                "profit_factor": None,
            },
            "sell": {
                "matured": 0,
                "hedge_wins": 0,
                "hedge_win_rate_pct": None,
                "avg_avoided_drop_pct": None,
                "payoff_ratio": None,
                "profit_factor": None,
            },
        },
        "by_rule": {
            code: {
                "code": code,
                "side": GRANVILLE_RULE_META[code]["side"],
                "name": GRANVILLE_RULE_META[code]["name"],
                "count": 0,
                "matured": 0,
                "wins": 0,
                "win_rate_pct": None,
                "avg_return_pct": None,
                "avg_avoided_drop_pct": None,
                "profit_factor": None,
            }
            for code in ALL_RULES
        },
    }


def _compute_backtest_summary(
    signals: list[dict[str, Any]],
    horizon_days: int,
    secondary_horizon_days: int = 60,
) -> dict[str, Any]:
    summary = _empty_backtest(horizon_days, secondary_horizon_days)
    summary["total_signals"] = len(signals)

    buy_all = [s for s in signals if s["side"] == "buy"]
    buy_mat = [s for s in buy_all if s["matured"]]
    sell_all = [s for s in signals if s["side"] == "sell"]
    sell_mat = [s for s in sell_all if s["matured"]]

    summary["matured_signals"] = len(buy_mat) + len(sell_mat)

    summary["buy"]["count"] = len(buy_all)
    summary["buy"]["matured"] = len(buy_mat)
    if buy_mat:
        buy_rets = [float(s["return_20d_pct"]) for s in buy_mat]
        buy_wins = sum(1 for s in buy_mat if s["win"])
        summary["buy"]["wins"] = buy_wins
        summary["buy"]["win_rate_pct"] = round(buy_wins / len(buy_mat) * 100.0, 1)
        summary["buy"]["avg_return_pct"] = round(sum(buy_rets) / len(buy_rets), 2)
        summary["buy"]["median_return_pct"] = round(statistics.median(buy_rets), 2)
        summary["buy"].update(_calc_profit_metrics(buy_rets))

    summary["sell"]["count"] = len(sell_all)
    summary["sell"]["matured"] = len(sell_mat)
    if sell_mat:
        sell_rets = [float(s["return_20d_pct"]) for s in sell_mat]
        avoid_rets = [-r for r in sell_rets]
        hedge_wins = sum(1 for s in sell_mat if s["win"])
        summary["sell"]["hedge_wins"] = hedge_wins
        summary["sell"]["hedge_win_rate_pct"] = round(hedge_wins / len(sell_mat) * 100.0, 1)
        summary["sell"]["avg_stock_return_pct"] = round(sum(sell_rets) / len(sell_rets), 2)
        summary["sell"]["avg_avoided_drop_pct"] = round(sum(avoid_rets) / len(avoid_rets), 2)
        summary["sell"].update(_calc_profit_metrics(avoid_rets))

    # Secondary 60-day trend window summary
    buy_mat60 = [s for s in buy_all if s.get("matured_60d")]
    if buy_mat60:
        b60_rets = [float(s["return_60d_pct"]) for s in buy_mat60]
        b60_wins = sum(1 for s in buy_mat60 if s.get("win_60d"))
        b60_pm = _calc_profit_metrics(b60_rets)
        summary["horizon_60d"]["buy"] = {
            "matured": len(buy_mat60),
            "wins": b60_wins,
            "win_rate_pct": round(b60_wins / len(buy_mat60) * 100.0, 1),
            "avg_return_pct": round(sum(b60_rets) / len(b60_rets), 2),
            "payoff_ratio": b60_pm["payoff_ratio"],
            "profit_factor": b60_pm["profit_factor"],
        }

    sell_mat60 = [s for s in sell_all if s.get("matured_60d")]
    if sell_mat60:
        s60_avoid = [-float(s["return_60d_pct"]) for s in sell_mat60]
        s60_wins = sum(1 for s in sell_mat60 if s.get("win_60d"))
        s60_pm = _calc_profit_metrics(s60_avoid)
        summary["horizon_60d"]["sell"] = {
            "matured": len(sell_mat60),
            "hedge_wins": s60_wins,
            "hedge_win_rate_pct": round(s60_wins / len(sell_mat60) * 100.0, 1),
            "avg_avoided_drop_pct": round(sum(s60_avoid) / len(s60_avoid), 2),
            "payoff_ratio": s60_pm["payoff_ratio"],
            "profit_factor": s60_pm["profit_factor"],
        }

    for code in ALL_RULES:
        r_all = [s for s in signals if s["rule"] == code]
        r_mat = [s for s in r_all if s["matured"]]
        entry = summary["by_rule"][code]
        entry["count"] = len(r_all)
        entry["matured"] = len(r_mat)
        if r_mat:
            rets = [float(s["return_20d_pct"]) for s in r_mat]
            wins = sum(1 for s in r_mat if s["win"])
            entry["wins"] = wins
            entry["win_rate_pct"] = round(wins / len(r_mat) * 100.0, 1)
            entry["avg_return_pct"] = round(sum(rets) / len(rets), 2)
            if GRANVILLE_RULE_META[code]["side"] == "sell":
                avoid = [-r for r in rets]
                entry["avg_avoided_drop_pct"] = round(sum(avoid) / len(avoid), 2)
                entry["profit_factor"] = _calc_profit_metrics(avoid)["profit_factor"]
            else:
                entry["profit_factor"] = _calc_profit_metrics(rets)["profit_factor"]

    return summary


# ---------------------------------------------------------------------------
# Full Stock Analysis Payload Builder
# ---------------------------------------------------------------------------

def _pick_first_float(d: dict[str, Any], keys: tuple[str, ...]) -> float | None:
    for k in keys:
        if k in d:
            v = _safe_float(d.get(k))
            if v is not None:
                return v
    return None


def build_stock_analysis(
    bundle: dict[str, Any],
    ma_period: int = 50,
    granville_cfg: dict[str, Any] | None = None,
    display_period: str = "2y",
) -> dict[str, Any]:
    """Combine MCP data with technical indicators, valuation, targets, and Granville analysis."""
    sym = bundle["symbol"]
    bars: list[dict[str, Any]] = bundle.get("bars") or []
    info: dict[str, Any] = bundle.get("info") or {}
    targets_raw: dict[str, Any] | None = bundle.get("targets")

    g_cfg = granville_cfg or {}
    enabled_rules = g_cfg.get("enabled_rules", DEFAULT_ENABLED_RULES)
    noise_mode = g_cfg.get("noise_mode", "standard")
    horizon_days = int(g_cfg.get("backtest_horizon_days", 20))
    filters_cfg = g_cfg.get("filters", DEFAULT_GRANVILLE_FILTERS)

    closes = [float(b["close"]) for b in bars]
    volumes = [float(b["volume"]) for b in bars]

    ma20 = calc_sma(closes, 20)
    ma50 = calc_sma(closes, 50)
    ma200 = calc_sma(closes, 200)
    ref_ma = ma200 if ma_period == 200 else (ma20 if ma_period == 20 else calc_sma(closes, ma_period))
    bias = calc_bias(closes, ref_ma)
    rsi14 = calc_rsi(closes, 14)
    macd = calc_macd(closes, 12, 26, 9)
    vol_ma20 = calc_sma(volumes, 20)

    granville = detect_granville_signals(
        bars=bars,
        ma_period=ma_period,
        enabled_rules=enabled_rules,
        noise_mode=noise_mode,
        horizon_days=horizon_days,
        filters=filters_cfg,
    )

    # Latest quote metrics (prefer live info price, fallback to latest bar close)
    latest_bar = bars[-1] if bars else None
    prev_bar = bars[-2] if len(bars) >= 2 else None

    current_price = _pick_first_float(info, ("currentPrice", "regularMarketPrice", "navPrice", "ask", "bid"))
    if current_price is None and latest_bar is not None:
        current_price = float(latest_bar["close"])

    prev_close = _pick_first_float(info, ("previousClose", "regularMarketPreviousClose"))
    if prev_close is None and prev_bar is not None:
        prev_close = float(prev_bar["close"])

    change = _pick_first_float(info, ("regularMarketChange",))
    change_pct = _pick_first_float(info, ("regularMarketChangePercent",))
    if change is None and current_price is not None and prev_close is not None:
        change = current_price - prev_close
    if change_pct is None and change is not None and prev_close:
        change_pct = (change / prev_close) * 100.0
    # yfinance regularMarketChangePercent is already percentage (e.g. 1.25 for 1.25%)

    day_high = _pick_first_float(info, ("dayHigh", "regularMarketDayHigh")) or (float(latest_bar["high"]) if latest_bar else None)
    day_low = _pick_first_float(info, ("dayLow", "regularMarketDayLow")) or (float(latest_bar["low"]) if latest_bar else None)
    day_open = _pick_first_float(info, ("open", "regularMarketOpen")) or (float(latest_bar["open"]) if latest_bar else None)
    volume = _pick_first_float(info, ("volume", "regularMarketVolume")) or (float(latest_bar["volume"]) if latest_bar else None)
    avg_volume = _pick_first_float(info, ("averageVolume", "averageVolume10days"))
    week52_high = _pick_first_float(info, ("fiftyTwoWeekHigh",)) or (max((float(b["high"]) for b in bars[-252:]), default=None))
    week52_low = _pick_first_float(info, ("fiftyTwoWeekLow",)) or (min((float(b["low"]) for b in bars[-252:]), default=None))

    quote = {
        "symbol": sym,
        "name": str(info.get("longName") or info.get("shortName") or sym),
        "short_name": str(info.get("shortName") or info.get("longName") or sym),
        "quote_type": str(info.get("quoteType") or ""),
        "exchange": str(info.get("exchange") or info.get("fullExchangeName") or ""),
        "currency": str(info.get("currency") or "USD"),
        "sector": str(info.get("sector") or ""),
        "industry": str(info.get("industry") or ""),
        "price": round(current_price, 4) if current_price is not None else None,
        "previous_close": round(prev_close, 4) if prev_close is not None else None,
        "change": round(change, 4) if change is not None else None,
        "change_pct": round(change_pct, 2) if change_pct is not None else None,
        "open": round(day_open, 4) if day_open is not None else None,
        "day_high": round(day_high, 4) if day_high is not None else None,
        "day_low": round(day_low, 4) if day_low is not None else None,
        "volume": int(round(volume)) if volume is not None else None,
        "avg_volume": int(round(avg_volume)) if avg_volume is not None else None,
        "market_cap": _pick_first_float(info, ("marketCap", "totalAssets")),
        "fifty_two_week_high": round(week52_high, 4) if week52_high is not None else None,
        "fifty_two_week_low": round(week52_low, 4) if week52_low is not None else None,
        "last_bar_date": latest_bar["date"] if latest_bar else None,
    }

    # Valuation: Trailing P/E & Forward P/E
    trailing_pe = _pick_first_float(info, ("trailingPE",))
    forward_pe = _pick_first_float(info, ("forwardPE",))
    trailing_eps = _pick_first_float(info, ("trailingEps",))
    forward_eps = _pick_first_float(info, ("forwardEps",))
    if trailing_pe is None and current_price and trailing_eps and trailing_eps > 0:
        trailing_pe = current_price / trailing_eps
    if forward_pe is None and current_price and forward_eps and forward_eps > 0:
        forward_pe = current_price / forward_eps

    valuation = {
        "trailing_pe": round(trailing_pe, 2) if trailing_pe is not None else None,
        "forward_pe": round(forward_pe, 2) if forward_pe is not None else None,
        "trailing_eps": round(trailing_eps, 2) if trailing_eps is not None else None,
        "forward_eps": round(forward_eps, 2) if forward_eps is not None else None,
        "price_to_book": round(v, 2) if (v := _pick_first_float(info, ("priceToBook",))) is not None else None,
        "dividend_yield_pct": round(v * 100.0 if v < 1 else v, 2) if (v := _pick_first_float(info, ("dividendYield",))) is not None else None,
        "beta": round(v, 2) if (v := _pick_first_float(info, ("beta", "beta3Year"))) is not None else None,
    }

    # Analyst Price Targets: High / Median (Mean) / Low
    t_low = (targets_raw.get("low") if targets_raw else None) or _pick_first_float(info, ("targetLowPrice",))
    t_high = (targets_raw.get("high") if targets_raw else None) or _pick_first_float(info, ("targetHighPrice",))
    t_mean = (targets_raw.get("mean") if targets_raw else None) or _pick_first_float(info, ("targetMeanPrice",))
    t_median = (targets_raw.get("median") if targets_raw else None) or _pick_first_float(info, ("targetMedianPrice",))
    t_mid = t_median if t_median is not None else t_mean
    analyst_count = info.get("numberOfAnalystOpinions")
    upside_mid_pct = (
        round((t_mid - current_price) / current_price * 100.0, 2)
        if (t_mid is not None and current_price)
        else None
    )
    upside_high_pct = (
        round((t_high - current_price) / current_price * 100.0, 2)
        if (t_high is not None and current_price)
        else None
    )
    upside_low_pct = (
        round((t_low - current_price) / current_price * 100.0, 2)
        if (t_low is not None and current_price)
        else None
    )

    analyst_targets = {
        "available": any(v is not None for v in (t_low, t_mid, t_high)),
        "current": round(current_price, 2) if current_price is not None else None,
        "low": round(t_low, 2) if t_low is not None else None,
        "median": round(t_median, 2) if t_median is not None else None,
        "mean": round(t_mean, 2) if t_mean is not None else None,
        "mid": round(t_mid, 2) if t_mid is not None else None,
        "high": round(t_high, 2) if t_high is not None else None,
        "analyst_count": int(analyst_count) if isinstance(analyst_count, (int, float)) else None,
        "recommendation": str(info.get("recommendationKey") or "").replace("_", " ").upper() or None,
        "upside_mid_pct": upside_mid_pct,
        "upside_high_pct": upside_high_pct,
        "upside_low_pct": upside_low_pct,
    }

    # Slice chart window for requested display_period while keeping full indicators computed on full history
    slice_bars_map = {
        "3mo": 66,
        "6mo": 130,
        "1y": 255,
        "2y": 510,
        "5y": 1270,
        "max": len(bars),
    }
    keep_n = slice_bars_map.get(display_period, len(bars))
    start_idx = max(0, len(bars) - keep_n)

    chart_series = {
        "dates": [b["date"] for b in bars[start_idx:]],
        "bars": bars[start_idx:],
        "ma20": ma20[start_idx:],
        "ma50": ma50[start_idx:],
        "ma200": ma200[start_idx:],
        "ref_ma": ref_ma[start_idx:],
        "ref_ma_period": ma_period,
        "bias": bias[start_idx:],
        "rsi14": rsi14[start_idx:],
        "macd": {
            "dif": macd["dif"][start_idx:],
            "dea": macd["dea"][start_idx:],
            "hist": macd["hist"][start_idx:],
        },
        "vol_ma20": vol_ma20[start_idx:],
        "offset": start_idx,
    }

    latest_indicators = {
        "ma20": ma20[-1] if ma20 else None,
        "ma50": ma50[-1] if ma50 else None,
        "ma200": ma200[-1] if ma200 else None,
        "ref_ma": ref_ma[-1] if ref_ma else None,
        "bias_pct": bias[-1] if bias else None,
        "rsi14": rsi14[-1] if rsi14 else None,
        "macd_dif": macd["dif"][-1] if macd["dif"] else None,
        "macd_dea": macd["dea"][-1] if macd["dea"] else None,
        "macd_hist": macd["hist"][-1] if macd["hist"] else None,
    }

    return {
        "symbol": sym,
        "display_period": display_period,
        "fetched_at": bundle.get("fetched_at"),
        "errors": {
            "history": bundle.get("history_error"),
            "history_code": bundle.get("history_error_code"),
            "info": bundle.get("info_error"),
        },
        "quote": quote,
        "valuation": valuation,
        "analyst_targets": analyst_targets,
        "latest_indicators": latest_indicators,
        "granville": granville,
        "chart": chart_series,
    }
