#!/usr/bin/env python3
"""Daily post-market Granville scanner for StockTracker.

Features:
- Zero third-party Python dependencies; fetches data via `uvx yfmcp@latest`
- Handles newly listed stocks in warmup (e.g., ANT) gracefully with progress info
- Market-closed & duplicate notification protection via `.scanner_state.json`
- Pluggable Webhook notification (generic JSON / Discord / Slack / Telegram)
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from stocktracker_core import (
    CATEGORY_LABELS,
    DEFAULT_PORTFOLIO_PATH,
    GRANVILLE_FILTER_META,
    GRANVILLE_RULE_META,
    NOISE_PRESETS,
    PortfolioStore,
    YFMCPClient,
    build_stock_analysis,
    normalize_symbol,
)

DEFAULT_STATE_PATH = Path(__file__).resolve().parent / ".scanner_state.json"


def _load_state(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {"last_market_date": None, "pushed_keys": {}, "last_push_at": None}
    try:
        with path.open("r", encoding="utf-8") as fh:
            data = json.load(fh)
        if isinstance(data, dict):
            data.setdefault("last_market_date", None)
            data.setdefault("pushed_keys", {})
            data.setdefault("last_push_at", None)
            return data
    except Exception:
        pass
    return {"last_market_date": None, "pushed_keys": {}, "last_push_at": None}


def _save_state(path: Path, state: dict[str, Any]) -> None:
    # Keep only the latest 300 pushed keys to bound file size
    pushed = state.get("pushed_keys")
    if isinstance(pushed, dict) and len(pushed) > 300:
        sorted_items = sorted(pushed.items(), key=lambda kv: str(kv[1]), reverse=True)[:300]
        state["pushed_keys"] = dict(sorted_items)

    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    with tmp.open("w", encoding="utf-8") as fh:
        json.dump(state, fh, ensure_ascii=False, indent=2)
        fh.write("\n")
    os.replace(tmp, path)


def _format_signal_line(item: dict[str, Any], sig: dict[str, Any]) -> str:
    icon = "🟢 買進" if sig["side"] == "buy" else "🔴 賣出"
    return (
        f"{icon} [{sig['rule']} {sig['name']}] {item['symbol']} ({item['name']}) "
        f"| 收盤 ${sig['price']:.2f} | MA{item['ma_period']} ${sig['ma_value']:.2f} "
        f"| 乖離 {sig['bias_pct']:+.2f}% | 日期 {sig['date']}"
    )


def build_webhook_payload(webhook_type: str, report: dict[str, Any], new_alerts: list[dict[str, Any]]) -> dict[str, Any]:
    market_date = report.get("market_date") or "N/A"
    noise_label = NOISE_PRESETS.get(report.get("noise_mode", "standard"), {}).get("label", "標準降噪")
    lines = [
        f"📈 StockTracker 盤後葛蘭碧掃描（交易日：{market_date}｜{noise_label}）",
        f"本次新觸發訊號：{len(new_alerts)} 筆｜Warmup 資料累積中：{len(report.get('warmup', []))} 檔",
        "",
    ]
    for alert in new_alerts:
        lines.append(_format_signal_line(alert["holding"], alert["signal"]))
        lines.append(f"   ↳ {alert['signal']['reason']}")

    if report.get("notify_on_warmup") and report.get("warmup"):
        lines.append("")
        lines.append("⏳ 資料累積中（Warmup）：")
        for w in report["warmup"]:
            lines.append(
                f"   - {w['symbol']}：{w['bars_available']}/{w['bars_required']} 交易日（{w['warmup_progress_pct']:.1f}%）"
            )

    text_body = "\n".join(lines).strip()

    if webhook_type == "discord":
        embeds = []
        for alert in new_alerts[:10]:
            sig = alert["signal"]
            h = alert["holding"]
            embeds.append({
                "title": f"{sig['rule']} {sig['name']} — {h['symbol']} ({h['name']})",
                "description": sig["reason"],
                "color": 0x10B981 if sig["side"] == "buy" else 0xEF4444,
                "fields": [
                    {"name": "收盤價", "value": f"${sig['price']:.2f}", "inline": True},
                    {"name": f"MA{h['ma_period']}", "value": f"${sig['ma_value']:.2f}", "inline": True},
                    {"name": "乖離率", "value": f"{sig['bias_pct']:+.2f}%", "inline": True},
                ],
                "footer": {"text": f"交易日 {sig['date']} • {noise_label}"},
            })
        return {"content": text_body[:1900], "embeds": embeds}

    if webhook_type == "slack":
        return {"text": text_body}

    if webhook_type == "telegram":
        return {"text": text_body, "parse_mode": "HTML"}

    # Generic structured JSON webhook
    return {
        "event": "granville_post_market_scan",
        "generated_at": report.get("scanned_at"),
        "market_date": market_date,
        "noise_mode": report.get("noise_mode"),
        "summary_text": text_body,
        "alerts": [
            {
                "symbol": a["holding"]["symbol"],
                "name": a["holding"]["name"],
                "category": a["holding"]["category"],
                "ma_period": a["holding"]["ma_period"],
                "signal": a["signal"],
            }
            for a in new_alerts
        ],
        "warmup": report.get("warmup", []),
    }


def send_webhook(url: str, webhook_type: str, payload: dict[str, Any], timeout: float = 15.0) -> tuple[bool, str]:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        headers={
            "Content-Type": "application/json; charset=utf-8",
            "User-Agent": "StockTracker-GranvilleScanner/1.0",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            status = resp.getcode()
            return (200 <= status < 300), f"HTTP {status}"
    except urllib.error.HTTPError as exc:
        return False, f"HTTP {exc.code}: {exc.reason}"
    except Exception as exc:
        return False, str(exc)


def run_scan(
    portfolio_path: Path = DEFAULT_PORTFOLIO_PATH,
    state_path: Path = DEFAULT_STATE_PATH,
    client: YFMCPClient | None = None,
    symbols_filter: list[str] | None = None,
    webhook_url_override: str | None = None,
    dry_run: bool = False,
    force: bool = False,
) -> dict[str, Any]:
    """Run full Granville scan over portfolio.json and handle deduplicated webhook delivery."""
    store = PortfolioStore(portfolio_path)
    portfolio = store.load()
    granville_cfg = portfolio["granville"]
    notif_cfg = portfolio["notifications"]

    holdings = [h for h in portfolio["holdings"] if h.get("enabled", True)]
    if symbols_filter:
        wanted = {normalize_symbol(s) for s in symbols_filter if normalize_symbol(s)}
        holdings = [h for h in holdings if h["symbol"] in wanted]

    own_client = client is None
    mcp = client or YFMCPClient(cache_ttl_seconds=60)

    scanned_items: list[dict[str, Any]] = []
    triggered_today: list[dict[str, Any]] = []
    recent_5d: list[dict[str, Any]] = []
    warmup_list: list[dict[str, Any]] = []
    error_list: list[dict[str, Any]] = []
    bar_dates: list[str] = []

    try:
        for h in holdings:
            sym = h["symbol"]
            ma_period = int(h.get("ma_period", 50))
            bundle = mcp.get_stock_bundle(sym, period="2y", include_targets=False, force_refresh=True)
            bars = bundle.get("bars") or []

            # Distinguish network errors vs newly-listed/no-data warmup
            if not bars and bundle.get("history_error"):
                err_code = bundle.get("history_error_code") or "API_ERROR"
                if err_code == "NO_DATA":
                    preset = NOISE_PRESETS.get(granville_cfg["noise_mode"], NOISE_PRESETS["standard"])
                    req_bars = ma_period + int(preset["slope_lookback"]) + 2
                    warmup_entry = {
                        "symbol": sym,
                        "name": h["name"],
                        "category": h["category"],
                        "ma_period": ma_period,
                        "bars_available": 0,
                        "bars_required": req_bars,
                        "warmup_remaining": req_bars,
                        "warmup_progress_pct": 0.0,
                        "message": f"尚未取得足量日線資料（0/{req_bars} 交易日，可能為新上市或資料累積中）",
                    }
                    warmup_list.append(warmup_entry)
                    scanned_items.append({
                        "symbol": sym,
                        "name": h["name"],
                        "category": h["category"],
                        "ma_period": ma_period,
                        "status": "warmup",
                        "warmup": warmup_entry,
                    })
                else:
                    err_entry = {
                        "symbol": sym,
                        "name": h["name"],
                        "error_code": err_code,
                        "error": bundle["history_error"],
                    }
                    error_list.append(err_entry)
                    scanned_items.append({
                        "symbol": sym,
                        "name": h["name"],
                        "category": h["category"],
                        "ma_period": ma_period,
                        "status": "error",
                        "error": bundle["history_error"],
                    })
                continue

            analysis = build_stock_analysis(
                bundle=bundle,
                ma_period=ma_period,
                granville_cfg=granville_cfg,
                display_period="2y",
            )
            g = analysis["granville"]
            q = analysis["quote"]
            ind = analysis["latest_indicators"]

            if q.get("last_bar_date"):
                bar_dates.append(str(q["last_bar_date"]))

            item_summary = {
                "symbol": sym,
                "name": h["name"] if h["name"] != sym else q["name"],
                "category": h["category"],
                "ma_period": ma_period,
                "status": g["status"],
                "last_bar_date": q.get("last_bar_date"),
                "price": q.get("price"),
                "change_pct": q.get("change_pct"),
                "ref_ma": ind.get("ref_ma"),
                "bias_pct": ind.get("bias_pct"),
                "rsi14": ind.get("rsi14"),
                "bars_available": g["bars_available"],
                "bars_required": g["bars_required"],
                "warmup_progress_pct": g["warmup_progress_pct"],
                "today_signals": g["today_signals"],
                "recent_signals_5d": g["recent_signals_5d"],
                "latest_signal": g["latest_signal"],
                "backtest": g["backtest"],
            }
            scanned_items.append(item_summary)

            if g["status"] == "warmup":
                warmup_list.append({
                    "symbol": sym,
                    "name": item_summary["name"],
                    "category": h["category"],
                    "ma_period": ma_period,
                    "bars_available": g["bars_available"],
                    "bars_required": g["bars_required"],
                    "warmup_remaining": g["warmup_remaining"],
                    "warmup_progress_pct": g["warmup_progress_pct"],
                    "message": g["warmup_message"],
                })
            else:
                for sig in g["today_signals"]:
                    triggered_today.append({"holding": item_summary, "signal": sig})
                for sig in g["recent_signals_5d"]:
                    recent_5d.append({"holding": item_summary, "signal": sig})
    finally:
        if own_client:
            mcp.close()

    market_date = max(bar_dates) if bar_dates else None
    state = _load_state(state_path)
    dedupe_enabled = bool(notif_cfg.get("dedupe_market_closed", True))
    pushed_keys: dict[str, Any] = state.get("pushed_keys") if isinstance(state.get("pushed_keys"), dict) else {}

    # Market-closed / duplicate protection
    market_closed_or_duplicate = (
        dedupe_enabled
        and not force
        and market_date is not None
        and state.get("last_market_date") == market_date
    )

    new_alerts: list[dict[str, Any]] = []
    skipped_duplicates: list[dict[str, Any]] = []
    for entry in triggered_today:
        sig = entry["signal"]
        sym = entry["holding"]["symbol"]
        key = f"{sym}:{sig['date']}:{sig['rule']}"
        if not force and dedupe_enabled and key in pushed_keys:
            skipped_duplicates.append(entry)
        else:
            new_alerts.append(entry)

    webhook_url = (
        (webhook_url_override or "").strip()
        or os.environ.get("STOCKTRACKER_WEBHOOK_URL", "").strip()
        or str(notif_cfg.get("webhook_url") or "").strip()
    )
    webhook_type = str(notif_cfg.get("webhook_type") or "generic").strip().lower()
    notify_on_warmup = bool(notif_cfg.get("notify_on_warmup", False))

    report: dict[str, Any] = {
        "scanned_at": datetime.now(timezone.utc).isoformat(),
        "market_date": market_date,
        "previous_market_date": state.get("last_market_date"),
        "noise_mode": granville_cfg["noise_mode"],
        "enabled_rules": granville_cfg["enabled_rules"],
        "filters": granville_cfg.get("filters", {}),
        "total_scanned": len(holdings),
        "ready_count": sum(1 for x in scanned_items if x["status"] == "ready"),
        "warmup_count": len(warmup_list),
        "error_count": len(error_list),
        "today_signal_count": len(triggered_today),
        "new_alert_count": len(new_alerts),
        "market_closed_or_duplicate": market_closed_or_duplicate,
        "notify_on_warmup": notify_on_warmup,
        "items": scanned_items,
        "today_signals": triggered_today,
        "new_alerts": new_alerts,
        "skipped_duplicates": skipped_duplicates,
        "recent_signals_5d": recent_5d,
        "warmup": warmup_list,
        "errors": error_list,
        "notification": {
            "configured": bool(webhook_url),
            "webhook_type": webhook_type,
            "attempted": False,
            "sent": False,
            "skipped_reason": None,
            "status": None,
        },
    }

    should_notify = bool(new_alerts) or (notify_on_warmup and bool(warmup_list))

    if market_closed_or_duplicate:
        report["notification"]["skipped_reason"] = (
            f"休市或最新交易日（{market_date}）已完成掃描推播，略過重複推播。"
        )
    elif not should_notify:
        report["notification"]["skipped_reason"] = "今日無新觸發的葛蘭碧買賣訊號。"
    elif not webhook_url:
        report["notification"]["skipped_reason"] = (
            "未設定 Webhook URL（可在 portfolio.json 或環境變數 STOCKTRACKER_WEBHOOK_URL 設定）。"
        )
    elif dry_run:
        report["notification"]["skipped_reason"] = "dry-run 模式：僅預覽推播內容，未實際發送。"
        report["notification"]["preview_payload"] = build_webhook_payload(webhook_type, report, new_alerts)
    else:
        payload = build_webhook_payload(webhook_type, report, new_alerts)
        report["notification"]["attempted"] = True
        ok, status_msg = send_webhook(webhook_url, webhook_type, payload)
        report["notification"]["sent"] = ok
        report["notification"]["status"] = status_msg

    # Persist scanner state when not dry_run and we observed a valid market date
    if not dry_run and market_date is not None:
        now_iso = datetime.now(timezone.utc).isoformat()
        state["last_market_date"] = market_date
        if report["notification"]["sent"] or not webhook_url:
            for entry in new_alerts:
                sig = entry["signal"]
                sym = entry["holding"]["symbol"]
                pushed_keys[f"{sym}:{sig['date']}:{sig['rule']}"] = now_iso
            state["pushed_keys"] = pushed_keys
            if report["notification"]["sent"]:
                state["last_push_at"] = now_iso
        _save_state(state_path, state)

    return report


def format_console_report(report: dict[str, Any]) -> str:
    noise_label = NOISE_PRESETS.get(report["noise_mode"], {}).get("label", report["noise_mode"])
    enabled_list = [k for k, v in report["enabled_rules"].items() if v]
    disabled_list = [k for k, v in report["enabled_rules"].items() if not v]

    lines: list[str] = []
    lines.append("=" * 78)
    lines.append("  StockTracker 每日盤後葛蘭碧八大法則掃描報告")
    lines.append("=" * 78)
    lines.append(f"  掃描時間 (UTC) : {report['scanned_at']}")
    lines.append(f"  最新交易日     : {report['market_date'] or '無法取得'}")
    lines.append(f"  降噪模式       : {noise_label} ({report['noise_mode']})")
    lines.append(f"  開啟規則       : {', '.join(enabled_list)}  |  關閉: {', '.join(disabled_list) or '無'}")
    active_filters = [
        GRANVILLE_FILTER_META[k]["name"]
        for k, v in (report.get("filters") or {}).items()
        if v and k in GRANVILLE_FILTER_META
    ]
    lines.append(f"  強化濾網       : {', '.join(active_filters) if active_filters else '無（純經典葛蘭碧）'}")
    lines.append(
        f"  標的統計       : 共 {report['total_scanned']} 檔 "
        f"(就緒 {report['ready_count']} / Warmup {report['warmup_count']} / 錯誤 {report['error_count']})"
    )
    lines.append("-" * 78)

    if report["market_closed_or_duplicate"]:
        lines.append(f"  [防重複推播] {report['notification']['skipped_reason']}")
        lines.append("-" * 78)

    # Today's signals
    lines.append(f"\n▶ 最新交易日觸發訊號 ({report['today_signal_count']} 筆)")
    if report["today_signals"]:
        for entry in report["today_signals"]:
            lines.append("  " + _format_signal_line(entry["holding"], entry["signal"]))
            lines.append(f"      原因：{entry['signal']['reason']}")
    else:
        lines.append("  （無當日新觸發訊號）")

    # Recent 5 trading days signals
    lines.append(f"\n▶ 近 5 個交易日訊號 ({len(report['recent_signals_5d'])} 筆)")
    if report["recent_signals_5d"]:
        for entry in sorted(report["recent_signals_5d"], key=lambda e: e["signal"]["date"], reverse=True):
            lines.append("  " + _format_signal_line(entry["holding"], entry["signal"]))
    else:
        lines.append("  （近 5 日無訊號）")

    # Warmup holdings
    if report["warmup"]:
        lines.append(f"\n▶ 新股 / 資料累積中 Warmup ({len(report['warmup'])} 檔)")
        for w in report["warmup"]:
            bar_filled = int(round(w["warmup_progress_pct"] / 10))
            bar = "█" * bar_filled + "░" * (10 - bar_filled)
            lines.append(
                f"  - {w['symbol']:<6} (MA{w['ma_period']}) [{bar}] "
                f"{w['bars_available']:>3}/{w['bars_required']:<3} 交易日 ({w['warmup_progress_pct']:5.1f}%) — {w['message']}"
            )

    # Full table of ready holdings
    ready_items = [x for x in report["items"] if x["status"] == "ready"]
    if ready_items:
        lines.append("\n▶ 投資組合即時技術總覽")
        lines.append(
            f"  {'代號':<6} {'分類':<15} {'收盤價':>9} {'漲跌%':>8} {'基準MA':>9} {'乖離%':>8} {'RSI14':>6} {'最新訊號'}"
        )
        lines.append("  " + "-" * 74)
        for x in ready_items:
            cat_label = CATEGORY_LABELS.get(x["category"], x["category"])
            price_s = f"${x['price']:.2f}" if x.get("price") is not None else "N/A"
            chg_s = f"{x['change_pct']:+.2f}%" if x.get("change_pct") is not None else "N/A"
            ma_s = f"${x['ref_ma']:.2f}" if x.get("ref_ma") is not None else "N/A"
            bias_s = f"{x['bias_pct']:+.2f}%" if x.get("bias_pct") is not None else "N/A"
            rsi_s = f"{x['rsi14']:.1f}" if x.get("rsi14") is not None else "N/A"
            latest = x.get("latest_signal")
            sig_s = f"{latest['rule']} ({latest['date']})" if latest else "-"
            lines.append(
                f"  {x['symbol']:<6} {cat_label:<15} {price_s:>9} {chg_s:>8} {ma_s:>9} {bias_s:>8} {rsi_s:>6}  {sig_s}"
            )

    if report["errors"]:
        lines.append(f"\n▶ 抓取異常 ({len(report['errors'])} 檔)")
        for e in report["errors"]:
            lines.append(f"  ! {e['symbol']}: [{e['error_code']}] {e['error']}")

    notif = report["notification"]
    lines.append("\n▶ Webhook 通知狀態")
    if notif["sent"]:
        lines.append(f"  ✓ 已透過 {notif['webhook_type']} Webhook 發送成功（{notif['status']}）")
    elif notif["attempted"]:
        lines.append(f"  ✗ Webhook 發送失敗（{notif['status']}）")
    else:
        lines.append(f"  - 未發送：{notif['skipped_reason']}")

    lines.append("=" * 78)
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="StockTracker 每日盤後葛蘭碧八大法則掃描腳本（透過 uvx yfmcp@latest）"
    )
    parser.add_argument(
        "--portfolio",
        type=Path,
        default=DEFAULT_PORTFOLIO_PATH,
        help="portfolio.json 路徑（預設：專案目錄下 portfolio.json）",
    )
    parser.add_argument(
        "--state",
        type=Path,
        default=DEFAULT_STATE_PATH,
        help="休市防重複推播狀態檔路徑（預設：.scanner_state.json）",
    )
    parser.add_argument(
        "--symbols",
        type=str,
        default="",
        help="僅掃描指定代號，逗號分隔（例如 NVDA,VOO,ANT）",
    )
    parser.add_argument(
        "--webhook",
        type=str,
        default="",
        help="覆寫 Webhook URL（預設讀取環境變數 STOCKTRACKER_WEBHOOK_URL 或 portfolio.json）",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="乾跑模式：不發送 Webhook、不寫入狀態檔",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="忽略休市與重複推播檢查，強制執行推播判斷",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="以 JSON 格式輸出掃描結果",
    )
    parser.add_argument(
        "--report",
        type=Path,
        default=None,
        help="將報告額外寫入指定檔案路徑",
    )

    args = parser.parse_args(argv)
    symbols = [s.strip() for s in args.symbols.split(",") if s.strip()] if args.symbols else None

    report = run_scan(
        portfolio_path=args.portfolio,
        state_path=args.state,
        symbols_filter=symbols,
        webhook_url_override=args.webhook or None,
        dry_run=args.dry_run,
        force=args.force,
    )

    output = json.dumps(report, ensure_ascii=False, indent=2) if args.json else format_console_report(report)
    print(output)

    if args.report is not None:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(output + "\n", encoding="utf-8")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
