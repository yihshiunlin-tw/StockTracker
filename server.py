#!/usr/bin/env python3
"""Local HTTP server for StockTracker Web App (zero third-party dependencies).

Run with:
    python3 server.py --open
"""

from __future__ import annotations

import argparse
import json
import mimetypes
import signal
import sys
import threading
import webbrowser
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

from granville_scanner import DEFAULT_STATE_PATH, format_console_report, run_scan
from stocktracker_core import (
    ALL_FILTERS,
    ALL_RULES,
    CATEGORY_LABELS,
    DEFAULT_PORTFOLIO_PATH,
    GRANVILLE_FILTER_META,
    GRANVILLE_RULE_META,
    NOISE_PRESETS,
    PortfolioStore,
    YFMCPClient,
    YFMCPError,
    build_stock_analysis,
    normalize_symbol,
)

BASE_DIR = Path(__file__).resolve().parent
WEB_DIR = BASE_DIR / "web"


class StockTrackerContext:
    """Shared application context for HTTP handler threads."""

    def __init__(self, portfolio_path: Path = DEFAULT_PORTFOLIO_PATH) -> None:
        self.store = PortfolioStore(portfolio_path)
        self.mcp = YFMCPClient(cache_ttl_seconds=180)
        self._summary_lock = threading.RLock()
        self._summary_cache: dict[str, dict[str, Any]] = {}

    def record_summary(self, analysis: dict[str, Any]) -> dict[str, Any]:
        q = analysis["quote"]
        g = analysis["granville"]
        ind = analysis["latest_indicators"]
        latest = g.get("latest_signal")
        today_sigs = g.get("today_signals") or []
        summary = {
            "symbol": analysis["symbol"],
            "name": q.get("short_name") or q.get("name") or analysis["symbol"],
            "price": q.get("price"),
            "change": q.get("change"),
            "change_pct": q.get("change_pct"),
            "last_bar_date": q.get("last_bar_date"),
            "ma_period": g.get("ma_period"),
            "ref_ma": ind.get("ref_ma"),
            "bias_pct": ind.get("bias_pct"),
            "rsi14": ind.get("rsi14"),
            "status": g.get("status"),
            "bars_available": g.get("bars_available"),
            "bars_required": g.get("bars_required"),
            "warmup_progress_pct": g.get("warmup_progress_pct"),
            "today_signal": today_sigs[-1] if today_sigs else None,
            "latest_signal": latest,
            "error": analysis["errors"].get("history") if not analysis["chart"]["bars"] else None,
            "fetched_at": analysis.get("fetched_at"),
        }
        with self._summary_lock:
            self._summary_cache[analysis["symbol"]] = summary
        return summary

    def get_cached_summaries(self) -> dict[str, dict[str, Any]]:
        with self._summary_lock:
            return dict(self._summary_cache)

    def analyze_symbol(
        self,
        symbol: str,
        period: str = "2y",
        ma_period_override: int | None = None,
        force_refresh: bool = False,
        include_targets: bool = True,
    ) -> dict[str, Any]:
        sym = normalize_symbol(symbol)
        if not sym:
            raise ValueError("請輸入有效的美股代號")

        portfolio = self.store.load()
        holding = next((h for h in portfolio["holdings"] if h["symbol"] == sym), None)

        bundle = self.mcp.get_stock_bundle(
            sym,
            period=period,
            include_targets=include_targets,
            force_refresh=force_refresh,
        )

        if ma_period_override is not None:
            ma_period = ma_period_override
        elif holding is not None:
            ma_period = int(holding["ma_period"])
        else:
            qtype = str((bundle.get("info") or {}).get("quoteType") or "").upper()
            ma_period = 200 if qtype == "ETF" else 50

        analysis = build_stock_analysis(
            bundle=bundle,
            ma_period=ma_period,
            granville_cfg=portfolio["granville"],
            display_period=period,
        )
        analysis["in_portfolio"] = holding is not None
        analysis["holding"] = holding
        analysis["granville_config"] = portfolio["granville"]
        self.record_summary(analysis)
        return analysis


def make_handler(ctx: StockTrackerContext) -> type[BaseHTTPRequestHandler]:
    class StockTrackerHandler(BaseHTTPRequestHandler):
        server_version = "StockTracker/1.0"

        def log_message(self, fmt: str, *args: Any) -> None:
            sys.stderr.write(f"[HTTP] {self.address_string()} - {fmt % args}\n")

        def _send_json(self, status: int, payload: Any) -> None:
            raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(raw)

        def _send_bytes(self, status: int, data: bytes, content_type: str) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            self.wfile.write(data)

        def _read_json_body(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0") or "0")
            if length <= 0:
                return {}
            if length > 2 * 1024 * 1024:
                raise ValueError("請求內容過大")
            raw = self.rfile.read(length)
            obj = json.loads(raw.decode("utf-8"))
            if not isinstance(obj, dict):
                raise ValueError("JSON 必須為物件格式")
            return obj

        def _serve_static(self, req_path: str) -> None:
            rel = "index.html" if req_path in ("/", "") else req_path.lstrip("/")
            target = (WEB_DIR / rel).resolve()
            try:
                target.relative_to(WEB_DIR.resolve())
            except ValueError:
                self._send_json(HTTPStatus.FORBIDDEN, {"error": "禁止存取路徑"})
                return

            if not target.is_file():
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "找不到檔案"})
                return

            ctype, _ = mimetypes.guess_type(str(target))
            if not ctype:
                ctype = "application/octet-stream"
            if ctype.startswith("text/") or ctype in ("application/javascript", "application/json"):
                ctype += "; charset=utf-8"
            self._send_bytes(HTTPStatus.OK, target.read_bytes(), ctype)

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            path = unquote(parsed.path)
            qs = parse_qs(parsed.query)

            try:
                if path == "/api/health":
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "portfolio_path": str(ctx.store.path),
                            "mcp": ctx.mcp.status(),
                        },
                    )
                    return

                if path == "/api/portfolio":
                    portfolio = ctx.store.load()
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "portfolio": portfolio,
                            "meta": {
                                "all_rules": list(ALL_RULES),
                                "rule_meta": GRANVILLE_RULE_META,
                                "all_filters": list(ALL_FILTERS),
                                "filter_meta": GRANVILLE_FILTER_META,
                                "noise_presets": NOISE_PRESETS,
                                "category_labels": CATEGORY_LABELS,
                            },
                            "summaries": ctx.get_cached_summaries(),
                        },
                    )
                    return

                if path == "/api/portfolio/summary":
                    cached_only = qs.get("cached_only", ["0"])[0] in ("1", "true", "yes")
                    force = qs.get("refresh", ["0"])[0] in ("1", "true", "yes")
                    portfolio = ctx.store.load()
                    if cached_only:
                        self._send_json(HTTPStatus.OK, {"summaries": ctx.get_cached_summaries()})
                        return
                    summaries: dict[str, Any] = {}
                    for h in portfolio["holdings"]:
                        sym = h["symbol"]
                        try:
                            analysis = ctx.analyze_symbol(
                                sym,
                                period="2y",
                                ma_period_override=int(h["ma_period"]),
                                force_refresh=force,
                                include_targets=False,
                            )
                            summaries[sym] = ctx.record_summary(analysis)
                        except Exception as exc:
                            summaries[sym] = {
                                "symbol": sym,
                                "name": h["name"],
                                "ma_period": h["ma_period"],
                                "status": "error",
                                "error": str(exc),
                            }
                    self._send_json(HTTPStatus.OK, {"summaries": summaries})
                    return

                if path.startswith("/api/stock/"):
                    sym = path[len("/api/stock/"):].strip("/")
                    period = qs.get("period", ["2y"])[0]
                    if period not in ("3mo", "6mo", "1y", "2y", "5y", "max"):
                        period = "2y"
                    ma_raw = qs.get("ma_period", [None])[0]
                    ma_override = None
                    if ma_raw:
                        try:
                            v = int(ma_raw)
                            if 5 <= v <= 250:
                                ma_override = v
                        except ValueError:
                            pass
                    force = qs.get("refresh", ["0"])[0] in ("1", "true", "yes")
                    analysis = ctx.analyze_symbol(
                        sym,
                        period=period,
                        ma_period_override=ma_override,
                        force_refresh=force,
                        include_targets=True,
                    )
                    self._send_json(HTTPStatus.OK, analysis)
                    return

                if path == "/api/search":
                    q = qs.get("q", [""])[0].strip()
                    results = ctx.mcp.search_tickers(q) if q else []
                    self._send_json(HTTPStatus.OK, {"query": q, "results": results})
                    return

                # Fallback to static web assets
                self._serve_static(path)

            except ValueError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
            except YFMCPError as exc:
                self._send_json(
                    HTTPStatus.BAD_GATEWAY,
                    {"error": str(exc), "error_code": exc.error_code, "details": exc.details},
                )
            except Exception as exc:
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": f"伺服器內部錯誤：{exc}"})

        def do_PUT(self) -> None:
            parsed = urlparse(self.path)
            path = unquote(parsed.path)
            try:
                if path == "/api/portfolio":
                    patch = self._read_json_body()
                    updated = ctx.store.update(patch)
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "portfolio": updated,
                            "saved_to": str(ctx.store.path),
                        },
                    )
                    return
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "找不到 API 端點"})
            except ValueError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
            except Exception as exc:
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": f"儲存失敗：{exc}"})

        def do_POST(self) -> None:
            parsed = urlparse(self.path)
            path = unquote(parsed.path)
            try:
                if path == "/api/portfolio/holdings":
                    body = self._read_json_body()
                    updated = ctx.store.upsert_holding(body)
                    self._send_json(
                        HTTPStatus.OK,
                        {"ok": True, "portfolio": updated, "saved_to": str(ctx.store.path)},
                    )
                    return

                if path == "/api/scan":
                    body = self._read_json_body()
                    dry_run = bool(body.get("dry_run", True))
                    force = bool(body.get("force", False))
                    symbols = body.get("symbols")
                    report = run_scan(
                        portfolio_path=ctx.store.path,
                        state_path=DEFAULT_STATE_PATH,
                        client=ctx.mcp,
                        symbols_filter=symbols if isinstance(symbols, list) else None,
                        dry_run=dry_run,
                        force=force,
                    )
                    # Update sidebar summary cache from scan results
                    for item in report.get("items", []):
                        with ctx._summary_lock:
                            ctx._summary_cache[item["symbol"]] = {
                                "symbol": item["symbol"],
                                "name": item.get("name", item["symbol"]),
                                "price": item.get("price"),
                                "change_pct": item.get("change_pct"),
                                "last_bar_date": item.get("last_bar_date"),
                                "ma_period": item.get("ma_period"),
                                "ref_ma": item.get("ref_ma"),
                                "bias_pct": item.get("bias_pct"),
                                "rsi14": item.get("rsi14"),
                                "status": item.get("status"),
                                "bars_available": item.get("bars_available"),
                                "bars_required": item.get("bars_required"),
                                "warmup_progress_pct": item.get("warmup_progress_pct"),
                                "today_signal": (item.get("today_signals") or [None])[-1],
                                "latest_signal": item.get("latest_signal"),
                                "error": item.get("error"),
                            }
                    report["console_text"] = format_console_report(report)
                    self._send_json(HTTPStatus.OK, report)
                    return

                self._send_json(HTTPStatus.NOT_FOUND, {"error": "找不到 API 端點"})
            except ValueError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
            except YFMCPError as exc:
                self._send_json(
                    HTTPStatus.BAD_GATEWAY,
                    {"error": str(exc), "error_code": exc.error_code},
                )
            except Exception as exc:
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": f"操作失敗：{exc}"})

        def do_DELETE(self) -> None:
            parsed = urlparse(self.path)
            path = unquote(parsed.path)
            try:
                if path.startswith("/api/portfolio/holdings/"):
                    sym = normalize_symbol(path[len("/api/portfolio/holdings/"):].strip("/"))
                    updated = ctx.store.remove_holding(sym)
                    self._send_json(
                        HTTPStatus.OK,
                        {"ok": True, "portfolio": updated, "saved_to": str(ctx.store.path)},
                    )
                    return
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "找不到 API 端點"})
            except Exception as exc:
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": f"刪除失敗：{exc}"})

    return StockTrackerHandler


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="StockTracker 本機 Web App 伺服器")
    parser.add_argument("--host", default="127.0.0.1", help="監聽主機位址（預設 127.0.0.1）")
    parser.add_argument("--port", type=int, default=8765, help="監聽連接埠（預設 8765）")
    parser.add_argument("--open", action="store_true", help="啟動後自動開啟瀏覽器")
    parser.add_argument(
        "--portfolio",
        type=Path,
        default=DEFAULT_PORTFOLIO_PATH,
        help="portfolio.json 路徑",
    )
    args = parser.parse_args(argv)

    ctx = StockTrackerContext(portfolio_path=args.portfolio)
    # Ensure portfolio.json exists on startup
    ctx.store.load()

    handler_cls = make_handler(ctx)
    port = args.port
    httpd: ThreadingHTTPServer | None = None
    for candidate in range(port, port + 20):
        try:
            httpd = ThreadingHTTPServer((args.host, candidate), handler_cls)
            port = candidate
            break
        except OSError:
            continue

    if httpd is None:
        sys.stderr.write(f"無法綁定連接埠 {args.port}..{args.port + 19}\n")
        return 1

    url = f"http://{args.host}:{port}"
    print("=" * 64)
    print(f"  StockTracker Web App 已啟動：{url}")
    print(f"  投資組合設定檔：{ctx.store.path}")
    print("  資料來源：uvx yfmcp@latest (Yahoo Finance MCP)")
    print("  按 Ctrl+C 停止伺服器")
    print("=" * 64)

    def _shutdown_handler(signum: int, frame: Any) -> None:
        print("\n正在關閉 StockTracker 伺服器與 yfmcp 子行程...")
        threading.Thread(target=httpd.shutdown, daemon=True).start()

    signal.signal(signal.SIGINT, _shutdown_handler)
    signal.signal(signal.SIGTERM, _shutdown_handler)

    if args.open:
        threading.Timer(0.6, lambda: webbrowser.open(url)).start()

    try:
        httpd.serve_forever()
    finally:
        httpd.server_close()
        ctx.mcp.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
