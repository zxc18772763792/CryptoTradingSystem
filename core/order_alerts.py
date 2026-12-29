"""Per-submission Feishu outbox shared by the web and mirror processes.

Only display fields cross this boundary. No exchange calls, raw responses or
credentials. The sender retries notices, never orders.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timezone, timedelta
from pathlib import Path

from loguru import logger

_DB = Path(__file__).resolve().parents[1] / "data" / "order_alerts.sqlite3"
_writer = ThreadPoolExecutor(max_workers=1, thread_name_prefix="order-alerts")
_SHANGHAI = timezone(timedelta(hours=8))


def _connect(path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path, timeout=5)
    db.execute("""CREATE TABLE IF NOT EXISTS alerts (
        key TEXT PRIMARY KEY, title TEXT, message TEXT, due REAL, attempts INTEGER DEFAULT 0, sent REAL)""")
    db.execute("CREATE INDEX IF NOT EXISTS due_alerts ON alerts(due) WHERE sent IS NULL")
    return db


def _persist(path, key, title, message, due, enrich):
    try:
        with closing(_connect(path)) as db, db:
            db.execute("""INSERT INTO alerts(key,title,message,due) VALUES(?,?,?,?)
                ON CONFLICT(key) DO UPDATE SET title=excluded.title, message=excluded.message, due=excluded.due
                WHERE ? AND sent IS NULL AND attempts=0""", (key, title, message, due, enrich))
    except Exception as exc:
        logger.error("Could not persist Feishu order alert {}: {}", key[:10], type(exc).__name__)


def enqueue(*, mode, exchange, account, symbol, order_id, title, message, kind="order", enrich=False, delay=0):
    # A single writer preserves created -> AI execution ordering without waiting on
    # disk or HTTP in the exchange timeout / protective stop path.
    try:
        # Binance normalizes responses to BASE/USDT:USDT while strategies use BASE/USDT.
        pair = str(symbol).upper()
        if str(exchange).lower() == "binance" and pair.endswith("/USDT:USDT"):
            pair = pair.removesuffix(":USDT")
        identity = [kind, mode, str(exchange).lower(), account or "main", pair, str(order_id)]
        key = hashlib.sha256(json.dumps(identity).encode()).hexdigest()
        stamp = datetime.now(_SHANGHAI).strftime("%Y-%m-%d %H:%M:%S")
        return _writer.submit(_persist, _DB, key, title, f"{message}\n北京时间: {stamp}", time.time() + delay, enrich)
    except Exception as exc:
        logger.error("Could not queue Feishu order alert: {}", type(exc).__name__)


def order_notice(*, mode, exchange, account, symbol, order_id, side, order_type, amount, status,
                 strategy=None, price=None, filled=None, reduce_only=False, trigger=None, kind="order"):
    label = {"live": "实盘", "paper": "模拟盘", "demo": "测试网"}.get(mode, mode)
    direction = {"buy": "买入", "sell": "卖出"}.get(side, side)
    state = {"queued": "条件单已登记（尚未报单）", "unknown": "回报未知，需核对",
             "rejected": "已拒绝", "open": "已报单", "closed": "已结束", "filled": "已成交"}.get(status, status)
    if status == "closed" and filled and float(filled) >= float(amount) > 0:
        state = "已成交"
    lines = [f"交易所/账户: {exchange}/{account}", f"来源: {strategy or '手动'}",
             f"委托: {direction} {order_type} × {amount}" + (" · 只减仓" if reduce_only else ""),
             f"状态: {state}"]
    if price:
        lines.append(f"订单价格: {price}")
    if trigger:
        lines.append(f"触发价: {trigger}")
    if filled is not None:
        lines.append(f"已成交数量: {filled}")
    lines.append(f"订单/请求ID: {order_id}")
    return enqueue(mode=mode, exchange=exchange, account=account, symbol=symbol, order_id=order_id, kind=kind,
                   title=f"{label}下单 · {symbol} · {direction} · {state}", message="\n".join(lines),
                   delay=2 if strategy == "AI_AutonomousAgent" else 0)


def _claim(path, now):
    with closing(_connect(path)) as db, db:
        # Web and the independent ledger daemon may both be alive. Atomically lease a
        # single notice; a crashed sender leaves no permanent in-progress state.
        return db.execute("""UPDATE alerts SET due=?, attempts=attempts+1 WHERE rowid=(
                            SELECT rowid FROM alerts WHERE sent IS NULL AND due<=? ORDER BY due,rowid LIMIT 1)
                            RETURNING key,title,message,attempts-1""", (now + 60, now)).fetchone()


def _finish(path, key, attempts, success, now):
    with closing(_connect(path)) as db, db:
        if success:
            # Retain only a deduplication key after successful delivery.
            db.execute("UPDATE alerts SET sent=?, title=NULL, message=NULL WHERE key=?", (now, key))
            db.execute("DELETE FROM alerts WHERE sent<?", (now-7*86400,))
        else:
            db.execute("UPDATE alerts SET due=? WHERE key=?", (now + min(300, 2 ** min(attempts+1, 9)), key))


async def deliver_one(send, path: Path) -> bool:
    row = await asyncio.to_thread(_claim, path, time.time())
    if not row:
        return False
    key, title, message, attempts = row
    try:
        result = await asyncio.wait_for(send(title=title, message=message, channels=["feishu"]), timeout=40)
        success = bool((result or {}).get("feishu"))
    except Exception:
        success = False
    if not success:
        logger.warning("Feishu order alert {} failed, retrying (attempt {})", key[:10], attempts+1)
    await asyncio.to_thread(_finish, path, key, attempts, success, time.time())
    return True


async def worker(stop_event: asyncio.Event) -> None:
    from core.notifications import notification_manager

    if not notification_manager.channel_status().get("feishu"):
        logger.warning("Feishu is not configured; order alerts will remain queued")
        await stop_event.wait()
        return
    while not stop_event.is_set():
        sent = _DB.exists() and await deliver_one(notification_manager.send_message, _DB)
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=0.25 if sent else 1.0)
        except asyncio.TimeoutError:
            pass
