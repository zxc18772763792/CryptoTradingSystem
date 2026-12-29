"""Watch the local proxy that Binance, Telegram and t.me traffic goes through, and say so when it is gone.

Why: from 2026-11-22 14:18 UTC the proxy (FlClash on 127.0.0.1:7890) was down for four days while every
process kept running; the trackers recorded missed days and nobody noticed. The proxy can stop with the
machine still up (it exited after a MemoryError that time), and the processes only log refusals.

Every CHECK_SECONDS it connects to the proxy port and asks Binance's ping endpoint through it. After
ALERT_AFTER of consecutive failures it sends one Feishu message (Feishu is on PROXY_BYPASS_HOSTS, so it goes
out directly while the proxy is down), and one more when the proxy answers again. State is kept in
runtime/proxy_watch.json so a restart neither repeats nor forgets an alert.

Since 2026-11-27 it also reopens FlClash when, after ALERT_AFTER, the proxy port refuses connections and no FlClash
process is left (the 2026-11-22 case: it exited when the machine ran out of commit memory). At most one launch per
RESTART_EVERY and MAX_RESTARTS per outage; a FlClash that is still running (stopped by hand, say) is never touched.
The launch goes through explorer.exe so FlClash is not a child of the web process (whose restarts would end it).
FlClash only connects on launch when its own "自动运行" setting is on; the message says so when it is off.
PROXY_WATCH_AUTO_RESTART=0 turns this off; PROXY_WATCH_FLCLASH_EXE names another FlClash.exe.
"""
from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, Optional, Tuple
from urllib.parse import urlparse

from loguru import logger

ROOT = Path(__file__).resolve().parents[2]
STATE_PATH = ROOT / "runtime" / "proxy_watch.json"
CHECK_SECONDS = 60.0
ALERT_AFTER = timedelta(minutes=10)
PING_URL = "https://fapi.binance.com/fapi/v1/ping"
RESTART_EVERY = timedelta(minutes=15)
MAX_RESTARTS = 3
FLCLASH_EXE = r"C:\Program Files\FlClash\FlClash.exe"
FLCLASH_PREFS = Path(os.environ.get("APPDATA", "")) / "com.follow" / "clash" / "shared_preferences.json"
NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def proxy_url() -> Optional[str]:
    for name in ("HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy"):
        value = (os.environ.get(name) or "").strip()
        if value:
            return value
    try:
        from config.settings import settings

        return (getattr(settings, "HTTPS_PROXY", None) or getattr(settings, "HTTP_PROXY", None) or "").strip() or None
    except Exception:  # noqa: BLE001 - no settings: nothing to watch
        return None


def probe(url: str, timeout: float = 10.0) -> Tuple[bool, str]:
    """(ok, detail): the proxy port accepts a connection and Binance answers through it."""
    parsed = urlparse(url)
    host, port = parsed.hostname or "127.0.0.1", parsed.port or 7890
    try:
        with socket.create_connection((host, port), timeout=2.0):
            pass
    except OSError as exc:
        return False, f"代理端口 {host}:{port} 连不上（{type(exc).__name__}）"
    try:
        import requests

        session = requests.Session()
        session.trust_env = False
        resp = session.get(PING_URL, proxies={"https": url, "http": url}, timeout=timeout)
        if resp.status_code == 200:
            return True, "ok"
        return False, f"经代理访问币安返回 HTTP {resp.status_code}"
    except Exception as exc:  # noqa: BLE001 - any failure through the proxy counts
        return False, f"经代理访问币安失败（{type(exc).__name__}）"


def load_state(path: Path = STATE_PATH) -> Dict[str, Any]:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (FileNotFoundError, ValueError):
        return {}


def save_state(state: Dict[str, Any], path: Path = STATE_PATH) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, ensure_ascii=False, indent=1), encoding="utf-8")
    tmp.replace(path)


def step(state: Dict[str, Any], ok: bool, detail: str, now: datetime) -> Optional[Tuple[str, str]]:
    """Advance the state by one check; returns (title, message) when something should be sent."""
    state["checked_at"] = now.isoformat()
    if ok:
        message = None
        if state.get("alerted_at"):
            since = datetime.fromisoformat(state["down_since"])
            hours = (now - since).total_seconds() / 3600
            reopened = f"期间自动重新打开过 FlClash {len(state.get('restarts') or [])} 次。" if state.get("restarts") else ""
            message = ("代理已恢复", f"本机代理从 {since:%m-%d %H:%M} UTC 起不通，{now:%m-%d %H:%M} UTC 恢复，"
                                   f"共约 {hours:.1f} 小时。{reopened}这段时间的跟踪器记录会标为迟到或缺失，详见跟踪器页。")
        state.update(status="ok", last_ok_at=now.isoformat(), down_since=None, alerted_at=None, detail=None, restarts=[])
        return message
    if not state.get("down_since"):
        state["down_since"] = now.isoformat()
    state.update(status="down", detail=detail)
    since = datetime.fromisoformat(state["down_since"])
    if not state.get("alerted_at") and now - since >= ALERT_AFTER:
        state["alerted_at"] = now.isoformat()
        minutes = int((now - since).total_seconds() // 60)
        return ("代理不通：币安/Telegram 采集已中断",
                f"{detail}，已持续 {minutes} 分钟（自 {since:%m-%d %H:%M} UTC）。跟踪器和镜像拿不到行情和消息，"
                "停得越久补不回来的越多。请检查 FlClash 是否在运行、订阅是否可用。")
    return None


def port_refused(url: str) -> bool:
    """Nothing listens on the proxy port (FlClash gone or stopped), as opposed to a node that does not answer."""
    parsed = urlparse(url)
    try:
        with socket.create_connection((parsed.hostname or "127.0.0.1", parsed.port or 7890), timeout=2.0):
            return False
    except OSError:
        return True


def flclash_running() -> Optional[bool]:
    """Is a FlClash process alive? None when the process list cannot be read (then nothing is launched)."""
    try:
        out = subprocess.run(["tasklist", "/FI", "IMAGENAME eq FlClash.exe", "/FO", "CSV", "/NH"], capture_output=True,
                             text=True, timeout=15, creationflags=NO_WINDOW).stdout
    except (OSError, subprocess.SubprocessError):
        return None
    return "flclash.exe" in out.lower()


def flclash_auto_runs(prefs: Path = FLCLASH_PREFS) -> Optional[bool]:
    """FlClash's own "自动运行" (connect on launch) setting; None when unreadable."""
    try:
        config = json.loads(json.loads(prefs.read_text(encoding="utf-8"))["flutter.config"])
        return bool((config.get("appSettingProps") or {}).get("autoRun"))
    except (OSError, ValueError, KeyError, TypeError):
        return None


def launch_flclash(exe: str) -> None:
    # explorer.exe starts it in the desktop session outside this process's job object.
    subprocess.Popen(["explorer.exe", exe], creationflags=NO_WINDOW)


def maybe_restart(state: Dict[str, Any], url: str, now: datetime, *, running: Callable[[], Optional[bool]] = flclash_running,
                  refused: Callable[[str], bool] = port_refused, launch: Callable[[str], None] = launch_flclash,
                  auto_runs: Callable[[], Optional[bool]] = flclash_auto_runs) -> Optional[Tuple[str, str]]:
    """Reopen FlClash when the proxy has been down for ALERT_AFTER, its port refuses and no FlClash is running.
    Returns the message to send when it launched (or gave up launching)."""
    if os.environ.get("PROXY_WATCH_AUTO_RESTART", "1").strip().lower() in ("0", "false", "no", "off"):
        return None
    since = state.get("down_since")
    if state.get("status") != "down" or not since or now - datetime.fromisoformat(since) < ALERT_AFTER:
        return None
    attempts = list(state.get("restarts") or [])
    if attempts and now - datetime.fromisoformat(attempts[-1]) < RESTART_EVERY:
        return None
    if len(attempts) >= MAX_RESTARTS:
        return None
    if not refused(url) or running() is not False:
        return None  # a node problem (port answers), or FlClash still open (maybe stopped by hand): leave it
    exe = os.environ.get("PROXY_WATCH_FLCLASH_EXE") or FLCLASH_EXE
    if not Path(exe).exists():
        state["restarts"] = attempts + [now.isoformat()] * (MAX_RESTARTS - len(attempts))
        return ("代理不通且找不到 FlClash", f"找不到 {exe}，没法自动重新打开，请手动启动代理。")
    try:
        launch(exe)
    except OSError as exc:
        state["restarts"] = attempts + [now.isoformat()]
        return ("自动重新打开 FlClash 失败", f"{type(exc).__name__}: {exc}。请手动启动代理。")
    state["restarts"] = attempts + [now.isoformat()]
    hint = ("它设置了启动后自动运行，应会自己连上；" if auto_runs() else
            "但它的「自动运行」没开，打开后不会自己连接：请在 FlClash 点开始，或在设置里打开「自动运行」；")
    return (f"已自动重新打开 FlClash（第 {len(state['restarts'])} 次）",
            f"代理端口自 {datetime.fromisoformat(since):%m-%d %H:%M} UTC 起连不上，FlClash 进程已不在。{hint}"
            "代理恢复后会另发一条消息。")


async def _send(title: str, message: str) -> None:
    from core.notifications import notification_manager

    result = await notification_manager.send_message(title, message)
    logger.warning(f"proxy watch: {title} ({result})")


async def worker(stop_event: asyncio.Event, heartbeat: Optional[Callable[[bool], None]] = None,
                 send: Callable[[str, str], Awaitable[None]] = _send, path: Path = STATE_PATH,
                 check_seconds: float = CHECK_SECONDS,
                 restart: Callable[[Dict[str, Any], str, datetime], Optional[Tuple[str, str]]] = maybe_restart) -> None:
    url = proxy_url()
    if not url:
        logger.info("proxy watch: no HTTP(S)_PROXY configured; nothing to watch")
        await stop_event.wait()
        return
    state = load_state(path)
    while not stop_event.is_set():
        started = time.monotonic()
        ok, detail = await asyncio.to_thread(probe, url)
        now = now_utc()
        messages = [step(state, ok, detail, now)]
        if not ok:
            messages.append(await asyncio.to_thread(restart, state, url, now))
        save_state(state, path)
        for message in filter(None, messages):
            try:
                await send(*message)
            except Exception as exc:  # noqa: BLE001 - the next state change tries again
                logger.warning(f"proxy watch: sending failed: {type(exc).__name__}: {exc}")
        if heartbeat:
            heartbeat(ok)
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=max(5.0, check_seconds - (time.monotonic() - started)))
        except asyncio.TimeoutError:
            pass
