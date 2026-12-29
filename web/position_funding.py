"""Supervised read-only funding collectors. Never block a page request or a trading cycle."""
import asyncio
import json
import logging
import os
import time

from core.live_mirror import accounts, funding_view as view
from core.live_mirror.engine import DATA
from core.live_mirror.venue import PublicMarket
from core.research.funding_forward import capture

log = logging.getLogger(__name__)


def _positions(account):
    binding = f"{account['key']}:{account['env']}"
    result = []
    for mirror in account["mirrors"]:
        path = DATA / mirror["name"] / "live/state.json"
        if not path.exists():
            continue
        state = json.loads(path.read_text(encoding="utf8"))
        if state.get("account_binding") == binding:
            result.extend(view.targets(state.get("legs", {}).values()))
    return result


def _fetch_income(account, params):
    prefix = account.get("env")
    key = accounts.env_value(f"{prefix}_API_KEY") if prefix else ""
    secret = accounts.env_value(f"{prefix}_API_SECRET") if prefix else ""
    if not key or not secret:
        raise ValueError("credentials unavailable")
    # Dedicated client: no contention with the trading venue or balance reader.
    client = accounts._exchange(key, secret)
    return client.fapiPrivateGetIncome(params)


async def collect_income():
    from web.api import trading
    for account in accounts.accounts():
        try:
            binding = f"{account['key']}:{account['env']}"
            positions = await asyncio.to_thread(_positions, account)
            await view.refresh(binding, positions, lambda params: asyncio.to_thread(_fetch_income, account, params),
                               int(time.time()*1000))
        except Exception as exc:
            log.warning("Funding income refresh unavailable (%s)", type(exc).__name__)

    if trading._binance_has_credentials():
        async def trades(symbol):
            return await trading._binance_signed_request("GET", "/fapi/v1/userTrades", host="fapi",
                                                         params={"symbol": symbol, "limit": 1000}, timeout_sec=8.0)
        try:
            await view.resolve_unknown(trades)
        except Exception as exc:
            log.warning("Manual position funding attribution unavailable (%s)", type(exc).__name__)
        main = view.main_targets()
        async def fetch(params):
            return await trading._binance_signed_request("GET", "/fapi/v1/income", host="fapi",
                                                         params=params, timeout_sec=8.0)
        await view.refresh(view.MAIN, main, fetch, int(time.time()*1000))


async def worker(stop_event, *, public):
    market = None
    while not stop_event.is_set():
        try:
            if os.environ.get(accounts.DISABLE_ENV) != "1":
                if public:
                    market = market or await asyncio.to_thread(PublicMarket)
                    await asyncio.to_thread(capture, market)
                else:
                    await collect_income()
        except Exception as exc:
            log.warning("Position funding refresh failed (%s)", type(exc).__name__)
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=30 if public else 15)
        except asyncio.TimeoutError:
            pass
