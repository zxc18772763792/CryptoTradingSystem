import pytest
from core.research import xs_reversal_tracker as xs

DAY = xs.DAY * 20000


def market(endpoint, **params):
    symbols = [f"C{i}USDT" for i in range(30)]
    if endpoint == "exchangeInfo":
        return {"symbols": [dict(symbol=s, status="TRADING", contractType="PERPETUAL",
                                 quoteAsset="USDT") for s in symbols]}
    if endpoint == "ticker/24hr":
        return [dict(symbol=s, quoteVolume=100+i) for i, s in enumerate(symbols)]
    i = symbols.index(params["symbol"])
    if endpoint == "fundingRate":
        return [{"fundingTime": params["endTime"], "fundingRate": 0.001 if i < 3 else 0}]
    assert endpoint == "klines"
    if params["limit"] == 1:
        return [[params["startTime"], 0, 0, 0, 100]]
    end = params["endTime"]+1
    return [[end-j*xs.HOUR, 0, 0, 0, 100 if j > 1 else 85+i] for j in range(200, 0, -1)]


def test_daily_cycle(tmp_path):
    path = tmp_path/"books.json"
    xs.update(market, DAY, path)
    xs.update(market, DAY+xs.HOUR, path)
    book = xs.read(path)["books"][str(DAY)]
    assert set(book["longs"]) == {"C0USDT", "C1USDT", "C2USDT"}
    assert set(book["shorts"]) == {"C27USDT", "C28USDT", "C29USDT"}
    xs.update(market, DAY+xs.DAY+300000, path)
    result = xs.summary(path)
    assert result["samples"] == 1
    expected = sum(100/(85+i)-100/(112+i)-0.001 for i in range(3))/6-0.0015
    assert result["mean_net"] == pytest.approx(expected)


def test_late_and_missing(tmp_path):
    path = tmp_path/"books.json"
    xs.update(market, DAY+xs.HOUR, path)
    book = xs.read(path)["books"][str(DAY)]
    assert book["late"]
    xs.settle(lambda *a, **kw: [], book)
    assert book["status"] == "open"
    xs.update(market, DAY+xs.DAY+300000, path)
    assert xs.summary(path)["samples"] == 0
    assert xs.form(market, ["C0USDT"], DAY, DAY) is None
