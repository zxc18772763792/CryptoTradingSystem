import asyncio

import numpy as np
import pandas as pd
import pytest

import web.api.backtest as backtest_api
from web.api.backtest import (
    _apply_protective_position_rules,
    _build_positions,
    _extract_trade_points,
    _trade_stats,
)


def _trend_df(rows: int = 80, start: float = 100.0, end: float = 60.0, freq: str = "1h") -> pd.DataFrame:
    index = pd.date_range("2024-01-01", periods=rows, freq=freq)
    close = pd.Series(np.linspace(start, end, rows), index=index)
    return pd.DataFrame(
        {
            "open": close.shift(1).fillna(close.iloc[0]),
            "high": close * 1.01,
            "low": close * 0.99,
            "close": close,
            "volume": np.linspace(100, 200, rows),
        },
        index=index,
    )


def _wave_df(rows: int = 120, freq: str = "1h") -> pd.DataFrame:
    index = pd.date_range("2024-01-01", periods=rows, freq=freq)
    close = pd.Series(100 + np.sin(np.linspace(0, 8 * np.pi, rows)) * 5, index=index)
    return pd.DataFrame(
        {
            "open": close.shift(1).fillna(close.iloc[0]),
            "high": close + 1.0,
            "low": close - 1.0,
            "close": close,
            "volume": np.full(rows, 200.0),
        },
        index=index,
    )


def test_ma_backtest_defaults_to_bidirectional_short_positions():
    df = _trend_df()
    position = _build_positions("MAStrategy", df, {"fast_period": 3, "slow_period": 8})

    assert float(position.min()) == -1.0
    assert float(position.iloc[-1]) == -1.0


def test_trade_points_and_stats_track_short_round_trip():
    index = pd.date_range("2024-01-01", periods=4, freq="1h")
    close = pd.Series([100.0, 100.0, 98.0, 97.0], index=index)
    position = pd.Series([0.0, -1.0, -1.0, 0.0], index=index)

    trade_points = _extract_trade_points(close, position)
    stats = _trade_stats(close, position)

    assert trade_points["entries"] == 1
    assert trade_points["exits"] == 1
    assert trade_points["open_points"][0]["direction"] == "short"
    assert trade_points["close_points"][0]["direction"] == "short"
    assert stats == {"entries": 1, "exits": 1, "completed": 1, "win_rate": 100.0}


def test_trade_points_keep_same_bar_reversal_as_close_then_open():
    index = pd.date_range("2024-01-01", periods=3, freq="1h")
    close = pd.Series([100.0, 101.0, 99.0], index=index)
    position = pd.Series([0.0, 1.0, -1.0], index=index)

    trade_points = _extract_trade_points(close, position)
    stats = _trade_stats(close, position)

    assert trade_points["entries"] == 2
    assert trade_points["exits"] == 1
    assert trade_points["close_points"][0]["timestamp"] == index[2].isoformat()
    assert trade_points["close_points"][0]["direction"] == "long"
    assert trade_points["close_points"][0]["reason"] == "reverse"
    assert trade_points["open_points"][1]["timestamp"] == index[2].isoformat()
    assert trade_points["open_points"][1]["direction"] == "short"
    assert stats == {"entries": 2, "exits": 1, "completed": 1, "win_rate": 0.0}


def test_protective_rules_take_profit_short_position():
    index = pd.date_range("2024-01-01", periods=4, freq="1h")
    df = pd.DataFrame(
        {
            "close": [100.0, 100.0, 98.0, 97.0],
            "high": [100.5, 100.5, 100.0, 98.0],
            "low": [99.5, 99.5, 97.5, 96.5],
        },
        index=index,
    )
    raw_position = pd.Series([0.0, -1.0, -1.0, -1.0], index=index)

    effective, stats = _apply_protective_position_rules(
        df,
        raw_position,
        stop_loss_pct=0.02,
        take_profit_pct=0.02,
    )

    assert stats["forced_take_exits"] == 1
    assert stats["forced_stop_exits"] == 0
    assert float(effective.iloc[2]) == 0.0


def test_run_backtest_core_uses_protective_execution_price_for_trade_points(monkeypatch: pytest.MonkeyPatch):
    index = pd.date_range("2024-01-01", periods=4, freq="1h")
    df = pd.DataFrame(
        {
            "open": [100.0, 100.0, 100.0, 97.0],
            "high": [100.5, 100.5, 100.2, 97.5],
            "low": [99.5, 99.5, 97.5, 96.5],
            "close": [100.0, 100.0, 97.0, 97.0],
            "volume": [100.0, 100.0, 100.0, 100.0],
        },
        index=index,
    )
    raw_position = pd.Series([0.0, -1.0, -1.0, 0.0], index=index)

    monkeypatch.setattr(backtest_api, "_min_required_bars", lambda timeframe: 2)
    monkeypatch.setattr(
        backtest_api,
        "_build_backtest_position_series",
        lambda strategy, frame, params=None: raw_position,
    )

    result = backtest_api._run_backtest_core(
        strategy="MAStrategy",
        df=df,
        timeframe="1h",
        initial_capital=10000.0,
        params={"fast_period": 3, "slow_period": 8},
        include_series=True,
        use_stop_take=True,
        stop_loss_pct=0.02,
        take_profit_pct=0.02,
    )

    assert result["forced_take_exits"] == 1
    assert result["trade_points"]["open_points"][0]["timestamp"] == "2024-01-01T02:00:00Z"
    assert result["trade_points"]["open_points"][0]["price"] == 100.0
    assert result["trade_points"]["close_points"][0]["timestamp"] == "2024-01-01T02:00:00Z"
    assert result["trade_points"]["close_points"][0]["reason"] == "take_profit"
    assert result["trade_points"]["close_points"][0]["price"] == pytest.approx(98.0)
    assert result["trade_points"]["open_points"][0]["timestamp"].endswith("Z")
    assert result["trade_points"]["close_points"][0]["timestamp"].endswith("Z")


def test_run_backtest_core_downsample_keeps_trade_point_bars(monkeypatch: pytest.MonkeyPatch):
    index = pd.date_range("2024-01-01", periods=2005, freq="1h")
    close = pd.Series(np.linspace(100.0, 120.0, len(index)), index=index)
    df = pd.DataFrame(
        {
            "open": close.shift(1).fillna(close.iloc[0]),
            "high": close + 0.5,
            "low": close - 0.5,
            "close": close,
            "volume": np.full(len(index), 100.0),
        },
        index=index,
    )
    raw_position = pd.Series(0.0, index=index)
    raw_position.iloc[1801:1803] = 1.0

    monkeypatch.setattr(backtest_api, "_min_required_bars", lambda timeframe: 2)
    monkeypatch.setattr(
        backtest_api,
        "_build_backtest_position_series",
        lambda strategy, frame, params=None: raw_position,
    )

    result = backtest_api._run_backtest_core(
        strategy="MAStrategy",
        df=df,
        timeframe="1h",
        initial_capital=10000.0,
        params={"fast_period": 3, "slow_period": 8},
        include_series=True,
    )

    trade_timestamps = {
        point["timestamp"]
        for point in result["trade_points"]["open_points"] + result["trade_points"]["close_points"]
    }
    series_timestamps = {row["timestamp"] for row in result["series"]}

    assert trade_timestamps
    assert trade_timestamps <= series_timestamps


@pytest.mark.parametrize(
    ("strategy", "params"),
    [
        ("WilliamsRStrategy", {"period": 14}),
        ("CCIStrategy", {"period": 20}),
        ("StochRSIStrategy", {"rsi_period": 14, "stoch_period": 14}),
    ],
)
def test_supported_registry_oscillator_backtests_have_runtime_branch(strategy: str, params: dict):
    df = _wave_df()

    position = _build_positions(strategy, df, params)

    assert len(position) == len(df)
    assert set(float(v) for v in position.dropna().unique()).issubset({-1.0, 0.0, 1.0})


def test_exit_template_normalization_defaults_to_signal_plus_time_stop():
    assert backtest_api._normalize_requested_exit_template(None) == "SignalPlusTimeStop"
    assert backtest_api._engine_exit_template("Original") is None
    assert backtest_api._engine_exit_template("SignalPlusTimeStop") == "SignalPlusTimeStop"


def test_run_backtest_wrapper_defaults_to_signal_plus_time_stop(monkeypatch: pytest.MonkeyPatch):
    df = _wave_df(rows=12)
    forwarded = {}

    async def fake_load_backtest_inputs(**kwargs):
        return df.copy(), {}, "BTC/USDT"

    async def fake_attach_backtest_enrichment_if_needed(**kwargs):
        return kwargs["df"]

    def fake_run_backtest_core(**kwargs):
        forwarded["exit_template"] = kwargs.get("exit_template")
        frame = kwargs["df"]
        return {
            "effective_data_points": len(frame),
            "effective_start_date": frame.index[0].isoformat(),
            "effective_end_date": frame.index[-1].isoformat(),
            "use_stop_take": False,
            "stop_loss_pct": None,
            "take_profit_pct": None,
            "series": [],
            "total_return": 1.25,
        }

    monkeypatch.setattr(backtest_api, "_load_backtest_inputs", fake_load_backtest_inputs)
    monkeypatch.setattr(
        backtest_api,
        "_attach_backtest_enrichment_if_needed",
        fake_attach_backtest_enrichment_if_needed,
    )
    monkeypatch.setattr(backtest_api, "_run_backtest_core", fake_run_backtest_core)

    result = asyncio.run(
        backtest_api.run_backtest(
            strategy="MAStrategy",
            symbol="BTC/USDT",
            timeframe="1h",
            include_series=False,
        )
    )

    assert forwarded["exit_template"] == "SignalPlusTimeStop"
    assert result["exit_template"] == "SignalPlusTimeStop"
    assert result["default_exit_template"] == "SignalPlusTimeStop"
    assert "Original" in result["available_exit_templates"]


def test_run_backtest_wrapper_allows_original_exit_template_override(monkeypatch: pytest.MonkeyPatch):
    df = _wave_df(rows=12)
    forwarded = {}

    async def fake_load_backtest_inputs(**kwargs):
        return df.copy(), {}, "BTC/USDT"

    async def fake_attach_backtest_enrichment_if_needed(**kwargs):
        return kwargs["df"]

    def fake_run_backtest_core(**kwargs):
        forwarded["exit_template"] = kwargs.get("exit_template")
        frame = kwargs["df"]
        return {
            "effective_data_points": len(frame),
            "effective_start_date": frame.index[0].isoformat(),
            "effective_end_date": frame.index[-1].isoformat(),
            "use_stop_take": False,
            "stop_loss_pct": None,
            "take_profit_pct": None,
            "series": [],
            "total_return": 0.75,
        }

    monkeypatch.setattr(backtest_api, "_load_backtest_inputs", fake_load_backtest_inputs)
    monkeypatch.setattr(
        backtest_api,
        "_attach_backtest_enrichment_if_needed",
        fake_attach_backtest_enrichment_if_needed,
    )
    monkeypatch.setattr(backtest_api, "_run_backtest_core", fake_run_backtest_core)

    result = asyncio.run(
        backtest_api.run_backtest(
            strategy="MAStrategy",
            symbol="BTC/USDT",
            timeframe="1h",
            include_series=False,
            exit_template="Original",
        )
    )

    assert forwarded["exit_template"] is None
    assert result["exit_template"] == "Original"
    assert result["default_exit_template"] == "SignalPlusTimeStop"
