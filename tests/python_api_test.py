"""
Python API 整合測試
需要先執行 `maturin develop --release` 編譯 Rust 擴充

執行方式：
    pytest tests/python_api_test.py -v
"""

import os
import sys
import tempfile
import pytest
import numpy as np
import pandas as pd

try:
    from mini_tsdb import TSDB, Config
    TSDB_AVAILABLE = True
except ImportError:
    TSDB_AVAILABLE = False


def make_bars_df(n: int, base_ts: int = 1_704_067_200_000_000_000, base_price: float = 185.0) -> pd.DataFrame:
    """建立測試用 DataFrame"""
    ts = np.array([base_ts + i * 60_000_000_000 for i in range(n)], dtype="int64")
    return pd.DataFrame({
        "timestamp": ts,
        "open":   base_price + np.arange(n) * 0.01,
        "high":   base_price + np.arange(n) * 0.01 + 0.10,
        "low":    base_price + np.arange(n) * 0.01 - 0.10,
        "close":  base_price + np.arange(n) * 0.01 + 0.05,
        "volume": 10_000.0 + np.arange(n) * 10.0,
    })


@pytest.fixture
def tmpdb(tmp_path):
    """建立臨時 TSDB 實例"""
    return TSDB(str(tmp_path))


@pytest.mark.skipif(not TSDB_AVAILABLE, reason="Rust extension not compiled")
class TestBasicOperations:

    def test_write_and_query_numpy(self, tmpdb):
        df = make_bars_df(100)
        tmpdb.write_bars("AAPL", df)

        result = tmpdb.query_bars("AAPL", "2024-01-01", "2024-12-31")
        assert isinstance(result, dict)
        assert "timestamps" in result
        assert "close" in result
        assert len(result["timestamps"]) == 100
        np.testing.assert_allclose(result["close"], df["close"].values, rtol=1e-6)

    def test_write_and_query_dataframe(self, tmpdb):
        df = make_bars_df(50)
        tmpdb.write_bars("MSFT", df)

        result = tmpdb.query_bars("MSFT", "2024-01-01", "2024-12-31", as_dataframe=True)
        assert isinstance(result, pd.DataFrame)
        assert len(result) == 50
        assert set(result.columns) == {"timestamps", "open", "high", "low", "close", "volume"}

    def test_list_symbols(self, tmpdb):
        tmpdb.write_bars("AAPL", make_bars_df(10))
        tmpdb.write_bars("TSLA", make_bars_df(10))
        symbols = tmpdb.list_symbols()
        assert "AAPL" in symbols
        assert "TSLA" in symbols

    def test_query_partial_range(self, tmpdb):
        df   = make_bars_df(100)
        tmpdb.write_bars("GOOG", df)

        # 只查詢前半部分
        mid_ts = int(df["timestamp"].iloc[49])
        result = tmpdb.query_bars("GOOG", 0, mid_ts)
        assert len(result["timestamps"]) == 50

    def test_multi_symbol_query(self, tmpdb):
        tmpdb.write_bars("AAPL", make_bars_df(100, base_price=185.0))
        tmpdb.write_bars("MSFT", make_bars_df(100, base_price=350.0))

        result = tmpdb.query_multi_bars(
            ["AAPL", "MSFT"],
            start="2024-01-01",
            end="2024-12-31",
        )
        assert isinstance(result, dict)
        assert "AAPL" in result
        assert "MSFT" in result
        assert len(result["AAPL"]["timestamps"]) == 100
        assert len(result["MSFT"]["timestamps"]) == 100

    def test_flush_and_compact(self, tmpdb):
        df = make_bars_df(200)
        tmpdb.write_bars("SPY", df)
        tmpdb.flush("SPY")
        tmpdb.compact("SPY")

        result = tmpdb.query_bars("SPY", 0, int(df["timestamp"].max() + 1))
        assert len(result["timestamps"]) == 200


@pytest.mark.skipif(not TSDB_AVAILABLE, reason="Rust extension not compiled")
class TestErrorHandling:

    def test_symbol_not_found(self, tmpdb):
        with pytest.raises(RuntimeError):
            tmpdb.query_bars("NONEXISTENT", "2024-01-01", "2024-12-31")

    def test_symbol_too_long(self, tmpdb):
        df = make_bars_df(10)
        with pytest.raises(RuntimeError):
            tmpdb.write_bars("TOOLONGSYMBOL", df)

    def test_missing_columns(self, tmpdb):
        df = pd.DataFrame({"timestamp": [1, 2, 3], "close": [100.0, 101.0, 102.0]})
        with pytest.raises(ValueError):
            tmpdb.write_bars("AAPL", df)


@pytest.mark.skipif(not TSDB_AVAILABLE, reason="Rust extension not compiled")
class TestPerformance:

    def test_large_write_throughput(self, tmp_path):
        """寫入效能測試：目標 > 1M rows/sec"""
        import time
        n  = 100_000
        df = make_bars_df(n)
        db = TSDB(str(tmp_path))

        t0 = time.perf_counter()
        db.write_bars("BENCH", df)
        db.flush_all()
        elapsed = time.perf_counter() - t0

        throughput = n / elapsed
        print(f"\nWrite throughput: {throughput:,.0f} rows/sec ({elapsed:.3f}s)")
        # 寬鬆的效能門檻（測試環境不一定有高效能）
        assert throughput > 100_000, f"Write too slow: {throughput:.0f} rows/sec"

    def test_query_latency(self, tmp_path):
        """查詢延遲測試：1年1分鐘 bar 應 < 500ms"""
        import time
        n  = 252 * 390  # 約 98K rows
        df = make_bars_df(n)
        db = TSDB(str(tmp_path))
        db.write_bars("SPY", df)

        t0      = time.perf_counter()
        result  = db.query_bars("SPY", 0, int(df["timestamp"].max()) + 1)
        elapsed = time.perf_counter() - t0

        print(f"\nQuery {n} rows latency: {elapsed*1000:.1f}ms")
        assert len(result["timestamps"]) == n
        assert elapsed < 0.5, f"Query too slow: {elapsed*1000:.1f}ms"


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
