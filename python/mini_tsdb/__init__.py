"""
Mini TSDB Python API
底層是 Rust 實作，透過 PyO3 橋接（編譯後的 .pyd/.so）。

用法：
    from mini_tsdb import TSDB
    db = TSDB("/data/tsdb")
    db.write_bars("AAPL", df)
    result = db.query_bars("AAPL", "2024-01-01", "2024-12-31")
"""

from typing import Dict, List, Optional, Union
import numpy as np
import pandas as pd

# 嘗試匯入 Rust 編譯的模組
try:
    from .mini_tsdb import TSDB as _PyTSDB, Config as _PyConfig  # type: ignore
    _RUST_AVAILABLE = True
except ImportError:
    _RUST_AVAILABLE = False
    _PyTSDB = None
    _PyConfig = None


class Config:
    """TSDB 設定"""

    def __init__(
        self,
        memtable_size_bytes:   int  = 64 * 1024 * 1024,  # 64MB
        l0_compaction_trigger: int  = 4,
        per_symbol_dir:        bool = True,
        wal_enabled:           bool = True,
        mmap_cache_bytes:      int  = 512 * 1024 * 1024,  # 512MB
    ):
        self.memtable_size_bytes   = memtable_size_bytes
        self.l0_compaction_trigger = l0_compaction_trigger
        self.per_symbol_dir        = per_symbol_dir
        self.wal_enabled           = wal_enabled
        self.mmap_cache_bytes      = mmap_cache_bytes

    def _to_rust(self):
        if not _RUST_AVAILABLE:
            raise RuntimeError("mini_tsdb Rust extension not compiled. Run `maturin develop`.")
        return _PyConfig(
            memtable_size_bytes   = self.memtable_size_bytes,
            l0_compaction_trigger = self.l0_compaction_trigger,
            per_symbol_dir        = self.per_symbol_dir,
            wal_enabled           = self.wal_enabled,
            mmap_cache_bytes      = self.mmap_cache_bytes,
        )


class TSDB:
    """
    Mini TSDB 的 Python 友好封裝
    底層是 Rust 實作，透過 PyO3 橋接。

    Parameters
    ----------
    root : str
        資料庫根目錄路徑
    config : Config, optional
        TSDB 設定（省略則使用預設值）
    """

    def __init__(self, root: str, config: Optional[Config] = None, **kwargs):
        if not _RUST_AVAILABLE:
            raise RuntimeError(
                "mini_tsdb Rust extension not compiled.\n"
                "Please run: maturin develop --release"
            )
        rust_config = (config or Config(**kwargs))._to_rust()
        self._db = _PyTSDB(root, rust_config)

    def write_bars(self, symbol: str, df: pd.DataFrame) -> None:
        """
        寫入 OHLCV bar 資料。

        Parameters
        ----------
        symbol : str
            股票代碼（最多 8 個 ASCII 字元）
        df : pd.DataFrame
            必須包含欄位：timestamp (int64 nanoseconds), open, high, low, close, volume

        Notes
        -----
        建議每次批次寫入至少 1000 筆以獲得最佳效能。
        """
        required = {"timestamp", "open", "high", "low", "close", "volume"}
        missing  = required - set(df.columns)
        if missing:
            raise ValueError(f"DataFrame missing columns: {missing}")

        self._db.write_bars(
            symbol,
            df["timestamp"].values.astype("int64"),
            df["open"].values.astype("float64"),
            df["high"].values.astype("float64"),
            df["low"].values.astype("float64"),
            df["close"].values.astype("float64"),
            df["volume"].values.astype("float64"),
        )

    def query_bars(
        self,
        symbol:       str,
        start:        Union[str, int, pd.Timestamp],
        end:          Union[str, int, pd.Timestamp],
        as_dataframe: bool = False,
    ) -> Union[Dict[str, np.ndarray], pd.DataFrame]:
        """
        查詢單一 symbol 的 bar 資料。

        Parameters
        ----------
        symbol : str
            股票代碼
        start : str | int | pd.Timestamp
            起始時間（字串格式 "2024-01-01" 或 nanosecond int）
        end : str | int | pd.Timestamp
            結束時間
        as_dataframe : bool
            True 回傳 DataFrame，False 回傳 dict of numpy arrays（預設）

        Returns
        -------
        dict of {column: np.ndarray} 或 pd.DataFrame
        """
        start_ts = _to_ns(start)
        end_ts   = _to_ns(end)
        result   = self._db.query_bars(symbol, start_ts, end_ts)

        if as_dataframe:
            return pd.DataFrame(result)
        return result

    def query_multi_bars(
        self,
        symbols: List[str],
        start:   Union[str, int, pd.Timestamp],
        end:     Union[str, int, pd.Timestamp],
    ) -> Dict[str, Dict[str, np.ndarray]]:
        """
        並行查詢多個 symbol。

        Parameters
        ----------
        symbols : List[str]
            股票代碼列表
        start : str | int | pd.Timestamp
            起始時間
        end : str | int | pd.Timestamp
            結束時間

        Returns
        -------
        {symbol: {column: np.ndarray}}

        Notes
        -----
        這是 MultiBT 的主要資料入口。
        底層使用 Rayon 並行查詢，效能隨 CPU 核心數線性擴展。
        """
        start_ts = _to_ns(start)
        end_ts   = _to_ns(end)
        return self._db.query_multi_bars(symbols, start_ts, end_ts)

    def list_symbols(self) -> List[str]:
        """列出所有已存在的 symbol。"""
        return self._db.list_symbols()

    def compact(self, symbol: str) -> None:
        """強制觸發指定 symbol 的 Compaction。"""
        self._db.compact(symbol)

    def flush(self, symbol: str) -> None:
        """強制將指定 symbol 的 MemTable flush 到 SSTable。"""
        self._db.flush(symbol)

    def flush_all(self) -> None:
        """強制 flush 所有 symbol 的 MemTable。"""
        self._db.flush_all()


def _to_ns(t: Union[str, int, pd.Timestamp]) -> int:
    """將時間轉成 nanosecond int。"""
    if isinstance(t, int):
        return t
    return int(pd.Timestamp(t).value)


__all__ = ["TSDB", "Config"]
