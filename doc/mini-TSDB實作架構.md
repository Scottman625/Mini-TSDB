以下是完整的 Mini TSDB Rust 實作架構文檔，涵蓋從目錄結構到每個模組的職責與介面設計。

---

# Mini TSDB — Rust 實作架構文檔

## 📁 專案目錄結構

```
mini_tsdb/
├── Cargo.toml
├── pyproject.toml                  ← maturin 打包設定
├── python/
│   └── mini_tsdb/
│       ├── __init__.py             ← Python 公開 API
│       └── py.typed
├── src/
│   ├── lib.rs                      ← PyO3 入口，暴露 Python 模組
│   ├── db.rs                       ← 頂層 TSDB 協調者
│   ├── lsm/
│   │   ├── mod.rs
│   │   ├── memtable.rs             ← 記憶體寫入緩衝
│   │   ├── sstable.rs              ← SSTable 讀寫
│   │   ├── compaction.rs           ← Compaction 策略
│   │   └── manifest.rs             ← 檔案版本管理
│   ├── encoding/
│   │   ├── mod.rs
│   │   ├── delta.rs                ← timestamp delta encoding
│   │   ├── gorilla.rs              ← float XOR compression
│   │   └── rle.rs                  ← Run-Length Encoding
│   ├── index/
│   │   ├── mod.rs
│   │   └── symbol_index.rs         ← (symbol, timestamp) 索引
│   ├── io/
│   │   ├── mod.rs
│   │   ├── mmap_reader.rs          ← mmap 零複製讀取
│   │   └── wal.rs                  ← Write-Ahead Log
│   └── types.rs                    ← 共用型別定義
├── benches/
│   └── query_bench.rs              ← Criterion 效能基準
└── tests/
    ├── integration_test.rs
    └── python_api_test.py
```

---

## 🧱 核心型別定義 `src/types.rs`

所有模組共用的基礎型別，定義在最底層避免循環依賴。

```rust
/// 時間戳：Unix nanoseconds（i64 可表示到 2262 年）
pub type Timestamp = i64;

/// Symbol 識別符：固定 8 bytes，避免 heap allocation
/// e.g. "AAPL    " (右補空白)
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Symbol([u8; 8]);

impl Symbol {
    pub fn from_str(s: &str) -> Result<Self, Error> {
        // 最多 8 個 ASCII 字元，右補空白
    }
}

/// 單一 OHLCV Bar
#[repr(C)]  // 確保記憶體佈局固定，方便 mmap 直接映射
#[derive(Debug, Clone, Copy)]
pub struct Bar {
    pub timestamp: Timestamp,   // 8 bytes
    pub open:      f64,         // 8 bytes
    pub high:      f64,         // 8 bytes
    pub low:       f64,         // 8 bytes
    pub close:     f64,         // 8 bytes
    pub volume:    f64,         // 8 bytes
}
// 總計 48 bytes per bar，對齊友好

/// Tick 資料（Order Book Replay 用）
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct Tick {
    pub timestamp:  Timestamp,
    pub bid_price:  f64,
    pub ask_price:  f64,
    pub bid_size:   f64,
    pub ask_size:   f64,
    pub last_price: f64,
    pub last_size:  f64,
}

/// 查詢請求
pub struct QueryRequest {
    pub symbol:    Symbol,
    pub start_ts:  Timestamp,
    pub end_ts:    Timestamp,
    pub data_type: DataType,
}

pub enum DataType {
    Bar,
    Tick,
}

/// 統一錯誤型別
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    #[error("Symbol not found: {0}")]
    SymbolNotFound(String),
    #[error("Encoding error: {0}")]
    Encoding(String),
    #[error("Corruption detected: {0}")]
    Corruption(String),
}
```

---

## 🗄️ 頂層協調者 `src/db.rs`

TSDB 的公開 Rust API，負責協調所有子系統。

```rust
pub struct TSDB {
    /// 資料根目錄
    root:       PathBuf,

    /// 每個 symbol 對應一個獨立的 LSM 實例
    /// Arc<RwLock<>> 允許多執行緒並行讀取
    lsm_map:    Arc<RwLock<HashMap<Symbol, Arc<LsmTree>>>>,

    /// 全域 symbol 索引（快速判斷 symbol 是否存在）
    index:      Arc<SymbolIndex>,

    /// 背景 compaction 執行緒
    compaction_handle: Option<JoinHandle<()>>,

    /// 設定
    config:     Config,
}

pub struct Config {
    /// MemTable 超過此大小就 flush 到 L0 SSTable
    pub memtable_size_bytes:    usize,      // 預設 64MB

    /// L0 超過此數量就觸發 Compaction
    pub l0_compaction_trigger:  usize,      // 預設 4

    /// 每個 symbol 的 SSTable 目錄
    pub per_symbol_dir:         bool,       // 預設 true

    /// 是否啟用 WAL
    pub wal_enabled:            bool,       // 預設 true

    /// mmap 讀取的最大快取大小
    pub mmap_cache_bytes:       usize,      // 預設 512MB
}

impl TSDB {
    /// 開啟或建立資料庫
    pub fn open(root: impl AsRef<Path>, config: Config) -> Result<Self, Error>;

    /// 寫入一批 Bar 資料
    /// 批次寫入比單筆快，建議每次至少 1000 筆
    pub fn write_bars(&self, symbol: Symbol, bars: &[Bar]) -> Result<(), Error>;

    /// 寫入一批 Tick 資料
    pub fn write_ticks(&self, symbol: Symbol, ticks: &[Tick]) -> Result<(), Error>;

    /// 查詢 Bar 資料，回傳 Vec<Bar>
    pub fn query_bars(
        &self,
        symbol: Symbol,
        start_ts: Timestamp,
        end_ts: Timestamp,
    ) -> Result<Vec<Bar>, Error>;

    /// 查詢並直接輸出為 columnar 格式（給 NumPy 用）
    /// 回傳 (timestamps, opens, highs, lows, closes, volumes)
    pub fn query_bars_columnar(
        &self,
        symbol: Symbol,
        start_ts: Timestamp,
        end_ts: Timestamp,
    ) -> Result<ColumnarBars, Error>;

    /// 並行查詢多個 symbol（回測核心路徑）
    pub fn query_multi_bars(
        &self,
        symbols: &[Symbol],
        start_ts: Timestamp,
        end_ts: Timestamp,
    ) -> Result<HashMap<Symbol, ColumnarBars>, Error>;

    /// 強制觸發 Compaction（通常由背景執行緒自動處理）
    pub fn compact(&self, symbol: Symbol) -> Result<(), Error>;

    /// 列出所有已知 symbol
    pub fn list_symbols(&self) -> Vec<Symbol>;
}

/// Columnar 格式：每個欄位是獨立的連續記憶體
/// 方便直接轉成 numpy array（零複製）
pub struct ColumnarBars {
    pub timestamps: Vec<Timestamp>,
    pub opens:      Vec<f64>,
    pub highs:      Vec<f64>,
    pub lows:       Vec<f64>,
    pub closes:     Vec<f64>,
    pub volumes:    Vec<f64>,
    pub len:        usize,
}
```

---

## 🌲 LSM-Tree 核心 `src/lsm/`

### MemTable `src/lsm/memtable.rs`

```rust
/// 記憶體寫入緩衝，使用 BTreeMap 保持有序
/// Key = Timestamp，保證寫入後可以有序 flush
pub struct MemTable {
    /// 有序的 (timestamp → record_bytes) 映射
    inner:      BTreeMap<Timestamp, Bytes>,

    /// 目前佔用的記憶體大小
    size_bytes: usize,

    /// 此 MemTable 對應的 symbol
    symbol:     Symbol,
}

impl MemTable {
    pub fn insert(&mut self, ts: Timestamp, record: &[u8]) -> Result<(), Error>;

    /// 超過閾值時回傳 true，觸發 flush
    pub fn should_flush(&self, threshold: usize) -> bool;

    /// 將 MemTable 序列化成 SSTable 格式的 bytes
    /// 同時進行 encoding（delta timestamp + gorilla float）
    pub fn flush_to_sstable(&self) -> Result<SsTableBuilder, Error>;

    /// 範圍查詢（給 LSM 的 merge read 用）
    pub fn range(
        &self,
        start: Timestamp,
        end: Timestamp,
    ) -> impl Iterator<Item = (Timestamp, &[u8])>;
}
```

### SSTable `src/lsm/sstable.rs`

```
SSTable 檔案格式：

┌─────────────────────────────────────────────────┐
│  Header (64 bytes)                              │
│  ┌─────────────────────────────────────────┐   │
│  │ magic:      [u8; 4]  = b"TSDB"          │   │
│  │ version:    u8       = 1                │   │
│  │ symbol:     [u8; 8]                     │   │
│  │ min_ts:     i64                         │   │
│  │ max_ts:     i64                         │   │
│  │ num_blocks: u32                         │   │
│  │ data_type:  u8  (0=Bar, 1=Tick)         │   │
│  │ checksum:   u32 (CRC32)                 │   │
│  └─────────────────────────────────────────┘   │
├─────────────────────────────────────────────────┤
│  Block Index (num_blocks × 24 bytes)            │
│  每個 Block 的 (min_ts, max_ts, file_offset)    │
│  → 用於 binary search，跳過不相關的 Block       │
├─────────────────────────────────────────────────┤
│  Data Blocks                                    │
│  ┌─────────────────────────────────────────┐   │
│  │ Block 0 (預設 4096 rows)                │   │
│  │  - timestamp block (delta encoded)      │   │
│  │  - close block (gorilla compressed)     │   │
│  │  - open/high/low/volume (gorilla)       │   │
│  └─────────────────────────────────────────┘   │
│  ┌─────────────────────────────────────────┐   │
│  │ Block 1 ...                             │   │
│  └─────────────────────────────────────────┘   │
├─────────────────────────────────────────────────┤
│  Bloom Filter (可選)                            │
│  → 快速判斷某個 timestamp 是否存在              │
└─────────────────────────────────────────────────┘
```

```rust
/// SSTable 讀取器
pub struct SsTableReader {
    /// mmap 映射的檔案內容（零複製讀取）
    mmap:   Mmap,
    header: SsTableHeader,
    index:  Vec<BlockIndex>,
}

impl SsTableReader {
    pub fn open(path: &Path) -> Result<Self, Error>;

    /// 範圍查詢：只讀取與 [start_ts, end_ts] 有交集的 Block
    pub fn query_range(
        &self,
        start_ts: Timestamp,
        end_ts: Timestamp,
    ) -> Result<ColumnarBars, Error> {
        // 1. Binary search Block Index，找出相關 Block
        // 2. 對每個相關 Block 解碼
        // 3. 合併結果
    }

    /// 取得此 SSTable 的時間範圍（從 Header 直接讀，O(1)）
    pub fn time_range(&self) -> (Timestamp, Timestamp);
}

/// SSTable 建構器（寫入時用）
pub struct SsTableBuilder {
    symbol:      Symbol,
    blocks:      Vec<EncodedBlock>,
    current_block: BlockBuilder,
    rows_per_block: usize,  // 預設 4096
}

impl SsTableBuilder {
    pub fn add_bar(&mut self, bar: &Bar) -> Result<(), Error>;
    pub fn finish(self, path: &Path) -> Result<SsTableReader, Error>;
}
```

### Compaction `src/lsm/compaction.rs`

```
LSM-Tree 層級結構：

L0: 直接從 MemTable flush，可能有時間重疊
    ├── 0001.sst  (2024-01-01 ~ 2024-03-31)
    ├── 0002.sst  (2024-02-01 ~ 2024-04-30)  ← 與上面重疊
    └── 0003.sst  (2024-04-01 ~ 2024-06-30)

L1: Compaction 後，時間範圍不重疊，按時間排序
    ├── 0001.sst  (2024-01-01 ~ 2024-06-30)  ← 合併後
    └── 0002.sst  (2024-07-01 ~ 2024-12-31)

L2: 更大的合併單位（通常是年級別）
    └── 0001.sst  (2024-01-01 ~ 2024-12-31)

回測場景的特化策略（Time-Tiered）：
  → 歷史資料（> 90 天前）積極合併成大 SSTable
  → 近期資料保持小 SSTable 方便快速寫入
  → 目標：讀取一年資料只需開啟 1~2 個檔案
```

```rust
pub struct CompactionEngine {
    config: CompactionConfig,
}

pub struct CompactionConfig {
    /// L0 超過幾個 SSTable 就觸發
    pub l0_trigger:         usize,      // 4

    /// 歷史資料（超過此天數）積極合併
    pub aggressive_days:    u32,        // 90

    /// 每個 Level 的目標 SSTable 大小
    pub level_size_bytes:   [usize; 4], // [64MB, 256MB, 1GB, 4GB]
}

impl CompactionEngine {
    /// 選擇需要 Compaction 的 SSTable 組合
    pub fn pick_compaction(
        &self,
        level: usize,
        sstables: &[SsTableMeta],
    ) -> Option<CompactionTask>;

    /// 執行 Compaction：多路 merge sort
    pub fn run_compaction(
        &self,
        task: CompactionTask,
        output_path: &Path,
    ) -> Result<SsTableReader, Error>;
}
```

---

## 🗜️ Encoding 層 `src/encoding/`

### Delta Encoding `src/encoding/delta.rs`

```rust
/// Timestamp Delta Encoding
/// 原始：[1704067200, 1704067260, 1704067320, ...]
/// 編碼：[1704067200, 60, 60, 60, ...]  ← 大幅降低 entropy
///
/// 對 1min bar 資料，delta 幾乎都是 60（秒）
/// 可以進一步用 RLE 壓縮成 (60, count)

pub fn encode_timestamps(timestamps: &[Timestamp]) -> Vec<u8>;
pub fn decode_timestamps(encoded: &[u8]) -> Result<Vec<Timestamp>, Error>;

/// 壓縮率估算：
/// 原始 i64：8 bytes/value
/// Delta + varint：1~2 bytes/value（對規律時序）
/// 壓縮率：4x ~ 8x
```

### Gorilla Compression `src/encoding/gorilla.rs`

```rust
/// Facebook Gorilla Paper 的 XOR float 壓縮
/// 核心思想：相鄰 float 的 XOR 結果前導零很多
///
/// 原始 close prices：
///   185.20, 185.35, 185.28, 185.41 ...
///
/// XOR 後：
///   大多數 bit 為 0，只有低位有變化
///   → 只儲存有效 bit 範圍，大幅壓縮

pub struct GorillaEncoder {
    last_value:     u64,    // 上一個 float 的 bit 表示
    last_leading:   u8,     // 上一個 XOR 的前導零數
    last_trailing:  u8,     // 上一個 XOR 的後綴零數
    output:         BitWriter,
}

impl GorillaEncoder {
    pub fn encode(&mut self, value: f64);
    pub fn finish(self) -> Vec<u8>;
}

pub struct GorillaDecoder {
    last_value:    u64,
    last_leading:  u8,
    last_trailing: u8,
    input:         BitReader,
}

impl GorillaDecoder {
    pub fn decode_next(&mut self) -> Option<f64>;
}

/// 壓縮率估算（金融資料）：
/// 原始 f64：8 bytes/value
/// Gorilla：1~2 bytes/value（價格變動小時）
/// 壓縮率：4x ~ 8x
```

---

## 📇 索引層 `src/index/symbol_index.rs`

```rust
/// 全域 Symbol 索引
/// 持久化到 root/MANIFEST 檔案
pub struct SymbolIndex {
    /// symbol → 該 symbol 的 SSTable 清單與時間範圍
    entries: RwLock<HashMap<Symbol, SymbolMeta>>,
}

pub struct SymbolMeta {
    /// 此 symbol 的資料根目錄
    pub data_dir:   PathBuf,

    /// 最早有資料的時間戳
    pub min_ts:     Timestamp,

    /// 最新有資料的時間戳
    pub max_ts:     Timestamp,

    /// 各 Level 的 SSTable 清單
    pub levels:     [Vec<SsTableMeta>; 4],
}

pub struct SsTableMeta {
    pub path:       PathBuf,
    pub min_ts:     Timestamp,
    pub max_ts:     Timestamp,
    pub size_bytes: u64,
    pub level:      u8,
}

impl SymbolIndex {
    /// 給定 symbol + 時間範圍，回傳需要讀取的 SSTable 清單
    /// 這是查詢路徑的核心：避免開啟不相關的檔案
    pub fn get_relevant_sstables(
        &self,
        symbol: Symbol,
        start_ts: Timestamp,
        end_ts: Timestamp,
    ) -> Result<Vec<SsTableMeta>, Error>;

    /// 持久化到磁碟
    pub fn persist(&self, path: &Path) -> Result<(), Error>;

    /// 從磁碟載入
    pub fn load(path: &Path) -> Result<Self, Error>;
}
```

---

## 💾 WAL `src/io/wal.rs`

```
WAL 的作用：防止 MemTable 資料在 crash 時遺失

寫入流程：
  1. 先寫 WAL（append-only，極快）
  2. 再寫 MemTable（記憶體操作）
  3. MemTable flush 後，對應的 WAL segment 可以刪除

WAL 檔案格式：
┌─────────────────────────────────────┐
│  WAL Entry                          │
│  ┌───────────────────────────────┐  │
│  │ length:   u32                 │  │
│  │ checksum: u32 (CRC32)         │  │
│  │ symbol:   [u8; 8]             │  │
│  │ data:     [u8; length]        │  │
│  └───────────────────────────────┘  │
│  WAL Entry ...                      │
└─────────────────────────────────────┘
```

```rust
pub struct Wal {
    file:       File,
    path:       PathBuf,
    size_bytes: u64,
}

impl Wal {
    pub fn append(&mut self, symbol: Symbol, data: &[u8]) -> Result<(), Error>;

    /// 啟動時 replay，重建 MemTable
    pub fn replay(&self) -> Result<Vec<(Symbol, Vec<u8>)>, Error>;

    /// MemTable flush 完成後，刪除此 WAL
    pub fn delete(self) -> Result<(), Error>;
}
```

---

## 🐍 PyO3 綁定層 `src/lib.rs`

```rust
use pyo3::prelude::*;
use numpy::{PyArray1, PyArray2, IntoPyArray};

/// Python 端看到的 TSDB 物件
#[pyclass]
pub struct PyTSDB {
    inner: Arc<TSDB>,
}

#[pymethods]
impl PyTSDB {
    #[new]
    pub fn new(root: &str, config: Option<PyConfig>) -> PyResult<Self>;

    /// 寫入 bars（接受 numpy structured array 或 dict of arrays）
    pub fn write_bars(
        &self,
        symbol: &str,
        timestamps: &PyArray1<i64>,
        opens:      &PyArray1<f64>,
        highs:      &PyArray1<f64>,
        lows:       &PyArray1<f64>,
        closes:     &PyArray1<f64>,
        volumes:    &PyArray1<f64>,
    ) -> PyResult<()>;

    /// 查詢單一 symbol，回傳 dict of numpy arrays（零複製）
    pub fn query_bars<'py>(
        &self,
        py: Python<'py>,
        symbol: &str,
        start_ts: i64,
        end_ts: i64,
    ) -> PyResult<&'py PyDict> {
        let result = self.inner.query_bars_columnar(...)?;

        let dict = PyDict::new(py);
        // Vec<f64> → numpy array，這裡有一次複製
        // 進階做法：用 PyArray::from_owned_array 做到零複製
        dict.set_item("timestamps", result.timestamps.into_pyarray(py))?;
        dict.set_item("open",       result.opens.into_pyarray(py))?;
        dict.set_item("high",       result.highs.into_pyarray(py))?;
        dict.set_item("low",        result.lows.into_pyarray(py))?;
        dict.set_item("close",      result.closes.into_pyarray(py))?;
        dict.set_item("volume",     result.volumes.into_pyarray(py))?;
        Ok(dict)
    }

    /// 並行查詢多個 symbol（回測核心路徑）
    /// 回傳 dict[symbol_str → dict of arrays]
    pub fn query_multi_bars<'py>(
        &self,
        py: Python<'py>,
        symbols: Vec<String>,
        start_ts: i64,
        end_ts: i64,
    ) -> PyResult<&'py PyDict>;

    pub fn list_symbols(&self) -> PyResult<Vec<String>>;
    pub fn compact(&self, symbol: &str) -> PyResult<()>;
}

#[pymodule]
fn mini_tsdb(_py: Python, m: &PyModule) -> PyResult<()> {
    m.add_class::<PyTSDB>()?;
    m.add_class::<PyConfig>()?;
    Ok(())
}
```

---

## 🐍 Python 公開 API `python/mini_tsdb/__init__.py`

```python
from .mini_tsdb import PyTSDB, PyConfig  # Rust 編譯出的 .so
import numpy as np
import pandas as pd
from typing import Dict, List, Optional

class TSDB:
    """
    Mini TSDB 的 Python 友好封裝
    底層是 Rust 實作，透過 PyO3 橋接
    """

    def __init__(self, root: str, **kwargs):
        config = PyConfig(**kwargs)
        self._db = PyTSDB(root, config)

    def write_bars(self, symbol: str, df: pd.DataFrame) -> None:
        """
        接受 pandas DataFrame，欄位需包含：
        timestamp (int64 ns), open, high, low, close, volume
        """
        self._db.write_bars(
            symbol,
            df["timestamp"].values.astype("int64"),
            df["open"].values,
            df["high"].values,
            df["low"].values,
            df["close"].values,
            df["volume"].values,
        )

    def query_bars(
        self,
        symbol: str,
        start: str,  # "2024-01-01"
        end: str,
        as_dataframe: bool = False,
    ) -> Dict[str, np.ndarray] | pd.DataFrame:
        """
        回傳 dict of numpy arrays（預設）或 DataFrame
        dict 格式可直接餵進 Numba JIT 函數，零額外轉換
        """
        start_ts = pd.Timestamp(start).value
        end_ts   = pd.Timestamp(end).value
        result   = self._db.query_bars(symbol, start_ts, end_ts)

        if as_dataframe:
            return pd.DataFrame(result)
        return result  # dict of np.ndarray

    def query_multi_bars(
        self,
        symbols: List[str],
        start: str,
        end: str,
    ) -> Dict[str, Dict[str, np.ndarray]]:
        """
        並行查詢多個 symbol
        回傳 {symbol: {column: np.ndarray}}
        這是 MultiBT 的主要資料入口
        """
        start_ts = pd.Timestamp(start).value
        end_ts   = pd.Timestamp(end).value
        return self._db.query_multi_bars(symbols, start_ts, end_ts)

    def list_symbols(self) -> List[str]:
        return self._db.list_symbols()
```

---

## 🔄 完整資料流示意

```
寫入路徑：
  Python df → write_bars()
    → PyO3 → Rust write_bars()
      → WAL append（持久化保證）
      → MemTable insert（記憶體）
      → [size > threshold?]
          → flush_to_sstable()
              → Delta encode timestamps
              → Gorilla encode floats
              → 寫入 L0 SSTable 檔案
          → 更新 SymbolIndex
          → [L0 count > trigger?]
              → CompactionEngine（背景執行緒）

讀取路徑（回測核心）：
  Python query_multi_bars(["AAPL","MSFT",...], start, end)
    → PyO3 → Rust query_multi_bars()
      → Rayon parallel_iter() over symbols
          → SymbolIndex.get_relevant_sstables()
              → Binary search Block Index
          → mmap_reader.read_blocks()
              → Gorilla decode floats
              → Delta decode timestamps
          → 組裝 ColumnarBars
      → 回傳 HashMap<Symbol, ColumnarBars>
    → PyO3 → Python dict of numpy arrays
  → MultiBT Numba JIT 直接消費
```

---

## 📦 Cargo.toml 依賴清單

```toml
[package]
name    = "mini_tsdb"
version = "0.1.0"
edition = "2021"

[lib]
name    = "mini_tsdb"
crate-type = ["cdylib", "rlib"]  # cdylib 給 PyO3 用

[dependencies]
# PyO3：Python 綁定
pyo3     = { version = "0.21", features = ["extension-module"] }
numpy    = "0.21"

# 並行
rayon    = "1.10"

# 錯誤處理
thiserror = "1.0"

# mmap
memmap2  = "0.9"

# CRC32 checksum
crc32fast = "1.4"

# 序列化（Manifest 用）
serde        = { version = "1.0", features = ["derive"] }
serde_json   = "1.0"

# Bit-level I/O（Gorilla 壓縮用）
bitstream-io = "2.3"

[dev-dependencies]
criterion = { version = "0.5", features = ["html_reports"] }
tempfile  = "3.10"

[profile.release]
opt-level = 3
lto       = true    # Link-Time Optimization，進一步提升效能
codegen-units = 1
```

---

## 🧪 效能基準預期

基於架構設計，在標準硬體（NVMe SSD）上的預期效能：

| **操作** | **預期吞吐量** | **說明** |
|---|---|---|
| 批次寫入 Bar | > 5M rows/sec | WAL + MemTable，純記憶體操作 |
| 單 symbol 查詢（1年 1min） | < 50ms | ~98K rows，順序讀 + Gorilla 解碼 |
| 500 symbol 並行查詢 | < 2s | Rayon 並行，受限磁碟頻寬 |
| Compaction（1年資料） | < 10s | 背景執行，不阻塞讀寫 |
| 記憶體用量（500 symbol 查詢） | < 800MB | Columnar 格式，無冗餘複製 |

---

## 🚀 實作建議順序

```
Phase 1（核心可用）：
  types.rs → memtable.rs → sstable.rs（無壓縮版）
  → 先讓資料能寫入和讀出，不管效能

Phase 2（壓縮與效能）：
  delta.rs → gorilla.rs → mmap_reader.rs
  → 加入壓縮，驗證讀寫正確性

Phase 3（LSM 完整性）：
  wal.rs → compaction.rs → manifest.rs
  → 加入崩潰恢復和 Compaction

Phase 4（Python 整合）：
  lib.rs → PyO3 綁定 → Python API
  → 與 MultiBT 整合測試

Phase 5（優化）：
  benchmark → rayon 並行查詢 → mmap 快取調優
  → 達到效能目標
```

這份架構文檔涵蓋了從 bit-level 壓縮到 Python API 的完整設計，每個模組的職責邊界清晰，可以按 Phase 順序逐步實作，每個 Phase 結束都有可驗證的里程碑。