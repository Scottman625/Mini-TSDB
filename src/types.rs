/// 時間戳：Unix nanoseconds（i64 可表示到 2262 年）
pub type Timestamp = i64;

/// Symbol 識別符：固定 8 bytes，避免 heap allocation
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Symbol(pub [u8; 8]);

impl Symbol {
    pub fn from_str(s: &str) -> Result<Self, Error> {
        let bytes = s.as_bytes();
        if bytes.len() > 8 {
            return Err(Error::Encoding(format!(
                "Symbol '{}' exceeds 8 bytes",
                s
            )));
        }
        if !bytes.iter().all(|b| b.is_ascii()) {
            return Err(Error::Encoding(format!(
                "Symbol '{}' contains non-ASCII characters",
                s
            )));
        }
        let mut buf = [b' '; 8];
        buf[..bytes.len()].copy_from_slice(bytes);
        Ok(Symbol(buf))
    }

    pub fn as_str(&self) -> &str {
        std::str::from_utf8(&self.0)
            .unwrap_or("")
            .trim_end_matches(' ')
    }

    pub fn to_string(&self) -> String {
        self.as_str().to_owned()
    }
}

impl std::fmt::Display for Symbol {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

/// 單一 OHLCV Bar（48 bytes, #[repr(C)] 確保記憶體佈局固定）
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct Bar {
    pub timestamp: Timestamp, // 8 bytes
    pub open: f64,            // 8 bytes
    pub high: f64,            // 8 bytes
    pub low: f64,             // 8 bytes
    pub close: f64,           // 8 bytes
    pub volume: f64,          // 8 bytes
}

impl Bar {
    pub const SIZE: usize = std::mem::size_of::<Bar>();

    pub fn to_bytes(self) -> [u8; 48] {
        unsafe { std::mem::transmute(self) }
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, Error> {
        if bytes.len() < 48 {
            return Err(Error::Corruption(format!(
                "Bar bytes too short: {} < 48",
                bytes.len()
            )));
        }
        // Safety: Bar is #[repr(C)] and all bit patterns valid for f64/i64
        Ok(unsafe { std::ptr::read_unaligned(bytes.as_ptr() as *const Bar) })
    }
}

/// Tick 資料（Order Book Replay 用，56 bytes）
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

impl Tick {
    pub const SIZE: usize = std::mem::size_of::<Tick>();
}

/// 查詢請求
pub struct QueryRequest {
    pub symbol:    Symbol,
    pub start_ts:  Timestamp,
    pub end_ts:    Timestamp,
    pub data_type: DataType,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataType {
    Bar,
    Tick,
}

impl DataType {
    pub fn to_u8(self) -> u8 {
        match self {
            DataType::Bar  => 0,
            DataType::Tick => 1,
        }
    }

    pub fn from_u8(v: u8) -> Result<Self, Error> {
        match v {
            0 => Ok(DataType::Bar),
            1 => Ok(DataType::Tick),
            _ => Err(Error::Corruption(format!("Unknown DataType byte: {}", v))),
        }
    }
}

/// Columnar 格式：每個欄位是獨立的連續記憶體，方便直接轉成 numpy array
#[derive(Debug, Default, Clone)]
pub struct ColumnarBars {
    pub timestamps: Vec<Timestamp>,
    pub opens:      Vec<f64>,
    pub highs:      Vec<f64>,
    pub lows:       Vec<f64>,
    pub closes:     Vec<f64>,
    pub volumes:    Vec<f64>,
    pub len:        usize,
}

impl ColumnarBars {
    pub fn new() -> Self {
        Default::default()
    }

    pub fn with_capacity(cap: usize) -> Self {
        Self {
            timestamps: Vec::with_capacity(cap),
            opens:      Vec::with_capacity(cap),
            highs:      Vec::with_capacity(cap),
            lows:       Vec::with_capacity(cap),
            closes:     Vec::with_capacity(cap),
            volumes:    Vec::with_capacity(cap),
            len:        0,
        }
    }

    pub fn push(&mut self, bar: &Bar) {
        self.timestamps.push(bar.timestamp);
        self.opens.push(bar.open);
        self.highs.push(bar.high);
        self.lows.push(bar.low);
        self.closes.push(bar.close);
        self.volumes.push(bar.volume);
        self.len += 1;
    }

    pub fn extend(&mut self, other: ColumnarBars) {
        self.timestamps.extend(other.timestamps);
        self.opens.extend(other.opens);
        self.highs.extend(other.highs);
        self.lows.extend(other.lows);
        self.closes.extend(other.closes);
        self.volumes.extend(other.volumes);
        self.len += other.len;
    }

    /// 截取 [start_ts, end_ts] 範圍內的資料
    pub fn filter_range(&self, start_ts: Timestamp, end_ts: Timestamp) -> ColumnarBars {
        let mut result = ColumnarBars::with_capacity(self.len);
        for i in 0..self.len {
            let ts = self.timestamps[i];
            if ts >= start_ts && ts <= end_ts {
                result.timestamps.push(ts);
                result.opens.push(self.opens[i]);
                result.highs.push(self.highs[i]);
                result.lows.push(self.lows[i]);
                result.closes.push(self.closes[i]);
                result.volumes.push(self.volumes[i]);
                result.len += 1;
            }
        }
        result
    }
}

/// TSDB 全域設定
#[derive(Debug, Clone)]
pub struct Config {
    /// MemTable 超過此大小就 flush 到 L0 SSTable（預設 64MB）
    pub memtable_size_bytes: usize,

    /// L0 超過此數量就觸發 Compaction（預設 4）
    pub l0_compaction_trigger: usize,

    /// 每個 symbol 是否使用獨立子目錄（預設 true）
    pub per_symbol_dir: bool,

    /// 是否啟用 WAL（預設 true）
    pub wal_enabled: bool,

    /// mmap 讀取的最大快取大小（預設 512MB）
    pub mmap_cache_bytes: usize,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            memtable_size_bytes:   64 * 1024 * 1024,
            l0_compaction_trigger: 4,
            per_symbol_dir:        true,
            wal_enabled:           true,
            mmap_cache_bytes:      512 * 1024 * 1024,
        }
    }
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

    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_symbol_from_str() {
        let sym = Symbol::from_str("AAPL").unwrap();
        assert_eq!(sym.as_str(), "AAPL");
        assert_eq!(sym.0, [b'A', b'A', b'P', b'L', b' ', b' ', b' ', b' ']);
    }

    #[test]
    fn test_symbol_too_long() {
        assert!(Symbol::from_str("TOOLONGSYM").is_err());
    }

    #[test]
    fn test_bar_roundtrip() {
        let bar = Bar {
            timestamp: 1704067200_000_000_000,
            open:   185.20,
            high:   185.50,
            low:    184.90,
            close:  185.35,
            volume: 1_000_000.0,
        };
        let bytes = bar.to_bytes();
        let bar2  = Bar::from_bytes(&bytes).unwrap();
        assert_eq!(bar.timestamp, bar2.timestamp);
        assert_eq!(bar.close,     bar2.close);
    }

    #[test]
    fn test_bar_size() {
        assert_eq!(Bar::SIZE, 48);
    }
}
