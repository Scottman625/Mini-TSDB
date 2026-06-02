//! MemTable：記憶體寫入緩衝
//!
//! 使用 BTreeMap 保持按 Timestamp 有序，方便 flush 時直接輸出有序資料。
//! Key = Timestamp，Value = serialized Bar/Tick bytes。

use std::collections::BTreeMap;
use crate::types::{Bar, DataType, Error, Symbol, Timestamp};
use crate::lsm::sstable::SsTableBuilder;

pub struct MemTable {
    /// timestamp → record bytes（Bar = 48 bytes）
    inner:          BTreeMap<Timestamp, Vec<u8>>,
    size_bytes:     usize,
    pub symbol:     Symbol,
    pub data_type:  DataType,
}

impl MemTable {
    pub fn new(symbol: Symbol, data_type: DataType) -> Self {
        MemTable {
            inner:      BTreeMap::new(),
            size_bytes: 0,
            symbol,
            data_type,
        }
    }

    /// 插入一筆 record（bytes 為序列化後的 Bar 或 Tick）
    pub fn insert(&mut self, ts: Timestamp, record: Vec<u8>) -> Result<(), Error> {
        let len = record.len();
        // 如果同一個 ts 已存在，更新
        if let Some(old) = self.inner.insert(ts, record) {
            self.size_bytes -= old.len();
        }
        self.size_bytes += len;
        Ok(())
    }

    /// 插入一個 Bar
    pub fn insert_bar(&mut self, bar: &Bar) -> Result<(), Error> {
        self.insert(bar.timestamp, bar.to_bytes().to_vec())
    }

    /// 超過閾值時回傳 true，觸發 flush
    pub fn should_flush(&self, threshold: usize) -> bool {
        self.size_bytes >= threshold
    }

    pub fn size_bytes(&self) -> usize {
        self.size_bytes
    }

    pub fn len(&self) -> usize {
        self.inner.len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    /// 時間範圍（min_ts, max_ts），若空則回傳 None
    pub fn time_range(&self) -> Option<(Timestamp, Timestamp)> {
        let min = self.inner.keys().next()?;
        let max = self.inner.keys().next_back()?;
        Some((*min, *max))
    }

    /// 範圍查詢，回傳 [start, end] 之間的 bars（有序）
    pub fn range_bars(
        &self,
        start: Timestamp,
        end:   Timestamp,
    ) -> impl Iterator<Item = (Timestamp, &[u8])> {
        self.inner
            .range(start..=end)
            .map(|(k, v)| (*k, v.as_slice()))
    }

    /// 將 MemTable 全部資料轉成 SsTableBuilder（含 encoding）
    pub fn flush_to_sstable(&self) -> Result<SsTableBuilder, Error> {
        let mut builder = SsTableBuilder::new(self.symbol, self.data_type);
        for (_ts, bytes) in &self.inner {
            match self.data_type {
                DataType::Bar => {
                    let bar = Bar::from_bytes(bytes)?;
                    builder.add_bar(&bar)?;
                }
                DataType::Tick => {
                    // Tick 暫不壓縮，直接寫入
                    return Err(Error::Encoding("Tick flush not yet implemented".into()));
                }
            }
        }
        Ok(builder)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Symbol;

    fn make_bar(ts: i64, price: f64) -> Bar {
        Bar { timestamp: ts, open: price, high: price + 0.1, low: price - 0.1, close: price, volume: 1000.0 }
    }

    #[test]
    fn test_insert_and_range() {
        let sym  = Symbol::from_str("AAPL").unwrap();
        let mut mt = MemTable::new(sym, DataType::Bar);
        for i in 0..10i64 {
            mt.insert_bar(&make_bar(i * 60, 185.0 + i as f64 * 0.1)).unwrap();
        }
        assert_eq!(mt.len(), 10);
        let ranged: Vec<_> = mt.range_bars(120, 420).collect();
        assert_eq!(ranged.len(), 6); // ts=120,180,240,300,360,420
    }

    #[test]
    fn test_should_flush() {
        let sym  = Symbol::from_str("AAPL").unwrap();
        let mut mt = MemTable::new(sym, DataType::Bar);
        assert!(!mt.should_flush(1024));
        // 插入足夠多資料
        for i in 0..100i64 {
            mt.insert_bar(&make_bar(i, 100.0)).unwrap();
        }
        // 100 bars × 48 bytes = 4800 bytes
        assert!(mt.should_flush(4000));
        assert!(!mt.should_flush(10000));
    }
}
