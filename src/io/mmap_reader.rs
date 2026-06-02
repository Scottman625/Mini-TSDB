//! mmap 零複製讀取器
//!
//! 使用 memmap2 將 SSTable 檔案映射到虛擬記憶體，
//! 讀取時不需要 syscall，直接存取 page cache。

use std::path::Path;

use memmap2::Mmap;

use crate::lsm::sstable::SsTableReader;
use crate::types::Error;

/// 以 mmap 開啟 SSTable
pub fn open_sstable_mmap(path: &Path) -> Result<SsTableReader, Error> {
    let file = std::fs::File::open(path)?;
    let mmap = unsafe { Mmap::map(&file)? };
    // SsTableReader::from_bytes 接受 Vec<u8>，這裡複製一次
    // 進階做法：直接持有 Mmap 而不複製
    let data = mmap.as_ref().to_vec();
    SsTableReader::from_bytes(data)
}

/// MmapReader：持有 Mmap 的零複製讀取器
///
/// 比 open_sstable_mmap 更節省記憶體（不複製整個檔案）
pub struct MmapReader {
    _file: std::fs::File,
    mmap:  Mmap,
}

impl MmapReader {
    pub fn open(path: &Path) -> Result<Self, Error> {
        let file = std::fs::File::open(path)?;
        let mmap = unsafe { Mmap::map(&file)? };
        Ok(MmapReader { _file: file, mmap })
    }

    /// 取得原始 bytes
    pub fn as_bytes(&self) -> &[u8] {
        &self.mmap
    }

    pub fn len(&self) -> usize {
        self.mmap.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;
    use crate::types::{Bar, DataType, Symbol};
    use crate::lsm::sstable::SsTableBuilder;

    #[test]
    fn test_mmap_open_sstable() {
        let dir  = TempDir::new().unwrap();
        let path = dir.path().join("mmap_test.sst");
        let sym  = Symbol::from_str("AAPL").unwrap();

        let mut builder = SsTableBuilder::new(sym, DataType::Bar);
        for i in 0..10i64 {
            builder.add_bar(&Bar {
                timestamp: i * 60_000_000_000,
                open: 100.0, high: 101.0, low: 99.0, close: 100.5, volume: 1000.0,
            }).unwrap();
        }
        builder.finish(&path).unwrap();

        let reader = open_sstable_mmap(&path).unwrap();
        let result = reader.query_range(0, 9 * 60_000_000_000).unwrap();
        assert_eq!(result.len, 10);
    }
}
