//! Write-Ahead Log（WAL）
//!
//! 防止 MemTable 資料在 crash 時遺失。
//!
//! 寫入流程：
//!   1. 先寫 WAL（append-only，極快）
//!   2. 再寫 MemTable（記憶體操作）
//!   3. MemTable flush 後，對應的 WAL segment 可以刪除
//!
//! WAL Entry 格式：
//!   [length: u32 LE][checksum: u32 LE (CRC32 of data)][symbol: u8×8][data: u8×length]

use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::types::{Error, Symbol};

const ENTRY_HEADER_SIZE: usize = 16; // 4 (length) + 4 (checksum) + 8 (symbol)

pub struct Wal {
    writer:     BufWriter<File>,
    path:       PathBuf,
    size_bytes: u64,
}

impl Wal {
    /// 建立或開啟 WAL 檔案（append 模式）
    pub fn open(path: &Path) -> Result<Self, Error> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)?;
        let size_bytes = file.metadata()?.len();
        Ok(Wal {
            writer: BufWriter::new(file),
            path:   path.to_path_buf(),
            size_bytes,
        })
    }

    /// 追加一筆 entry
    pub fn append(&mut self, symbol: Symbol, data: &[u8]) -> Result<(), Error> {
        let length    = data.len() as u32;
        let checksum  = crc32fast::hash(data);

        self.writer.write_all(&length.to_le_bytes())?;
        self.writer.write_all(&checksum.to_le_bytes())?;
        self.writer.write_all(&symbol.0)?;
        self.writer.write_all(data)?;
        self.writer.flush()?;

        self.size_bytes += (ENTRY_HEADER_SIZE + data.len()) as u64;
        Ok(())
    }

    /// 啟動時 replay，重建 MemTable 資料
    /// 回傳 Vec<(Symbol, data_bytes)>
    pub fn replay(&self) -> Result<Vec<(Symbol, Vec<u8>)>, Error> {
        let mut file = File::open(&self.path)?;
        file.seek(SeekFrom::Start(0))?;
        let mut entries = Vec::new();

        loop {
            // 讀取 length
            let mut len_buf = [0u8; 4];
            match file.read_exact(&mut len_buf) {
                Ok(_)  => {}
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
                Err(e) => return Err(Error::Io(e)),
            }
            let length = u32::from_le_bytes(len_buf) as usize;

            // 讀取 checksum
            let mut chk_buf = [0u8; 4];
            file.read_exact(&mut chk_buf)?;
            let checksum = u32::from_le_bytes(chk_buf);

            // 讀取 symbol
            let mut sym_buf = [0u8; 8];
            file.read_exact(&mut sym_buf)?;
            let symbol = Symbol(sym_buf);

            // 讀取 data
            let mut data = vec![0u8; length];
            file.read_exact(&mut data)?;

            // 驗證 checksum
            let computed = crc32fast::hash(&data);
            if computed != checksum {
                return Err(Error::Corruption(format!(
                    "WAL entry checksum mismatch for symbol {}: expected {:#010x}, got {:#010x}",
                    symbol, checksum, computed
                )));
            }

            entries.push((symbol, data));
        }
        Ok(entries)
    }

    /// MemTable flush 完成後，刪除此 WAL
    pub fn delete(self) -> Result<(), Error> {
        drop(self.writer);
        std::fs::remove_file(&self.path)?;
        Ok(())
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn size_bytes(&self) -> u64 {
        self.size_bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;
    use crate::types::Bar;

    #[test]
    fn test_wal_append_replay() {
        let dir    = TempDir::new().unwrap();
        let path   = dir.path().join("test.wal");
        let sym    = Symbol::from_str("AAPL").unwrap();
        let mut wal = Wal::open(&path).unwrap();

        let bar1 = Bar { timestamp: 1000, open: 100.0, high: 101.0, low: 99.0, close: 100.5, volume: 1000.0 };
        let bar2 = Bar { timestamp: 2000, open: 101.0, high: 102.0, low: 100.0, close: 101.5, volume: 2000.0 };

        wal.append(sym, &bar1.to_bytes()).unwrap();
        wal.append(sym, &bar2.to_bytes()).unwrap();
        drop(wal);

        let wal2   = Wal::open(&path).unwrap();
        let entries = wal2.replay().unwrap();
        assert_eq!(entries.len(), 2);
        let r1 = Bar::from_bytes(&entries[0].1).unwrap();
        assert_eq!(r1.timestamp, 1000);
        assert_eq!(entries[1].0, sym);
    }

    #[test]
    fn test_wal_delete() {
        let dir  = TempDir::new().unwrap();
        let path = dir.path().join("del.wal");
        let wal  = Wal::open(&path).unwrap();
        assert!(path.exists());
        wal.delete().unwrap();
        assert!(!path.exists());
    }
}
