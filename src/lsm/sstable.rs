//! SSTable 讀寫器
//!
//! SSTable 檔案格式：
//! ┌─────────────────────────────────────────────────┐
//! │  Header (64 bytes)                              │
//! ├─────────────────────────────────────────────────┤
//! │  Block Index (num_blocks × 24 bytes)            │
//! ├─────────────────────────────────────────────────┤
//! │  Data Blocks (variable)                         │
//! └─────────────────────────────────────────────────┘
//!
//! 每個 Data Block 包含：
//!   total_block_len: u32
//!   num_rows:        u32
//!   [ts_len: u32][ts_data]
//!   [open_len: u32][open_data]
//!   [high_len: u32][high_data]
//!   [low_len: u32][low_data]
//!   [close_len: u32][close_data]
//!   [volume_len: u32][volume_data]

use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::Path;

use crate::encoding::{delta, gorilla};
use crate::types::{Bar, ColumnarBars, DataType, Error, Symbol, Timestamp};

const MAGIC:         [u8; 4] = *b"TSDB";
const VERSION:       u8      = 1;
const HEADER_SIZE:   usize   = 64;
const INDEX_ENTRY:   usize   = 24; // min_ts(8) + max_ts(8) + offset(8)
pub const ROWS_PER_BLOCK: usize = 4096;

// ─── Header ──────────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct SsTableHeader {
    pub symbol:     Symbol,
    pub min_ts:     Timestamp,
    pub max_ts:     Timestamp,
    pub num_blocks: u32,
    pub data_type:  DataType,
    pub checksum:   u32,
}

impl SsTableHeader {
    fn to_bytes(&self) -> [u8; HEADER_SIZE] {
        let mut buf = [0u8; HEADER_SIZE];
        buf[0..4].copy_from_slice(&MAGIC);
        buf[4] = VERSION;
        // [5..8] padding
        buf[8..16].copy_from_slice(&self.symbol.0);
        buf[16..24].copy_from_slice(&self.min_ts.to_le_bytes());
        buf[24..32].copy_from_slice(&self.max_ts.to_le_bytes());
        buf[32..36].copy_from_slice(&self.num_blocks.to_le_bytes());
        buf[36] = self.data_type.to_u8();
        // [37..40] padding
        buf[40..44].copy_from_slice(&self.checksum.to_le_bytes());
        // [44..64] padding
        buf
    }

    fn from_bytes(buf: &[u8]) -> Result<Self, Error> {
        if buf.len() < HEADER_SIZE {
            return Err(Error::Corruption("SSTable header too short".into()));
        }
        if &buf[0..4] != &MAGIC {
            return Err(Error::Corruption(format!(
                "SSTable magic mismatch: {:?}",
                &buf[0..4]
            )));
        }
        if buf[4] != VERSION {
            return Err(Error::Corruption(format!(
                "SSTable version mismatch: {}",
                buf[4]
            )));
        }
        let mut sym_bytes = [0u8; 8];
        sym_bytes.copy_from_slice(&buf[8..16]);
        let min_ts     = i64::from_le_bytes(buf[16..24].try_into().unwrap());
        let max_ts     = i64::from_le_bytes(buf[24..32].try_into().unwrap());
        let num_blocks = u32::from_le_bytes(buf[32..36].try_into().unwrap());
        let data_type  = DataType::from_u8(buf[36])?;
        let checksum   = u32::from_le_bytes(buf[40..44].try_into().unwrap());

        Ok(SsTableHeader {
            symbol: Symbol(sym_bytes),
            min_ts,
            max_ts,
            num_blocks,
            data_type,
            checksum,
        })
    }
}

// ─── Block Index Entry ────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy)]
pub struct BlockIndexEntry {
    pub min_ts:      Timestamp,
    pub max_ts:      Timestamp,
    pub file_offset: u64,
}

impl BlockIndexEntry {
    fn to_bytes(self) -> [u8; INDEX_ENTRY] {
        let mut buf = [0u8; INDEX_ENTRY];
        buf[0..8].copy_from_slice(&self.min_ts.to_le_bytes());
        buf[8..16].copy_from_slice(&self.max_ts.to_le_bytes());
        buf[16..24].copy_from_slice(&self.file_offset.to_le_bytes());
        buf
    }

    fn from_bytes(buf: &[u8]) -> Self {
        let min_ts = i64::from_le_bytes(buf[0..8].try_into().unwrap());
        let max_ts = i64::from_le_bytes(buf[8..16].try_into().unwrap());
        let file_offset = u64::from_le_bytes(buf[16..24].try_into().unwrap());
        BlockIndexEntry { min_ts, max_ts, file_offset }
    }
}

// ─── SSTable Builder ──────────────────────────────────────────────────────────

/// 累積 bars 並分 block 編碼
pub struct SsTableBuilder {
    symbol:        Symbol,
    data_type:     DataType,
    // 目前 block 的 bar 緩衝
    pending:       Vec<Bar>,
    // 已編碼的 block bytes + index 資訊
    blocks:        Vec<(BlockIndexEntry, Vec<u8>)>,
    global_min_ts: Timestamp,
    global_max_ts: Timestamp,
}

impl SsTableBuilder {
    pub fn new(symbol: Symbol, data_type: DataType) -> Self {
        SsTableBuilder {
            symbol,
            data_type,
            pending:       Vec::new(),
            blocks:        Vec::new(),
            global_min_ts: i64::MAX,
            global_max_ts: i64::MIN,
        }
    }

    /// 新增一個 Bar
    pub fn add_bar(&mut self, bar: &Bar) -> Result<(), Error> {
        if self.global_min_ts > bar.timestamp {
            self.global_min_ts = bar.timestamp;
        }
        if self.global_max_ts < bar.timestamp {
            self.global_max_ts = bar.timestamp;
        }
        self.pending.push(*bar);
        if self.pending.len() >= ROWS_PER_BLOCK {
            self.flush_block()?;
        }
        Ok(())
    }

    /// 完成並寫入檔案，回傳讀取器
    pub fn finish(mut self, path: &Path) -> Result<SsTableReader, Error> {
        // flush 剩餘的 pending bars
        if !self.pending.is_empty() {
            self.flush_block()?;
        }
        if self.blocks.is_empty() {
            return Err(Error::Encoding("Cannot write empty SSTable".into()));
        }

        // 計算各區域的偏移量
        let num_blocks    = self.blocks.len() as u32;
        let index_size    = self.blocks.len() * INDEX_ENTRY;
        let data_start    = HEADER_SIZE + index_size;

        // 更新 block index 的 file_offset（相對於 data_start）
        let mut offset = data_start as u64;
        let mut index_entries = Vec::new();
        let mut block_data    = Vec::new();
        for (mut entry, data) in self.blocks {
            entry.file_offset = offset;
            offset += data.len() as u64;
            block_data.push(data.clone());
            index_entries.push(entry);
        }

        // 計算 block index 的 CRC32
        let mut index_bytes = Vec::with_capacity(index_size);
        for entry in &index_entries {
            index_bytes.extend_from_slice(&entry.to_bytes());
        }
        let checksum = crc32fast::hash(&index_bytes);

        let header = SsTableHeader {
            symbol:     self.symbol,
            min_ts:     self.global_min_ts,
            max_ts:     self.global_max_ts,
            num_blocks,
            data_type:  self.data_type,
            checksum,
        };

        // 建立父目錄
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }

        let file = OpenOptions::new().write(true).create(true).truncate(true).open(path)?;
        let mut writer = BufWriter::new(file);
        writer.write_all(&header.to_bytes())?;
        writer.write_all(&index_bytes)?;
        for data in &block_data {
            writer.write_all(data)?;
        }
        writer.flush()?;

        SsTableReader::open(path)
    }

    /// 將 pending 中的 bars 編碼成一個 block
    fn flush_block(&mut self) -> Result<(), Error> {
        let bars = std::mem::take(&mut self.pending);
        let n = bars.len();
        if n == 0 {
            return Ok(());
        }

        let min_ts = bars.first().unwrap().timestamp;
        let max_ts = bars.last().unwrap().timestamp;

        // 分解成各欄位
        let timestamps: Vec<Timestamp> = bars.iter().map(|b| b.timestamp).collect();
        let opens:      Vec<f64>       = bars.iter().map(|b| b.open).collect();
        let highs:      Vec<f64>       = bars.iter().map(|b| b.high).collect();
        let lows:       Vec<f64>       = bars.iter().map(|b| b.low).collect();
        let closes:     Vec<f64>       = bars.iter().map(|b| b.close).collect();
        let volumes:    Vec<f64>       = bars.iter().map(|b| b.volume).collect();

        // 編碼
        let ts_enc     = delta::encode_timestamps(&timestamps);
        let open_enc   = gorilla::encode_floats(&opens);
        let high_enc   = gorilla::encode_floats(&highs);
        let low_enc    = gorilla::encode_floats(&lows);
        let close_enc  = gorilla::encode_floats(&closes);
        let volume_enc = gorilla::encode_floats(&volumes);

        // 序列化 block：[num_rows:4][ts_len:4][ts...][open_len:4][open...]...
        let mut block = Vec::new();
        write_u32(&mut block, n as u32);
        write_framed(&mut block, &ts_enc);
        write_framed(&mut block, &open_enc);
        write_framed(&mut block, &high_enc);
        write_framed(&mut block, &low_enc);
        write_framed(&mut block, &close_enc);
        write_framed(&mut block, &volume_enc);

        // 包裝 total_len 前綴
        let total_len = block.len() as u32;
        let mut framed_block = Vec::with_capacity(4 + block.len());
        framed_block.extend_from_slice(&total_len.to_le_bytes());
        framed_block.extend(block);

        let entry = BlockIndexEntry {
            min_ts,
            max_ts,
            file_offset: 0, // 稍後在 finish() 中更新
        };
        self.blocks.push((entry, framed_block));
        Ok(())
    }
}

// ─── SSTable Reader ───────────────────────────────────────────────────────────

pub struct SsTableReader {
    /// 全檔案內容（mmap 或 buffer）
    data:   Vec<u8>,
    pub header: SsTableHeader,
    pub index:  Vec<BlockIndexEntry>,
}

impl SsTableReader {
    /// 從檔案載入 SSTable（使用 mmap 零複製）
    pub fn open(path: &Path) -> Result<Self, Error> {
        let file = File::open(path)?;
        let data = unsafe {
            memmap2::Mmap::map(&file)?
        };
        Self::from_bytes(data.as_ref().to_vec())
    }

    /// 從 bytes 解析（測試或小檔案用）
    pub fn from_bytes(data: Vec<u8>) -> Result<Self, Error> {
        if data.len() < HEADER_SIZE {
            return Err(Error::Corruption("File too small for header".into()));
        }
        let header = SsTableHeader::from_bytes(&data[0..HEADER_SIZE])?;
        let num_blocks = header.num_blocks as usize;
        let index_size = num_blocks * INDEX_ENTRY;
        let index_start = HEADER_SIZE;
        let index_end   = index_start + index_size;

        if data.len() < index_end {
            return Err(Error::Corruption("File too small for block index".into()));
        }

        // 驗證 checksum
        let computed = crc32fast::hash(&data[index_start..index_end]);
        if computed != header.checksum {
            return Err(Error::Corruption(format!(
                "SSTable checksum mismatch: expected {:#010x}, got {:#010x}",
                header.checksum, computed
            )));
        }

        let mut index = Vec::with_capacity(num_blocks);
        for i in 0..num_blocks {
            let off = index_start + i * INDEX_ENTRY;
            index.push(BlockIndexEntry::from_bytes(&data[off..off + INDEX_ENTRY]));
        }

        Ok(SsTableReader { data, header, index })
    }

    /// 取得時間範圍（O(1)）
    pub fn time_range(&self) -> (Timestamp, Timestamp) {
        (self.header.min_ts, self.header.max_ts)
    }

    /// 範圍查詢：只讀取與 [start_ts, end_ts] 有交集的 Block
    pub fn query_range(
        &self,
        start_ts: Timestamp,
        end_ts:   Timestamp,
    ) -> Result<ColumnarBars, Error> {
        let mut result = ColumnarBars::new();

        // 快速過濾：此 SSTable 完全不在範圍內
        if self.header.max_ts < start_ts || self.header.min_ts > end_ts {
            return Ok(result);
        }

        // Binary search 找第一個可能有交集的 block
        let first_block = self.index.partition_point(|e| e.max_ts < start_ts);

        for entry in &self.index[first_block..] {
            // 超過查詢範圍，停止
            if entry.min_ts > end_ts {
                break;
            }
            // 解碼此 block
            let block_data = self.read_block_at(entry.file_offset as usize)?;
            let partial = decode_block(&block_data, start_ts, end_ts)?;
            result.extend(partial);
        }
        Ok(result)
    }

    fn read_block_at(&self, offset: usize) -> Result<&[u8], Error> {
        if offset + 4 > self.data.len() {
            return Err(Error::Corruption(format!("Block offset {offset} out of bounds")));
        }
        let total_len = u32::from_le_bytes(self.data[offset..offset + 4].try_into().unwrap()) as usize;
        let block_start = offset + 4;
        let block_end   = block_start + total_len;
        if block_end > self.data.len() {
            return Err(Error::Corruption(format!(
                "Block data at {offset} extends beyond file"
            )));
        }
        Ok(&self.data[block_start..block_end])
    }
}

// ─── Block Codec ──────────────────────────────────────────────────────────────

/// 解碼一個 block，可選地過濾時間範圍
fn decode_block(
    data:     &[u8],
    start_ts: Timestamp,
    end_ts:   Timestamp,
) -> Result<ColumnarBars, Error> {
    let mut pos = 0;

    let num_rows = read_u32(data, &mut pos)? as usize;
    let ts_data  = read_framed(data, &mut pos)?;
    let open_d   = read_framed(data, &mut pos)?;
    let high_d   = read_framed(data, &mut pos)?;
    let low_d    = read_framed(data, &mut pos)?;
    let close_d  = read_framed(data, &mut pos)?;
    let volume_d = read_framed(data, &mut pos)?;

    let timestamps = delta::decode_timestamps(ts_data, num_rows)?;
    let opens      = gorilla::decode_floats(open_d,   num_rows)?;
    let highs      = gorilla::decode_floats(high_d,   num_rows)?;
    let lows       = gorilla::decode_floats(low_d,    num_rows)?;
    let closes     = gorilla::decode_floats(close_d,  num_rows)?;
    let volumes    = gorilla::decode_floats(volume_d, num_rows)?;

    let mut result = ColumnarBars::with_capacity(num_rows);
    for i in 0..num_rows {
        let ts = timestamps[i];
        if ts >= start_ts && ts <= end_ts {
            result.timestamps.push(ts);
            result.opens.push(opens[i]);
            result.highs.push(highs[i]);
            result.lows.push(lows[i]);
            result.closes.push(closes[i]);
            result.volumes.push(volumes[i]);
            result.len += 1;
        }
    }
    Ok(result)
}

// ─── 序列化工具 ───────────────────────────────────────────────────────────────

#[inline]
fn write_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}

/// 寫入 [len: u32][data...]
#[inline]
fn write_framed(out: &mut Vec<u8>, data: &[u8]) {
    write_u32(out, data.len() as u32);
    out.extend_from_slice(data);
}

#[inline]
fn read_u32(data: &[u8], pos: &mut usize) -> Result<u32, Error> {
    if *pos + 4 > data.len() {
        return Err(Error::Corruption(format!("read_u32 at pos {} OOB", pos)));
    }
    let v = u32::from_le_bytes(data[*pos..*pos + 4].try_into().unwrap());
    *pos += 4;
    Ok(v)
}

/// 讀取 [len: u32][data...]，回傳 data 的切片
fn read_framed<'a>(data: &'a [u8], pos: &mut usize) -> Result<&'a [u8], Error> {
    let len = read_u32(data, pos)? as usize;
    if *pos + len > data.len() {
        return Err(Error::Corruption(format!(
            "read_framed at pos {} len {} OOB",
            pos, len
        )));
    }
    let slice = &data[*pos..*pos + len];
    *pos += len;
    Ok(slice)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn make_bars(n: usize, base_ts: i64) -> Vec<Bar> {
        (0..n).map(|i| Bar {
            timestamp: base_ts + i as i64 * 60_000_000_000,
            open:      185.0 + i as f64 * 0.01,
            high:      185.1 + i as f64 * 0.01,
            low:       184.9 + i as f64 * 0.01,
            close:     185.05 + i as f64 * 0.01,
            volume:    10000.0 + i as f64,
        }).collect()
    }

    #[test]
    fn test_write_and_read_small() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("test.sst");
        let sym = Symbol::from_str("AAPL").unwrap();
        let bars = make_bars(10, 1_704_067_200_000_000_000);

        let mut builder = SsTableBuilder::new(sym, DataType::Bar);
        for b in &bars {
            builder.add_bar(b).unwrap();
        }
        let reader = builder.finish(&path).unwrap();
        let (min_ts, max_ts) = reader.time_range();
        assert_eq!(min_ts, bars.first().unwrap().timestamp);
        assert_eq!(max_ts, bars.last().unwrap().timestamp);

        let result = reader.query_range(min_ts, max_ts).unwrap();
        assert_eq!(result.len, 10);
        for i in 0..10 {
            assert_eq!(result.timestamps[i], bars[i].timestamp);
            assert!((result.closes[i] - bars[i].close).abs() < 1e-9);
        }
    }

    #[test]
    fn test_write_and_read_multiple_blocks() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("big.sst");
        let sym = Symbol::from_str("MSFT").unwrap();
        // 超過一個 block（4096 rows）
        let bars = make_bars(5000, 1_704_067_200_000_000_000);

        let mut builder = SsTableBuilder::new(sym, DataType::Bar);
        for b in &bars {
            builder.add_bar(b).unwrap();
        }
        let reader = builder.finish(&path).unwrap();
        assert_eq!(reader.header.num_blocks, 2); // 4096 + 904

        let result = reader.query_range(i64::MIN, i64::MAX).unwrap();
        assert_eq!(result.len, 5000);
    }

    #[test]
    fn test_range_query_partial() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("range.sst");
        let sym  = Symbol::from_str("TSLA").unwrap();
        let bars = make_bars(100, 1_000);

        let mut builder = SsTableBuilder::new(sym, DataType::Bar);
        for b in &bars {
            builder.add_bar(b).unwrap();
        }
        let reader = builder.finish(&path).unwrap();

        // 只查詢前 10 個
        let end_ts = bars[9].timestamp;
        let result = reader.query_range(1_000, end_ts).unwrap();
        assert_eq!(result.len, 10);
    }
}
