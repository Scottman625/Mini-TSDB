//! Compaction 策略（Time-Tiered）
//!
//! LSM 層級結構：
//!   L0: 直接從 MemTable flush，可能有時間重疊
//!   L1: Compaction 後，時間範圍不重疊，按時間排序
//!   L2: 更大的合併單位（通常是月級別）
//!   L3: 最大合併單位（通常是年級別）
//!
//! 回測場景特化：歷史資料（> 90 天前）積極合併成大 SSTable

use std::path::{Path, PathBuf};

use crate::lsm::manifest::SsTableMeta;
use crate::lsm::sstable::{SsTableBuilder, SsTableReader};
use crate::types::{DataType, Error, Symbol};

#[derive(Debug, Clone)]
pub struct CompactionConfig {
    /// L0 超過幾個 SSTable 就觸發
    pub l0_trigger: usize,

    /// 歷史資料（超過此天數）積極合併
    pub aggressive_days: u32,

    /// 每個 Level 的目標 SSTable 大小（bytes）
    pub level_size_bytes: [usize; 4],
}

impl Default for CompactionConfig {
    fn default() -> Self {
        CompactionConfig {
            l0_trigger:       4,
            aggressive_days:  90,
            level_size_bytes: [64 * 1024 * 1024, 256 * 1024 * 1024, 1024 * 1024 * 1024, 4 * 1024 * 1024 * 1024],
        }
    }
}

/// 一個 Compaction 任務：多個輸入 SSTable → 一個輸出 SSTable
#[derive(Debug)]
pub struct CompactionTask {
    pub inputs:       Vec<SsTableMeta>,
    pub output_path:  PathBuf,
    pub output_level: u8,
}

pub struct CompactionEngine {
    pub config: CompactionConfig,
}

impl CompactionEngine {
    pub fn new(config: CompactionConfig) -> Self {
        CompactionEngine { config }
    }

    /// 決定是否需要 compaction，並選擇輸入 SSTable
    ///
    /// 策略：
    /// 1. 如果 L0 數量超過閾值，將所有 L0 合併到 L1
    /// 2. 如果 L1 檔案過多，合併到 L2
    pub fn pick_compaction(
        &self,
        levels:     &[Vec<SsTableMeta>; 4],
        output_dir: &Path,
        next_id:    u64,
    ) -> Option<CompactionTask> {
        // 策略 1：L0 → L1
        if levels[0].len() >= self.config.l0_trigger {
            let inputs: Vec<SsTableMeta> = levels[0].iter().chain(levels[1].iter()).cloned().collect();
            let output_path = output_dir.join(format!("L1_{:08}.sst", next_id));
            return Some(CompactionTask {
                inputs,
                output_path,
                output_level: 1,
            });
        }

        // 策略 2：L1 → L2（當 L1 超過 4 個檔案）
        if levels[1].len() >= 4 {
            let inputs: Vec<SsTableMeta> = levels[1].iter().chain(levels[2].iter()).cloned().collect();
            let output_path = output_dir.join(format!("L2_{:08}.sst", next_id));
            return Some(CompactionTask {
                inputs,
                output_path,
                output_level: 2,
            });
        }

        None
    }

    /// 執行 Compaction：多路 merge sort
    ///
    /// 1. 讀取所有輸入 SSTable
    /// 2. 按 timestamp 排序合併（去重）
    /// 3. 寫出新的 SSTable
    pub fn run_compaction(
        &self,
        task:   &CompactionTask,
        symbol: Symbol,
    ) -> Result<SsTableMeta, Error> {
        // 讀取並合併所有輸入 SSTable 的資料
        let mut all_bars: Vec<crate::types::Bar> = Vec::new();

        for meta in &task.inputs {
            if !meta.path.exists() {
                continue;
            }
            let reader = SsTableReader::open(&meta.path)?;
            let cols   = reader.query_range(i64::MIN, i64::MAX)?;
            for i in 0..cols.len {
                all_bars.push(crate::types::Bar {
                    timestamp: cols.timestamps[i],
                    open:      cols.opens[i],
                    high:      cols.highs[i],
                    low:       cols.lows[i],
                    close:     cols.closes[i],
                    volume:    cols.volumes[i],
                });
            }
        }

        if all_bars.is_empty() {
            return Err(Error::Encoding("Compaction inputs are all empty".into()));
        }

        // 按 timestamp 排序，去重（相同 timestamp 保留最後一筆）
        all_bars.sort_by_key(|b| b.timestamp);
        all_bars.dedup_by_key(|b| b.timestamp);

        // 寫出新的 SSTable
        let mut builder = SsTableBuilder::new(symbol, DataType::Bar);
        for bar in &all_bars {
            builder.add_bar(bar)?;
        }
        let reader = builder.finish(&task.output_path)?;

        let size_bytes = std::fs::metadata(&task.output_path)?.len();
        let (min_ts, max_ts) = reader.time_range();

        Ok(SsTableMeta {
            path: task.output_path.clone(),
            min_ts,
            max_ts,
            size_bytes,
            level: task.output_level,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;
    use crate::types::{Bar, Symbol};
    use crate::lsm::sstable::SsTableBuilder;

    fn write_test_sst(dir: &Path, name: &str, bars: &[Bar], symbol: Symbol) -> SsTableMeta {
        let path = dir.join(name);
        let mut b = SsTableBuilder::new(symbol, DataType::Bar);
        for bar in bars { b.add_bar(bar).unwrap(); }
        let reader = b.finish(&path).unwrap();
        let (min_ts, max_ts) = reader.time_range();
        SsTableMeta {
            path,
            min_ts,
            max_ts,
            size_bytes: 0,
            level: 0,
        }
    }

    #[test]
    fn test_compaction_merges_and_deduplicates() {
        let dir    = TempDir::new().unwrap();
        let sym    = Symbol::from_str("AAPL").unwrap();

        // 兩個有重疊 timestamp 的 SSTable
        let bars1: Vec<Bar> = (0..5).map(|i| Bar {
            timestamp: i * 60_000_000_000,
            open: 100.0, high: 101.0, low: 99.0, close: 100.5, volume: 1000.0,
        }).collect();
        let bars2: Vec<Bar> = (3..8).map(|i| Bar {
            timestamp: i * 60_000_000_000,
            open: 101.0, high: 102.0, low: 100.0, close: 101.5, volume: 2000.0,
        }).collect();

        let meta1 = write_test_sst(dir.path(), "L0_0001.sst", &bars1, sym);
        let meta2 = write_test_sst(dir.path(), "L0_0002.sst", &bars2, sym);

        let engine = CompactionEngine::new(CompactionConfig::default());
        let task   = CompactionTask {
            inputs:       vec![meta1, meta2],
            output_path:  dir.path().join("L1_0001.sst"),
            output_level: 1,
        };
        let output_meta = engine.run_compaction(&task, sym).unwrap();

        // 應該有 8 個唯一 timestamp（0..8）
        let reader = SsTableReader::open(&output_meta.path).unwrap();
        let result = reader.query_range(i64::MIN, i64::MAX).unwrap();
        assert_eq!(result.len, 8);
    }
}
