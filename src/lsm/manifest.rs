//! LSM Manifest：追蹤每個 Symbol 各 Level 的 SSTable 清單
//!
//! 持久化到 `{data_dir}/MANIFEST.json`，使用 serde_json 序列化。

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::types::{Error, Symbol, Timestamp};

/// SSTable 的元資料（不含資料本身）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SsTableMeta {
    pub path:       PathBuf,
    pub min_ts:     Timestamp,
    pub max_ts:     Timestamp,
    pub size_bytes: u64,
    pub level:      u8,
}

/// 每個 Symbol 的 LSM 狀態快照
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LsmManifest {
    pub symbol: String,
    /// 4 個 Level：L0, L1, L2, L3
    pub levels: [Vec<SsTableMeta>; 4],
    /// 最後一個 WAL 路徑（啟動時用於 replay）
    pub wal_path: Option<PathBuf>,
}

impl LsmManifest {
    pub fn new(symbol: Symbol) -> Self {
        LsmManifest {
            symbol:   symbol.to_string(),
            levels:   Default::default(),
            wal_path: None,
        }
    }

    /// 持久化到 `{data_dir}/MANIFEST.json`
    pub fn save(&self, data_dir: &Path) -> Result<(), Error> {
        let path = data_dir.join("MANIFEST.json");
        let json = serde_json::to_string_pretty(self)?;
        std::fs::write(&path, json)?;
        Ok(())
    }

    /// 從 `{data_dir}/MANIFEST.json` 載入，若不存在則回傳空 manifest
    pub fn load(data_dir: &Path, symbol: Symbol) -> Result<Self, Error> {
        let path = data_dir.join("MANIFEST.json");
        if !path.exists() {
            return Ok(LsmManifest::new(symbol));
        }
        let json = std::fs::read_to_string(&path)?;
        let manifest: LsmManifest = serde_json::from_str(&json)?;
        Ok(manifest)
    }

    /// 新增一個 SSTable 到指定 level
    pub fn add_sstable(&mut self, level: u8, meta: SsTableMeta) {
        let l = level.min(3) as usize;
        self.levels[l].push(meta);
        // 保持按 min_ts 排序
        self.levels[l].sort_by_key(|m| m.min_ts);
    }

    /// 移除一批 SSTable（compaction 完成後使用）
    pub fn remove_sstables(&mut self, paths: &[PathBuf]) {
        for level in &mut self.levels {
            level.retain(|m| !paths.contains(&m.path));
        }
    }

    /// 取得給定 level 的所有 SSTable meta
    pub fn level(&self, level: u8) -> &[SsTableMeta] {
        &self.levels[level.min(3) as usize]
    }

    /// L0 的數量
    pub fn l0_count(&self) -> usize {
        self.levels[0].len()
    }

    /// 所有 level 的 SSTable 總數
    pub fn total_sstables(&self) -> usize {
        self.levels.iter().map(|l| l.len()).sum()
    }

    /// 取得可能與 [start_ts, end_ts] 有交集的所有 SSTable meta
    pub fn get_relevant(&self, start_ts: Timestamp, end_ts: Timestamp) -> Vec<&SsTableMeta> {
        self.levels
            .iter()
            .flatten()
            .filter(|m| m.max_ts >= start_ts && m.min_ts <= end_ts)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn test_save_load() {
        let dir = TempDir::new().unwrap();
        let sym = Symbol::from_str("AAPL").unwrap();
        let mut manifest = LsmManifest::new(sym);
        manifest.add_sstable(0, SsTableMeta {
            path:       dir.path().join("0001.sst"),
            min_ts:     1000,
            max_ts:     2000,
            size_bytes: 4096,
            level:      0,
        });
        manifest.save(dir.path()).unwrap();
        let loaded = LsmManifest::load(dir.path(), sym).unwrap();
        assert_eq!(loaded.l0_count(), 1);
        assert_eq!(loaded.levels[0][0].min_ts, 1000);
    }
}
