//! 全域 Symbol 索引
//!
//! 快速判斷 symbol 是否存在，以及取得對應的 SSTable 清單。
//! 持久化到 `{root}/SYMBOL_INDEX.json`。

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::RwLock;

use serde::{Deserialize, Serialize};

use crate::types::{Error, Symbol, Timestamp};

/// 每個 Symbol 的全域元資料
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SymbolMeta {
    /// 此 symbol 的資料根目錄
    pub data_dir: PathBuf,

    /// 最早有資料的時間戳（從 SSTable 推導）
    pub min_ts: Timestamp,

    /// 最新有資料的時間戳
    pub max_ts: Timestamp,
}

/// 持久化用的索引結構（symbol 字串 → SymbolMeta）
#[derive(Debug, Default, Serialize, Deserialize)]
struct IndexSnapshot {
    entries: HashMap<String, SymbolMeta>,
}

/// 全域 Symbol 索引（執行緒安全）
pub struct SymbolIndex {
    entries: RwLock<HashMap<Symbol, SymbolMeta>>,
}

impl SymbolIndex {
    pub fn new() -> Self {
        SymbolIndex { entries: RwLock::new(HashMap::new()) }
    }

    /// 從磁碟載入
    pub fn load(path: &Path) -> Result<Self, Error> {
        if !path.exists() {
            return Ok(Self::new());
        }
        let json = std::fs::read_to_string(path)?;
        let snapshot: IndexSnapshot = serde_json::from_str(&json)?;
        let mut map = HashMap::new();
        for (sym_str, meta) in snapshot.entries {
            let sym = Symbol::from_str(&sym_str)?;
            map.insert(sym, meta);
        }
        Ok(SymbolIndex { entries: RwLock::new(map) })
    }

    /// 持久化到磁碟
    pub fn persist(&self, path: &Path) -> Result<(), Error> {
        let entries = self.entries.read().unwrap();
        let mut snapshot = IndexSnapshot::default();
        for (sym, meta) in entries.iter() {
            snapshot.entries.insert(sym.to_string(), meta.clone());
        }
        let json = serde_json::to_string_pretty(&snapshot)?;
        // 原子寫入：先寫臨時檔案再 rename
        let tmp_path = path.with_extension("tmp");
        std::fs::write(&tmp_path, &json)?;
        std::fs::rename(&tmp_path, path)?;
        Ok(())
    }

    /// 取得或建立 symbol entry
    pub fn get_or_create(&self, symbol: Symbol, data_dir: PathBuf) -> SymbolMeta {
        let mut entries = self.entries.write().unwrap();
        entries.entry(symbol)
            .or_insert_with(|| SymbolMeta {
                data_dir,
                min_ts: i64::MAX,
                max_ts: i64::MIN,
            })
            .clone()
    }

    /// 更新 symbol 的時間範圍
    pub fn update_time_range(&self, symbol: Symbol, min_ts: Timestamp, max_ts: Timestamp) {
        let mut entries = self.entries.write().unwrap();
        if let Some(meta) = entries.get_mut(&symbol) {
            meta.min_ts = meta.min_ts.min(min_ts);
            meta.max_ts = meta.max_ts.max(max_ts);
        }
    }

    /// 判斷 symbol 是否存在
    pub fn contains(&self, symbol: Symbol) -> bool {
        self.entries.read().unwrap().contains_key(&symbol)
    }

    /// 取得 symbol 的 data_dir
    pub fn get_data_dir(&self, symbol: Symbol) -> Option<PathBuf> {
        self.entries.read().unwrap().get(&symbol).map(|m| m.data_dir.clone())
    }

    /// 列出所有 symbol
    pub fn list_symbols(&self) -> Vec<Symbol> {
        self.entries.read().unwrap().keys().cloned().collect()
    }

    /// 取得 symbol meta
    pub fn get_meta(&self, symbol: Symbol) -> Option<SymbolMeta> {
        self.entries.read().unwrap().get(&symbol).cloned()
    }

    /// 向索引中加入 symbol（如果不存在）
    pub fn register_symbol(&self, symbol: Symbol, data_dir: PathBuf) {
        let mut entries = self.entries.write().unwrap();
        entries.entry(symbol).or_insert_with(|| SymbolMeta {
            data_dir,
            min_ts: i64::MAX,
            max_ts: i64::MIN,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn test_persist_and_load() {
        let dir  = TempDir::new().unwrap();
        let path = dir.path().join("SYMBOL_INDEX.json");
        let idx  = SymbolIndex::new();
        let sym  = Symbol::from_str("AAPL").unwrap();
        idx.register_symbol(sym, dir.path().join("aapl"));
        idx.update_time_range(sym, 1000, 2000);
        idx.persist(&path).unwrap();

        let loaded = SymbolIndex::load(&path).unwrap();
        assert!(loaded.contains(sym));
        let meta = loaded.get_meta(sym).unwrap();
        assert_eq!(meta.min_ts, 1000);
        assert_eq!(meta.max_ts, 2000);
    }
}
