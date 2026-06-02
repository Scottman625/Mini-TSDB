//! 頂層 TSDB 協調者
//!
//! 負責協調 LSM-Tree、SymbolIndex、WAL 等子系統。
//! 公開 Rust API，供 PyO3 綁定層使用。

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::thread::JoinHandle;

use rayon::prelude::*;

use crate::index::symbol_index::SymbolIndex;
use crate::lsm::LsmTree;
use crate::types::{Bar, ColumnarBars, Config, Error, Symbol, Tick, Timestamp};

pub struct TSDB {
    root:     PathBuf,
    lsm_map:  Arc<RwLock<HashMap<Symbol, Arc<LsmTree>>>>,
    index:    Arc<SymbolIndex>,
    config:   Arc<Config>,
    // 背景 compaction 執行緒（目前為簡單實作，按需觸發）
    _compaction_handle: Option<JoinHandle<()>>,
}

impl TSDB {
    /// 開啟或建立資料庫
    pub fn open(root: impl AsRef<Path>, config: Config) -> Result<Self, Error> {
        let root = root.as_ref().to_path_buf();
        std::fs::create_dir_all(&root)?;

        let index_path = root.join("SYMBOL_INDEX.json");
        let index      = Arc::new(SymbolIndex::load(&index_path)?);
        let config     = Arc::new(config);
        let lsm_map    = Arc::new(RwLock::new(HashMap::new()));

        // 從 index 重建已存在的 LsmTree
        for sym in index.list_symbols() {
            if let Some(data_dir) = index.get_data_dir(sym) {
                let lsm = LsmTree::open(sym, data_dir, Arc::clone(&config))?;
                lsm_map.write().unwrap().insert(sym, Arc::new(lsm));
            }
        }

        Ok(TSDB {
            root,
            lsm_map,
            index,
            config,
            _compaction_handle: None,
        })
    }

    /// 寫入一批 Bar 資料
    pub fn write_bars(&self, symbol: Symbol, bars: &[Bar]) -> Result<(), Error> {
        if bars.is_empty() {
            return Ok(());
        }
        let lsm = self.get_or_create_lsm(symbol)?;
        lsm.write_bars(bars)?;

        // 更新全域索引的時間範圍
        let min_ts = bars.iter().map(|b| b.timestamp).min().unwrap();
        let max_ts = bars.iter().map(|b| b.timestamp).max().unwrap();
        self.index.update_time_range(symbol, min_ts, max_ts);

        // 持久化索引
        let index_path = self.root.join("SYMBOL_INDEX.json");
        self.index.persist(&index_path)?;
        Ok(())
    }

    /// 寫入一批 Tick 資料（暫未完整實作）
    pub fn write_ticks(&self, _symbol: Symbol, _ticks: &[Tick]) -> Result<(), Error> {
        Err(Error::Encoding("Tick write not yet implemented".into()))
    }

    /// 查詢 Bar 資料，回傳 Vec<Bar>
    pub fn query_bars(
        &self,
        symbol:   Symbol,
        start_ts: Timestamp,
        end_ts:   Timestamp,
    ) -> Result<Vec<Bar>, Error> {
        let cols = self.query_bars_columnar(symbol, start_ts, end_ts)?;
        let bars = (0..cols.len)
            .map(|i| Bar {
                timestamp: cols.timestamps[i],
                open:      cols.opens[i],
                high:      cols.highs[i],
                low:       cols.lows[i],
                close:     cols.closes[i],
                volume:    cols.volumes[i],
            })
            .collect();
        Ok(bars)
    }

    /// 查詢並回傳 columnar 格式（給 NumPy 用）
    pub fn query_bars_columnar(
        &self,
        symbol:   Symbol,
        start_ts: Timestamp,
        end_ts:   Timestamp,
    ) -> Result<ColumnarBars, Error> {
        let lsm_map = self.lsm_map.read().unwrap();
        let lsm = lsm_map.get(&symbol).ok_or_else(|| {
            Error::SymbolNotFound(symbol.to_string())
        })?;
        lsm.query_bars(start_ts, end_ts)
    }

    /// 並行查詢多個 symbol（回測核心路徑）
    pub fn query_multi_bars(
        &self,
        symbols:  &[Symbol],
        start_ts: Timestamp,
        end_ts:   Timestamp,
    ) -> Result<HashMap<Symbol, ColumnarBars>, Error> {
        // 先收集所有 LsmTree 的 Arc，避免在 par_iter 中鎖定
        let lsm_refs: Vec<(Symbol, Arc<LsmTree>)> = {
            let lsm_map = self.lsm_map.read().unwrap();
            symbols.iter()
                .filter_map(|&sym| {
                    lsm_map.get(&sym).map(|lsm| (sym, Arc::clone(lsm)))
                })
                .collect()
        };

        // Rayon 並行查詢
        let results: Result<Vec<_>, Error> = lsm_refs
            .par_iter()
            .map(|(sym, lsm)| {
                lsm.query_bars(start_ts, end_ts).map(|cols| (*sym, cols))
            })
            .collect();

        let mut map = HashMap::new();
        for (sym, cols) in results? {
            map.insert(sym, cols);
        }

        // 對沒有資料的 symbol 回傳錯誤
        for &sym in symbols {
            if !map.contains_key(&sym) {
                return Err(Error::SymbolNotFound(sym.to_string()));
            }
        }

        Ok(map)
    }

    /// 強制觸發 Compaction
    pub fn compact(&self, symbol: Symbol) -> Result<(), Error> {
        let lsm_map = self.lsm_map.read().unwrap();
        let lsm = lsm_map.get(&symbol).ok_or_else(|| {
            Error::SymbolNotFound(symbol.to_string())
        })?;
        lsm.compact()
    }

    /// 強制 flush 指定 symbol 的 MemTable
    pub fn flush(&self, symbol: Symbol) -> Result<(), Error> {
        let lsm_map = self.lsm_map.read().unwrap();
        if let Some(lsm) = lsm_map.get(&symbol) {
            lsm.flush()?;
        }
        Ok(())
    }

    /// flush 所有 symbol
    pub fn flush_all(&self) -> Result<(), Error> {
        let lsm_map = self.lsm_map.read().unwrap();
        for lsm in lsm_map.values() {
            lsm.flush()?;
        }
        Ok(())
    }

    /// 列出所有已知 symbol
    pub fn list_symbols(&self) -> Vec<Symbol> {
        let mut syms = self.index.list_symbols();
        syms.sort();
        syms
    }

    // ─── 內部 helper ──────────────────────────────────────────────────────────

    fn get_or_create_lsm(&self, symbol: Symbol) -> Result<Arc<LsmTree>, Error> {
        // 快速路徑：已存在
        {
            let map = self.lsm_map.read().unwrap();
            if let Some(lsm) = map.get(&symbol) {
                return Ok(Arc::clone(lsm));
            }
        }
        // 建立新 LsmTree
        let data_dir = if self.config.per_symbol_dir {
            self.root.join(symbol.as_str())
        } else {
            self.root.clone()
        };
        self.index.register_symbol(symbol, data_dir.clone());

        let lsm = Arc::new(LsmTree::open(
            symbol,
            data_dir,
            Arc::clone(&self.config),
        )?);

        let mut map = self.lsm_map.write().unwrap();
        // 再次檢查（double-check locking）
        if let Some(existing) = map.get(&symbol) {
            return Ok(Arc::clone(existing));
        }
        map.insert(symbol, Arc::clone(&lsm));
        Ok(lsm)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn make_bars(n: usize, base_ts: i64) -> Vec<Bar> {
        (0..n).map(|i| Bar {
            timestamp: base_ts + i as i64 * 60_000_000_000,
            open:      100.0 + i as f64 * 0.01,
            high:      101.0 + i as f64 * 0.01,
            low:        99.0 + i as f64 * 0.01,
            close:     100.5 + i as f64 * 0.01,
            volume:    1000.0 + i as f64,
        }).collect()
    }

    #[test]
    fn test_write_and_query() {
        let dir = TempDir::new().unwrap();
        let db  = TSDB::open(dir.path(), Config::default()).unwrap();
        let sym = Symbol::from_str("AAPL").unwrap();
        let bars = make_bars(100, 1_704_067_200_000_000_000);

        db.write_bars(sym, &bars).unwrap();

        let result = db.query_bars(sym,
            bars.first().unwrap().timestamp,
            bars.last().unwrap().timestamp,
        ).unwrap();
        assert_eq!(result.len(), 100);
        assert_eq!(result[0].timestamp, bars[0].timestamp);
    }

    #[test]
    fn test_reopen() {
        let dir  = TempDir::new().unwrap();
        let sym  = Symbol::from_str("MSFT").unwrap();
        let bars = make_bars(50, 1_000_000_000);

        {
            let db = TSDB::open(dir.path(), Config::default()).unwrap();
            db.write_bars(sym, &bars).unwrap();
            db.flush_all().unwrap();
        }

        // 重開資料庫
        let db2 = TSDB::open(dir.path(), Config::default()).unwrap();
        let syms = db2.list_symbols();
        assert!(syms.contains(&sym));
    }

    #[test]
    fn test_multi_symbol_query() {
        let dir  = TempDir::new().unwrap();
        let db   = TSDB::open(dir.path(), Config::default()).unwrap();
        let sym1 = Symbol::from_str("AAPL").unwrap();
        let sym2 = Symbol::from_str("MSFT").unwrap();

        db.write_bars(sym1, &make_bars(10, 1_000)).unwrap();
        db.write_bars(sym2, &make_bars(10, 1_000)).unwrap();

        let result = db.query_multi_bars(
            &[sym1, sym2],
            0,
            i64::MAX,
        ).unwrap();

        assert_eq!(result.len(), 2);
        assert_eq!(result[&sym1].len, 10);
        assert_eq!(result[&sym2].len, 10);
    }
}
