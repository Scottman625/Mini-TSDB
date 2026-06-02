//! LSM-Tree 模組：每個 Symbol 對應一個 LsmTree 實例

pub mod compaction;
pub mod manifest;
pub mod memtable;
pub mod sstable;

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use crate::lsm::compaction::{CompactionConfig, CompactionEngine};
use crate::lsm::manifest::{LsmManifest, SsTableMeta};
use crate::lsm::memtable::MemTable;
use crate::lsm::sstable::SsTableReader;
use crate::types::{Bar, ColumnarBars, Config, DataType, Error, Symbol, Timestamp};

pub struct LsmTree {
    symbol:   Symbol,
    data_dir: PathBuf,
    inner:    Mutex<LsmInner>,
    config:   Arc<Config>,
}

struct LsmInner {
    memtable:      MemTable,
    manifest:      LsmManifest,
    next_sst_id:   u64,
    compaction_eng: CompactionEngine,
}

impl LsmTree {
    /// 開啟或建立一個 Symbol 的 LSM tree
    pub fn open(symbol: Symbol, data_dir: PathBuf, config: Arc<Config>) -> Result<Self, Error> {
        std::fs::create_dir_all(&data_dir)?;

        let manifest  = LsmManifest::load(&data_dir, symbol)?;
        let memtable  = MemTable::new(symbol, DataType::Bar);
        let next_id   = compute_next_id(&manifest);
        let comp_eng  = CompactionEngine::new(CompactionConfig {
            l0_trigger:      config.l0_compaction_trigger,
            ..CompactionConfig::default()
        });

        let inner = LsmInner { memtable, manifest, next_sst_id: next_id, compaction_eng: comp_eng };
        Ok(LsmTree { symbol, data_dir, inner: Mutex::new(inner), config })
    }

    /// 寫入一批 Bar
    pub fn write_bars(&self, bars: &[Bar]) -> Result<(), Error> {
        let mut inner = self.inner.lock().unwrap();
        for bar in bars {
            inner.memtable.insert_bar(bar)?;
        }
        // 超過閾值則 flush
        if inner.memtable.should_flush(self.config.memtable_size_bytes) {
            Self::flush_memtable_locked(&mut inner, &self.data_dir)?;
        }
        // L0 超過閾值則 compaction
        if inner.manifest.l0_count() >= self.config.l0_compaction_trigger {
            Self::maybe_compact_locked(&mut inner, &self.data_dir, self.symbol)?;
        }
        Ok(())
    }

    /// 範圍查詢，合併 MemTable + 所有 Level SSTable
    pub fn query_bars(
        &self,
        start_ts: Timestamp,
        end_ts:   Timestamp,
    ) -> Result<ColumnarBars, Error> {
        let inner = self.inner.lock().unwrap();
        let mut result = ColumnarBars::new();

        // 1. 從 MemTable 讀取
        let mem_result = collect_memtable_range(&inner.memtable, start_ts, end_ts);
        result.extend(mem_result);

        // 2. 從各 Level 的 SSTable 讀取
        let relevant = inner.manifest.get_relevant(start_ts, end_ts);
        for meta in relevant {
            if !meta.path.exists() {
                continue;
            }
            let reader  = SsTableReader::open(&meta.path)?;
            let partial = reader.query_range(start_ts, end_ts)?;
            result.extend(partial);
        }

        // 3. 排序並去重（MemTable 資料可能與 SSTable 重疊）
        sort_and_dedup(&mut result);
        Ok(result)
    }

    /// 強制 flush MemTable
    pub fn flush(&self) -> Result<(), Error> {
        let mut inner = self.inner.lock().unwrap();
        if inner.memtable.is_empty() {
            return Ok(());
        }
        Self::flush_memtable_locked(&mut inner, &self.data_dir)
    }

    /// 強制 compaction
    pub fn compact(&self) -> Result<(), Error> {
        let mut inner = self.inner.lock().unwrap();
        // 先 flush
        if !inner.memtable.is_empty() {
            Self::flush_memtable_locked(&mut inner, &self.data_dir)?;
        }
        Self::maybe_compact_locked(&mut inner, &self.data_dir, self.symbol)
    }

    // ─── 內部 helper（需持有 lock）────────────────────────────────────────────

    fn flush_memtable_locked(inner: &mut LsmInner, data_dir: &Path) -> Result<(), Error> {
        let builder = inner.memtable.flush_to_sstable()?;
        let time_range = inner.memtable.time_range();
        let id    = inner.next_sst_id;
        inner.next_sst_id += 1;

        let path  = data_dir.join(format!("L0_{:08}.sst", id));
        let reader = builder.finish(&path)?;
        let (min_ts, max_ts) = reader.time_range();
        let size   = std::fs::metadata(&path)?.len();

        inner.manifest.add_sstable(0, SsTableMeta {
            path,
            min_ts,
            max_ts,
            size_bytes: size,
            level: 0,
        });
        inner.manifest.save(data_dir)?;

        // 重置 MemTable
        let symbol    = inner.memtable.symbol;
        inner.memtable = MemTable::new(symbol, DataType::Bar);
        let _ = time_range;
        Ok(())
    }

    fn maybe_compact_locked(
        inner:    &mut LsmInner,
        data_dir: &Path,
        symbol:   Symbol,
    ) -> Result<(), Error> {
        let task = inner.compaction_eng.pick_compaction(
            &inner.manifest.levels,
            data_dir,
            inner.next_sst_id,
        );
        if let Some(task) = task {
            inner.next_sst_id += 1;
            let inputs_paths: Vec<_> = task.inputs.iter().map(|m| m.path.clone()).collect();
            let output_meta   = inner.compaction_eng.run_compaction(&task, symbol)?;
            // 移除舊 SSTable，加入新 SSTable
            inner.manifest.remove_sstables(&inputs_paths);
            inner.manifest.add_sstable(output_meta.level, output_meta);
            inner.manifest.save(data_dir)?;
            // 刪除舊檔案
            for p in &inputs_paths {
                let _ = std::fs::remove_file(p);
            }
        }
        Ok(())
    }
}

// ─── 工具函數 ─────────────────────────────────────────────────────────────────

fn collect_memtable_range(
    memtable: &MemTable,
    start_ts: Timestamp,
    end_ts:   Timestamp,
) -> ColumnarBars {
    let mut result = ColumnarBars::new();
    for (_ts, bytes) in memtable.range_bars(start_ts, end_ts) {
        if let Ok(bar) = Bar::from_bytes(bytes) {
            result.push(&bar);
        }
    }
    result
}

fn sort_and_dedup(cols: &mut ColumnarBars) {
    if cols.len <= 1 {
        return;
    }
    // 按 timestamp 建立排序索引
    let mut indices: Vec<usize> = (0..cols.len).collect();
    indices.sort_by_key(|&i| cols.timestamps[i]);
    // 去重：相同 timestamp 保留最後一個（索引最大的）
    indices.dedup_by(|a, b| {
        if cols.timestamps[*a] == cols.timestamps[*b] {
            *b = (*a).max(*b);
            true
        } else {
            false
        }
    });

    let new_len = indices.len();
    let mut ts  = Vec::with_capacity(new_len);
    let mut op  = Vec::with_capacity(new_len);
    let mut hi  = Vec::with_capacity(new_len);
    let mut lo  = Vec::with_capacity(new_len);
    let mut cl  = Vec::with_capacity(new_len);
    let mut vo  = Vec::with_capacity(new_len);

    for i in indices {
        ts.push(cols.timestamps[i]);
        op.push(cols.opens[i]);
        hi.push(cols.highs[i]);
        lo.push(cols.lows[i]);
        cl.push(cols.closes[i]);
        vo.push(cols.volumes[i]);
    }
    cols.timestamps = ts;
    cols.opens      = op;
    cols.highs      = hi;
    cols.lows       = lo;
    cols.closes     = cl;
    cols.volumes    = vo;
    cols.len        = new_len;
}

fn compute_next_id(manifest: &LsmManifest) -> u64 {
    manifest.levels.iter().flatten()
        .map(|m| {
            m.path.file_stem()
                .and_then(|s| s.to_str())
                .and_then(|s| s.split('_').last())
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0)
        })
        .max()
        .unwrap_or(0) + 1
}
