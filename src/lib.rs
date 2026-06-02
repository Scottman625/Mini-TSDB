//! PyO3 入口，暴露 Python 模組

pub mod db;
pub mod encoding;
pub mod index;
pub mod io;
pub mod lsm;
pub mod types;

use std::sync::Arc;

use pyo3::prelude::*;
use pyo3::types::PyDict;
use numpy::{PyArray1, IntoPyArray};

use crate::db::TSDB;
use crate::types::{Bar, Config, Error, Symbol};

// ─── PyConfig ────────────────────────────────────────────────────────────────

#[pyclass(name = "Config")]
#[derive(Clone)]
pub struct PyConfig {
    #[pyo3(get, set)]
    pub memtable_size_bytes:   usize,
    #[pyo3(get, set)]
    pub l0_compaction_trigger: usize,
    #[pyo3(get, set)]
    pub per_symbol_dir:        bool,
    #[pyo3(get, set)]
    pub wal_enabled:           bool,
    #[pyo3(get, set)]
    pub mmap_cache_bytes:      usize,
}

#[pymethods]
impl PyConfig {
    #[new]
    #[pyo3(signature = (
        memtable_size_bytes   = 67108864,
        l0_compaction_trigger = 4,
        per_symbol_dir        = true,
        wal_enabled           = true,
        mmap_cache_bytes      = 536870912,
    ))]
    fn new(
        memtable_size_bytes:   usize,
        l0_compaction_trigger: usize,
        per_symbol_dir:        bool,
        wal_enabled:           bool,
        mmap_cache_bytes:      usize,
    ) -> Self {
        PyConfig {
            memtable_size_bytes,
            l0_compaction_trigger,
            per_symbol_dir,
            wal_enabled,
            mmap_cache_bytes,
        }
    }
}

impl From<PyConfig> for Config {
    fn from(c: PyConfig) -> Self {
        Config {
            memtable_size_bytes:   c.memtable_size_bytes,
            l0_compaction_trigger: c.l0_compaction_trigger,
            per_symbol_dir:        c.per_symbol_dir,
            wal_enabled:           c.wal_enabled,
            mmap_cache_bytes:      c.mmap_cache_bytes,
        }
    }
}

// ─── PyTSDB ───────────────────────────────────────────────────────────────────

#[pyclass(name = "TSDB")]
pub struct PyTSDB {
    inner: Arc<TSDB>,
}

#[pymethods]
impl PyTSDB {
    #[new]
    #[pyo3(signature = (root, config = None))]
    fn new(root: &str, config: Option<PyConfig>) -> PyResult<Self> {
        let cfg  = config.map(Config::from).unwrap_or_default();
        let tsdb = TSDB::open(root, cfg).map_err(to_pyerr)?;
        Ok(PyTSDB { inner: Arc::new(tsdb) })
    }

    /// 寫入 bars（接受 numpy array，各欄位分開傳入）
    fn write_bars(
        &self,
        symbol:     &str,
        timestamps: &PyArray1<i64>,
        opens:      &PyArray1<f64>,
        highs:      &PyArray1<f64>,
        lows:       &PyArray1<f64>,
        closes:     &PyArray1<f64>,
        volumes:    &PyArray1<f64>,
    ) -> PyResult<()> {
        let sym  = Symbol::from_str(symbol).map_err(to_pyerr)?;

        // 取出 readonly array slice
        let ts_sl  = unsafe { timestamps.as_slice().map_err(to_pyerr)? };
        let op_sl  = unsafe { opens.as_slice().map_err(to_pyerr)? };
        let hi_sl  = unsafe { highs.as_slice().map_err(to_pyerr)? };
        let lo_sl  = unsafe { lows.as_slice().map_err(to_pyerr)? };
        let cl_sl  = unsafe { closes.as_slice().map_err(to_pyerr)? };
        let vo_sl  = unsafe { volumes.as_slice().map_err(to_pyerr)? };

        let n = ts_sl.len();
        let mut bars = Vec::with_capacity(n);
        for i in 0..n {
            bars.push(Bar {
                timestamp: ts_sl[i],
                open:      op_sl[i],
                high:      hi_sl[i],
                low:       lo_sl[i],
                close:     cl_sl[i],
                volume:    vo_sl[i],
            });
        }

        self.inner.write_bars(sym, &bars).map_err(to_pyerr)
    }

    /// 查詢單一 symbol，回傳 dict of numpy arrays
    fn query_bars<'py>(
        &self,
        py:       Python<'py>,
        symbol:   &str,
        start_ts: i64,
        end_ts:   i64,
    ) -> PyResult<&'py PyDict> {
        let sym    = Symbol::from_str(symbol).map_err(to_pyerr)?;
        let result = self.inner.query_bars_columnar(sym, start_ts, end_ts).map_err(to_pyerr)?;

        let dict = PyDict::new(py);
        dict.set_item("timestamps", result.timestamps.into_pyarray(py))?;
        dict.set_item("open",       result.opens.into_pyarray(py))?;
        dict.set_item("high",       result.highs.into_pyarray(py))?;
        dict.set_item("low",        result.lows.into_pyarray(py))?;
        dict.set_item("close",      result.closes.into_pyarray(py))?;
        dict.set_item("volume",     result.volumes.into_pyarray(py))?;
        Ok(dict)
    }

    /// 並行查詢多個 symbol，回傳 dict[symbol_str → dict of arrays]
    fn query_multi_bars<'py>(
        &self,
        py:       Python<'py>,
        symbols:  Vec<String>,
        start_ts: i64,
        end_ts:   i64,
    ) -> PyResult<&'py PyDict> {
        let syms: Result<Vec<Symbol>, Error> =
            symbols.iter().map(|s| Symbol::from_str(s)).collect();
        let syms = syms.map_err(to_pyerr)?;

        let results = self.inner.query_multi_bars(&syms, start_ts, end_ts).map_err(to_pyerr)?;

        let outer = PyDict::new(py);
        for (sym, cols) in results {
            let inner_dict = PyDict::new(py);
            inner_dict.set_item("timestamps", cols.timestamps.into_pyarray(py))?;
            inner_dict.set_item("open",       cols.opens.into_pyarray(py))?;
            inner_dict.set_item("high",       cols.highs.into_pyarray(py))?;
            inner_dict.set_item("low",        cols.lows.into_pyarray(py))?;
            inner_dict.set_item("close",      cols.closes.into_pyarray(py))?;
            inner_dict.set_item("volume",     cols.volumes.into_pyarray(py))?;
            outer.set_item(sym.to_string(), inner_dict)?;
        }
        Ok(outer)
    }

    fn list_symbols(&self) -> PyResult<Vec<String>> {
        Ok(self.inner.list_symbols().iter().map(|s| s.to_string()).collect())
    }

    fn compact(&self, symbol: &str) -> PyResult<()> {
        let sym = Symbol::from_str(symbol).map_err(to_pyerr)?;
        self.inner.compact(sym).map_err(to_pyerr)
    }

    fn flush(&self, symbol: &str) -> PyResult<()> {
        let sym = Symbol::from_str(symbol).map_err(to_pyerr)?;
        self.inner.flush(sym).map_err(to_pyerr)
    }

    fn flush_all(&self) -> PyResult<()> {
        self.inner.flush_all().map_err(to_pyerr)
    }
}

// ─── 錯誤轉換 ─────────────────────────────────────────────────────────────────

fn to_pyerr(e: impl std::fmt::Display) -> PyErr {
    pyo3::exceptions::PyRuntimeError::new_err(e.to_string())
}

// ─── 模組入口 ─────────────────────────────────────────────────────────────────

#[pymodule]
fn mini_tsdb(_py: Python, m: &PyModule) -> PyResult<()> {
    m.add_class::<PyTSDB>()?;
    m.add_class::<PyConfig>()?;
    Ok(())
}
