use std::ops::Range;

use pyo3::{PyResult, exceptions::PyValueError};

pub fn bounds(start: u64, end: Option<u64>, length: Option<u64>) -> PyResult<Range<u64>> {
    let end = match (end, length) {
        (Some(end), None) => end,
        (None, Some(len)) => start
            .checked_add(len)
            .ok_or_else(|| PyValueError::new_err("range overflow"))?,
        _ => {
            return Err(PyValueError::new_err(
                "provide exactly one of end or length",
            ));
        }
    };
    if end <= start {
        return Err(PyValueError::new_err("expected start < end"));
    }
    Ok(start..end)
}

pub fn ranges(
    starts: Vec<u64>,
    ends: Option<Vec<u64>>,
    lengths: Option<Vec<u64>>,
) -> PyResult<Vec<Range<u64>>> {
    let (values, lengths) = match (ends, lengths) {
        (Some(v), None) => (v, false),
        (None, Some(v)) => (v, true),
        _ => {
            return Err(PyValueError::new_err(
                "provide exactly one of ends or lengths",
            ));
        }
    };
    if values.len() != starts.len() {
        return Err(PyValueError::new_err("range counts differ"));
    }
    starts
        .into_iter()
        .zip(values)
        .map(|(start, value)| {
            if lengths {
                bounds(start, None, Some(value))
            } else {
                bounds(start, Some(value), None)
            }
        })
        .collect()
}
