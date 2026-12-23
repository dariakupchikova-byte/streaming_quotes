use std::collections::HashSet;
use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::Path;

use crate::error::QuoteError;

/// Читает список тикеров из источника
pub fn parse_tickers<R: Read>(reader: R) -> Result<Vec<String>, QuoteError> {
    let mut tickers = Vec::new();
    let mut seen = HashSet::new();

    for (idx, line) in BufReader::new(reader).lines().enumerate() {
        let line_no = idx + 1;
        let line = line?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed.chars().any(char::is_whitespace) || trimmed.contains(['|', ',']) {
            return Err(QuoteError::InvalidTickersFile(format!(
                "строка {}: недопустимый формат тикера '{}'",
                line_no, trimmed
            )));
        }
        if seen.insert(trimmed.to_string()) {
            tickers.push(trimmed.to_string());
        }
    }

    if tickers.is_empty() {
        return Err(QuoteError::InvalidTickersFile(
            "список тикеров пуст".to_string(),
        ));
    }

    Ok(tickers)
}

/// Загружает список тикеров из файла
pub fn load_tickers_from_file<P: AsRef<Path>>(path: P) -> Result<Vec<String>, QuoteError> {
    let path_ref = path.as_ref();
    let file = File::open(path_ref).map_err(|e| {
        QuoteError::InvalidTickersFile(format!(
            "не удалось открыть файл '{}': {}",
            path_ref.display(),
            e
        ))
    })?;
    parse_tickers(file)
}
