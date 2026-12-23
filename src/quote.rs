use crate::error::QuoteError;

/// Биржевая котировка
#[derive(Debug, Clone, PartialEq)]
pub struct StockQuote {
    /// Символ
    pub ticker: String,
    /// Текущая цена
    pub price: f64,
    /// Объём
    pub volume: u32,
    /// Метка времени
    pub timestamp_ms: u64,
}

impl StockQuote {
    /// Сериализует котировку в строку `ticker|price|volume|timestamp_ms`
    pub fn to_wire_line(&self) -> String {
        format!(
            "{}|{:.2}|{}|{}",
            self.ticker, self.price, self.volume, self.timestamp_ms
        )
    }

    /// Разбирает котировку из строки
    pub fn from_wire_line(line: &str) -> Result<Self, QuoteError> {
        let trimmed = line.trim_end_matches(['\r', '\n']);
        let parts: Vec<&str> = trimmed.split('|').collect();
        let [ticker, price_raw, volume_raw, ts_raw] = parts.as_slice() else {
            return Err(QuoteError::WireFormat(format!(
                "ожидалось 4 поля через '|', получено {}",
                parts.len()
            )));
        };

        if ticker.is_empty() || ticker.chars().any(char::is_whitespace) {
            return Err(QuoteError::WireFormat(format!(
                "некорректный тикер '{}'",
                ticker
            )));
        }

        if price_raw.chars().any(char::is_whitespace)
            || volume_raw.chars().any(char::is_whitespace)
            || ts_raw.chars().any(char::is_whitespace)
        {
            return Err(QuoteError::WireFormat(
                "пробелы внутри полей не допускаются".to_string(),
            ));
        }

        let price: f64 = price_raw
            .parse()
            .map_err(|_| QuoteError::WireFormat(format!("некорректная цена '{}'", price_raw)))?;
        if !price.is_finite() || price < 0.0 {
            return Err(QuoteError::WireFormat(format!(
                "недопустимое значение цены '{}'",
                price_raw
            )));
        }

        let volume: u32 = volume_raw
            .parse()
            .map_err(|_| QuoteError::WireFormat(format!("некорректный объём '{}'", volume_raw)))?;

        let timestamp_ms: u64 = ts_raw.parse().map_err(|_| {
            QuoteError::WireFormat(format!("некорректная метка времени '{}'", ts_raw))
        })?;

        Ok(Self {
            ticker: (*ticker).to_string(),
            price,
            volume,
            timestamp_ms,
        })
    }
}
