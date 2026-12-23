#![warn(missing_docs)]

//! Библиотека общих типов

/// Единый тип ошибок библиотеки и приложений
pub mod error;
/// Разбор команд и ответов протокола
pub mod protocol;
/// Модель котировки
pub mod quote;
/// Загрузка и проверка справочника тикеров
pub mod tickers;

pub use error::QuoteError;
pub use protocol::{ProtocolError, StreamRequest, matches_filter, parse_stream_command};
pub use quote::StockQuote;
pub use tickers::{load_tickers_from_file, parse_tickers};

use std::time::Duration;

/// Адрес TCP-сервера
pub const DEFAULT_TCP_ADDR: &str = "127.0.0.1:7878";

/// Максимальный размер буфера
pub const MAX_UDP_PACKET_SIZE: usize = 2048;

/// Интервал генерации
pub const QUOTE_INTERVAL: Duration = Duration::from_millis(500);

/// Интервал отправки keep-alive
pub const PING_INTERVAL: Duration = Duration::from_secs(2);

/// Тайм-аут отсутствия `PING` на сервере
pub const PING_TIMEOUT: Duration = Duration::from_secs(5);

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::io::Cursor;

    use super::*;

    #[test]
    fn quote_roundtrip_and_specific_errors() {
        let quote = StockQuote {
            ticker: "AAPL".to_string(),
            price: 185.5,
            volume: 1200,
            timestamp_ms: 1_735_000_000_000,
        };
        let wire = quote.to_wire_line();
        assert_eq!(wire, "AAPL|185.50|1200|1735000000000");

        let parsed = StockQuote::from_wire_line(&wire).expect("валидная котировка");
        assert_eq!(parsed, quote);

        assert!(matches!(
            StockQuote::from_wire_line("AAPL|185.50|1200"),
            Err(QuoteError::WireFormat(_))
        ));
        assert!(matches!(
            StockQuote::from_wire_line("AAPL|bad_price|1200|1735000000000"),
            Err(QuoteError::WireFormat(_))
        ));
        assert!(matches!(
            StockQuote::from_wire_line("AA PL|185.50|1200|1735000000000"),
            Err(QuoteError::WireFormat(_))
        ));
    }

    #[test]
    fn parse_stream_command_valid_and_specific_errors() {
        let allowed: HashSet<String> = ["AAPL", "TSLA", "MSFT"]
            .into_iter()
            .map(String::from)
            .collect();

        let req = parse_stream_command("STREAM 127.0.0.1:9000 AAPL,TSLA\n", &allowed)
            .expect("валидная команда STREAM");
        assert_eq!(req.udp_addr, "127.0.0.1:9000".parse().unwrap());
        assert!(matches_filter(&req.tickers, "AAPL"));
        assert!(matches_filter(&req.tickers, "TSLA"));
        assert!(!matches_filter(&req.tickers, "MSFT"));

        assert_eq!(
            parse_stream_command("GARBAGE 127.0.0.1:9000 AAPL", &allowed),
            Err(ProtocolError::InvalidCommand)
        );
        assert_eq!(
            parse_stream_command("STREAM 127.0.0.1:9000", &allowed),
            Err(ProtocolError::InvalidCommand)
        );
        assert_eq!(
            parse_stream_command("STREAM bad_addr AAPL", &allowed),
            Err(ProtocolError::InvalidUdpAddress)
        );
        assert_eq!(
            parse_stream_command("STREAM 127.0.0.1:9000 ,", &allowed),
            Err(ProtocolError::EmptyTickerList)
        );
        assert_eq!(
            parse_stream_command("STREAM 127.0.0.1:9000 UNKNOWN", &allowed),
            Err(ProtocolError::UnknownTicker("UNKNOWN".to_string()))
        );
    }

    #[test]
    fn parse_tickers_and_missing_file() {
        let input = "  AAPL \n\n  TSLA\nAAPL\n   \n";
        let list = parse_tickers(Cursor::new(input.as_bytes())).expect("валидный список тикеров");
        assert_eq!(list, vec!["AAPL".to_string(), "TSLA".to_string()]);

        assert!(matches!(
            parse_tickers(Cursor::new("\n   \n".as_bytes())),
            Err(QuoteError::InvalidTickersFile(_))
        ));
        assert!(matches!(
            load_tickers_from_file("non_existent_tickers_12345.txt"),
            Err(QuoteError::InvalidTickersFile(_))
        ));
    }
    #[test]
    fn load_tickers_from_temp_file() {
        let mut path = std::env::temp_dir();
        path.push(format!("test_tickers_{}.txt", std::process::id()));
        std::fs::write(&path, "AAPL\n\n  MSFT  \n").expect("запись временного файла");

        let loaded = load_tickers_from_file(&path).expect("чтение временного файла");
        let _ = std::fs::remove_file(&path);

        assert_eq!(loaded, vec!["AAPL".to_string(), "MSFT".to_string()]);
    }

}
