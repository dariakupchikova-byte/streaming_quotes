use std::collections::HashSet;
use std::fmt;
use std::net::SocketAddr;

/// запрос клиента на запуск UDP-потока
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamRequest {
    /// Целевой UDP-адрес клиента
    pub udp_addr: SocketAddr,
    /// Набор разрешённых тикеров
    pub tickers: HashSet<String>,
}

/// Ошибки разбора
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProtocolError {
    /// Неизвестная команда
    InvalidCommand,
    /// Некорректный сетевой адрес UDP
    InvalidUdpAddress,
    /// Пустой список тикеров
    EmptyTickerList,
    /// Запрошен тикер
    UnknownTicker(String),
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidCommand => write!(f, "ERR invalid command"),
            Self::InvalidUdpAddress => write!(f, "ERR invalid udp address"),
            Self::EmptyTickerList => write!(f, "ERR empty ticker list"),
            Self::UnknownTicker(ticker) => write!(f, "ERR unknown ticker: {}", ticker),
        }
    }
}

impl std::error::Error for ProtocolError {}

/// Разбирает команду и сверяет тикеры со справочником.
pub fn parse_stream_command(
    line: &str,
    allowed_tickers: &HashSet<String>,
) -> Result<StreamRequest, ProtocolError> {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return Err(ProtocolError::InvalidCommand);
    }

    let mut parts = trimmed.split_whitespace();
    let Some("STREAM") = parts.next() else {
        return Err(ProtocolError::InvalidCommand);
    };
    let Some(addr_part) = parts.next() else {
        return Err(ProtocolError::InvalidCommand);
    };
    let Some(tickers_part) = parts.next() else {
        return Err(ProtocolError::InvalidCommand);
    };
    if parts.next().is_some() {
        return Err(ProtocolError::InvalidCommand);
    }

    let raw_addr = addr_part.strip_prefix("udp://").unwrap_or(addr_part);
    let udp_addr: SocketAddr = raw_addr
        .parse()
        .map_err(|_| ProtocolError::InvalidUdpAddress)?;

    let mut tickers = HashSet::new();
    for raw_ticker in tickers_part.split(',') {
        let ticker = raw_ticker.trim();
        if ticker.is_empty() {
            return Err(ProtocolError::EmptyTickerList);
        }
        if !allowed_tickers.contains(ticker) {
            return Err(ProtocolError::UnknownTicker(ticker.to_string()));
        }
        tickers.insert(ticker.to_string());
    }

    if tickers.is_empty() {
        return Err(ProtocolError::EmptyTickerList);
    }

    Ok(StreamRequest { udp_addr, tickers })
}

/// Проверяет, подходит ли тикер под фильтр подписки клиента.
pub fn matches_filter(filter: &HashSet<String>, ticker: &str) -> bool {
    filter.contains(ticker)
}
