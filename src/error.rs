use std::fmt;
use std::io;

use crate::protocol::ProtocolError;

/// Единый тип ошибок библиотеки и приложений.
#[derive(Debug)]
pub enum QuoteError {
    /// Ошибка ввода-вывода
    Io(io::Error),
    /// Ошибка формата котировки
    WireFormat(String),
    /// Ошибка чтения
    InvalidTickersFile(String),
    /// Ошибка разбора
    Protocol(ProtocolError),
}

impl fmt::Display for QuoteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "ошибка ввода-вывода: {}", e),
            Self::WireFormat(msg) => write!(f, "ошибка формата котировки: {}", msg),
            Self::InvalidTickersFile(msg) => write!(f, "ошибка файла тикеров: {}", msg),
            Self::Protocol(e) => write!(f, "{}", e),
        }
    }
}

impl std::error::Error for QuoteError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            Self::Protocol(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for QuoteError {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<ProtocolError> for QuoteError {
    fn from(err: ProtocolError) -> Self {
        Self::Protocol(err)
    }
}
