use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpStream, UdpSocket};
use std::path::PathBuf;
use std::process;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use clap::Parser;
use streaming_quotes::{
    DEFAULT_TCP_ADDR, MAX_UDP_PACKET_SIZE, PING_INTERVAL, QuoteError, StockQuote,
    load_tickers_from_file,
};

#[derive(Debug, Parser)]
#[command(name = "client", about = "Клиент-подписчик на биржевые котировки")]
struct Cli {
    /// Адрес TCP-сервера
    #[arg(long, default_value = DEFAULT_TCP_ADDR)]
    server_addr: String,

    /// Локальный UDP-порт
    #[arg(long)]
    udp_port: u16,

    #[arg(long, default_value = "assets/tickers.txt")]
    tickers_file: PathBuf,
}

fn main() {
    if let Err(e) = run() {
        eprintln!("Ошибка клиента: {}", e);
        process::exit(1);
    }
}

fn run() -> Result<(), QuoteError> {
    let cli = Cli::parse();

    let tickers = load_tickers_from_file(&cli.tickers_file)?;
    let tickers_arg = tickers.join(",");

    let local_udp_addr: SocketAddr = format!("127.0.0.1:{}", cli.udp_port)
        .parse()
        .map_err(|_| QuoteError::WireFormat("некорректный локальный UDP-адрес".to_string()))?;

    let udp_socket = UdpSocket::bind(local_udp_addr)?;
    let bound_addr = udp_socket.local_addr()?;

    subscribe_via_tcp(&cli.server_addr, bound_addr, &tickers_arg)?;
    println!(
        "Подписка оформлена (UDP {}, тикеры: {}). Ожидание котировок...",
        bound_addr, tickers_arg
    );

    let stop_flag = Arc::new(AtomicBool::new(false));
    let server_udp_addr: Arc<Mutex<Option<SocketAddr>>> = Arc::new(Mutex::new(None));

    let ping_socket = udp_socket.try_clone()?;
    let ping_stop = Arc::clone(&stop_flag);
    let ping_target = Arc::clone(&server_udp_addr);

    let ping_handle = thread::spawn(move || {
        while !ping_stop.load(Ordering::SeqCst) {
            thread::sleep(PING_INTERVAL);
            if ping_stop.load(Ordering::SeqCst) {
                break;
            }
            let target = *ping_target.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(addr) = target
                && let Err(e) = ping_socket.send_to(b"PING\n", addr)
            {
                eprintln!("Ошибка отправки PING на {}: {}", addr, e);
            }
        }
    });

    let mut buf = [0u8; MAX_UDP_PACKET_SIZE];
    while !stop_flag.load(Ordering::SeqCst) {
        match udp_socket.recv_from(&mut buf) {
            Ok((size, src_addr)) => {
                {
                    let mut target = server_udp_addr.lock().unwrap_or_else(|e| e.into_inner());
                    if target.is_none() {
                        *target = Some(src_addr);
                    }
                }

                let Ok(raw) = std::str::from_utf8(&buf[..size]) else {
                    eprintln!("Получена некорректная UTF-8 датаграмма от {}", src_addr);
                    continue;
                };

                match StockQuote::from_wire_line(raw) {
                    Ok(quote) => {
                        println!(
                            "[{}] {} | цена: {:.2} | объём: {}",
                            quote.timestamp_ms, quote.ticker, quote.price, quote.volume
                        );
                    }
                    Err(e) => {
                        eprintln!("Ошибка разбора котировки '{}': {}", raw.trim(), e);
                    }
                }
            }
            Err(e) => {
                eprintln!("Ошибка приёма UDP: {}", e);
                stop_flag.store(true, Ordering::SeqCst);
                break;
            }
        }
    }

    stop_flag.store(true, Ordering::SeqCst);
    let _ = ping_handle.join();
    Ok(())
}

fn subscribe_via_tcp(
    server_addr: &str,
    udp_addr: SocketAddr,
    tickers_csv: &str,
) -> Result<(), QuoteError> {
    let mut stream = TcpStream::connect(server_addr)?;
    let command = format!("STREAM {} {}\n", udp_addr, tickers_csv);
    stream.write_all(command.as_bytes())?;
    stream.flush()?;

    let mut reader = BufReader::new(stream);
    let mut response = String::new();
    let bytes = reader.read_line(&mut response)?;
    if bytes == 0 {
        return Err(QuoteError::WireFormat(
            "сервер закрыл TCP-соединение без ответа".to_string(),
        ));
    }

    let trimmed = response.trim();
    if trimmed == "OK" {
        Ok(())
    } else {
        Err(QuoteError::WireFormat(format!(
            "сервер отклонил подписку: {}",
            trimmed
        )))
    }
}
