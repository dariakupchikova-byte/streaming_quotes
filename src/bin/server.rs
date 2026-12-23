use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::process;
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use clap::Parser;
use rand::RngExt;
use streaming_quotes::{
    DEFAULT_TCP_ADDR, MAX_UDP_PACKET_SIZE, PING_TIMEOUT, QUOTE_INTERVAL, QuoteError, StockQuote,
    StreamRequest, matches_filter, parse_stream_command, parse_tickers,
};

const EMBEDDED_TICKERS: &str = include_str!("../../assets/tickers.txt");
const UDP_BIND_ADDR: &str = "127.0.0.1:0";
const INITIAL_PRICE: f64 = 150.0;
const MAX_TCP_LINE_BYTES: u64 = 4096;

#[derive(Debug, Parser)]
#[command(name = "server", about = "Сервер стриминга биржевых котировок")]
struct Cli {
    #[arg(long, default_value = DEFAULT_TCP_ADDR)]
    tcp_addr: String,
}

struct Subscriber {
    tickers: HashSet<String>,
    tx: Sender<StockQuote>,
    last_ping: Instant,
}

type SubscribersMap = Arc<Mutex<HashMap<SocketAddr, Subscriber>>>;

fn main() {
    if let Err(e) = run() {
        eprintln!("Ошибка сервера: {}", e);
        process::exit(1);
    }
}

fn run() -> Result<(), QuoteError> {
    let cli = Cli::parse();

    let ticker_list = parse_tickers(EMBEDDED_TICKERS.as_bytes())?;
    let allowed_tickers: Arc<HashSet<String>> = Arc::new(ticker_list.iter().cloned().collect());

    let udp_socket = Arc::new(UdpSocket::bind(UDP_BIND_ADDR)?);
    let local_udp = udp_socket.local_addr()?;

    let subscribers: SubscribersMap = Arc::new(Mutex::new(HashMap::new()));

    spawn_ping_listener(Arc::clone(&udp_socket), Arc::clone(&subscribers));
    spawn_quote_generator(ticker_list, Arc::clone(&subscribers));

    let listener = TcpListener::bind(&cli.tcp_addr)?;
    println!(
        "Сервер запущен: TCP={}, UDP={}, тикеров в справочнике={}",
        cli.tcp_addr,
        local_udp,
        allowed_tickers.len()
    );

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let allowed = Arc::clone(&allowed_tickers);
                let subs = Arc::clone(&subscribers);
                let udp = Arc::clone(&udp_socket);
                thread::spawn(move || {
                    handle_tcp_client(stream, &allowed, &subs, udp);
                });
            }
            Err(e) => eprintln!("Ошибка входящего TCP-соединения: {}", e),
        }
    }

    Ok(())
}

fn handle_tcp_client(
    stream: TcpStream,
    allowed_tickers: &HashSet<String>,
    subscribers: &SubscribersMap,
    udp_socket: Arc<UdpSocket>,
) {
    let mut writer = match stream.try_clone() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("Не удалось клонировать TCP-поток: {}", e);
            return;
        }
    };
    let mut reader = BufReader::new(stream).take(MAX_TCP_LINE_BYTES);

    let mut line = String::new();
    match reader.read_line(&mut line) {
        Ok(0) => (),
        Ok(_) => match parse_stream_command(&line, allowed_tickers) {
            Ok(req) => {
                register_subscriber(req, subscribers, udp_socket);
                let _ = writer.write_all(b"OK\n");
                let _ = writer.flush();
            }
            Err(err) => {
                let response = format!("{}\n", err);
                let _ = writer.write_all(response.as_bytes());
                let _ = writer.flush();
            }
        },
        Err(e) => {
            eprintln!("Ошибка чтения TCP-команды: {}", e);
        }
    }
}

fn register_subscriber(
    req: StreamRequest,
    subscribers: &SubscribersMap,
    udp_socket: Arc<UdpSocket>,
) {
    let (tx, rx) = mpsc::channel::<StockQuote>();
    let target_addr = req.udp_addr;

    {
        let mut guard = subscribers.lock().unwrap_or_else(|e| e.into_inner());
        guard.insert(
            target_addr,
            Subscriber {
                tickers: req.tickers,
                tx,
                last_ping: Instant::now(),
            },
        );
    }

    println!("Подключён подписчик {}", target_addr);

    thread::spawn(move || {
        while let Ok(quote) = rx.recv() {
            let payload = format!("{}\n", quote.to_wire_line());
            if let Err(e) = udp_socket.send_to(payload.as_bytes(), target_addr) {
                eprintln!("Ошибка отправки UDP для {}: {}", target_addr, e);
                break;
            }
        }
        println!("UDP-стрим для {} остановлен", target_addr);
    });
}

fn spawn_ping_listener(udp_socket: Arc<UdpSocket>, subscribers: SubscribersMap) {
    thread::spawn(move || {
        let mut buf = [0u8; MAX_UDP_PACKET_SIZE];
        loop {
            match udp_socket.recv_from(&mut buf) {
                Ok((size, src_addr)) => {
                    if let Ok(msg) = std::str::from_utf8(&buf[..size])
                        && msg.trim() == "PING"
                    {
                        let mut guard = subscribers.lock().unwrap_or_else(|e| e.into_inner());
                        if let Some(sub) = guard.get_mut(&src_addr) {
                            sub.last_ping = Instant::now();
                        }
                    }
                }
                Err(e) => {
                    eprintln!("Ошибка приёма UDP PING: {}", e);
                }
            }
        }
    });
}

fn spawn_quote_generator(tickers: Vec<String>, subscribers: SubscribersMap) {
    thread::spawn(move || {
        let mut rng = rand::rng();
        let mut prices: HashMap<String, f64> = tickers
            .iter()
            .enumerate()
            .map(|(i, t)| (t.clone(), INITIAL_PRICE + (i as f64) * 25.0))
            .collect();

        loop {
            for ticker in &tickers {
                let price = prices.entry(ticker.clone()).or_insert(INITIAL_PRICE);
                let delta: f64 = rng.random_range(-1.5..1.5);
                *price = (*price + delta).max(1.0);

                let volume = match ticker.as_str() {
                    "AAPL" | "MSFT" | "TSLA" => rng.random_range(1000..6000),
                    _ => rng.random_range(100..1100),
                };

                let timestamp_ms = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|d| d.as_millis() as u64)
                    .unwrap_or(0);

                let quote = StockQuote {
                    ticker: ticker.clone(),
                    price: *price,
                    volume,
                    timestamp_ms,
                };

                let mut guard = subscribers.lock().unwrap_or_else(|e| e.into_inner());
                guard.retain(|addr, sub| {
                    if sub.last_ping.elapsed() > PING_TIMEOUT {
                        println!("Тайм-аут PING для подписчика {}", addr);
                        return false;
                    }
                    if matches_filter(&sub.tickers, &quote.ticker) {
                        sub.tx.send(quote.clone()).is_ok()
                    } else {
                        true
                    }
                });
            }

            thread::sleep(QUOTE_INTERVAL);
        }
    });
}
