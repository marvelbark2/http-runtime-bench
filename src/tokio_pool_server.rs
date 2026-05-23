mod shared;

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::header::HeaderValue;
use hyper::http::StatusCode;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;

const JSON_BODY: &[u8] = br#"{"message":"Hello, World!"}"#;

thread_local! {
    static WORKER_ID: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static CACHED_DATE: std::cell::RefCell<(std::time::Instant, HeaderValue)> =
        std::cell::RefCell::new((std::time::Instant::now(), format_http_date()));
}

fn get_date_header() -> HeaderValue {
    CACHED_DATE.with(|cell| {
        let mut cached = cell.borrow_mut();
        if cached.0.elapsed() >= std::time::Duration::from_secs(1) {
            cached.1 = format_http_date();
            cached.0 = std::time::Instant::now();
        }
        cached.1.clone()
    })
}

fn format_http_date() -> HeaderValue {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    let time_t = secs as libc::time_t;
    unsafe { libc::gmtime_r(&time_t, &mut tm) };
    static DAY: [&[u8; 3]; 7] = [b"Sun", b"Mon", b"Tue", b"Wed", b"Thu", b"Fri", b"Sat"];
    static MON: [&[u8; 3]; 12] = [
        b"Jan", b"Feb", b"Mar", b"Apr", b"May", b"Jun", b"Jul", b"Aug", b"Sep", b"Oct", b"Nov",
        b"Dec",
    ];
    let mut buf = [0u8; 29];
    buf[0..3].copy_from_slice(DAY[tm.tm_wday as usize]);
    buf[3..5].copy_from_slice(b", ");
    buf[5] = b'0' + (tm.tm_mday / 10) as u8;
    buf[6] = b'0' + (tm.tm_mday % 10) as u8;
    buf[7] = b' ';
    buf[8..11].copy_from_slice(MON[tm.tm_mon as usize]);
    buf[11] = b' ';
    let year = (tm.tm_year + 1900) as u32;
    buf[12] = b'0' + (year / 1000) as u8;
    buf[13] = b'0' + ((year / 100) % 10) as u8;
    buf[14] = b'0' + ((year / 10) % 10) as u8;
    buf[15] = b'0' + (year % 10) as u8;
    buf[16] = b' ';
    buf[17] = b'0' + (tm.tm_hour / 10) as u8;
    buf[18] = b'0' + (tm.tm_hour % 10) as u8;
    buf[19] = b':';
    buf[20] = b'0' + (tm.tm_min / 10) as u8;
    buf[21] = b'0' + (tm.tm_min % 10) as u8;
    buf[22] = b':';
    buf[23] = b'0' + (tm.tm_sec / 10) as u8;
    buf[24] = b'0' + (tm.tm_sec % 10) as u8;
    buf[25..29].copy_from_slice(b" GMT");
    HeaderValue::from_bytes(&buf).unwrap()
}

static CT_JSON: once_cell::sync::Lazy<HeaderValue> =
    once_cell::sync::Lazy::new(|| HeaderValue::from_static("application/json; charset=utf-8"));
static SERVER_HDR: once_cell::sync::Lazy<HeaderValue> =
    once_cell::sync::Lazy::new(|| HeaderValue::from_static("tokio-pool"));

async fn handle(req: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
    let wid = WORKER_ID.with(|c| c.get());
    shared::WORKER_COUNTS[wid].fetch_add(1, Ordering::Relaxed);

    match req.uri().path() {
        "/json" => {
            let body = Bytes::from_static(JSON_BODY);
            let mut resp = Response::new(Full::new(body));
            *resp.status_mut() = StatusCode::OK;
            let h = resp.headers_mut();
            h.insert(hyper::header::CONTENT_TYPE, CT_JSON.clone());
            h.insert(
                hyper::header::CONTENT_LENGTH,
                HeaderValue::from(JSON_BODY.len()),
            );
            h.insert(hyper::header::SERVER, SERVER_HDR.clone());
            h.insert(hyper::header::DATE, get_date_header());
            Ok(resp)
        }

        "/db" => {
            // Simulate per-worker DB query (~100µs — realistic PG roundtrip on localhost)
            tokio::time::sleep(std::time::Duration::from_micros(100)).await;
            let id = (wid * 1000 + 42) % 10000;
            let rng = (id * 7 + 13) % 10000;
            let body = format!(r#"{{"id":{id},"randomnumber":{rng}}}"#);
            let body_bytes = Bytes::from(body);
            let mut resp = Response::new(Full::new(body_bytes));
            *resp.status_mut() = StatusCode::OK;
            let h = resp.headers_mut();
            h.insert(hyper::header::CONTENT_TYPE, CT_JSON.clone());
            h.insert(hyper::header::SERVER, SERVER_HDR.clone());
            h.insert(hyper::header::DATE, get_date_header());
            Ok(resp)
        }

        _ => {
            let mut resp = Response::new(Full::new(Bytes::from_static(b"Not Found")));
            *resp.status_mut() = StatusCode::NOT_FOUND;
            Ok(resp)
        }
    }
}

fn main() {
    let mode = shared::parse_listener_mode();
    let num_cores = shared::parse_worker_count();

    let addr: SocketAddr = "0.0.0.0:8081".parse().unwrap();
    shared::reset_counts();

    eprintln!("tokio-pool server listening on {addr} ({num_cores} workers, {mode})");
    eprintln!("  /json  — static JSON response");
    eprintln!("  /db    — simulated ~100µs DB query (per-worker thread-local)");

    let mut handles = Vec::new();

    match mode.as_str() {
        "reuseport" => {
            for i in 0..num_cores {
                let handle = std::thread::Builder::new()
                    .name(format!("pool-worker-{i}"))
                    .spawn(move || {
                        WORKER_ID.with(|c| c.set(i));
                        let rt = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .unwrap();
                        let local = tokio::task::LocalSet::new();
                        local.block_on(&rt, async move {
                            let listener =
                                TcpListener::from_std(shared::bind_reuseport(addr)).unwrap();
                            let mut http = hyper::server::conn::http1::Builder::new();
                            http.keep_alive(true).pipeline_flush(true);
                            loop {
                                let (stream, _) = match listener.accept().await {
                                    Ok(v) => v,
                                    Err(_) => continue,
                                };
                                let _ = stream.set_nodelay(true);
                                let http = http.clone();
                                tokio::task::spawn_local(async move {
                                    let io = TokioIo::new(stream);
                                    let _ = http.serve_connection(io, service_fn(handle)).await;
                                });
                            }
                        });
                    })
                    .unwrap();
                handles.push(handle);
            }
        }

        "dispatch" => {
            let listener = shared::bind_blocking(addr);
            let mut senders = Vec::with_capacity(num_cores);

            for i in 0..num_cores {
                let (tx, rx) = flume::bounded::<std::net::TcpStream>(256);
                senders.push(tx);

                let handle = std::thread::Builder::new()
                    .name(format!("pool-worker-{i}"))
                    .spawn(move || {
                        WORKER_ID.with(|c| c.set(i));
                        let rt = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .unwrap();
                        let local = tokio::task::LocalSet::new();
                        local.block_on(&rt, async move {
                            let mut http = hyper::server::conn::http1::Builder::new();
                            http.keep_alive(true).pipeline_flush(true);
                            loop {
                                let std_stream = match rx.recv_async().await {
                                    Ok(s) => s,
                                    Err(_) => return,
                                };
                                let stream = match tokio::net::TcpStream::from_std(std_stream) {
                                    Ok(s) => s,
                                    Err(_) => continue,
                                };
                                let _ = stream.set_nodelay(true);
                                let http = http.clone();
                                tokio::task::spawn_local(async move {
                                    let io = TokioIo::new(stream);
                                    let _ = http.serve_connection(io, service_fn(handle)).await;
                                });
                            }
                        });
                    })
                    .unwrap();
                handles.push(handle);
            }

            let n = num_cores;
            let acceptor = std::thread::Builder::new()
                .name("acceptor".into())
                .spawn(move || {
                    let mut next = 0usize;
                    loop {
                        match listener.accept() {
                            Ok((stream, _)) => {
                                let _ = stream.set_nonblocking(true);
                                let _ = senders[next].try_send(stream);
                                next = (next + 1) % n;
                            }
                            Err(_) => {}
                        }
                    }
                })
                .unwrap();
            handles.push(acceptor);
        }

        _ => {
            eprintln!("Usage: tokio-pool-server [reuseport|dispatch]");
            std::process::exit(1);
        }
    }

    if let Some(duration) = shared::bench_duration() {
        std::thread::sleep(std::time::Duration::from_secs(duration));
        shared::print_distribution(num_cores);
        std::process::exit(0);
    }

    for h in handles {
        h.join().ok();
    }
}
