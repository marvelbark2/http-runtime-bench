mod shared;

use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;

const BODY: &[u8] = br#"{"message":"Hello, World!"}"#;

fn build_response_template() -> Vec<u8> {
    let date = format_http_date_bytes();
    let mut buf = Vec::with_capacity(256);
    buf.extend_from_slice(b"HTTP/1.1 200 OK\r\n");
    buf.extend_from_slice(b"content-type: application/json; charset=utf-8\r\n");
    buf.extend_from_slice(format!("content-length: {}\r\n", BODY.len()).as_bytes());
    buf.extend_from_slice(b"server: tokio-raw\r\n");
    buf.extend_from_slice(b"date: ");
    buf.extend_from_slice(&date);
    buf.extend_from_slice(b"\r\n\r\n");
    buf.extend_from_slice(BODY);
    buf
}

fn format_http_date_bytes() -> [u8; 29] {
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
    buf
}

fn find_double_crlf(buf: &[u8]) -> Option<usize> {
    if buf.len() < 4 {
        return None;
    }
    for i in 0..buf.len() - 3 {
        if buf[i] == b'\r' && buf[i + 1] == b'\n' && buf[i + 2] == b'\r' && buf[i + 3] == b'\n' {
            return Some(i + 4);
        }
    }
    None
}

async fn handle_connection(mut stream: tokio::net::TcpStream, worker_id: usize) {
    let _ = stream.set_nodelay(true);

    let mut read_buf = [0u8; 4096];
    let mut fill: usize = 0;
    let mut response = build_response_template();
    let mut last_date_sec: u64 = 0;
    let mut batch_buf: Vec<u8> = Vec::new();

    loop {
        let n = match stream.read(&mut read_buf[fill..]).await {
            Ok(0) | Err(_) => return,
            Ok(n) => n,
        };
        fill += n;

        let mut request_count = 0u32;

        while let Some(end) = find_double_crlf(&read_buf[..fill]) {
            let now_secs = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            if now_secs != last_date_sec {
                response = build_response_template();
                last_date_sec = now_secs;
            }

            request_count += 1;

            if end < fill {
                read_buf.copy_within(end..fill, 0);
            }
            fill -= end;

            if find_double_crlf(&read_buf[..fill]).is_some() {
                batch_buf.extend_from_slice(&response);
                continue;
            }
            break;
        }

        if request_count == 0 {
            if fill >= read_buf.len() {
                return;
            }
            continue;
        }

        shared::WORKER_COUNTS[worker_id].fetch_add(request_count as u64, Ordering::Relaxed);

        let out = if batch_buf.is_empty() {
            &response
        } else {
            batch_buf.extend_from_slice(&response);
            &batch_buf
        };

        let mut written = 0;
        while written < out.len() {
            match stream.try_write(&out[written..]) {
                Ok(n) => written += n,
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    stream.writable().await.ok();
                }
                Err(_) => return,
            }
        }
        batch_buf.clear();
    }
}

fn main() {
    let mode = shared::parse_listener_mode();
    let num_cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);

    let addr: SocketAddr = "0.0.0.0:8081".parse().unwrap();
    shared::reset_counts();

    eprintln!("tokio-raw server listening on {addr} ({num_cores} workers, {mode})");

    let mut handles = Vec::new();

    match mode.as_str() {
        "reuseport" => {
            for i in 0..num_cores {
                let handle = std::thread::Builder::new()
                    .name(format!("raw-worker-{i}"))
                    .spawn(move || {
                        let rt = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .unwrap();
                        let local = tokio::task::LocalSet::new();
                        local.block_on(&rt, async move {
                            let listener =
                                TcpListener::from_std(shared::bind_reuseport(addr)).unwrap();
                            loop {
                                let (stream, _) = match listener.accept().await {
                                    Ok(v) => v,
                                    Err(_) => continue,
                                };
                                tokio::task::spawn_local(handle_connection(stream, i));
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
                    .name(format!("raw-worker-{i}"))
                    .spawn(move || {
                        let rt = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .unwrap();
                        let local = tokio::task::LocalSet::new();
                        local.block_on(&rt, async move {
                            loop {
                                let std_stream = match rx.recv_async().await {
                                    Ok(s) => s,
                                    Err(_) => return,
                                };
                                let stream = match tokio::net::TcpStream::from_std(std_stream) {
                                    Ok(s) => s,
                                    Err(_) => continue,
                                };
                                tokio::task::spawn_local(handle_connection(stream, i));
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
            eprintln!("Usage: tokio-raw-server [reuseport|dispatch]");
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
