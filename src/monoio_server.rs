mod shared;

use monoio::io::{AsyncReadRent, AsyncWriteRentExt};
use monoio::net::TcpListener;
use std::sync::atomic::Ordering;
use std::time::SystemTime;

const BODY: &[u8] = br#"{"message":"Hello, World!"}"#;

fn build_response_template() -> Vec<u8> {
    let date = format_http_date();
    let mut buf = Vec::with_capacity(256);
    buf.extend_from_slice(b"HTTP/1.1 200 OK\r\n");
    buf.extend_from_slice(b"content-type: application/json; charset=utf-8\r\n");
    buf.extend_from_slice(format!("content-length: {}\r\n", BODY.len()).as_bytes());
    buf.extend_from_slice(b"server: monoio\r\n");
    buf.extend_from_slice(format!("date: {}\r\n", date).as_bytes());
    buf.extend_from_slice(b"\r\n");
    buf.extend_from_slice(BODY);
    buf
}

fn format_http_date() -> String {
    let secs = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    let time_t = secs as libc::time_t;
    unsafe { libc::gmtime_r(&time_t, &mut tm) };

    static DAY: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
    static MON: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];

    format!(
        "{}, {:02} {} {:04} {:02}:{:02}:{:02} GMT",
        DAY[tm.tm_wday as usize],
        tm.tm_mday,
        MON[tm.tm_mon as usize],
        tm.tm_year + 1900,
        tm.tm_hour,
        tm.tm_min,
        tm.tm_sec,
    )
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

async fn handle_connection(mut stream: monoio::net::TcpStream, worker_id: usize) {
    let _ = stream.set_nodelay(true);

    let mut parse_buf = vec![0u8; 0];
    let mut response = build_response_template();
    let mut last_date_sec: u64 = 0;

    loop {
        let mut read_vec = vec![0u8; 4096];
        let (result, returned_buf) = stream.read(read_vec).await;
        read_vec = returned_buf;

        let n = match result {
            Ok(0) | Err(_) => return,
            Ok(n) => n,
        };

        parse_buf.extend_from_slice(&read_vec[..n]);

        let mut batch = Vec::new();
        let mut request_count = 0u32;

        while let Some(end) = find_double_crlf(&parse_buf) {
            let now_secs = SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            if now_secs != last_date_sec {
                response = build_response_template();
                last_date_sec = now_secs;
            }

            request_count += 1;
            parse_buf.drain(..end);

            if find_double_crlf(&parse_buf).is_some() {
                batch.extend_from_slice(&response);
                continue;
            }
            break;
        }

        if request_count == 0 {
            if parse_buf.len() >= 4096 {
                return;
            }
            continue;
        }

        shared::WORKER_COUNTS[worker_id].fetch_add(request_count as u64, Ordering::Relaxed);

        let out = if batch.is_empty() {
            response.clone()
        } else {
            batch.extend_from_slice(&response);
            batch
        };

        let (result, _) = stream.write_all(out).await;
        if result.is_err() {
            return;
        }
    }
}

fn main() {
    let num_cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);

    let addr: std::net::SocketAddr = "0.0.0.0:8081".parse().unwrap();
    shared::reset_counts();

    eprintln!("monoio server listening on {addr} ({num_cores} workers, reuseport)");

    let mut handles = Vec::new();

    for i in 0..num_cores {
        let handle = std::thread::Builder::new()
            .name(format!("monoio-worker-{i}"))
            .spawn(move || {
                let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
                    .enable_all()
                    .build()
                    .expect("failed to build monoio runtime");

                rt.block_on(async {
                    let listener = TcpListener::from_std(shared::bind_reuseport(addr))
                        .expect("failed to convert listener");

                    loop {
                        match listener.accept().await {
                            Ok((stream, _addr)) => {
                                monoio::spawn(handle_connection(stream, i));
                            }
                            Err(e) => {
                                eprintln!("accept error: {e}");
                            }
                        }
                    }
                });
            })
            .expect("failed to spawn worker");
        handles.push(handle);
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
