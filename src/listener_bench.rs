mod shared;

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;

const BODY: &[u8] = br#"{"message":"Hello, World!"}"#;
static WORKER_COUNTS: [AtomicU64; 32] = {
    const ZERO: AtomicU64 = AtomicU64::new(0);
    [ZERO; 32]
};

fn build_response() -> Vec<u8> {
    let mut buf = Vec::with_capacity(256);
    buf.extend_from_slice(b"HTTP/1.1 200 OK\r\n");
    buf.extend_from_slice(b"content-type: application/json; charset=utf-8\r\n");
    buf.extend_from_slice(format!("content-length: {}\r\n", BODY.len()).as_bytes());
    buf.extend_from_slice(b"server: bench\r\n");
    buf.extend_from_slice(b"\r\n");
    buf.extend_from_slice(BODY);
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
    let response = build_response();
    let mut read_buf = [0u8; 4096];
    let mut fill: usize = 0;

    loop {
        let n = match stream.read(&mut read_buf[fill..]).await {
            Ok(0) | Err(_) => return,
            Ok(n) => n,
        };
        fill += n;

        let mut request_count = 0u32;
        while let Some(end) = find_double_crlf(&read_buf[..fill]) {
            request_count += 1;
            if end < fill {
                read_buf.copy_within(end..fill, 0);
            }
            fill -= end;
        }

        if request_count == 0 {
            if fill >= read_buf.len() {
                return;
            }
            continue;
        }

        WORKER_COUNTS[worker_id].fetch_add(request_count as u64, Ordering::Relaxed);

        let mut out = Vec::with_capacity(response.len() * request_count as usize);
        for _ in 0..request_count {
            out.extend_from_slice(&response);
        }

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
    }
}

fn run_strategy(name: &str, addr: SocketAddr, num_cores: usize, mode: &str, duration_secs: u64) {
    for c in &WORKER_COUNTS {
        c.store(0, Ordering::Relaxed);
    }

    eprintln!("\n=== {name} === (port {})", addr.port());
    eprintln!("  listening on {addr} ({num_cores} workers)");

    let mut handles = Vec::new();

    match mode {
        // Strategy 1: N separate SO_REUSEPORT sockets (one per worker)
        "reuseport-separate" => {
            for i in 0..num_cores {
                let handle = std::thread::Builder::new()
                    .name(format!("worker-{i}"))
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

        // Strategy 2: 1 SO_REUSEPORT socket cloned to all workers
        "reuseport-shared" => {
            let base = shared::bind_reuseport(addr);
            let mut listeners = Vec::with_capacity(num_cores);
            for _ in 1..num_cores {
                listeners.push(base.try_clone().unwrap());
            }
            listeners.push(base);

            for (i, std_listener) in listeners.into_iter().enumerate() {
                let handle = std::thread::Builder::new()
                    .name(format!("worker-{i}"))
                    .spawn(move || {
                        let rt = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .unwrap();
                        let local = tokio::task::LocalSet::new();
                        local.block_on(&rt, async move {
                            let listener = TcpListener::from_std(std_listener).unwrap();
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

        // Strategy 3: plain SO_REUSEADDR only, cloned (no reuseport)
        "cloned" => {
            let base = {
                use std::os::fd::FromRawFd;
                unsafe {
                    let fd = libc::socket(libc::AF_INET, libc::SOCK_STREAM, 0);
                    assert!(fd >= 0);
                    let one: libc::c_int = 1;
                    libc::setsockopt(
                        fd,
                        libc::SOL_SOCKET,
                        libc::SO_REUSEADDR,
                        (&one as *const libc::c_int).cast(),
                        std::mem::size_of::<libc::c_int>() as libc::socklen_t,
                    );
                    let mut raw: libc::sockaddr_in = std::mem::zeroed();
                    raw.sin_family = libc::AF_INET as libc::sa_family_t;
                    #[cfg(any(target_os = "macos", target_os = "ios"))]
                    {
                        raw.sin_len = std::mem::size_of::<libc::sockaddr_in>() as u8;
                    }
                    raw.sin_port = addr.port().to_be();
                    raw.sin_addr = libc::in_addr {
                        s_addr: match addr.ip() {
                            std::net::IpAddr::V4(ip) => u32::from_ne_bytes(ip.octets()),
                            _ => panic!("v6 not supported"),
                        },
                    };
                    let rc = libc::bind(
                        fd,
                        (&raw as *const libc::sockaddr_in).cast(),
                        std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t,
                    );
                    assert!(rc == 0, "bind failed: {}", std::io::Error::last_os_error());
                    libc::listen(fd, 8192);
                    let l = std::net::TcpListener::from_raw_fd(fd);
                    l.set_nonblocking(true).unwrap();
                    l
                }
            };

            let mut listeners = Vec::with_capacity(num_cores);
            for _ in 1..num_cores {
                listeners.push(base.try_clone().unwrap());
            }
            listeners.push(base);

            for (i, std_listener) in listeners.into_iter().enumerate() {
                let handle = std::thread::Builder::new()
                    .name(format!("worker-{i}"))
                    .spawn(move || {
                        let rt = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .unwrap();
                        let local = tokio::task::LocalSet::new();
                        local.block_on(&rt, async move {
                            let listener = TcpListener::from_std(std_listener).unwrap();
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

        // Strategy 4: single acceptor thread round-robins to workers via channels
        "dispatch" => {
            // Blocking listener — single acceptor, no SO_REUSEPORT needed
            let listener = {
                use std::os::fd::FromRawFd;
                unsafe {
                    let fd = libc::socket(libc::AF_INET, libc::SOCK_STREAM, 0);
                    assert!(fd >= 0);
                    let one: libc::c_int = 1;
                    libc::setsockopt(
                        fd,
                        libc::SOL_SOCKET,
                        libc::SO_REUSEADDR,
                        (&one as *const libc::c_int).cast(),
                        std::mem::size_of::<libc::c_int>() as libc::socklen_t,
                    );
                    let mut raw: libc::sockaddr_in = std::mem::zeroed();
                    raw.sin_family = libc::AF_INET as libc::sa_family_t;
                    #[cfg(any(target_os = "macos", target_os = "ios"))]
                    {
                        raw.sin_len = std::mem::size_of::<libc::sockaddr_in>() as u8;
                    }
                    raw.sin_port = addr.port().to_be();
                    raw.sin_addr = libc::in_addr {
                        s_addr: match addr.ip() {
                            std::net::IpAddr::V4(ip) => u32::from_ne_bytes(ip.octets()),
                            _ => panic!("v6 not supported"),
                        },
                    };
                    let rc = libc::bind(
                        fd,
                        (&raw as *const libc::sockaddr_in).cast(),
                        std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t,
                    );
                    assert!(rc == 0, "bind failed: {}", std::io::Error::last_os_error());
                    libc::listen(fd, 8192);
                    // Stays BLOCKING — acceptor thread does blocking accept()
                    std::net::TcpListener::from_raw_fd(fd)
                }
            };

            let mut senders = Vec::with_capacity(num_cores);

            for i in 0..num_cores {
                let (tx, rx) = flume::bounded::<std::net::TcpStream>(256);
                senders.push(tx);

                let handle = std::thread::Builder::new()
                    .name(format!("worker-{i}"))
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

            // Acceptor thread: blocking accept + round-robin to workers
            let handle = std::thread::Builder::new()
                .name("acceptor".into())
                .spawn(move || {
                    let mut next = 0usize;
                    loop {
                        match listener.accept() {
                            Ok((stream, _)) => {
                                let _ = stream.set_nonblocking(true);
                                let _ = senders[next].try_send(stream);
                                next = (next + 1) % num_cores;
                            }
                            Err(e) => {
                                eprintln!("  accept error: {e}");
                            }
                        }
                    }
                })
                .unwrap();
            handles.push(handle);
        }

        // Strategy 5: N acceptor threads on one blocking socket, atomic round-robin
        "dispatch-multi" => {
            let n_acceptors = 2;
            let n_workers = num_cores - n_acceptors;
            assert!(n_workers > 0 && n_workers <= 30);

            let listener = {
                use std::os::fd::FromRawFd;
                unsafe {
                    let fd = libc::socket(libc::AF_INET, libc::SOCK_STREAM, 0);
                    assert!(fd >= 0);
                    let one: libc::c_int = 1;
                    libc::setsockopt(
                        fd,
                        libc::SOL_SOCKET,
                        libc::SO_REUSEADDR,
                        (&one as *const libc::c_int).cast(),
                        std::mem::size_of::<libc::c_int>() as libc::socklen_t,
                    );
                    let mut raw: libc::sockaddr_in = std::mem::zeroed();
                    raw.sin_family = libc::AF_INET as libc::sa_family_t;
                    #[cfg(any(target_os = "macos", target_os = "ios"))]
                    {
                        raw.sin_len = std::mem::size_of::<libc::sockaddr_in>() as u8;
                    }
                    raw.sin_port = addr.port().to_be();
                    raw.sin_addr = libc::in_addr {
                        s_addr: match addr.ip() {
                            std::net::IpAddr::V4(ip) => u32::from_ne_bytes(ip.octets()),
                            _ => panic!("v6 not supported"),
                        },
                    };
                    let rc = libc::bind(
                        fd,
                        (&raw as *const libc::sockaddr_in).cast(),
                        std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t,
                    );
                    assert!(rc == 0, "bind failed: {}", std::io::Error::last_os_error());
                    libc::listen(fd, 8192);
                    std::net::TcpListener::from_raw_fd(fd)
                }
            };

            let next = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let mut senders = Vec::with_capacity(n_workers);

            for i in 0..n_workers {
                let (tx, rx) = flume::bounded::<std::net::TcpStream>(256);
                senders.push(tx);

                let handle = std::thread::Builder::new()
                    .name(format!("worker-{i}"))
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

            let senders = std::sync::Arc::new(senders);

            for a in 0..n_acceptors {
                let listener = listener.try_clone().unwrap();
                let senders = senders.clone();
                let next = next.clone();
                let n_w = n_workers;
                let handle = std::thread::Builder::new()
                    .name(format!("acceptor-{a}"))
                    .spawn(move || {
                        loop {
                            match listener.accept() {
                                Ok((stream, _)) => {
                                    let _ = stream.set_nonblocking(true);
                                    let idx = next.fetch_add(1, Ordering::Relaxed) % n_w;
                                    let _ = senders[idx].try_send(stream);
                                }
                                Err(e) => {
                                    eprintln!("  accept error: {e}");
                                }
                            }
                        }
                    })
                    .unwrap();
                handles.push(handle);
            }

            eprintln!("  {n_acceptors} acceptors, {n_workers} workers");
        }

        _ => panic!("unknown mode: {mode}"),
    }

    // Let wrk run externally, then print stats
    std::thread::sleep(std::time::Duration::from_secs(duration_secs));
    print_distribution(num_cores);
    std::process::exit(0);
}

fn print_distribution(num_cores: usize) {
    let counts: Vec<u64> = (0..num_cores)
        .map(|i| WORKER_COUNTS[i].load(Ordering::Relaxed))
        .collect();
    let total: u64 = counts.iter().sum();

    if total == 0 {
        eprintln!("  No requests recorded");
        return;
    }

    let max_count = *counts.iter().max().unwrap();
    let bar_width = 40usize;

    eprintln!("  ┌────────────────────────────────────────────────────────────┐");
    eprintln!(
        "  │  Worker Distribution  ({} total requests){:>width$}│",
        total,
        "",
        width = 60usize
            .saturating_sub(24 + total.to_string().len() + " total requests)".len())
    );
    eprintln!("  ├────────────────────────────────────────────────────────────┤");
    for (i, &count) in counts.iter().enumerate() {
        let pct = (count as f64 / total as f64) * 100.0;
        let bar_len = if max_count > 0 {
            ((count as f64 / max_count as f64) * bar_width as f64) as usize
        } else {
            0
        };
        let bar: String = "█".repeat(bar_len);
        eprintln!(
            "  │  worker-{:<2} {:>8}  ({:>5.1}%)  {:<40} │",
            i, count, pct, bar
        );
    }
    eprintln!("  └────────────────────────────────────────────────────────────┘");
}

fn main() {
    let mode = std::env::args().nth(1).unwrap_or_else(|| {
        eprintln!("Usage: listener-bench <mode>");
        eprintln!("  Modes:");
        eprintln!("    reuseport-separate   N separate SO_REUSEPORT sockets");
        eprintln!("    reuseport-shared     1 SO_REUSEPORT socket cloned N times");
        eprintln!("    cloned               1 SO_REUSEADDR socket cloned N times");
        eprintln!("    dispatch             1 acceptor round-robins to N workers");
        eprintln!("    dispatch-multi       2 acceptors round-robin to N-2 workers");
        std::process::exit(1);
    });

    let num_cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);

    let port: u16 = std::env::args()
        .nth(2)
        .and_then(|s| s.parse().ok())
        .unwrap_or(8081);
    let addr: SocketAddr = SocketAddr::new("0.0.0.0".parse().unwrap(), port);

    // Duration: server listens for this long, wrk should run within this window
    let duration: u64 = std::env::args()
        .nth(3)
        .and_then(|s| s.parse().ok())
        .unwrap_or(20);

    run_strategy(&mode, addr, num_cores, &mode, duration);
}
