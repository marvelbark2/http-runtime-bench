use std::net::SocketAddr;
use std::os::fd::FromRawFd;
use std::sync::atomic::{AtomicU64, Ordering};

pub static WORKER_COUNTS: [AtomicU64; 32] = {
    const ZERO: AtomicU64 = AtomicU64::new(0);
    [ZERO; 32]
};

pub fn reset_counts() {
    for c in &WORKER_COUNTS {
        c.store(0, Ordering::Relaxed);
    }
}

pub fn print_distribution(num_workers: usize) {
    let counts: Vec<u64> = (0..num_workers)
        .map(|i| WORKER_COUNTS[i].load(Ordering::Relaxed))
        .collect();
    let total: u64 = counts.iter().sum();

    if total == 0 {
        eprintln!("  No requests recorded");
        return;
    }

    let max_count = *counts.iter().max().unwrap();
    let bar_width = 30usize;

    eprintln!("  ┌──────────────────────────────────────────────────────┐");
    eprintln!("  │  Worker Distribution  ({total} total)");
    eprintln!("  ├──────────────────────────────────────────────────────┤");
    for (i, &count) in counts.iter().enumerate() {
        let pct = (count as f64 / total as f64) * 100.0;
        let bar_len = if max_count > 0 {
            ((count as f64 / max_count as f64) * bar_width as f64) as usize
        } else {
            0
        };
        let bar: String = "█".repeat(bar_len);
        eprintln!("  │  w-{:<2} {:>8} ({:>5.1}%) {:<30} │", i, count, pct, bar);
    }
    eprintln!("  └──────────────────────────────────────────────────────┘");
}

fn bind_raw(addr: SocketAddr, reuseport: bool, nonblocking: bool) -> std::net::TcpListener {
    unsafe {
        let fd = libc::socket(libc::AF_INET, libc::SOCK_STREAM, 0);
        assert!(fd >= 0, "socket() failed");

        let one: libc::c_int = 1;
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_REUSEADDR,
            (&one as *const libc::c_int).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
        if reuseport {
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_REUSEPORT,
                (&one as *const libc::c_int).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
        }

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
                _ => panic!("v6 not supported in this bench"),
            },
        };

        let rc = libc::bind(
            fd,
            (&raw as *const libc::sockaddr_in).cast(),
            std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t,
        );
        assert!(rc == 0, "bind() failed: {}", std::io::Error::last_os_error());

        let rc = libc::listen(fd, 8192);
        assert!(rc == 0, "listen() failed");

        let listener = std::net::TcpListener::from_raw_fd(fd);
        if nonblocking {
            listener.set_nonblocking(true).unwrap();
        }
        listener
    }
}

/// SO_REUSEPORT + non-blocking (for per-worker accept)
pub fn bind_reuseport(addr: SocketAddr) -> std::net::TcpListener {
    bind_raw(addr, true, true)
}

/// SO_REUSEADDR only, blocking (for dispatch acceptor thread)
pub fn bind_blocking(addr: SocketAddr) -> std::net::TcpListener {
    bind_raw(addr, false, false)
}

/// Parse listener mode from CLI. Returns "reuseport" or "dispatch".
pub fn parse_listener_mode() -> String {
    std::env::args()
        .nth(1)
        .unwrap_or_else(|| "reuseport".into())
}

pub fn parse_worker_count() -> usize {
    std::env::args()
        .nth(2)
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(4)
        })
}

/// If BENCH_DURATION env is set, runs for that many seconds then prints stats.
pub fn bench_duration() -> Option<u64> {
    std::env::var("BENCH_DURATION")
        .ok()
        .and_then(|s| s.parse().ok())
}
