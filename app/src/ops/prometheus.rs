use super::*;
use std::fmt::Write;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

pub(super) type Cache = tokio::sync::watch::Sender<Arc<str>>;
const MAX_SCRAPES: usize = 8;
const MAX_HEADER: usize = 4096;

// Only export fixed, numeric fields. The status snapshot also includes
// peer addresses, paths and configuration identifiers.
pub(super) fn render(snapshot: &Value) -> String {
    let mut out = String::new();
    let role = if snapshot["role"] == "server" {
        "server"
    } else {
        "client"
    };
    let mut metric = |name: &str, kind: &str, value: u64| {
        writeln!(out, "# TYPE wssmux_{name} {kind}").unwrap();
        writeln!(out, "wssmux_{name}{{role=\"{role}\"}} {value}").unwrap();
    };
    metric(
        "snapshot_timestamp_seconds",
        "gauge",
        snapshot["unix"].as_u64().unwrap_or_default(),
    );
    metric(
        "control_connected",
        "gauge",
        u64::from(!snapshot["peer"].is_null()),
    );
    for field in [
        "connections",
        "streams",
        "current_streams",
        "carriers",
        "current_carriers",
        "recovering_carriers",
        "retiring_carriers",
        "carrier_slots_used",
        "carrier_limit",
        "effective_limit",
        "live_lanes",
        "half_closed",
        "workers",
        "draining_workers",
        "buffered_bytes",
        "fd_open",
        "memory_available_bytes",
        "memory_limit_bytes",
    ] {
        if let Some(value) = snapshot[field].as_u64() {
            metric(field, "gauge", value);
        }
    }
    for field in ["maintenance", "fd_paused", "memory_pressure"] {
        if let Some(value) = snapshot[field].as_bool() {
            metric(field, "gauge", u64::from(value));
        }
    }
    if let Some(kib) = snapshot["rss_kib"].as_u64() {
        metric("resident_memory_bytes", "gauge", kib.saturating_mul(1024));
    }
    for (field, name) in [
        ("sent", "sent_bytes_total"),
        ("received", "received_bytes_total"),
        ("reconnects", "reconnects_total"),
        ("carrier_resumes", "carrier_resumes_total"),
        ("resume_failures", "resume_failures_total"),
        ("connection_errors", "connection_errors_total"),
        ("relay_failures", "relay_failures_total"),
        ("rejected_users", "rejected_users_total"),
        ("capacity_rejected", "capacity_rejected_total"),
        ("map_source_rejected", "map_source_rejected_total"),
        ("queue_full", "queue_full_total"),
        ("queue_abandoned", "queue_abandoned_total"),
        ("backend_failures", "backend_failures_total"),
        ("backend_timeouts", "backend_timeouts_total"),
        ("backend_refused", "backend_refused_total"),
        ("dns_failures", "dns_failures_total"),
        ("fd_rejected", "fd_rejected_total"),
        ("memory_rejected", "memory_rejected_total"),
        ("reload_ok", "reload_successes_total"),
        ("reload_rejected", "reload_failures_total"),
    ] {
        if let Some(value) = snapshot[field].as_u64() {
            metric(name, "counter", value);
        }
    }
    out
}

async fn scrape(
    mut socket: TcpStream,
    cache: tokio::sync::watch::Receiver<Arc<str>>,
) -> std::io::Result<()> {
    let mut buf = [0; MAX_HEADER];
    let mut used = 0;
    let status = loop {
        let n = socket.read(&mut buf[used..]).await?;
        if n == 0 {
            return Ok(());
        }
        let from = used.saturating_sub(3);
        used += n;
        if buf[from..used].windows(4).any(|p| p == b"\r\n\r\n") {
            break match buf[..used].split(|&b| b == b'\n').next() {
                Some(b"GET /metrics HTTP/1.1\r" | b"GET /metrics HTTP/1.0\r") => "200 OK",
                Some(line) if line.starts_with(b"GET ") => "404 Not Found",
                _ => "405 Method Not Allowed",
            };
        }
        if used == MAX_HEADER {
            break "431 Request Header Fields Too Large";
        }
    };
    let body = if status == "200 OK" {
        cache.borrow().clone()
    } else {
        Arc::from("")
    };
    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    socket.write_all(header.as_bytes()).await?;
    socket.write_all(body.as_bytes()).await
}

pub(super) async fn serve(listener: TcpListener, cache: &Cache) -> Result<()> {
    let mut tasks = JoinSet::new();
    loop {
        if tasks.len() == MAX_SCRAPES {
            tasks.join_next().await;
            continue;
        }
        let accepted = if tasks.is_empty() {
            listener.accept().await
        } else {
            match either(tasks.join_next(), listener.accept()).await {
                Side::First(_) => continue,
                Side::Second(result) => result,
            }
        };
        let (socket, _) = match accepted {
            Ok(connection) => connection,
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::Interrupted | std::io::ErrorKind::ConnectionAborted
                ) =>
            {
                continue;
            }
            #[cfg(unix)]
            Err(error) if matches!(error.raw_os_error(), Some(libc::EMFILE | libc::ENFILE)) => {
                // Scrapes can resume as soon as the process has room again.
                sleep(Duration::from_millis(100)).await;
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        let snapshot = cache.subscribe();
        tasks.spawn(async move {
            let _ = timeout(Duration::from_secs(2), scrape(socket, snapshot)).await;
        });
    }
}

#[test]
fn metrics_are_numeric_and_exclude_sensitive_snapshot_fields() {
    let text = render(&json!({
        "role":"server", "unix":17, "peer":"127.0.0.1:99", "restart_id":"secret",
        "sent":123, "connections":2, "rss_kib":4, "fd_open":null, "maintenance":true,
        "rejected_users":5, "capacity_rejected":3, "map_source_rejected":2
    }));
    assert!(text.contains("# TYPE wssmux_sent_bytes_total counter\n"));
    assert!(text.contains("wssmux_sent_bytes_total{role=\"server\"} 123\n"));
    assert!(text.contains("wssmux_resident_memory_bytes{role=\"server\"} 4096\n"));
    assert!(text.contains("wssmux_maintenance{role=\"server\"} 1\n"));
    assert!(text.contains("wssmux_rejected_users_total{role=\"server\"} 5\n"));
    assert!(text.contains("wssmux_capacity_rejected_total{role=\"server\"} 3\n"));
    assert!(text.contains("wssmux_map_source_rejected_total{role=\"server\"} 2\n"));
    assert!(!text.contains("secret") && !text.contains("127.0.0.1") && !text.contains("fd_open"));
}
