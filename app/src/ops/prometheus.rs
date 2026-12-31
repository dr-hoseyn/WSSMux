use super::*;
use std::fmt::Write;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

pub(super) type Cache = tokio::sync::watch::Sender<Arc<String>>;
const MAX_SCRAPES: usize = 8;
const MAX_HEADER: usize = 4096;

// Only export fixed, numeric fields. The status snapshot also includes
// peer addresses, paths and configuration identifiers.
pub(super) fn render(snapshot: &Value) -> String {
    let mut out = String::with_capacity(4096);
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
        "resource_remaining",
        "connections",
        "streams",
        "current_streams",
        "carriers",
        "current_carriers",
        "assignment_us_max",
        "backend_us_max",
        "recovering_carriers",
        "last_resume_ms",
        "max_resume_ms",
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
    // Resources::status publishes the recovery reserve only on platforms
    // with an admission monitor, even when a memory sample is unavailable.
    let monitored = snapshot["memory_recovery_bytes"].is_u64();
    for (field, available) in [
        ("maintenance", true),
        ("fd_paused", monitored),
        (
            "memory_pressure",
            monitored && snapshot["memory_available_bytes"].is_u64(),
        ),
    ] {
        if available && let Some(value) = snapshot[field].as_bool() {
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
        ("replay_stalls", "replay_stalls_total"),
        ("resume_attempts", "resume_attempts_total"),
        ("upload_limited", "upload_limited_samples_total"),
        ("duplex_limited", "duplex_limited_samples_total"),
        ("carrier_resumes", "carrier_resumes_total"),
        ("resume_failures", "resume_failures_total"),
        ("connection_errors", "connection_errors_total"),
        ("relay_failures", "relay_failures_total"),
        ("rejected_users", "rejected_users_total"),
        ("capacity_rejected", "capacity_rejected_total"),
        ("map_source_rejected", "map_source_rejected_total"),
        ("control_queue_full", "control_queue_full_total"),
        ("data_queue_full", "data_queue_full_total"),
        ("assignment_count", "assignment_count_total"),
        ("backend_count", "backend_count_total"),
        ("queue_full", "queue_full_total"),
        ("queue_abandoned", "queue_abandoned_total"),
        ("backend_failures", "backend_failures_total"),
        ("backend_timeouts", "backend_timeouts_total"),
        ("backend_queue_timeouts", "backend_queue_timeouts_total"),
        ("backend_pacing_timeouts", "backend_pacing_timeouts_total"),
        ("backend_dns_timeouts", "backend_dns_timeouts_total"),
        ("backend_connect_timeouts", "backend_connect_timeouts_total"),
        ("backend_refused", "backend_refused_total"),
        ("dns_failures", "dns_failures_total"),
        ("reload_ok", "reload_successes_total"),
        ("reload_rejected", "reload_failures_total"),
    ] {
        if let Some(value) = snapshot[field].as_u64() {
            metric(name, "counter", value);
        }
    }
    if monitored {
        for (field, name) in [
            ("fd_rejected", "fd_rejected_total"),
            ("memory_rejected", "memory_rejected_total"),
        ] {
            if let Some(value) = snapshot[field].as_u64() {
                metric(name, "counter", value);
            }
        }
    }
    out
}

fn response(status: &str, body: &str) -> String {
    let mut out = String::with_capacity(160 + body.len());
    write!(
        out,
        "HTTP/1.1 {status}\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    ).unwrap();
    out.push_str(body);
    out
}

// All successful scrapes of one snapshot share the same header and body.
pub(super) fn snapshot_response(snapshot: &Value) -> Arc<String> {
    Arc::new(response("200 OK", &render(snapshot)))
}

async fn scrape(
    mut socket: TcpStream,
    cache: tokio::sync::watch::Receiver<Arc<String>>,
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
    if status == "200 OK" {
        let reply = cache.borrow().clone();
        socket.write_all(reply.as_bytes()).await
    } else {
        socket.write_all(response(status, "").as_bytes()).await
    }
}

pub(super) async fn serve(listener: TcpListener, cache: &Cache) -> Result<()> {
    serve_with(|| listener.accept(), cache).await
}

async fn serve_with<F>(accept: impl Fn() -> F, cache: &Cache) -> Result<()>
where
    F: Future<Output = std::io::Result<(TcpStream, std::net::SocketAddr)>>,
{
    let mut tasks = JoinSet::new();
    let mut failures = 0u64;
    loop {
        if tasks.len() == MAX_SCRAPES {
            tasks.join_next().await;
            continue;
        }
        let accepted = if tasks.is_empty() {
            accept().await
        } else {
            match either(tasks.join_next(), accept()).await {
                Side::First(_) => continue,
                Side::Second(result) => result,
            }
        };
        let (socket, _) = match accepted {
            Ok(connection) => {
                failures = 0;
                connection
            }
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::Interrupted | std::io::ErrorKind::ConnectionAborted
                ) =>
            {
                continue;
            }
            Err(error) => {
                // A failed scrape accept should not stop the data plane.
                failures = failures.saturating_add(1);
                if failures.is_power_of_two() {
                    log_event!(
                        "{}",
                        json!({"event":"metrics_accept_error","count":failures,"kind":format!("{:?}", error.kind()),"errno":error.raw_os_error()})
                    );
                }
                sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let snapshot = cache.subscribe();
        tasks.spawn(async move {
            let _ = timeout(Duration::from_secs(2), scrape(socket, snapshot)).await;
        });
    }
}

#[test]
fn metrics_accept_retries_resource_errors_and_serves_again() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let cache =
                tokio::sync::watch::Sender::new(Arc::new(response("200 OK", "sample_metric 1\n")));
            let attempts = std::cell::Cell::new(0);
            let accept = || async {
                let attempt = attempts.get();
                attempts.set(attempt + 1);
                if attempt < 2 {
                    return Err(std::io::ErrorKind::OutOfMemory.into());
                }
                listener.accept().await
            };
            let scrape = async {
                let mut socket = TcpStream::connect(address).await.unwrap();
                socket
                    .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
                    .await
                    .unwrap();
                let mut response = String::new();
                socket.read_to_string(&mut response).await.unwrap();
                assert!(response.starts_with("HTTP/1.1 200 OK\r\n"));
                assert!(response.ends_with("\r\n\r\nsample_metric 1\n"));
            };
            let result = timeout(
                Duration::from_secs(3),
                either(serve_with(accept, &cache), scrape),
            )
            .await
            .unwrap();
            assert!(matches!(result, Side::Second(())));
            assert!(attempts.get() >= 3);
        });
}

#[test]
fn pressure_metrics_distinguish_unavailable_samples_from_zero() {
    let mut snapshot = json!({
        "role":"client", "maintenance":false, "fd_paused":false, "memory_pressure":false,
        "memory_available_bytes":null, "memory_recovery_bytes":null,
        "fd_rejected":0, "memory_rejected":0, "capacity_rejected":0
    });
    let unavailable = render(&snapshot);
    for name in [
        "fd_paused",
        "memory_pressure",
        "fd_rejected_total",
        "memory_rejected_total",
    ] {
        assert!(!unavailable.contains(name), "{name}");
    }
    assert!(unavailable.contains("wssmux_capacity_rejected_total{role=\"client\"} 0\n"));
    snapshot["memory_recovery_bytes"] = json!(65536);
    let unsampled = render(&snapshot);
    assert!(!unsampled.contains("memory_pressure"));
    assert!(unsampled.contains("wssmux_fd_paused{role=\"client\"} 0\n"));
    assert!(unsampled.contains("wssmux_fd_rejected_total{role=\"client\"} 0\n"));
    snapshot["memory_available_bytes"] = json!(0);
    snapshot["memory_pressure"] = json!(true);
    snapshot["memory_rejected"] = json!(3);
    let exhausted = render(&snapshot);
    assert!(exhausted.contains("wssmux_memory_pressure{role=\"client\"} 1\n"));
    assert!(exhausted.contains("wssmux_memory_rejected_total{role=\"client\"} 3\n"));
}

#[test]
fn cached_response_matches_metrics_length_and_contents() {
    for value in [0, 100, u64::MAX] {
        let snapshot = json!({"role":"client", "sent":value, "connections":value});
        let reply = snapshot_response(&snapshot);
        let (header, body) = reply.split_once("\r\n\r\n").unwrap();
        assert_eq!(body, render(&snapshot));
        assert!(
            header
                .lines()
                .any(|line| line == format!("Content-Length: {}", body.len()))
        );
        assert!(header.ends_with("Connection: close"));
    }
}

#[test]
fn metrics_are_numeric_and_exclude_sensitive_snapshot_fields() {
    let text = render(&json!({
        "role":"server", "unix":17, "peer":"127.0.0.1:99", "restart_id":"secret",
        "backend_dns_timeouts":7, "sent":123, "connections":2, "rss_kib":4, "fd_open":null, "maintenance":true,
        "rejected_users":5, "capacity_rejected":3, "map_source_rejected":2
    }));
    assert!(text.contains("wssmux_backend_dns_timeouts_total{role=\"server\"} 7\n"));
    assert!(text.contains("# TYPE wssmux_sent_bytes_total counter\n"));
    assert!(text.contains("wssmux_sent_bytes_total{role=\"server\"} 123\n"));
    assert!(text.contains("wssmux_resident_memory_bytes{role=\"server\"} 4096\n"));
    assert!(text.contains("wssmux_maintenance{role=\"server\"} 1\n"));
    assert!(text.contains("wssmux_rejected_users_total{role=\"server\"} 5\n"));
    assert!(text.contains("wssmux_capacity_rejected_total{role=\"server\"} 3\n"));
    assert!(text.contains("wssmux_map_source_rejected_total{role=\"server\"} 2\n"));
    assert!(!text.contains("secret") && !text.contains("127.0.0.1") && !text.contains("fd_open"));
}
