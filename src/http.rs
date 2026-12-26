//! Zero-dependency non-blocking loopback HTTP/1.1 reporter for AK Code (`T3CODE_PROGRESS_URL`).

use std::io::Write;
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::osc::ProgressState;

const CONNECT_TIMEOUT: Duration = Duration::from_millis(250);
const WRITE_TIMEOUT: Duration = Duration::from_millis(250);
const MIN_POST_INTERVAL: Duration = Duration::from_millis(120);

/// Structured payload sent to AK Code's loopback progress endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProgressPayload {
    pub id: String,
    pub state: ProgressState,
    pub percent: Option<u8>,
    pub label: Option<String>,
    pub detail: Option<String>,
    pub eta_seconds: Option<u64>,
    pub elapsed_ms: u64,
}

impl ProgressPayload {
    /// Encodes this payload as compact JSON without external serializer crates.
    pub fn to_json(&self) -> String {
        let mut out = String::with_capacity(192);
        out.push_str("{\"id\":");
        push_json_string(&mut out, &self.id);
        out.push_str(",\"state\":");
        push_json_string(&mut out, self.state.wire_name());
        if let Some(pct) = self.percent {
            out.push_str(&format!(",\"percent\":{}", pct.min(100)));
        }
        if let Some(label) = &self.label {
            out.push_str(",\"label\":");
            push_json_string(&mut out, label);
        }
        if let Some(detail) = &self.detail {
            out.push_str(",\"detail\":");
            push_json_string(&mut out, detail);
        }
        if let Some(eta) = self.eta_seconds {
            out.push_str(&format!(",\"etaSeconds\":{eta}"));
        }
        out.push_str(&format!(",\"elapsedMs\":{}}}", self.elapsed_ms));
        out
    }
}

fn push_json_string(out: &mut String, s: &str) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
}

#[derive(Debug, Clone)]
pub(crate) struct HttpTarget {
    host_header: String,
    addr: SocketAddr,
    path: String,
    token: Option<String>,
}

impl HttpTarget {
    /// Parses a loopback HTTP URL such as `http://127.0.0.1:3773/api/progress`.
    /// Rejects non-loopback hosts so progress tokens can never leak over the network.
    pub(crate) fn parse_loopback(raw_url: &str, token: Option<String>) -> Option<Self> {
        let rest = raw_url.trim().strip_prefix("http://")?;
        let (authority, path_part) = match rest.find('/') {
            Some(idx) => (&rest[..idx], &rest[idx..]),
            None => (rest, "/"),
        };
        let (host, port): (&str, u16) = if authority.starts_with('[') {
            let end = authority.find(']')?;
            let h = &authority[1..end];
            let p = authority[end + 1..]
                .strip_prefix(':')
                .and_then(|s| s.parse().ok())
                .unwrap_or(80);
            (h, p)
        } else if let Some(colon) = authority.rfind(':') {
            (&authority[..colon], authority[colon + 1..].parse().ok()?)
        } else {
            (authority, 80)
        };

        let host_lower = host.to_ascii_lowercase();
        let allowed = host_lower == "127.0.0.1" || host_lower == "localhost" || host_lower == "::1";
        if !allowed {
            return None;
        }
        let addr = (host, port)
            .to_socket_addrs()
            .ok()?
            .find(|a| a.ip().is_loopback())?;
        let host_header = if host.contains(':') {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        };
        Some(Self {
            host_header,
            addr,
            path: path_part.to_string(),
            token: token.filter(|t| !t.trim().is_empty()),
        })
    }

    pub(crate) fn from_env() -> Option<Self> {
        let url = std::env::var("AKCODE_PROGRESS_URL")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .or_else(|| {
                std::env::var("T3CODE_PROGRESS_URL")
                    .ok()
                    .filter(|v| !v.trim().is_empty())
            })?;
        let token = std::env::var("AKCODE_PROGRESS_TOKEN")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .or_else(|| {
                std::env::var("T3CODE_PROGRESS_TOKEN")
                    .ok()
                    .filter(|v| !v.trim().is_empty())
            });
        Self::parse_loopback(&url, token)
    }

    fn post(&self, body: &str) {
        let Ok(mut stream) = TcpStream::connect_timeout(&self.addr, CONNECT_TIMEOUT) else {
            return;
        };
        let _ = stream.set_write_timeout(Some(WRITE_TIMEOUT));
        let _ = stream.set_read_timeout(Some(WRITE_TIMEOUT));
        let mut req = format!(
            "POST {} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
            self.path,
            self.host_header,
            body.len()
        );
        if let Some(token) = &self.token {
            req.push_str("Authorization: Bearer ");
            req.push_str(token);
            req.push_str("\r\n");
        }
        req.push_str("\r\n");
        req.push_str(body);
        let _ = stream.write_all(req.as_bytes());
        let _ = stream.flush();
    }
}

enum WorkerMsg {
    Update(ProgressPayload),
    FlushAndExit(Option<ProgressPayload>),
}

/// Non-blocking coalescing HTTP worker. Never blocks hot caller loops.
pub(crate) struct HttpReporter {
    tx: Sender<WorkerMsg>,
    handle: Option<JoinHandle<()>>,
}

impl HttpReporter {
    pub(crate) fn spawn(target: HttpTarget) -> Self {
        let (tx, rx) = mpsc::channel();
        let handle = thread::Builder::new()
            .name("akcode-progress-http".into())
            .spawn(move || run_worker(target, rx))
            .ok();
        Self { tx, handle }
    }

    pub(crate) fn send(&self, payload: ProgressPayload) {
        let _ = self.tx.send(WorkerMsg::Update(payload));
    }

    pub(crate) fn finish(mut self, final_payload: Option<ProgressPayload>) {
        let _ = self.tx.send(WorkerMsg::FlushAndExit(final_payload));
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn run_worker(target: HttpTarget, rx: Receiver<WorkerMsg>) {
    let mut last_sent = Instant::now() - MIN_POST_INTERVAL;
    let mut pending: Option<ProgressPayload> = None;

    while let Ok(msg) = rx.recv() {
        match msg {
            WorkerMsg::Update(payload) => {
                pending = Some(payload);
                // Drain queued updates so only the freshest state is sent.
                while let Ok(next) = rx.try_recv() {
                    match next {
                        WorkerMsg::Update(p) => pending = Some(p),
                        WorkerMsg::FlushAndExit(final_p) => {
                            if let Some(fp) = final_p.or(pending.take()) {
                                target.post(&fp.to_json());
                            }
                            return;
                        }
                    }
                }
                if last_sent.elapsed() >= MIN_POST_INTERVAL {
                    if let Some(p) = pending.take() {
                        target.post(&p.to_json());
                        last_sent = Instant::now();
                    }
                }
            }
            WorkerMsg::FlushAndExit(final_p) => {
                if let Some(fp) = final_p.or(pending.take()) {
                    target.post(&fp.to_json());
                }
                return;
            }
        }
    }
    if let Some(p) = pending.take() {
        target.post(&p.to_json());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    use std::net::TcpListener;

    #[test]
    fn rejects_non_loopback_urls() {
        assert!(HttpTarget::parse_loopback("http://example.com:3773/api/progress", None).is_none());
        assert!(HttpTarget::parse_loopback("https://127.0.0.1:3773/api/progress", None).is_none());
        assert!(HttpTarget::parse_loopback("http://127.0.0.1:3773/api/progress", None).is_some());
    }

    #[test]
    fn posts_json_and_bearer_token_to_loopback_listener() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let target = HttpTarget::parse_loopback(
            &format!("http://127.0.0.1:{port}/api/progress"),
            Some("secret-token".into()),
        )
        .unwrap();

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buf = String::new();
            let _ = stream.read_to_string(&mut buf);
            buf
        });

        let reporter = HttpReporter::spawn(target);
        reporter.finish(Some(ProgressPayload {
            id: "oneios".into(),
            state: ProgressState::Running,
            percent: Some(64),
            label: Some("Packing super.img".into()),
            detail: Some("2.1 GB / 3.3 GB".into()),
            eta_seconds: Some(45),
            elapsed_ms: 12_000,
        }));

        let raw = server.join().unwrap();
        assert!(raw.contains("POST /api/progress HTTP/1.1"));
        assert!(raw.contains("Authorization: Bearer secret-token"));
        assert!(raw.contains("\"percent\":64"));
        assert!(raw.contains("\"label\":\"Packing super.img\""));
        assert!(raw.contains("\"etaSeconds\":45"));
    }
}
