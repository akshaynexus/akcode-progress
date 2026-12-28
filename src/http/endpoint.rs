//! Select one destination. Local credentials never implicitly follow a remote URL.
use super::{get_env, remote_requested, EnvConfig};
#[cfg(any(target_os = "linux", feature = "https"))]
use std::io;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs, UdpSocket};
use std::time::Duration;

const PATH: &str = "/api/progress";
const LOCAL_TIMEOUT: Duration = Duration::from_millis(250);
#[cfg(any(target_os = "linux", feature = "https"))]
const REMOTE_TIMEOUT: Duration = Duration::from_secs(3);

enum Route {
    Local {
        addr: SocketAddr,
        host: String,
        path: String,
    },
    #[cfg(target_os = "linux")]
    Tailscale(SocketAddr),
    #[cfg(feature = "https")]
    Https { url: String, agent: ureq::Agent },
}

pub(crate) struct HttpTarget {
    route: Route,
    token: Option<String>,
}

fn valid_token(token: &str) -> bool {
    !token.is_empty() && token.bytes().all(|b| b.is_ascii_graphic())
}

impl HttpTarget {
    pub(super) fn is_remote(&self) -> bool {
        !matches!(self.route, Route::Local { .. })
    }

    // Explicit URL overrides stay loopback-only, even inside an enabled session.
    pub(crate) fn parse_loopback(url: &str, token: Option<String>) -> Option<Self> {
        let rest = url.trim().strip_prefix("http://")?;
        if rest.bytes().any(|b| b.is_ascii_control() || b == b' ')
            || token.as_deref().is_some_and(|t| !valid_token(t))
        {
            return None;
        }
        let (authority, path) = rest.find('/').map_or((rest, "/"), |i| rest.split_at(i));
        let (hostname, suffix) = if let Some(suffix) = authority.strip_prefix("[::1]") {
            ("::1", suffix)
        } else {
            authority
                .find(':')
                .map_or((authority, ""), |i| authority.split_at(i))
        };
        if !hostname.eq_ignore_ascii_case("localhost") && !matches!(hostname, "127.0.0.1" | "::1") {
            return None;
        }
        let port = if suffix.is_empty() {
            80
        } else {
            suffix.strip_prefix(':')?.parse().ok()?
        };
        if port == 0 {
            return None;
        }
        let addr = (hostname, port)
            .to_socket_addrs()
            .ok()?
            .find(|a| a.ip().is_loopback())?;
        Some(Self {
            route: Route::Local {
                addr,
                host: authority.into(),
                path: path.into(),
            },
            token,
        })
    }

    pub(crate) fn from_config(env: &EnvConfig) -> Option<Self> {
        Self::resolve(env, get_env)
    }

    fn resolve(env: &EnvConfig, get: impl Fn(&str) -> Option<String>) -> Option<Self> {
        if env.disabled {
            return None;
        }
        let url = env.progress_url.as_deref()?;
        if remote_requested(&get) {
            let token = env.progress_token.as_deref()?;
            if !valid_token(token)
                || env.thread_id.as_deref()?.trim().is_empty()
                || get("AKCODE_PROGRESS_REMOTE_URL")? != url
                || get("AKCODE_PROGRESS_REMOTE_TOKEN")? != token
                || get("AKCODE_PROGRESS_REMOTE_THREAD_ID")? != env.thread_id.as_deref()?
            {
                return None;
            }
            return Some(Self {
                route: remote_route(url)?,
                token: Some(token.into()),
            });
        }
        if let Some(target) = Self::parse_loopback(url, env.progress_token.clone()) {
            return Some(target);
        }
        if get("T3CODE_PROGRESS_URL")? != url
            || get("T3CODE_PROGRESS_TOKEN")? != env.progress_token.as_deref()?
        {
            return None;
        }
        let ip = get("T3CODE_HOST")?.parse().ok()?;
        let port = get("T3CODE_PORT")?.parse().ok()?;
        Self::session_target(env, SocketAddr::new(ip, port))
    }

    fn session_target(env: &EnvConfig, addr: SocketAddr) -> Option<Self> {
        let token = env.progress_token.as_deref()?;
        if env.disabled
            || !env.enabled_explicit
            || env.thread_id.as_deref()?.trim().is_empty()
            || !valid_token(token)
            || addr.port() == 0
            || addr.ip().is_unspecified()
            || addr.ip().is_multicast()
            || env.progress_url.as_deref()? != format!("http://{addr}{PATH}")
        {
            return None;
        }
        // A UDP connect selects a route without sending a datagram. Check the
        // actual TCP socket again before writing in case the interface changes.
        let socket = UdpSocket::bind(if addr.is_ipv4() {
            "0.0.0.0:0"
        } else {
            "[::]:0"
        })
        .ok()?;
        socket.connect(addr).ok()?;
        if socket.local_addr().ok()?.ip() != addr.ip() {
            return None;
        }
        Some(Self {
            route: Route::Local {
                addr,
                host: addr.to_string(),
                path: PATH.into(),
            },
            token: Some(token.into()),
        })
    }

    pub(super) fn send(&self, body: &str, debug: bool) -> Option<u16> {
        match &self.route {
            Route::Local { addr, host, path } => {
                let stream = TcpStream::connect_timeout(addr, LOCAL_TIMEOUT).ok()?;
                if stream.peer_addr().ok()? != *addr
                    || (!addr.ip().is_loopback() && stream.local_addr().ok()?.ip() != addr.ip())
                {
                    return None;
                }
                stream.set_write_timeout(Some(LOCAL_TIMEOUT)).ok()?;
                stream.set_read_timeout(Some(LOCAL_TIMEOUT)).ok()?;
                self.post_stream(stream, host, path, body, debug)
            }
            #[cfg(target_os = "linux")]
            Route::Tailscale(addr) => {
                use std::os::unix::net::UnixStream;
                let stream = UnixStream::connect("/var/run/tailscale/tailscaled.sock").ok()?;
                stream.set_write_timeout(Some(REMOTE_TIMEOUT)).ok()?;
                stream.set_read_timeout(Some(REMOTE_TIMEOUT)).ok()?;
                self.post_tailnet(stream, *addr, body)
            }
            #[cfg(feature = "https")]
            Route::Https { agent, url } => {
                let response = agent
                    .post(url)
                    .set("Content-Type", "application/json")
                    .set(
                        "Authorization",
                        &format!("Bearer {}", self.token.as_deref()?),
                    )
                    .send_bytes(body.as_bytes());
                match response {
                    Ok(response) | Err(ureq::Error::Status(_, response)) => {
                        let status = response.status();
                        // Drain a bounded response to reuse the TLS connection.
                        let _ = io::copy(&mut response.into_reader().take(65536), &mut io::sink());
                        Some(status)
                    }
                    Err(_) => None,
                }
            }
        }
    }

    #[cfg(target_os = "linux")]
    fn post_tailnet(
        &self,
        mut stream: impl Read + Write,
        addr: SocketAddr,
        body: &str,
    ) -> Option<u16> {
        dial_tailnet(&mut stream, addr).ok()?;
        self.post_stream(stream, &addr.to_string(), PATH, body, true)
    }

    fn post_stream(
        &self,
        mut stream: impl Read + Write,
        host: &str,
        path: &str,
        body: &str,
        read_status: bool,
    ) -> Option<u16> {
        let mut req = format!(
            "POST {path} HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
            body.len()
        );
        if let Some(token) = &self.token {
            req.push_str("Authorization: Bearer ");
            req.push_str(token);
            req.push_str("\r\n");
        }
        req.push_str("\r\n");
        req.push_str(body);
        stream.write_all(req.as_bytes()).ok()?;
        stream.flush().ok()?;
        if !read_status {
            return None;
        }
        let mut status = [0; 12];
        stream.read_exact(&mut status).ok()?;
        if !status.starts_with(b"HTTP/1.") || !status[9..].iter().all(u8::is_ascii_digit) {
            return None;
        }
        std::str::from_utf8(&status[9..]).ok()?.parse().ok()
    }
}

fn remote_route(url: &str) -> Option<Route> {
    let origin = url.strip_suffix(PATH)?;
    #[cfg(target_os = "linux")]
    if let Some(authority) = origin.strip_prefix("http://") {
        let addr = authority.parse::<SocketAddr>().ok()?;
        // Numeric destinations only. These ranges alone cannot prove a route is
        // via Tailscale; require a successful tailscaled upgrade on every POST.
        let tailnet = match addr.ip() {
            std::net::IpAddr::V4(ip) => matches!(ip.octets(), [100, 64..=127, _, _]),
            std::net::IpAddr::V6(ip) => ip.segments()[..3] == [0xfd7a, 0x115c, 0xa1e0],
        };
        if tailnet && addr.port() != 0 && authority == addr.to_string() {
            return Some(Route::Tailscale(addr));
        }
    }
    #[cfg(feature = "https")]
    if let Some(authority) = origin.strip_prefix("https://") {
        // Accept a literal DNS name and optional port, with no URL rewriting,
        // credentials, path parameters, fragments, redirects or proxy discovery.
        let host = if let Some((host, port)) = authority.split_once(':') {
            if !port.bytes().all(|b| b.is_ascii_digit()) || port.parse::<u16>().ok()? == 0 {
                return None;
            }
            host
        } else {
            authority
        };
        if host.len() > 253
            || !host.contains('.')
            || host.split('.').any(|s| {
                s.is_empty()
                    || s.len() > 63
                    || s.starts_with('-')
                    || s.ends_with('-')
                    || !s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
            })
            || !host
                .rsplit('.')
                .next()?
                .bytes()
                .all(|b| b.is_ascii_alphabetic())
        {
            return None;
        }
        return Some(Route::Https {
            url: url.into(),
            agent: https_client().build(),
        });
    }
    let _ = origin;
    None
}

#[cfg(feature = "https")]
fn https_client() -> ureq::AgentBuilder {
    ureq::AgentBuilder::new()
        .https_only(true)
        .redirects(0)
        .try_proxy_from_env(false)
        .timeout(REMOTE_TIMEOUT)
}

// The daemon must explicitly switch to ts-dial. A 200 Dial-Self instruction
// would require a direct connection. Never take it or send it the bearer token.
#[cfg(target_os = "linux")]
fn dial_tailnet(stream: &mut (impl Read + Write), addr: SocketAddr) -> io::Result<()> {
    use std::io::BufRead;
    write!(stream, "POST /localapi/v0/dial HTTP/1.1\r\nHost: local-tailscaled.sock\r\nConnection: upgrade\r\nUpgrade: ts-dial\r\nDial-Host: {}\r\nDial-Port: {}\r\nDial-Network: tcp\r\nContent-Length: 0\r\n\r\n",
           addr.ip(), addr.port())?;
    stream.flush()?;
    let mut lines = io::BufReader::new(stream.take(4096)).lines();
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "tailscaled did not confirm the route",
        )
    };
    let status = lines.next().ok_or_else(invalid)??;
    if !status.starts_with("HTTP/1.1 101 ") {
        return Err(invalid());
    }
    let (mut upgrade, mut connection) = (false, false);
    for line in lines {
        let line = line?;
        if line.is_empty() {
            return if upgrade && connection {
                Ok(())
            } else {
                Err(invalid())
            };
        }
        let (key, val) = line.split_once(':').ok_or_else(invalid)?;
        if key.eq_ignore_ascii_case("Upgrade") {
            upgrade = val.trim() == "ts-dial";
        }
        if key.eq_ignore_ascii_case("Connection") {
            connection = val.trim().eq_ignore_ascii_case("upgrade");
        }
        if key.eq_ignore_ascii_case("Dial-Self") {
            return Err(invalid());
        }
    }
    Err(invalid())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    fn read_headers(stream: &mut impl Read) -> String {
        let mut raw = Vec::new();
        while !raw.ends_with(b"\r\n\r\n") {
            let mut byte = [0];
            stream.read_exact(&mut byte).unwrap();
            raw.push(byte[0]);
            assert!(raw.len() < 4096);
        }
        String::from_utf8(raw).unwrap()
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn sends_authenticated_report_inside_upgraded_stream() {
        use std::os::unix::net::UnixStream;
        let (client, mut daemon) = UnixStream::pair().unwrap();
        client.set_read_timeout(Some(REMOTE_TIMEOUT)).unwrap();
        daemon.set_read_timeout(Some(REMOTE_TIMEOUT)).unwrap();
        let server = std::thread::spawn(move || {
            let upgrade = read_headers(&mut daemon);
            assert!(upgrade.contains("Upgrade: ts-dial") && !upgrade.contains("fixture-token"));
            daemon.write_all(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: ts-dial\r\nConnection: upgrade\r\n\r\n").unwrap();
            let report = read_headers(&mut daemon);
            assert!(report.starts_with("POST /api/progress HTTP/1.1\r\nHost: 100.64.1.2:3773"));
            assert!(report.contains("Authorization: Bearer fixture-token\r\n"));
            let mut payload = [0; 2];
            daemon.read_exact(&mut payload).unwrap();
            assert_eq!(payload, *b"{}");
            daemon
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                .unwrap();
        });
        let addr = "100.64.1.2:3773".parse().unwrap();
        let target = HttpTarget {
            route: Route::Tailscale(addr),
            token: Some("fixture-token".into()),
        };
        assert_eq!(target.post_tailnet(client, addr, "{}"), Some(200));
        server.join().unwrap();
    }

    // Generate a one-use test identity in memory. No checked-in keys or external requests.
    #[cfg(all(target_os = "linux", feature = "https"))]
    #[test]
    fn https_checks_certificates_and_never_follows_redirects() {
        use std::{net::TcpListener, process::Command, sync::Arc};
        use ureq::rustls::{
            self,
            pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer},
        };
        let pem = Command::new("openssl")
            .args([
                "req",
                "-x509",
                "-newkey",
                "ec",
                "-pkeyopt",
                "ec_paramgen_curve:prime256v1",
                "-nodes",
                "-keyout",
                "/dev/stdout",
                "-subj",
                "/CN=connect.test",
                "-addext",
                "subjectAltName=DNS:connect.test",
                "-addext",
                "basicConstraints=critical,CA:FALSE",
                "-days",
                "1",
            ])
            .output()
            .expect("install openssl to run the local HTTPS test");
        assert!(pem.status.success());
        let cert = CertificateDer::from_pem_slice(&pem.stdout).unwrap();
        let key = PrivateKeyDer::from_pem_slice(&pem.stdout).unwrap();
        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert.clone()).unwrap();
        let tls = Arc::new(
            rustls::ServerConfig::builder()
                .with_no_client_auth()
                .with_single_cert(vec![cert], key)
                .unwrap(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            for expected in [false, true] {
                let (socket, _) = listener.accept().unwrap();
                socket.set_read_timeout(Some(REMOTE_TIMEOUT)).unwrap();
                let mut stream = rustls::StreamOwned::new(
                    rustls::ServerConnection::new(tls.clone()).unwrap(),
                    socket,
                );
                if !expected {
                    assert!(stream.read(&mut [0; 1]).is_err());
                    continue;
                }
                let headers = read_headers(&mut stream);
                assert!(headers.starts_with("POST /api/progress HTTP/1.1"));
                assert!(headers.contains("Authorization: Bearer fixture-token"));
                let mut body = [0; 2];
                stream.read_exact(&mut body).unwrap();
                assert_eq!(body, *b"{}");
                stream.write_all(b"HTTP/1.1 307 Temporary Redirect\r\nLocation: https://other.test/api/progress\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                stream.flush().unwrap();
            }
        });
        for (trust, expected) in [(false, None), (true, Some(307))] {
            let mut builder = https_client().resolver(move |name: &str| {
                assert_eq!(name, "connect.test:443");
                Ok(vec![addr])
            });
            if trust {
                let client = rustls::ClientConfig::builder()
                    .with_root_certificates(roots.clone())
                    .with_no_client_auth();
                builder = builder.tls_config(Arc::new(client));
            }
            let route = Route::Https {
                url: "https://connect.test/api/progress".into(),
                agent: builder.build(),
            };
            let target = HttpTarget {
                route,
                token: Some("fixture-token".into()),
            };
            assert_eq!(target.send("{}", true), expected);
        }
        server.join().unwrap();
    }
    fn config_for(vars: &[(&str, &str)]) -> (EnvConfig, Option<HttpTarget>) {
        let get = |name: &str| {
            vars.iter()
                .find(|(k, _)| *k == name)
                .map(|(_, v)| v.to_string())
        };
        let env = EnvConfig::read(get);
        let target = HttpTarget::resolve(&env, get);
        (env, target)
    }

    #[test]
    fn remote_settings_never_inherit_local_credentials_or_ids() {
        let local = [
            ("T3CODE_PROGRESS_URL", "http://127.0.0.1:3773/api/progress"),
            ("T3CODE_PROGRESS_TOKEN", "private-local-token"),
            ("T3CODE_THREAD_ID", "local-thread"),
            ("T3CODE_TERMINAL_ID", "local-term"),
        ];
        assert!(config_for(&local).1.is_some());
        let mut vars = local.to_vec();
        vars.push((
            "AKCODE_PROGRESS_REMOTE_URL",
            "http://100.64.0.42:3773/api/progress",
        ));
        let (env, target) = config_for(&vars);
        assert!(target.is_none());
        assert!(
            env.progress_token.is_none() && env.thread_id.is_none() && env.terminal_id.is_none()
        );
        vars.push(("AKCODE_PROGRESS_REMOTE_TOKEN", "private-remote-token"));
        assert!(config_for(&vars).1.is_none());
        vars.push(("AKCODE_PROGRESS_REMOTE_THREAD_ID", "remote-thread"));
        let (env, target) = config_for(&vars);
        assert_eq!(env.protocol_version, Some(2));
        assert_eq!(env.thread_id.as_deref(), Some("remote-thread"));
        assert!(env.terminal_id.is_none());
        assert!(!format!("{env:?}").contains("private"));
        assert_eq!(target.is_some(), cfg!(target_os = "linux"));
        vars.push(("AKCODE_PROGRESS", "0"));
        assert!(config_for(&vars).1.is_none());
        vars.remove(local.len());
        vars.pop();
        assert!(config_for(&vars).1.is_none());
    }

    #[test]
    fn remote_routes_require_explicit_canonical_destinations() {
        for url in [
            "http://127.0.0.1:3773/api/progress",
            "http://10.1.2.3:3773/api/progress",
            "http://100.63.255.255:3773/api/progress",
            "http://100.128.0.0:3773/api/progress",
            "http://[fd7a:115c:a1e1::1]:3773/api/progress",
            "http://100.64.1.1:0/api/progress",
            "http://connect.test/api/progress",
            "https://user@connect.test/api/progress",
            "https://connect.test/api/progress?redirect",
            "https://connect.test/a/../api/progress",
            "https://connect.test#x/api/progress",
            "https://connect.test:0/api/progress",
            "https://connect.test\\@other.test/api/progress",
            "https://connect.test/\n/api/progress",
        ] {
            assert!(remote_route(url).is_none(), "{url}");
        }
        for url in [
            "http://100.64.1.2:3773/api/progress",
            "http://[fd7a:115c:a1e0::9]:3773/api/progress",
        ] {
            assert_eq!(remote_route(url).is_some(), cfg!(target_os = "linux"));
        }
        for url in [
            "https://connect.test/api/progress",
            "https://build.tailnet.ts.net:8443/api/progress",
        ] {
            assert_eq!(remote_route(url).is_some(), cfg!(feature = "https"));
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn tailnet_requires_a_confirmed_upgrade_before_sending_any_payload() {
        use std::os::unix::net::UnixStream;
        let addr = "100.64.1.2:3773".parse().unwrap();
        for (response, ok) in [
            ("101 Switching Protocols\r\nUpgrade: ts-dial\r\nConnection: Upgrade", true),
            ("200 OK\r\nDial-Self: true", false),
            ("502 Bad Gateway", false),
            ("101 Switching Protocols\r\nUpgrade: other\r\nConnection: upgrade", false),
            ("101 Switching Protocols\r\nUpgrade: ts-dial", false),
            ("101 Switching Protocols\r\nUpgrade: ts-dial\r\nConnection: upgrade\r\nDial-Self: true", false),
        ] {
            let (mut client, mut daemon) = UnixStream::pair().unwrap();
            write!(daemon,"HTTP/1.1 {response}\r\n\r\n").unwrap();
            daemon.shutdown(std::net::Shutdown::Write).unwrap();
            assert_eq!(dial_tailnet(&mut client, addr).is_ok(), ok);
            drop(client);
            let mut dial = String::new();
            daemon.read_to_string(&mut dial).unwrap();
            assert!(dial.starts_with("POST /localapi/v0/dial HTTP/1.1\r\n"));
            assert!(dial.contains("Dial-Host: 100.64.1.2\r\nDial-Port: 3773\r\n"));
            assert!(!dial.contains("Authorization") && !dial.contains("/api/progress"));
        }
    }

    #[test]
    fn rejects_non_loopback_urls() {
        assert!(HttpTarget::parse_loopback("http://example.com:3773/api/progress", None).is_none());
        assert!(HttpTarget::parse_loopback("https://127.0.0.1:3773/api/progress", None).is_none());
        assert!(HttpTarget::parse_loopback("http://127.0.0.1:3773/api/progress", None).is_some());
        assert!(HttpTarget::parse_loopback("http://[::1]:3773/api/progress", None).is_some());
        assert!(HttpTarget::parse_loopback("http://[::1]bad:3773/api/progress", None).is_none());
        assert!(HttpTarget::parse_loopback("http://127.0.0.1:3773/x\r\ny", None).is_none());
        assert!(HttpTarget::parse_loopback("http://localhost", Some("bad\nkey".into())).is_none());
    }

    #[test]
    fn session_requires_exact_authenticated_endpoint() {
        let addr: SocketAddr = "127.0.0.1:3773".parse().unwrap();
        let valid = EnvConfig {
            enabled_explicit: true,
            thread_id: Some("local-test".into()),
            progress_url: Some(format!("http://{addr}/api/progress")),
            progress_token: Some("test".into()),
            ..Default::default()
        };
        assert!(HttpTarget::session_target(&valid, addr).is_some());
        for url in [
            "http://127.0.0.1:3774/api/progress",
            "http://127.0.0.1:3773/other",
            "http://127.0.0.1:3773/api/progress?forward=1",
            "http://user@127.0.0.1:3773/api/progress",
            "http://example.com:3773/api/progress",
            "https://127.0.0.1:3773/api/progress",
        ] {
            let mut bad = valid.clone();
            bad.progress_url = Some(url.into());
            assert!(HttpTarget::session_target(&bad, addr).is_none(), "{url}");
        }
        let mut bad = valid.clone();
        bad.progress_token = None;
        assert!(HttpTarget::session_target(&bad, addr).is_none());
        bad.progress_token = Some("bad\r\nheader".into());
        assert!(HttpTarget::session_target(&bad, addr).is_none());
        let mut bad = valid.clone();
        bad.thread_id = None;
        assert!(HttpTarget::session_target(&bad, addr).is_none());
        let mut bad = valid;
        bad.enabled_explicit = false;
        assert!(HttpTarget::session_target(&bad, addr).is_none());
    }

    #[test]
    fn session_rejects_nonlocal_or_unspecified_destinations() {
        for dst in [
            "0.0.0.0:3773",
            "[::]:3773",
            "224.0.0.1:3773",
            "127.0.0.1:0",
            "192.0.2.42:3773",
            "[2001:db8::42]:3773",
        ] {
            let env = EnvConfig {
                enabled_explicit: true,
                thread_id: Some("local-test".into()),
                progress_url: Some(format!("http://{dst}/api/progress")),
                progress_token: Some("test".into()),
                ..Default::default()
            };
            assert!(
                HttpTarget::session_target(&env, dst.parse().unwrap()).is_none(),
                "{dst}"
            );
        }
    }
}
