//! The HTTP shell: one request per connection, parsed by hand, answered with `Connection: close` (the old relay
//! spoke HTTP/1.0 and closed too). `serve_conn` works over any stream, so the TLS server and the proofs share it.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::UdpSocket;
use std::sync::Arc;
use std::time::Duration;

use crate::config::MAX;
use crate::core::{Forwarder, Logger, Relay, Request, Response, Waker};
use crate::util::now_stamp;

const MAX_LINE: usize = 65_536;
const MAX_HEADERS: usize = 100;

fn phrase(status: u16) -> &'static str {
    match status {
        200 => "OK",
        202 => "Accepted",
        204 => "No Content",
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        413 => "Request Entity Too Large",
        501 => "Not Implemented",
        502 => "Bad Gateway",
        _ => "Status",
    }
}

fn read_line<R: BufRead>(r: &mut R) -> std::io::Result<Option<String>> {
    let mut buf = Vec::new();
    let n = r
        .by_ref()
        .take(MAX_LINE as u64 + 1)
        .read_until(b'\n', &mut buf)?;
    if n == 0 {
        return Ok(None);
    }
    if buf.len() > MAX_LINE {
        return Err(std::io::Error::other("line too long"));
    }
    while matches!(buf.last(), Some(b'\n' | b'\r')) {
        buf.pop();
    }
    Ok(Some(String::from_utf8_lossy(&buf).into_owned()))
}

/// Read one request: the request line, the headers, and the body when `0 < Content-Length <= MAX`.
pub fn read_request<S: Read>(stream: S) -> std::io::Result<Option<Request>> {
    let mut r = BufReader::new(stream);
    let Some(line) = read_line(&mut r)? else {
        return Ok(None);
    };
    let mut parts = line.split_whitespace();
    let (Some(method), Some(path)) = (parts.next(), parts.next()) else {
        return Ok(None);
    };
    let (method, path) = (method.to_string(), path.to_string());
    let mut headers = Vec::new();
    loop {
        let Some(h) = read_line(&mut r)? else { break };
        if h.is_empty() {
            break;
        }
        if headers.len() >= MAX_HEADERS {
            return Err(std::io::Error::other("too many headers"));
        }
        if let Some((k, v)) = h.split_once(':') {
            headers.push((k.trim().to_string(), v.trim().to_string()));
        }
    }
    let raw = headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
        .map(|(_, v)| v.as_str())
        .unwrap_or("");
    let length = if raw.is_empty() {
        Some(0)
    } else {
        raw.parse::<i64>().ok()
    };
    let mut body = Vec::new();
    if let Some(n) = length {
        if n > 0 && n <= MAX {
            body.resize(n as usize, 0);
            r.read_exact(&mut body)?;
        }
    }
    Ok(Some(Request {
        line: line.clone(),
        method,
        path,
        headers,
        length,
        body,
    }))
}

pub fn write_response<W: Write>(w: &mut W, resp: &Response) -> std::io::Result<()> {
    let body = format!("{}\n", resp.text);
    write!(
        w,
        "HTTP/1.1 {} {}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        resp.status,
        phrase(resp.status),
        body.len()
    )?;
    w.flush()
}

/// One connection: read one request, answer it. A broken request ends the connection without an answer.
pub fn serve_conn<S: Read + Write>(relay: &Arc<Relay>, mut stream: S, peer: &str) {
    // The reader owns a buffer, so read from a borrowed stream and write to the same one afterwards.
    let req = match read_request(&mut stream) {
        Ok(Some(r)) => r,
        _ => return,
    };
    let resp = relay.handle(&req, peer);
    // `BaseHTTPRequestHandler.send_response` logs the request line and the status before the headers.
    relay.access(peer, &format!("\"{}\" {} -", req.line, resp.status));
    let _ = write_response(&mut stream, &resp);
}

/// The log on stderr, as the old relay wrote it.
pub struct StderrLogger;

impl Logger for StderrLogger {
    fn log(&self, text: &str) {
        eprintln!("{} {text}", now_stamp());
    }
    fn access(&self, peer: &str, text: &str) {
        eprintln!("{peer} - - [{}] {text}", now_stamp());
    }
}

/// One UDP datagram `w`, with a 2 s timeout.
pub struct UdpWaker;

impl Waker for UdpWaker {
    fn wake(&self, host: &str, port: u16) -> Result<(), String> {
        let sock = UdpSocket::bind("0.0.0.0:0").map_err(|e| format!("{:?}", e.kind()))?;
        sock.set_write_timeout(Some(Duration::from_secs(2)))
            .map_err(|e| format!("{:?}", e.kind()))?;
        sock.send_to(b"w", (host, port))
            .map(|_| ())
            .map_err(|e| format!("{:?}", e.kind()))
    }
}

/// The signed forward to Argo CD (15 s).
pub struct HttpForwarder;

impl Forwarder for HttpForwarder {
    fn forward(&self, url: &str, body: &[u8], signature: &str) -> Result<u16, String> {
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(15)))
            .http_status_as_error(false)
            .build()
            .into();
        let resp = agent
            .post(url)
            .header("Content-Type", "application/json")
            .header("X-Gogs-Event", "push")
            .header("X-Gogs-Signature", signature)
            .send(body)
            .map_err(|e| crate::flux::net_error(e).to_string())?;
        Ok(resp.status().as_u16())
    }
}
