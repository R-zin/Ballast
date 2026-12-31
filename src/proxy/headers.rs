//! Header rewriting between the two independent HTTP connections a proxy joins.

use std::fmt::Write;
use std::net::IpAddr;

use hyper::header::{
    CONNECTION, HOST, HeaderMap, HeaderName, HeaderValue, PROXY_AUTHENTICATE, PROXY_AUTHORIZATION,
    TE, TRANSFER_ENCODING, UPGRADE,
};
use hyper::http::uri::Authority;

use crate::config::Protocol;

const X_FORWARDED_FOR: HeaderName = HeaderName::from_static("x-forwarded-for");
const X_FORWARDED_HOST: HeaderName = HeaderName::from_static("x-forwarded-host");
const X_FORWARDED_PROTO: HeaderName = HeaderName::from_static("x-forwarded-proto");

/// Headers that describe one connection and must not cross a proxy (RFC 9110 §7.6.1).
const HOP_BY_HOP: [HeaderName; 8] = [
    CONNECTION,
    HeaderName::from_static("keep-alive"),
    HeaderName::from_static("proxy-connection"),
    PROXY_AUTHENTICATE,
    PROXY_AUTHORIZATION,
    TE,
    // hyper re-frames each side itself. Relaying the client's framing is how request smuggling
    // happens.
    TRANSFER_ENCODING,
    UPGRADE,
];

/// Removes hop-by-hop headers, including any that `Connection` names.
pub fn strip_hop_by_hop(headers: &mut HeaderMap) {
    let named: Vec<HeaderName> = headers
        .get_all(CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .filter_map(|name| name.trim().parse().ok())
        .collect();
    for name in named.iter().chain(&HOP_BY_HOP) {
        headers.remove(name);
    }
}

/// Prepares request headers for the upstream.
///
/// `authority` is the request URI's own, which is where HTTP/2 carries the host.
pub fn prepare_request(
    headers: &mut HeaderMap,
    authority: Option<&Authority>,
    client: IpAddr,
    protocol: Protocol,
) {
    let wants_trailers = headers
        .get_all(TE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .any(|v| v.trim().eq_ignore_ascii_case("trailers"));
    strip_hop_by_hop(headers);

    // A request-target authority overrides Host (RFC 9112 §3.2.2).
    let host = authority
        .and_then(|a| {
            let host = a.as_str().rsplit('@').next()?;
            HeaderValue::from_str(host).ok()
        })
        .or_else(|| headers.get(HOST).cloned());
    match (protocol, &host) {
        // The upstream sees the name the client asked for, so virtual hosting keeps working.
        (Protocol::Http1, Some(host)) => {
            headers.insert(HOST, host.clone());
        }
        // HTTP/1.0 client without Host: the client library fills in the upstream's address.
        (Protocol::Http1, None) => {}
        // HTTP/2 sends `:authority`, taken from the upstream address. A different Host next to
        // it would be malformed; the original name survives in X-Forwarded-Host.
        (Protocol::Http2, _) => {
            headers.remove(HOST);
            // The one TE value HTTP/2 permits, and gRPC servers insist on it.
            if wants_trailers {
                headers.insert(TE, HeaderValue::from_static("trailers"));
            }
        }
    }

    // Append to X-Forwarded-For: the rightmost entry is then always the one ballast vouches for.
    // The other two hold a single value, so a client-supplied one is replaced.
    let mut chain = String::new();
    for value in headers.get_all(X_FORWARDED_FOR) {
        if let Ok(value) = value.to_str() {
            chain.push_str(value);
            chain.push_str(", ");
        }
    }
    // Writing to a String cannot fail.
    let _ = write!(chain, "{}", client.to_canonical());
    if let Ok(value) = HeaderValue::from_str(&chain) {
        headers.insert(X_FORWARDED_FOR, value);
    }
    headers.insert(X_FORWARDED_PROTO, HeaderValue::from_static("http"));
    match host {
        Some(host) => headers.insert(X_FORWARDED_HOST, host),
        None => headers.remove(X_FORWARDED_HOST),
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    const CLIENT: IpAddr = IpAddr::V4(std::net::Ipv4Addr::new(10, 0, 0, 9));

    fn map(pairs: &[(&'static str, &'static str)]) -> HeaderMap {
        pairs
            .iter()
            .map(|(k, v)| (HeaderName::from_static(k), HeaderValue::from_static(v)))
            .collect()
    }

    #[test]
    fn strips_standard_and_connection_named_headers() {
        let mut h = map(&[
            ("connection", "close, X-Secret"),
            ("x-secret", "1"),
            ("transfer-encoding", "chunked"),
            ("upgrade", "websocket"),
            ("accept", "*/*"),
        ]);
        strip_hop_by_hop(&mut h);
        assert_eq!(h, map(&[("accept", "*/*")]));
    }

    #[test]
    fn client_cannot_strip_forwarding_headers_via_connection() {
        let mut h = map(&[("host", "a"), ("connection", "x-forwarded-for, host")]);
        prepare_request(&mut h, None, CLIENT, Protocol::Http1);
        assert_eq!(h["x-forwarded-for"], "10.0.0.9");
    }

    #[test]
    fn forwarded_for_appends_and_the_rest_is_replaced() {
        let mut h = map(&[
            ("host", "shop.example"),
            ("x-forwarded-for", "1.1.1.1"),
            ("x-forwarded-proto", "https"),
            ("x-forwarded-host", "spoofed"),
        ]);
        prepare_request(&mut h, None, CLIENT, Protocol::Http1);
        assert_eq!(h["x-forwarded-for"], "1.1.1.1, 10.0.0.9");
        assert_eq!(h["x-forwarded-proto"], "http");
        assert_eq!(h["x-forwarded-host"], "shop.example");
        assert_eq!(h["host"], "shop.example");
    }

    #[test]
    fn http2_upstreams_get_no_host_but_keep_te_trailers() {
        let mut h = map(&[("te", "gzip, trailers")]);
        let authority = Authority::from_static("shop.example");
        prepare_request(&mut h, Some(&authority), CLIENT, Protocol::Http2);
        assert!(!h.contains_key(HOST));
        assert_eq!(h["te"], "trailers");
        assert_eq!(h["x-forwarded-host"], "shop.example");
    }
}
