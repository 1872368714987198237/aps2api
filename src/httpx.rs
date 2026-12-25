//! Outbound HTTP clients (spec §4 httpx / §1.4).
//!
//! Invariants:
//! - the express channel uses plain `reqwest` (official endpoint, no
//!   masquerade) with an explicit preconfigured rustls TLS config
//!   (`express_tls`, bundled Mozilla roots): reqwest 0.13's default
//!   rustls-platform-verifier needs a JNI app context on Android and panics
//!   in a bare Termux process;
//! - both clients attach the configured socks5 proxy (authenticated URLs
//!   with embedded user:pass supported); with no `socks5` field they connect
//!   directly. Environment-variable proxy detection is explicitly disabled so
//!   outbound behavior is decided by config.yaml alone;
//! - connection timeout 30s; NO total timeout (streaming red line, §5.4).

use std::sync::Arc;
use std::time::Duration;

use crate::config::Config;

/// Force PROXY-SIDE DNS resolution for every configured proxy: `socks5://`
/// is normalized to `socks5h://` semantics (credentials and case preserved).
///
/// Verified on the dev machine (2026-08-30): with a local chaining entry,
/// local resolution fails the connect entirely (the device's own resolver
/// path is involved, which also means DNS queries leak to the local
/// network's resolver), while proxy-side resolution works. Proxy-side
/// resolution is also strictly better for a fixed-exit disguise: the
/// device's DNS never participates in upstream routing (spec §1.4).
pub fn proxied_url(url: &str) -> String {
    // "socks5://" is 9 chars; "socks5h://" is 10.
    if url.len() >= 9 {
        let (scheme, rest) = url.split_at(9);
        if scheme.eq_ignore_ascii_case("socks5://") {
            return format!("socks5h://{rest}");
        }
    }
    url.to_string()
}

pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// Explicit rustls TLS config for both reqwest clients (express + remote
/// image fetching, spec §6.1 note).
///
/// reqwest 0.13's `rustls` feature installs rustls-platform-verifier whenever
/// no root certificates are supplied; on Android that verifier requires a JNI
/// app context and PANICS in a bare Termux process ("Expect
/// rustls-platform-verifier to be initialized" — 2026-08-30 real-device
/// smoke, invisible to CI). Handing reqwest a preconfigured ClientConfig
/// switches every platform to rustls' own WebPkiServerVerifier over the
/// bundled Mozilla roots: no OS cert store, no JNI, identical verification
/// on Windows / Linux / Termux.
fn express_tls() -> Result<rustls::ClientConfig, String> {
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut tls = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(rustls::ALL_VERSIONS)
        .map_err(|e| format!("rustls protocol versions: {e}"))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    // Preconfigured configs bypass reqwest's ALPN wiring; mirror its default
    // (h2 + http/1.1) here.
    tls.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(tls)
}

fn client_builder(cfg: &Config) -> Result<reqwest::ClientBuilder, String> {
    let mut builder = base_client_builder()?;
    if let Some(url) = &cfg.socks5 {
        let resolved = proxied_url(url);
        let p = reqwest::Proxy::all(&resolved)
            .map_err(|e| format!("invalid socks5 url {url:?}: {e}"))?;
        builder = builder.proxy(p);
    }
    Ok(builder)
}

/// The shared client skeleton: explicit rustls config, 30s connect
/// timeout, env proxies ignored. The express/image clients add the
/// configured socks5 on top; pool nodes add their local HTTP proxy instead.
pub(crate) fn base_client_builder() -> Result<reqwest::ClientBuilder, String> {
    Ok(reqwest::Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        // Never touch HTTP(S)_PROXY env vars: config.yaml is the single
        // source of truth for outbound routing (spec §1.4).
        .no_proxy()
        // Takes the bare ClientConfig: the builder wraps it in its own
        // Option before downcasting (passing Some() breaks the downcast and
        // the build fails with "Unknown TLS backend").
        .tls_backend_preconfigured(express_tls()?))
}

/// Client that accepts ANY server certificate. Only for subscription
/// sources marked `skip_cert_verify` (hosts with expired / self-signed
/// certificates). reqwest's own `tls_danger_accept_invalid_certs` is ignored
/// next to a preconfigured TLS config (verified in reqwest 0.13.4's
/// `client.rs`: `TlsBackend::BuiltRustls` is passed through as-is), so the
/// verifier is swapped here.
pub(crate) fn insecure_client_builder() -> Result<reqwest::ClientBuilder, String> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(rustls::ALL_VERSIONS)
        .map_err(|e| format!("rustls protocol versions: {e}"))?;
    let mut tls = builder
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(NoVerifier))
        .with_no_client_auth();
    tls.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(reqwest::Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .no_proxy()
        .tls_backend_preconfigured(tls))
}

/// Connect timeout for pool nodes: the local listener answers at once, the
/// node behind it may hang on its own dial — a dead node must not eat the
/// whole first-response budget before the retry moves on.
pub const NODE_CONNECT_TIMEOUT: Duration = Duration::from_secs(20);

/// Client whose every request leaves through the pool node listening on
/// `127.0.0.1:port` (mihomo mixed inbound pinned to that node).
pub fn node_client(port: u16) -> Result<reqwest::Client, String> {
    let proxy = reqwest::Proxy::all(format!("http://127.0.0.1:{port}"))
        .map_err(|e| format!("invalid node proxy url: {e}"))?;
    base_client_builder()?
        .proxy(proxy)
        .connect_timeout(NODE_CONNECT_TIMEOUT)
        // Same reason as the direct client: image hops are rechecked one
        // by one, so no automatic redirects on any route.
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|e| format!("failed to build node client: {e}"))
}

/// Certificate verifier that accepts everything (see `insecure_client_builder`).
/// Signature checks are skipped as well: the handshake still completes
/// because rustls only needs the verifier's assertion, not a real check.
#[derive(Debug)]
struct NoVerifier;

impl rustls::client::danger::ServerCertVerifier for NoVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::pki_types::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::pki_types::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        use rustls::SignatureScheme as S;
        vec![
            S::RSA_PKCS1_SHA256,
            S::ECDSA_NISTP256_SHA256,
            S::RSA_PKCS1_SHA384,
            S::ECDSA_NISTP384_SHA384,
            S::RSA_PKCS1_SHA512,
            S::ECDSA_NISTP521_SHA512,
            S::RSA_PSS_SHA256,
            S::RSA_PSS_SHA384,
            S::RSA_PSS_SHA512,
            S::ED25519,
        ]
    }
}

/// The non-pool route: configured socks5 or direct. Shared by the express
/// channel (Vertex never redirects) and remote image fetching, where
/// redirects must be followed MANUALLY so every hop gets an SSRF recheck
/// (spec §9.3) — hence redirects are off here.
pub fn build_direct_client(cfg: &Config) -> Result<reqwest::Client, String> {
    client_builder(cfg)?
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|e| format!("failed to build the direct client: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{ExpressConfig, RetryConfig};

    fn cfg_with_socks(url: Option<&str>) -> Config {
        Config {
            api_key: "k".into(),
            port: 8080,
            socks5: url.map(str::to_string),
            express: ExpressConfig::default(),
            thinking_level: String::new(),
            retry: RetryConfig::default(),
        }
    }

    #[test]
    fn authenticated_socks5_url_is_accepted_by_both_clients() {
        let cfg = cfg_with_socks(Some("socks5://user:pass@10.0.0.1:1080"));
        assert!(build_direct_client(&cfg).is_ok());
    }

    #[test]
    fn socks5h_form_is_accepted() {
        let cfg = cfg_with_socks(Some("socks5h://127.0.0.1:7890"));
        assert!(build_direct_client(&cfg).is_ok());
    }

    #[test]
    fn direct_clients_build_without_proxy() {
        let cfg = cfg_with_socks(None);
        assert!(build_direct_client(&cfg).is_ok());
    }

    #[test]
    fn node_and_insecure_clients_build() {
        assert!(node_client(32100).is_ok());
        assert!(node_client(0).is_ok());
        assert!(insecure_client_builder().is_ok());
        assert!(base_client_builder().unwrap().build().is_ok());
    }

    #[test]
    fn socks5_urls_normalize_to_proxy_side_resolution() {
        assert_eq!(
            proxied_url("socks5://127.0.0.1:7890"),
            "socks5h://127.0.0.1:7890"
        );
        // Credentials and their case must survive untouched.
        assert_eq!(
            proxied_url("socks5://User:Pw@10.0.0.1:1080"),
            "socks5h://User:Pw@10.0.0.1:1080"
        );
        // Uppercase scheme accepted; socks5h stays as-is.
        assert_eq!(proxied_url("SOCKS5://h:1"), "socks5h://h:1");
        assert_eq!(proxied_url("socks5h://h:1"), "socks5h://h:1");
    }
}
