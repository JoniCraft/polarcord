//! QUIC (UDP): шифрование, повторная доставка, BBR для каналов с потерями.
//! Пароль проверяется с привязкой к TLS-сеансу, поэтому по сети не передаётся
//! и подменный сервер не может переслать чужое подтверждение.
#![allow(deprecated)]
use anyhow::{anyhow, Result};
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{ring, verify_tls12_signature, verify_tls13_signature, CryptoProvider};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, SignatureScheme};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

// ring без постквантового обмена ключами: для этой задачи достаточно и собирается проще.
const ALPN: &[u8] = b"polarcord/5";

fn transport() -> Arc<quinn::TransportConfig> {
    let mut t = quinn::TransportConfig::default();
    t.max_idle_timeout(Some(Duration::from_secs(20).try_into().unwrap()));
    t.keep_alive_interval(Some(Duration::from_secs(2)));
    t.initial_rtt(Duration::from_millis(400));
    // Маленькие окна: в буферах не копится больше пары секунд трафика.
    t.stream_receive_window(131_072u32.into());
    t.send_window(131_072);
    t.max_concurrent_bidi_streams(1u32.into());
    t.max_concurrent_uni_streams(0u32.into());
    // Датаграммы несут голосовой чат: без повторов, а при заторе старый звук выбрасывается.
    t.datagram_receive_buffer_size(Some(65_536));
    t.datagram_send_buffer_size(32_768);
    t.congestion_controller_factory(Arc::new(quinn::congestion::BbrConfig::default()));
    Arc::new(t)
}

pub fn proof(conn: &quinn::Connection, password: &str, role: &str) -> Result<blake3::Hash> {
    let mut material = [0u8; 32];
    conn.export_keying_material(&mut material, b"polarcord-auth", b"").map_err(|_| anyhow!("TLS export"))?;
    let key = blake3::derive_key(&format!("polarcord 1 {role}"), password.as_bytes());
    Ok(blake3::keyed_hash(&key, &material))
}

pub fn server(addr: SocketAddr) -> Result<quinn::Endpoint> {
    let cert = rcgen::generate_simple_self_signed(vec!["polarcord".into()])?;
    let key = PrivateKeyDer::Pkcs8(cert.key_pair.serialize_der().into());
    let mut tls = rustls::ServerConfig::builder_with_provider(Arc::new(ring::default_provider()))
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_no_client_auth()
        .with_single_cert(vec![cert.cert.der().clone()], key)?;
    tls.alpn_protocols = vec![ALPN.to_vec()];
    let mut cfg = quinn::ServerConfig::with_crypto(Arc::new(QuicServerConfig::try_from(tls)?));
    cfg.transport_config(transport());
    Ok(quinn::Endpoint::server(cfg, addr)?)
}

pub async fn connect(server: &str, password_timeout: Duration) -> Result<(quinn::Endpoint, quinn::Connection)> {
    let addr = tokio::net::lookup_host(server).await?.next().ok_or_else(|| anyhow!("адрес не найден"))?;
    let provider = Arc::new(ring::default_provider());
    let mut tls = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AnyCert(provider)))
        .with_no_client_auth();
    tls.alpn_protocols = vec![ALPN.to_vec()];
    let mut cfg = quinn::ClientConfig::new(Arc::new(QuicClientConfig::try_from(tls)?));
    cfg.transport_config(transport());
    let local: SocketAddr = if addr.is_ipv4() { "0.0.0.0:0" } else { "[::]:0" }.parse()?;
    let endpoint = quinn::Endpoint::client(local)?;
    let conn = tokio::time::timeout(password_timeout, endpoint.connect_with(cfg, addr, "polarcord")?)
        .await
        .map_err(|_| anyhow!("сервер не отвечает (проверьте адрес и открыт ли UDP-порт)"))??;
    Ok((endpoint, conn))
}

/// Сертификат самоподписанный; подлинность сервера доказывается паролем (см. `proof`).
#[derive(Debug)]
struct AnyCert(Arc<CryptoProvider>);

impl ServerCertVerifier for AnyCert {
    fn verify_server_cert(&self, _: &CertificateDer<'_>, _: &[CertificateDer<'_>], _: &ServerName<'_>, _: &[u8], _: UnixTime)
        -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(&self, m: &[u8], c: &CertificateDer<'_>, d: &DigitallySignedStruct)
        -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(m, c, d, &self.0.signature_verification_algorithms)
    }
    fn verify_tls13_signature(&self, m: &[u8], c: &CertificateDer<'_>, d: &DigitallySignedStruct)
        -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(m, c, d, &self.0.signature_verification_algorithms)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}
