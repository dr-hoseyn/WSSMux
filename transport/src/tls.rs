//! TLS for a verified HTTP/1.1 endpoint. No permissive verifier or downgrade path.
mod pin;
use super::{Rx, Scope, Secure, Tcp, Tx, split_secure};
use rustls::{
    ClientConfig, RootCertStore, ServerConfig, SupportedProtocolVersion,
    pki_types::{CertificateDer, PrivateKeyDer, ServerName},
    version,
};
use std::{io, sync::Arc};
use tokio_rustls::{TlsAcceptor, TlsConnector, TlsStream};

pub const OUTPUT_LIMIT: usize = 32 * 1024;
// This profile targets the Go reference's classical suites on GNU Windows and
// Linux musl. Do not select it for routes requiring a hybrid post-quantum group.
#[allow(deprecated, reason = "explicit classical-only compatibility profile")]
fn default_provider() -> rustls::crypto::CryptoProvider {
    rustls::crypto::ring::default_provider()
}
// Preserve the full suite list. On x86-64 without AES instructions,
// let the client offer the existing TLS 1.3 ChaCha20 suite first.
fn client_provider() -> rustls::crypto::CryptoProvider {
    let provider = default_provider();
    #[cfg(target_arch = "x86_64")]
    if !std::is_x86_feature_detected!("aes") {
        return prefer_chacha(provider);
    }
    provider
}

#[cfg(any(test, target_arch = "x86_64"))]
fn prefer_chacha(mut provider: rustls::crypto::CryptoProvider) -> rustls::crypto::CryptoProvider {
    let suites = &mut provider.cipher_suites;
    if let Some(i) = suites
        .iter()
        .position(|s| s.suite() == rustls::CipherSuite::TLS13_CHACHA20_POLY1305_SHA256)
    {
        suites[..=i].rotate_right(1);
    }
    provider
}

const LABEL: &[u8] = b"EXPORTER-backpack-wss-binding-v1";
#[derive(Clone, Copy)]
pub enum Versions {
    Both,
    V12,
    V13,
}
impl Versions {
    fn enabled(self) -> &'static [&'static SupportedProtocolVersion] {
        static V12: &[&SupportedProtocolVersion] = &[&version::TLS12];
        static V13: &[&SupportedProtocolVersion] = &[&version::TLS13];
        match self {
            Self::Both => rustls::ALL_VERSIONS,
            Self::V12 => V12,
            Self::V13 => V13,
        }
    }
}

#[derive(Clone)]
pub struct Client(TlsConnector);
impl Client {
    /// Trust only the caller's validated trust store. Never infer trust from the leaf.
    pub fn new(
        roots: RootCertStore,
        versions: Versions,
        resume: bool,
    ) -> Result<Self, rustls::Error> {
        if roots.is_empty() {
            return Err(rustls::Error::General("no trust anchors".into()));
        }
        let mut cfg = ClientConfig::builder_with_provider(Arc::new(client_provider()))
            .with_protocol_versions(versions.enabled())?
            .with_root_certificates(roots)
            .with_no_client_auth();
        cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
        cfg.resumption = if resume {
            rustls::client::Resumption::in_memory_sessions(32)
        } else {
            rustls::client::Resumption::disabled()
        };
        Ok(Self(TlsConnector::from(Arc::new(cfg))))
    }
    pub async fn connect(
        &self,
        socket: Tcp,
        name: ServerName<'static>,
        ctx: &mut Scope,
    ) -> io::Result<Tls> {
        let io = ctx
            .run(
                self.0
                    .connect_with(name, socket.0.into(), |c| {
                        c.set_buffer_limit(Some(OUTPUT_LIMIT))
                    }),
            )
            .await?;
        Ok(Tls(io.into()))
    }
}

#[derive(Clone)]
pub struct Server(TlsAcceptor);
impl Server {
    /// Construct a replacement completely before swapping the listener's active profile.
    pub fn new(
        chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
        versions: Versions,
        resume: bool,
    ) -> Result<Self, rustls::Error> {
        let mut cfg = ServerConfig::builder_with_provider(Arc::new(default_provider()))
            .with_protocol_versions(versions.enabled())?
            .with_no_client_auth()
            .with_single_cert(chain, key)?;
        cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
        if resume {
            cfg.session_storage = rustls::server::ServerSessionMemoryCache::new(64);
            cfg.send_tls13_tickets = 1;
        } else {
            cfg.session_storage = Arc::new(rustls::server::NoServerSessionStorage {});
            cfg.send_tls13_tickets = 0;
        }
        Ok(Self(TlsAcceptor::from(Arc::new(cfg))))
    }
    pub async fn accept(&self, socket: Tcp, ctx: &mut Scope) -> io::Result<Tls> {
        let io = ctx
            .run(
                self.0
                    .accept_with(socket.0.into(), |c| {
                        c.set_buffer_limit(Some(OUTPUT_LIMIT))
                    }),
            )
            .await?;
        Ok(Tls(io.into()))
    }
}

pub struct Tls(Secure);
impl Tls {
    pub fn state(&self) -> &rustls::CommonState {
        self.0.get_ref().1
    }
    pub fn received_sni(&self) -> Option<&str> {
        match &self.0 {
            TlsStream::Server(s) => s.get_ref().1.server_name(),
            _ => None,
        }
    }
    /// The Go binding requires None. An empty present context differs in TLS 1.2.
    /// Keying material must never be logged.
    pub fn export(&self, context: Option<&[u8]>) -> Result<[u8; 32], rustls::Error> {
        match &self.0 {
            TlsStream::Server(s) => s
                .get_ref()
                .1
                .export_keying_material([0; 32], LABEL, context),
            TlsStream::Client(c) => c
                .get_ref()
                .1
                .export_keying_material([0; 32], LABEL, context),
        }
    }
    pub fn split(mut self) -> (Rx, Tx) {
        // Keep handshake buffering at OUTPUT_LIMIT. After the handshake,
        // allow several records per application write, with a fixed cap.
        const DATA_LIMIT: usize = 64 * 1024;
        match &mut self.0 {
            TlsStream::Server(s) => s.get_mut().1.set_buffer_limit(Some(DATA_LIMIT)),
            TlsStream::Client(c) => c.get_mut().1.set_buffer_limit(Some(DATA_LIMIT)),
        }
        split_secure(self.0)
    }
}

#[cfg(test)]
mod preference_tests {
    use super::*;
    use rustls::CipherSuite;

    fn ids(provider: rustls::crypto::CryptoProvider) -> Vec<CipherSuite> {
        provider.cipher_suites.iter().map(|s| s.suite()).collect()
    }

    #[test]
    fn client_keeps_every_alternative_in_order() {
        let first = CipherSuite::TLS13_CHACHA20_POLY1305_SHA256;
        let original = ids(default_provider());
        let mut ordered = original.clone();
        let index = ordered.iter().position(|&s| s == first).unwrap();
        ordered.remove(index);
        ordered.insert(0, first);
        assert_eq!(ids(prefer_chacha(default_provider())), ordered);
        let mut absent = default_provider();
        absent.cipher_suites.retain(|s| s.suite() != first);
        assert_eq!(ids(prefer_chacha(absent)), ordered[1..]);
        #[cfg(target_arch = "x86_64")]
        if std::is_x86_feature_detected!("aes") {
            assert_eq!(ids(client_provider()), original);
        } else {
            assert_eq!(ids(client_provider()), ordered);
        }
    }
}
