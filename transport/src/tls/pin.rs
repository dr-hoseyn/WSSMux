//! A generation-scoped pin supplied by the supervisor after an authenticated
//! WSSMux probe. The client must still verify the TLS handshake signature.
use super::*;
use rustls::{
    DigitallySignedStruct, Error, SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    crypto::{WebPkiSupportedAlgorithms, verify_tls12_signature, verify_tls13_signature},
    pki_types::UnixTime,
};

#[derive(Debug)]
struct Pin {
    leaf: Vec<u8>,
    algorithms: WebPkiSupportedAlgorithms,
}
impl ServerCertVerifier for Pin {
    fn verify_server_cert(
        &self,
        leaf: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        if leaf.as_ref() != self.leaf {
            return Err(Error::General("WSSMux peer certificate changed".into()));
        }
        Ok(ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        msg: &[u8],
        cert: &CertificateDer<'_>,
        sig: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls12_signature(msg, cert, sig, &self.algorithms)
    }
    fn verify_tls13_signature(
        &self,
        msg: &[u8],
        cert: &CertificateDer<'_>,
        sig: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls13_signature(msg, cert, sig, &self.algorithms)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}

impl Client {
    /// Only for a supervisor-authenticated leaf. No session or pin survives a new generation.
    pub fn from_authenticated_probe(leaf: Vec<u8>) -> Result<Self, Error> {
        if leaf.is_empty() {
            return Err(Error::General("missing authenticated leaf".into()));
        }
        let provider = client_provider();
        let pin = Pin {
            leaf,
            algorithms: provider.signature_verification_algorithms,
        };
        let mut cfg = ClientConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(Versions::Both.enabled())?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(pin))
            .with_no_client_auth();
        cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
        cfg.resumption = rustls::client::Resumption::disabled();
        Ok(Self(TlsConnector::from(Arc::new(cfg))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_empty_or_different_pin() {
        assert!(Client::from_authenticated_probe(vec![]).is_err());
        let pin = Pin {
            leaf: vec![1],
            algorithms: client_provider().signature_verification_algorithms,
        };
        let name = ServerName::try_from("test.local").unwrap();
        assert!(
            pin.verify_server_cert(
                &CertificateDer::from(vec![2]),
                &[],
                &name,
                &[],
                UnixTime::now()
            )
            .is_err()
        );
    }
}
