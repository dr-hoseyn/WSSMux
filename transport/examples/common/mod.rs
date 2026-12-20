use rustls::{
    RootCertStore,
    pki_types::{CertificateDer, PrivatePkcs8KeyDer},
};
use std::{io, time::Duration};
use wssmux_transport::{tls::*, *};
pub fn profile(root: &[u8], versions: Versions, resume: bool) -> Client {
    let mut store = RootCertStore::empty();
    store.add(CertificateDer::from(root.to_vec())).unwrap();
    Client::new(store, versions, resume).unwrap()
}
pub fn server(
    cert: &[u8],
    key: &[u8],
    versions: Versions,
    resume: bool,
) -> Result<Server, rustls::Error> {
    Server::new(
        vec![CertificateDer::from(cert.to_vec())],
        PrivatePkcs8KeyDer::from(key.to_vec()).into(),
        versions,
        resume,
    )
}
pub fn scope(g: &Supervisor, ms: u64) -> Scope {
    Scope::new(
        g.token(),
        Deadline::after(Duration::from_millis(ms)).unwrap(),
    )
}
pub async fn send(w: &mut Tx, mut data: &[u8], s: &mut Scope) -> io::Result<()> {
    while !data.is_empty() {
        let n = w.write(data, s).await?;
        data = &data[n..]
    }
    w.flush(s).await
}
pub async fn exact(r: &mut Rx, mut data: &mut [u8], s: &mut Scope) -> io::Result<()> {
    while !data.is_empty() {
        let n = r.read(data, s).await?;
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        data = &mut data[n..]
    }
    Ok(())
}
pub const ROOT: &[u8] = include_bytes!("../../../fixtures/pki/root.der");
pub const CERT: &[u8] = include_bytes!("../../../fixtures/pki/valid.der");
pub const KEY: &[u8] = include_bytes!("../../../fixtures/pki/valid-key.der");
