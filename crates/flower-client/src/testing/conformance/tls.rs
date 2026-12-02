//! Each call issues a short-lived localhost certificate under its own test CA.
//! Use a second call for a server the first CA does not authenticate.
use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose,
};
use std::time::{Duration, SystemTime};

/// Create a temporary directory with a CA certificate, localhost leaf and
/// private key (respectively `ca.crt`, `node.crt`, and `node.key`).
pub fn localhost() -> Result<tempfile::TempDir, Box<dyn std::error::Error + Send + Sync>> {
    let dir = tempfile::tempdir()?;
    let now = SystemTime::now();
    let day = Duration::from_secs(86_400);
    let mut ca = CertificateParams::default();
    ca.distinguished_name
        .push(DnType::CommonName, "Flower test CA");
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    ca.not_before = (now - day).into();
    ca.not_after = (now + day).into();
    let ca_key = KeyPair::generate()?;
    let root = ca.self_signed(&ca_key)?;

    let mut server = CertificateParams::new(vec!["localhost".into(), "127.0.0.1".into()])?;
    server
        .distinguished_name
        .push(DnType::CommonName, "localhost");
    server.not_before = ca.not_before;
    server.not_after = ca.not_after;
    server.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    server.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    server.use_authority_key_identifier_extension = true;
    let key = KeyPair::generate()?;
    let leaf = server.signed_by(&key, &Issuer::new(ca, ca_key))?;
    for (name, pem) in [
        ("ca.crt", root.pem()),
        ("node.crt", leaf.pem()),
        ("node.key", key.serialize_pem()),
    ] {
        std::fs::write(dir.path().join(name), pem)?;
    }
    Ok(dir)
}
