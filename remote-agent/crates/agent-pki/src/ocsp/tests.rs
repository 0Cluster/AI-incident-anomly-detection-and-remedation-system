//! Local OCSP responder fixture using the crate's DER helpers and CA key.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use rcgen::{CertificateParams, KeyPair, SigningKey};
use time::OffsetDateTime;
use x509_parser::prelude::X509Certificate;

use super::*;
use crate::{CertificateAuthority, CertificateUse, IssuedCertificate};

const THIS_UPDATE: &str = "20260101000000Z";
const NEXT_UPDATE: &str = "20260101010000Z";
const NOW_MS: u64 = 1_767_225_600_000; // 2026-01-01T00:00:00Z

#[derive(Clone)]
struct Stub {
    inner: Arc<StubInner>,
}

struct StubInner {
    response: Vec<u8>,
    requests: Mutex<Vec<Vec<u8>>>,
    fail: AtomicBool,
}

impl OcspTransport for Stub {
    fn post(&self, url: &str, body: &[u8]) -> Result<Vec<u8>, OcspError> {
        assert_eq!(url, "http://127.0.0.1/ocsp");
        self.inner.requests.lock().unwrap().push(body.to_vec());
        if self.inner.fail.load(Ordering::SeqCst) {
            return Err(OcspError::Transport("responder offline".to_owned()));
        }
        Ok(self.inner.response.clone())
    }
}

fn test_authority() -> CertificateAuthority {
    CertificateAuthority::generate("ocsp-test-ca").expect("ca")
}

fn leaf(authority: &mut CertificateAuthority) -> IssuedCertificate {
    authority
        .issue(
            "tenant-a",
            "host-1",
            "agent-1",
            "agent-1",
            CertificateUse::Client,
            30 * 24 * 60 * 60 * 1_000,
            NOW_MS,
        )
        .expect("leaf")
}

fn issuer_spki(authority: &CertificateAuthority) -> Vec<u8> {
    let der = pem::parse(authority.ca_certificate_pem())
        .expect("ca der")
        .into_contents();
    let (_, cert) = X509Certificate::from_der(&der).expect("issuer");
    cert.public_key().raw.to_vec()
}

fn request_cert_id(request: &[u8]) -> Vec<u8> {
    let (_, outer, _) = tlv(request).expect("outer");
    let (_, tbs, _) = tlv(outer).expect("tbs");
    let (_, request_list, _) = tlv(tbs).expect("list");
    let (_, single, _) = tlv(request_list).expect("single");
    let (tag, cert_id, _) = tlv(single).expect("cert id");
    assert_eq!(tag, 0x30);
    der(0x30, cert_id)
}

fn response(
    authority: &CertificateAuthority,
    certificate_pem: &str,
    status: u8,
    tamper: bool,
) -> Vec<u8> {
    let ca_der = pem::parse(authority.ca_certificate_pem())
        .expect("ca der")
        .into_contents();
    let (_, issuer) = X509Certificate::from_der(&ca_der).expect("issuer");
    let leaf_der = pem::parse(certificate_pem)
        .expect("leaf der")
        .into_contents();
    let (_, leaf) = X509Certificate::from_der(&leaf_der).expect("leaf");
    let request = OcspRequest::new(leaf.raw_serial(), &issuer).expect("cert id");
    let cert_id = request.encode();
    let (_, outer, _) = tlv(&cert_id).expect("outer");
    let (_, tbs, _) = tlv(outer).expect("tbs");
    let (_, list, _) = tlv(tbs).expect("list");
    let (_, single, _) = tlv(list).expect("single");
    let (tag, id_content, _) = tlv(single).expect("id");
    assert_eq!(tag, 0x30);
    let id = der(0x30, id_content);

    let cert_status = match status {
        0 => der(0x80, &[]),
        1 => der(0xa1, THIS_UPDATE.as_bytes()),
        2 => der(0x82, &[]),
        other => panic!("unexpected status {other}"),
    };
    let this_update = der(0x18, THIS_UPDATE.as_bytes());
    let next_update = der(0xa0, &der(0x18, NEXT_UPDATE.as_bytes()));
    let single_response = seq(&[id, cert_status, this_update, next_update]);
    let tbs = seq(&[seq(&[single_response])]);
    let key = KeyPair::from_pem(authority.ca_private_key_pem().expect("ca key")).expect("key");
    let mut signature = key.sign(&tbs).expect("sign");
    if tamper {
        signature[0] ^= 0xff;
    }
    let algorithm = seq(&[der(0x06, OID_ECDSA_SHA256), der(0x05, &[])]);
    let mut bits = vec![0u8];
    bits.extend_from_slice(&signature);
    let basic = seq(&[tbs, algorithm, der(0x03, &bits)]);
    seq(&[
        der(0x0a, &[0]),
        der(
            0xa0,
            &seq(&[der(0x06, OID_BASIC_RESPONSE), der(0x04, &basic)]),
        ),
    ])
}

fn client(response: Vec<u8>) -> OcspClient<Stub> {
    OcspClient::new(Stub {
        inner: Arc::new(StubInner {
            response,
            requests: Mutex::new(Vec::new()),
            fail: AtomicBool::new(false),
        }),
    })
}

#[test]
fn good_revoked_and_unknown_responses_are_parsed_and_verified() {
    let mut authority = test_authority();
    let leaf = leaf(&mut authority);
    for (code, expected) in [
        (0u8, OcspStatus::Good),
        (1, OcspStatus::Revoked),
        (2, OcspStatus::Unknown),
    ] {
        let body = response(&authority, leaf.certificate_pem(), code, false);
        let client = client(body);
        let result = client
            .check(
                "http://127.0.0.1/ocsp",
                leaf.certificate_pem(),
                authority.ca_certificate_pem(),
                NOW_MS + 1_000,
            )
            .expect("ocsp");
        assert_eq!(result.status, expected);
        assert_eq!(result.this_update_unix_ms, 1_767_225_600_000);
        assert_eq!(result.next_update_unix_ms, 1_767_229_200_000);
        // The request binds this exact issuer and serial.
        let requests = client.transport.inner.requests.lock().unwrap();
        let id = request_cert_id(&requests[0]);
        let expected_id = {
            let der_cert = pem::parse(authority.ca_certificate_pem())
                .unwrap()
                .into_contents();
            let (_, issuer) = X509Certificate::from_der(&der_cert).unwrap();
            let der_leaf = pem::parse(leaf.certificate_pem()).unwrap().into_contents();
            let (_, cert) = X509Certificate::from_der(&der_leaf).unwrap();
            request_cert_id(
                &OcspRequest::new(cert.raw_serial(), &issuer)
                    .unwrap()
                    .encode(),
            )
        };
        assert_eq!(id, expected_id);
        assert!(!issuer_spki(&authority).is_empty());
    }
}

#[test]
fn tampered_wrong_issuer_stale_and_malformed_responses_fail_closed() {
    let mut authority = test_authority();
    let leaf = leaf(&mut authority);
    let other = test_authority();

    let tampered = client(response(&authority, leaf.certificate_pem(), 0, true));
    assert_eq!(
        tampered
            .check(
                "http://127.0.0.1/ocsp",
                leaf.certificate_pem(),
                authority.ca_certificate_pem(),
                NOW_MS + 1_000,
            )
            .unwrap_err()
            .code(),
        "ocsp_signature_invalid"
    );

    let wrong_issuer = client(response(&other, leaf.certificate_pem(), 0, false));
    assert_eq!(
        wrong_issuer
            .check(
                "http://127.0.0.1/ocsp",
                leaf.certificate_pem(),
                authority.ca_certificate_pem(),
                NOW_MS + 1_000,
            )
            .unwrap_err()
            .code(),
        "ocsp_signature_invalid"
    );

    let good = client(response(&authority, leaf.certificate_pem(), 0, false));
    assert_eq!(
        good.check(
            "http://127.0.0.1/ocsp",
            leaf.certificate_pem(),
            authority.ca_certificate_pem(),
            NOW_MS + 3_600_000,
        )
        .unwrap_err()
        .code(),
        "ocsp_stale"
    );
    assert_eq!(
        good.check(
            "http://127.0.0.1/ocsp",
            leaf.certificate_pem(),
            authority.ca_certificate_pem(),
            NOW_MS - 1,
        )
        .unwrap_err()
        .code(),
        "ocsp_stale"
    );

    for malformed in [
        Vec::new(),
        vec![0x30, 0x00],
        vec![0x30, 0x03, 0x0a, 0x01, 0x06], // responseStatus 6
        vec![0xff; 64],
    ] {
        let client = client(malformed);
        assert!(
            client
                .check(
                    "http://127.0.0.1/ocsp",
                    leaf.certificate_pem(),
                    authority.ca_certificate_pem(),
                    NOW_MS + 1_000,
                )
                .is_err()
        );
    }
}

#[test]
fn fetcher_and_configuration_are_bounded() {
    assert!(HttpOcspFetcher::new("ftp://x").is_err());
    assert!(HttpOcspFetcher::new(format!("http://x/{}", "a".repeat(MAX_URL_CHARS))).is_err());
    assert!(HttpOcspFetcher::new("http://127.0.0.1/ocsp").is_ok());

    let authority = test_authority();
    let client = client(vec![0u8; MAX_OCSP_RESPONSE_BYTES + 1]);
    assert!(
        client
            .check(
                "http://127.0.0.1/ocsp",
                authority.ca_certificate_pem(),
                authority.ca_certificate_pem(),
                NOW_MS,
            )
            .is_err()
    );

    // A self-signed CA still produces a valid CertID (used only to exercise
    // the request encoder here).
    let der = pem::parse(authority.ca_certificate_pem())
        .unwrap()
        .into_contents();
    let (_, issuer) = X509Certificate::from_der(&der).unwrap();
    let request = OcspRequest::new(&[1, 2, 3], &issuer).unwrap();
    assert_eq!(request.serial, vec![1, 2, 3]);
    assert_eq!(request.name_hash.len(), 32);
    assert_eq!(request.key_hash.len(), 32);
    assert!(!request.encode().is_empty());

    let _ = NOW_MS;
    let _ = OffsetDateTime::from_unix_timestamp(NOW_MS as i64 / 1_000);
    let _ = CertificateParams::new(Vec::<String>::new());
}

#[test]
fn the_cache_applies_staleness_policy_without_blocking_on_failure() {
    let mut authority = test_authority();
    let leaf = leaf(&mut authority);
    let stub = Stub {
        inner: Arc::new(StubInner {
            response: response(&authority, leaf.certificate_pem(), 0, false),
            requests: Mutex::new(Vec::new()),
            fail: AtomicBool::new(false),
        }),
    };
    let client = OcspClient::new(stub);
    let mut lenient = OcspCache::new(
        client.clone(),
        "http://127.0.0.1/ocsp",
        leaf.certificate_pem(),
        authority.ca_certificate_pem(),
        24 * 60 * 60 * 1_000,
        crate::RevocationEnforcement::BestEffort,
    )
    .expect("cache");
    assert_eq!(
        lenient.check(NOW_MS + 1_000).expect("first"),
        OcspStatus::Good
    );
    assert_eq!(
        lenient.check(NOW_MS + 2_000).expect("cached"),
        OcspStatus::Good
    );
    assert_eq!(
        lenient
            .client
            .transport
            .inner
            .requests
            .lock()
            .unwrap()
            .len(),
        1
    );

    lenient
        .client
        .transport
        .inner
        .fail
        .store(true, Ordering::SeqCst);
    // Minimum refresh interval prevents another fetch and the cached status
    // remains usable under best-effort.
    assert_eq!(
        lenient.check(NOW_MS + 3_000).expect("stale"),
        OcspStatus::Good
    );
    assert_eq!(
        lenient
            .client
            .transport
            .inner
            .requests
            .lock()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        lenient.check_cached(NOW_MS + 3_000).expect("handshake"),
        OcspStatus::Good
    );

    let mut strict = OcspCache::new(
        client,
        "http://127.0.0.1/ocsp",
        leaf.certificate_pem(),
        authority.ca_certificate_pem(),
        0,
        crate::RevocationEnforcement::FailClosed,
    )
    .expect("strict");
    assert!(strict.check(NOW_MS + 2_000).is_err());
    assert!(strict.check_cached(NOW_MS + 2_000).is_err());
}
