//! Offline EST tests with an in-process transport and a real PKCS#7 fixture.

use std::collections::BTreeMap;

use super::*;
use agent_pki::CertificateAuthority;

/// Minimal DER encoder for the fixture.
fn der(tag: u8, content: &[u8]) -> Vec<u8> {
    let mut output = vec![tag];
    let length = content.len();
    if length < 0x80 {
        output.push(length as u8);
    } else if length <= 0xff {
        output.extend_from_slice(&[0x81, length as u8]);
    } else {
        output.extend_from_slice(&[0x82, (length >> 8) as u8, length as u8]);
    }
    output.extend_from_slice(content);
    output
}

fn sequence(parts: &[Vec<u8>]) -> Vec<u8> {
    der(0x30, &parts.concat())
}

fn oid_signed_data() -> Vec<u8> {
    der(0x06, OID_SIGNED_DATA)
}

fn oid_data() -> Vec<u8> {
    der(
        0x06,
        &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x07, 0x01],
    )
}

/// Build a structurally valid certs-only PKCS#7 ContentInfo.
fn pkcs7(certificates: &[Vec<u8>]) -> Vec<u8> {
    let signed_data = sequence(&[
        der(0x02, &[0x03]),                // version
        der(0x31, &[]),                    // digestAlgorithms
        sequence(&[oid_data()]),           // encapContentInfo
        der(0xa0, &certificates.concat()), // certificates [0] IMPLICIT
        der(0x31, &[]),                    // signerInfos
    ]);
    sequence(&[oid_signed_data(), der(0xa0, &signed_data)])
}

fn certificate_der(authority: &CertificateAuthority) -> Vec<u8> {
    ::pem::parse(authority.ca_certificate_pem())
        .expect("ca pem")
        .into_contents()
}

struct Stub {
    response: EstResponse,
    requests: std::sync::Mutex<Vec<(String, String, Vec<u8>)>>,
}

impl Stub {
    fn serving(body: Vec<u8>, content_type: &str, status: u16) -> Self {
        let mut headers = BTreeMap::new();
        headers.insert("content-type".to_owned(), content_type.to_owned());
        Self {
            response: EstResponse {
                status,
                headers,
                body,
            },
            requests: std::sync::Mutex::new(Vec::new()),
        }
    }
}

impl EstTransport for Stub {
    fn request(
        &self,
        method: &str,
        url: &str,
        _headers: &[(&str, String)],
        body: &[u8],
    ) -> Result<EstResponse, EstError> {
        self.requests
            .lock()
            .unwrap()
            .push((method.to_owned(), url.to_owned(), body.to_vec()));
        Ok(self.response.clone())
    }
}

fn csr() -> Vec<u8> {
    let key = rcgen::KeyPair::generate().expect("key");
    let params =
        rcgen::CertificateParams::new(vec!["agent.example.test".to_owned()]).expect("params");
    params.serialize_request(&key).expect("csr").der().to_vec()
}

#[test]
fn cacerts_and_enroll_extract_certificates() {
    let authority = CertificateAuthority::generate("est-test-ca").expect("ca");
    let ca_der = certificate_der(&authority);
    let document = pkcs7(std::slice::from_ref(&ca_der));
    let stub = Stub::serving(document.clone(), "application/pkcs7-mime", 200);
    let client = EstClient::new(stub);
    let certificates = client
        .ca_certificates("https://est.example.test/.well-known/est/cacerts")
        .expect("cacerts");
    assert_eq!(certificates, vec![ca_der]);

    let request = csr();
    let stub = Stub::serving(
        document,
        "application/pkcs7-mime; smime-type=certs-only",
        200,
    );
    let client = EstClient::new(stub);
    let issued = client
        .enroll(
            "https://est.example.test/.well-known/est/simpleenroll",
            &request,
        )
        .expect("enroll");
    assert_eq!(issued.len(), 1);
    // The CSR body is base64 of the DER, not PEM.
    let sent = client.transport.requests.lock().unwrap();
    assert_eq!(sent[0].0, "POST");
    let body = String::from_utf8(sent[0].2.clone()).expect("base64");
    assert_eq!(STANDARD.decode(body).expect("decode"), request);
}

#[test]
fn malformed_and_unbounded_responses_are_rejected() {
    let authority = CertificateAuthority::generate("est-test-ca").expect("ca");
    let ca_der = certificate_der(&authority);

    // Wrong ContentInfo OID.
    let wrong_oid = sequence(&[oid_data(), der(0xa0, &sequence(&[der(0xa0, &ca_der)]))]);
    let client = EstClient::new(Stub::serving(wrong_oid, "application/pkcs7-mime", 200));
    assert!(matches!(
        client.ca_certificates("https://est.example.test/cacerts"),
        Err(EstError::InvalidResponse("content_type_oid"))
    ));

    // SignedData without a certificates field.
    let no_certificates = sequence(&[
        oid_signed_data(),
        der(0xa0, &sequence(&[der(0x02, &[0x03]), der(0x31, &[])])),
    ]);
    let client = EstClient::new(Stub::serving(
        no_certificates,
        "application/pkcs7-mime",
        200,
    ));
    assert!(matches!(
        client.ca_certificates("https://est.example.test/cacerts"),
        Err(EstError::InvalidResponse("no_certificates"))
    ));

    // A certificates field containing a non-certificate.
    let garbage = pkcs7(&[sequence(&[der(0x02, &[1])])]);
    let client = EstClient::new(Stub::serving(garbage, "application/pkcs7-mime", 200));
    assert!(matches!(
        client.ca_certificates("https://est.example.test/cacerts"),
        Err(EstError::InvalidResponse("certificate_der"))
    ));

    // Wrong content type.
    let client = EstClient::new(Stub::serving(
        pkcs7(std::slice::from_ref(&ca_der)),
        "text/plain",
        200,
    ));
    assert!(matches!(
        client.ca_certificates("https://est.example.test/cacerts"),
        Err(EstError::InvalidResponse("content_type"))
    ));

    // HTTP error.
    let client = EstClient::new(Stub::serving(Vec::new(), "application/pkcs7-mime", 500));
    assert!(matches!(
        client.ca_certificates("https://est.example.test/cacerts"),
        Err(EstError::Http(500))
    ));

    // Oversized body.
    let client = EstClient::new(Stub::serving(
        vec![0u8; MAX_EST_RESPONSE_BYTES + 1],
        "application/pkcs7-mime",
        200,
    ));
    assert!(matches!(
        client.ca_certificates("https://est.example.test/cacerts"),
        Err(EstError::Bounded)
    ));

    // Trailing data after the ContentInfo.
    let mut trailing = pkcs7(&[ca_der]);
    trailing.push(0);
    let client = EstClient::new(Stub::serving(trailing, "application/pkcs7-mime", 200));
    assert!(matches!(
        client.ca_certificates("https://est.example.test/cacerts"),
        Err(EstError::InvalidResponse("trailing_data"))
    ));

    // Indefinite length is rejected.
    let indefinite = vec![0x30, 0x80, 0x06, 0x01, 0x00, 0x00, 0x00];
    let client = EstClient::new(Stub::serving(indefinite, "application/pkcs7-mime", 200));
    assert!(matches!(
        client.ca_certificates("https://est.example.test/cacerts"),
        Err(EstError::InvalidResponse("der_shape"))
    ));
}

#[test]
fn csr_and_url_bounds_are_enforced() {
    let stub = Stub::serving(Vec::new(), "application/pkcs7-mime", 200);
    let client = EstClient::new(stub);

    assert!(matches!(
        client.enroll("http://est.example.test/simpleenroll", &[]),
        Err(EstError::InvalidConfig("csr"))
    ));
    assert!(matches!(
        client.enroll(
            "http://est.example.test/simpleenroll",
            &vec![0u8; MAX_EST_CSR_BYTES + 1]
        ),
        Err(EstError::Bounded)
    ));
    assert!(matches!(
        client.enroll("file:///etc/passwd", &[1]),
        Err(EstError::InvalidConfig("url"))
    ));
    assert!(matches!(
        client.reenroll("http://est.example.test/simplereenroll", &[1]),
        Err(EstError::Bounded)
    ));
}

#[test]
fn transport_failure_is_propagated_and_client_is_redacted() {
    struct Failed;

    impl EstTransport for Failed {
        fn request(
            &self,
            _method: &str,
            _url: &str,
            _headers: &[(&str, String)],
            _body: &[u8],
        ) -> Result<EstResponse, EstError> {
            Err(EstError::Transport("offline".to_owned()))
        }
    }

    let client = EstClient::new(Failed);
    let error = client
        .ca_certificates("https://est.example.test/cacerts")
        .expect_err("transport");
    assert_eq!(error.code(), "est_transport_failed");
    assert!(format!("{client:?}").contains("max_response_bytes"));
}

#[test]
fn certificate_count_is_bounded() {
    let authority = CertificateAuthority::generate("est-test-ca").expect("ca");
    let ca_der = certificate_der(&authority);
    let many: Vec<Vec<u8>> = (0..MAX_EST_CERTIFICATES + 1)
        .map(|_| ca_der.clone())
        .collect();
    let client = EstClient::new(Stub::serving(pkcs7(&many), "application/pkcs7-mime", 200));
    assert!(matches!(
        client.ca_certificates("https://est.example.test/cacerts"),
        Err(EstError::Bounded)
    ));
}
