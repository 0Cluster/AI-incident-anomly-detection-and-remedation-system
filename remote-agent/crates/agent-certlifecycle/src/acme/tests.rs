//! Offline ACME tests with an in-process stub server.
//!
//! The stub speaks the ACME JSON protocol over an `AcmeTransport` rather than
//! TCP: it verifies every JWS, enforces single-use nonces and the protected
//! `url`, and issues a real certificate from the CSR. HTTP framing itself is
//! the deployment transport's responsibility.

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};

use super::*;
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, KeyUsagePurpose};

#[derive(Clone, PartialEq, Eq)]
struct StubJwk {
    x: String,
    y: String,
}

struct StubState {
    nonces: HashSet<String>,
    next_nonce: u64,
    account: Option<StubJwk>,
    authz_status: String,
    order_status: String,
    certificate: Option<String>,
    reject_first_post_with_bad_nonce: bool,
    bad_nonce_sent: bool,
    ca: Issuer<'static, KeyPair>,
}

struct Stub {
    state: Mutex<StubState>,
    verifications: Mutex<u64>,
}

impl Stub {
    fn new() -> Arc<Self> {
        let ca_key = KeyPair::generate().expect("ca key");
        let mut params = CertificateParams::new(Vec::<String>::new()).expect("ca params");
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params
            .distinguished_name
            .push(DnType::CommonName, "acme-stub-ca");
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign];
        params.self_signed(&ca_key).expect("ca cert");
        Arc::new(Self {
            state: Mutex::new(StubState {
                nonces: HashSet::new(),
                next_nonce: 1,
                account: None,
                authz_status: "pending".to_owned(),
                order_status: "pending".to_owned(),
                certificate: None,
                reject_first_post_with_bad_nonce: false,
                bad_nonce_sent: false,
                ca: Issuer::new(params, ca_key),
            }),
            verifications: Mutex::new(0),
        })
    }

    fn issue_nonce(&self) -> String {
        let mut state = self.state.lock().unwrap();
        let nonce = format!("nonce-{:08}", state.next_nonce);
        state.next_nonce += 1;
        state.nonces.insert(nonce.clone());
        nonce
    }

    fn request(&self, method: &str, url: &str, body: &[u8]) -> AcmeResponse {
        let path = url.strip_prefix("https://acme.test").unwrap_or(url);
        let mut headers = BTreeMap::new();
        let (status, payload) = match (method, path) {
            ("GET", "/directory") => (
                200,
                json!({
                    "newNonce": "https://acme.test/new-nonce",
                    "newAccount": "https://acme.test/new-account",
                    "newOrder": "https://acme.test/new-order",
                    "revokeCert": "https://acme.test/revoke",
                }),
            ),
            ("HEAD", "/new-nonce") => (200, Value::Null),
            ("POST", _) => self.post(path, body),
            _ => (404, json!({"type": "urn:ietf:params:acme:error:malformed"})),
        };
        headers.insert("replay-nonce".to_owned(), self.issue_nonce());
        if path == "/new-account" && status == 201 {
            headers.insert("location".to_owned(), "https://acme.test/acct/1".to_owned());
        }
        if path == "/new-order" && status == 201 {
            headers.insert(
                "location".to_owned(),
                "https://acme.test/order/1".to_owned(),
            );
        }
        // The certificate endpoint returns raw PEM, not JSON.
        let body = if path == "/cert/1" {
            payload.as_str().unwrap_or_default().as_bytes().to_vec()
        } else {
            serde_json::to_vec(&payload).unwrap_or_default()
        };
        AcmeResponse {
            status,
            headers,
            body,
        }
    }

    fn post(&self, path: &str, body: &[u8]) -> (u16, Value) {
        let jws: Value = match serde_json::from_slice(body) {
            Ok(value) => value,
            Err(_) => return (400, json!({"type": "urn:ietf:params:acme:error:malformed"})),
        };
        let (Some(protected), Some(payload), Some(signature)) = (
            jws.get("protected").and_then(Value::as_str),
            jws.get("payload").and_then(Value::as_str),
            jws.get("signature").and_then(Value::as_str),
        ) else {
            return (400, json!({"type": "urn:ietf:params:acme:error:malformed"}));
        };
        let Ok(header_bytes) = URL_SAFE_NO_PAD.decode(protected) else {
            return (400, json!({"type": "urn:ietf:params:acme:error:malformed"}));
        };
        let Ok(header) = serde_json::from_slice::<Value>(&header_bytes) else {
            return (400, json!({"type": "urn:ietf:params:acme:error:malformed"}));
        };
        if header.get("alg").and_then(Value::as_str) != Some("ES256") {
            return (
                400,
                json!({"type": "urn:ietf:params:acme:error:badSignatureAlgorithm"}),
            );
        }
        if header.get("url").and_then(Value::as_str) != Some(&format!("https://acme.test{path}")) {
            return (
                400,
                json!({"type": "urn:ietf:params:acme:error:unauthorized"}),
            );
        }
        let mut state = self.state.lock().unwrap();
        let nonce = header
            .get("nonce")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !state.nonces.remove(nonce) {
            return (
                400,
                json!({
                    "type": "urn:ietf:params:acme:error:badNonce",
                    "detail": "nonce was not issued or was reused",
                }),
            );
        }
        if state.reject_first_post_with_bad_nonce && !state.bad_nonce_sent {
            state.bad_nonce_sent = true;
            return (
                400,
                json!({
                    "type": "urn:ietf:params:acme:error:badNonce",
                    "detail": "injected",
                }),
            );
        }
        let jwk = match header.get("jwk") {
            Some(jwk) => {
                let parsed = StubJwk {
                    x: jwk
                        .get("x")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned(),
                    y: jwk
                        .get("y")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned(),
                };
                if path == "/new-account" {
                    state.account = Some(parsed.clone());
                }
                parsed
            }
            None => {
                if header.get("kid").and_then(Value::as_str) != Some("https://acme.test/acct/1") {
                    return (
                        403,
                        json!({"type": "urn:ietf:params:acme:error:accountDoesNotExist"}),
                    );
                }
                match state.account.clone() {
                    Some(account) => account,
                    None => {
                        return (
                            403,
                            json!({
                                "type": "urn:ietf:params:acme:error:accountDoesNotExist"
                            }),
                        );
                    }
                }
            }
        };
        drop(state);
        if !verify_jws(&jwk, format!("{protected}.{payload}").as_bytes(), signature) {
            return (400, json!({"type": "urn:ietf:params:acme:error:malformed"}));
        }
        *self.verifications.lock().unwrap() += 1;

        let mut state = self.state.lock().unwrap();
        match path {
            "/new-account" => (201, json!({"status": "valid"})),
            "/new-order" => (
                201,
                json!({
                    "status": "pending",
                    "authorizations": ["https://acme.test/authz/1"],
                    "finalize": "https://acme.test/finalize/1",
                }),
            ),
            "/authz/1" => {
                if payload.is_empty() {
                    (
                        200,
                        json!({
                            "status": state.authz_status,
                            "identifier": {"type": "dns", "value": "agent.example.test"},
                            "challenges": [{
                                "type": "http-01",
                                "url": "https://acme.test/challenge/1",
                                "token": "token-abc",
                                "status": "pending",
                            }],
                        }),
                    )
                } else {
                    (400, json!({"type": "urn:ietf:params:acme:error:malformed"}))
                }
            }
            "/challenge/1" => {
                state.authz_status = "valid".to_owned();
                (200, json!({"type": "http-01", "status": "processing"}))
            }
            "/finalize/1" => {
                // The finalize payload is JSON: {"csr": "<base64url DER>"}.
                let csr = URL_SAFE_NO_PAD
                    .decode(payload)
                    .ok()
                    .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
                    .and_then(|document| {
                        document
                            .get("csr")
                            .and_then(Value::as_str)
                            .and_then(|value| URL_SAFE_NO_PAD.decode(value).ok())
                    })
                    .unwrap_or_default();
                // rcgen does not re-export the pki-types CSR wrapper, so the
                // stub round-trips the DER through PEM for parsing.
                let csr_len = csr.len();
                let csr_pem = ::pem::encode(&::pem::Pem::new("CERTIFICATE REQUEST", csr));
                let parsed = rcgen::CertificateSigningRequestParams::from_pem(&csr_pem);
                match parsed {
                    Ok(params) => match params.signed_by(&state.ca) {
                        Ok(certificate) => {
                            state.order_status = "valid".to_owned();
                            state.certificate = Some(certificate.pem());
                            (
                                200,
                                json!({
                                    "status": "processing",
                                    "authorizations": ["https://acme.test/authz/1"],
                                    "finalize": "https://acme.test/finalize/1",
                                }),
                            )
                        }
                        Err(_) => (400, json!({"type": "urn:ietf:params:acme:error:badCSR"})),
                    },
                    Err(error) => {
                        eprintln!("stub CSR error: {error:?} len={csr_len}");
                        (400, json!({"type": "urn:ietf:params:acme:error:badCSR"}))
                    }
                }
            }
            "/order/1" => {
                let mut document = json!({
                    "status": state.order_status,
                    "authorizations": ["https://acme.test/authz/1"],
                    "finalize": "https://acme.test/finalize/1",
                });
                if let Some(certificate) = &state.certificate {
                    document["certificate"] = json!("https://acme.test/cert/1");
                    let _ = certificate;
                }
                (200, document)
            }
            "/cert/1" => (
                200,
                Value::String(state.certificate.clone().unwrap_or_default()),
            ),
            _ => (404, json!({"type": "urn:ietf:params:acme:error:malformed"})),
        }
    }
}

/// The certificate endpoint returns raw PEM, not JSON.
fn verify_jws(jwk: &StubJwk, message: &[u8], signature: &str) -> bool {
    let (Ok(x), Ok(y), Ok(signature)) = (
        URL_SAFE_NO_PAD.decode(&jwk.x),
        URL_SAFE_NO_PAD.decode(&jwk.y),
        URL_SAFE_NO_PAD.decode(signature),
    ) else {
        return false;
    };
    if x.len() != 32 || y.len() != 32 {
        return false;
    }
    let mut point = Vec::with_capacity(65);
    point.push(0x04);
    point.extend_from_slice(&x);
    point.extend_from_slice(&y);
    ring::signature::UnparsedPublicKey::new(&ring::signature::ECDSA_P256_SHA256_FIXED, &point)
        .verify(message, &signature)
        .is_ok()
}

struct StubTransport(Arc<Stub>);

impl AcmeTransport for StubTransport {
    fn request(
        &self,
        method: &str,
        url: &str,
        _headers: &[(&str, String)],
        body: &[u8],
    ) -> Result<AcmeResponse, AcmeError> {
        Ok(self.0.request(method, url, body))
    }
}

fn client(stub: &Arc<Stub>) -> AcmeClient<StubTransport> {
    let (key, _pkcs8) = AcmeAccountKey::generate().expect("key");
    AcmeClient::new(
        StubTransport(stub.clone()),
        key,
        "https://acme.test/directory",
        AcmeConfig::new(64 * 1024, 1, 5).expect("config"),
    )
    .expect("client")
}

fn csr(identifiers: &[&str]) -> Vec<u8> {
    let key = KeyPair::generate().expect("key");
    let params = CertificateParams::new(
        identifiers
            .iter()
            .map(|value| (*value).to_owned())
            .collect::<Vec<_>>(),
    )
    .expect("params");
    params.serialize_request(&key).expect("csr").der().to_vec()
}

#[test]
fn http01_flow_registers_orders_and_downloads_a_certificate() {
    let stub = Stub::new();
    let mut client = client(&stub);
    client.discover().expect("directory");
    client
        .register_account(&["mailto:ops@example.test".to_owned()])
        .expect("account");
    assert_eq!(client.kid(), Some("https://acme.test/acct/1"));

    let certificates = csr(&["agent.example.test"]);
    let mut served: Vec<(String, String)> = Vec::new();
    let chain = client
        .obtain_http01(
            &["agent.example.test".to_owned()],
            &certificates,
            &mut |token, key_authorization| {
                served.push((token.to_owned(), key_authorization.to_owned()));
                Ok(())
            },
        )
        .expect("certificate");
    assert!(chain.starts_with(b"-----BEGIN CERTIFICATE"));
    assert_eq!(served.len(), 1);
    assert_eq!(served[0].0, "token-abc");
    let thumbprint = client.key.thumbprint().expect("thumbprint");
    assert_eq!(served[0].1, format!("token-abc.{thumbprint}"));
    // The stub verified every JWS it accepted.
    assert!(*stub.verifications.lock().unwrap() >= 8);
}

#[test]
fn a_single_bad_nonce_is_retried() {
    let stub = Stub::new();
    stub.state.lock().unwrap().reject_first_post_with_bad_nonce = true;
    let mut client = client(&stub);
    client.discover().expect("directory");
    client.register_account(&[]).expect("account after retry");
    assert!(stub.state.lock().unwrap().account.is_some());
}

#[test]
fn invalid_authorization_is_reported_and_polling_is_bounded() {
    let stub = Stub::new();
    stub.state.lock().unwrap().authz_status = "invalid".to_owned();
    let mut client = client(&stub);
    client.discover().expect("directory");
    client.register_account(&[]).expect("account");
    let order = client
        .new_order(&["agent.example.test".to_owned()])
        .expect("order");
    let authorization = client
        .authorization(&order.authorizations[0])
        .expect("authz");
    assert_eq!(authorization.status, "invalid");
    assert!(matches!(
        client.wait_authorization(&order.authorizations[0]),
        Err(AcmeError::Rejected(_))
    ));

    // A pending authorization never resolves: the attempt bound is honoured.
    stub.state.lock().unwrap().authz_status = "pending".to_owned();
    let started = std::time::Instant::now();
    assert!(matches!(
        client.wait_authorization(&order.authorizations[0]),
        Err(AcmeError::PollLimit)
    ));
    assert!(started.elapsed() < std::time::Duration::from_secs(5));
}

#[test]
fn unregistered_account_and_invalid_inputs_are_rejected() {
    let stub = Stub::new();
    let mut client = client(&stub);
    assert!(matches!(
        client.post("https://acme.test/authz/1", None, false),
        Err(AcmeError::Protocol("account is not registered"))
    ));
    assert!(matches!(
        AcmeConfig::new(10, 0, 1),
        Err(AcmeError::InvalidConfig("max_response_bytes"))
    ));
    assert!(matches!(
        AcmeConfig::new(1_024, MAX_POLL_INTERVAL_MS + 1, 1),
        Err(AcmeError::InvalidConfig("poll_interval_ms"))
    ));
    assert!(matches!(
        AcmeConfig::new(1_024, 0, MAX_POLL_ATTEMPTS + 1),
        Err(AcmeError::InvalidConfig("max_poll_attempts"))
    ));
    client.discover().expect("directory");
    client.register_account(&[]).expect("account");
    assert!(matches!(
        client.new_order(&[]),
        Err(AcmeError::Bounded("identifiers"))
    ));
    let too_many: Vec<String> = (0..MAX_IDENTIFIERS + 1)
        .map(|index| format!("agent-{index}.example.test"))
        .collect();
    assert!(matches!(
        client.new_order(&too_many),
        Err(AcmeError::Bounded("identifiers"))
    ));
    assert!(matches!(
        client.http01_key_authorization("bad token"),
        Err(AcmeError::InvalidConfig("token"))
    ));
}

#[test]
fn account_key_is_redacted_and_thumbprint_is_stable() {
    let (key, pkcs8) = AcmeAccountKey::generate().expect("key");
    let debug = format!("{key:?}");
    assert!(debug.contains("<redacted>"));
    assert!(!debug.contains(&URL_SAFE_NO_PAD.encode(&pkcs8)));
    let first = key.thumbprint().expect("thumbprint");
    let second = AcmeAccountKey::from_pkcs8(&pkcs8)
        .expect("reload")
        .thumbprint()
        .expect("thumbprint");
    assert_eq!(first, second);
    assert_eq!(first.len(), 43);
    assert!(AcmeAccountKey::from_pkcs8(b"not-a-key").is_err());
}

#[test]
fn directory_and_response_bounds_are_enforced() {
    struct Oversized;

    impl AcmeTransport for Oversized {
        fn request(
            &self,
            _method: &str,
            _url: &str,
            _headers: &[(&str, String)],
            _body: &[u8],
        ) -> Result<AcmeResponse, AcmeError> {
            Ok(AcmeResponse {
                status: 200,
                headers: BTreeMap::new(),
                body: vec![b' '; MAX_DIRECTORY_BYTES + 1],
            })
        }
    }

    let (key, _) = AcmeAccountKey::generate().expect("key");
    let mut client = AcmeClient::new(
        Oversized,
        key,
        "https://acme.test/directory",
        AcmeConfig::default(),
    )
    .expect("client");
    assert!(matches!(
        client.discover(),
        Err(AcmeError::Bounded("directory"))
    ));

    struct Failed;

    impl AcmeTransport for Failed {
        fn request(
            &self,
            _method: &str,
            _url: &str,
            _headers: &[(&str, String)],
            _body: &[u8],
        ) -> Result<AcmeResponse, AcmeError> {
            Err(AcmeError::Transport("offline".to_owned()))
        }
    }

    let (key, _) = AcmeAccountKey::generate().expect("key");
    let mut client = AcmeClient::new(
        Failed,
        key,
        "https://acme.test/directory",
        AcmeConfig::default(),
    )
    .expect("client");
    let error = client.discover().expect_err("transport failure");
    assert_eq!(error.code(), "acme_transport_failed");
}
