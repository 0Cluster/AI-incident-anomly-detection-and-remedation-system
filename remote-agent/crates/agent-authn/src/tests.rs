use std::io::Write as _;
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;

use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64;
use ring::rand::SystemRandom;
use ring::signature::KeyPair as _;
use ring::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair};
use serde_json::json;

use super::*;

const ISSUER: &str = "https://issuer.test";
const AUDIENCE: &str = "control-api";
const JWKS_URI: &str = "https://issuer.test/.well-known/jwks.json";

// A fixed RS256 fixture: 2048-bit RSA public key and a token signed by the
// matching private key, with a far-future expiry. Generated once with openssl;
// the private key is deliberately not part of this repository.
const RSA_JWK_N: &str = "3ivTgRpw6B5Lr2y9o_rf1gckAsZBAewa8GdGwFb_3yWkP6zYnGkhEPiMm3Jj3w5nc7hPljZ31AYl-M04kS5LtW6Eo3SpzRm8pjBucOtuPXSjipLzMqwkcY3TUeDIX98Qa_sru8y5jWy2VUTY7kJNGB0JsWWSIhC2dWfoe3XhHtQIDit-oYjweKat1nA8LOaRuKJFOssv3PUGgWDUw8Nmlw6ypuCuU4ZO53HR2a7j7B4l5ygtA8_PaCAkgnrkxgfV8Kh5fPwFW0t3qugyxXBPxLY5GYEHnfTA1IpMh76gct0DWVWL0nhNgczWakRvtoB5iWPcHNkJc2MMxgr_KgLN_w";
const RSA_JWK_E: &str = "AQAB";
const RSA_TOKEN: &str = "eyJhbGciOiJSUzI1NiIsImtpZCI6InJzYS0xIiwidHlwIjoiSldUIn0.eyJpc3MiOiJodHRwczovL2lzc3Vlci50ZXN0IiwiYXVkIjoiY29udHJvbC1hcGkiLCJzdWIiOiJhbGljZSIsInRlbmFudF9pZCI6InRlbmFudC1hIiwicm9sZXMiOlsib3BlcmF0b3IiLCJ2aWV3ZXIiXSwiZXhwIjo0MTAyNDQ0ODAwLCJpYXQiOjE3MDAwMDAwMDB9.Wf3mqb6jNYLWxPlKrUuw8npIzhse9gAmWqAYaXueHrVGcIoPWh_Mnnh2CuFIgg808GnSPENjQfaanl7yrHV4W7oE0nl9tOc9GN0yEx9o4Ti8HEVPgvpLq2iSj1r3D4Xf5JCdX6rquWN5F5mwYWVXG7Enz8DKE4HsJ1KuVlU3LZev2tIpbp4w7DeHyyqiWiPzXhbN4BICle3S9I4OPCU8RB5I2t2ZtfSwX2wd_IaqWiBXrjrJNVvrypEk1sE4DcMe_klf2Dy6l9GaoX8wudehFu5eVpw32E4VbnSOSyjSjli5VFeR-WuEHp__D8Dn92C9i6xNJCz9PZce9u0dex-ARQ";

struct TestClock(AtomicU64);

impl TestClock {
    fn new(now: u64) -> Arc<Self> {
        Arc::new(Self(AtomicU64::new(now)))
    }

    fn set(&self, now: u64) {
        self.0.store(now, Ordering::SeqCst);
    }
}

impl Clock for TestClock {
    fn now_unix_seconds(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

struct Fetcher {
    responses: Mutex<Vec<Result<Vec<u8>, AuthError>>>,
    calls: AtomicUsize,
}

impl Fetcher {
    fn serving(documents: impl IntoIterator<Item = String>) -> Arc<Self> {
        Arc::new(Self {
            responses: Mutex::new(
                documents
                    .into_iter()
                    .map(|doc| Ok(doc.into_bytes()))
                    .collect(),
            ),
            calls: AtomicUsize::new(0),
        })
    }

    fn failing(error: AuthError) -> Arc<Self> {
        Arc::new(Self {
            responses: Mutex::new(vec![Err(error)]),
            calls: AtomicUsize::new(0),
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl JwksFetcher for Fetcher {
    fn fetch(&self, _uri: &str) -> Result<Vec<u8>, AuthError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let mut responses = self.responses.lock().unwrap();
        if responses.len() > 1 {
            responses.remove(0)
        } else {
            responses
                .first()
                .cloned()
                .unwrap_or(Err(AuthError::JwksUnavailable))
        }
    }
}

/// A reusable local JWKS issuer fixture. It serves the current document over
/// loopback HTTP, supports rotation, and stops on drop. It is deliberately a
/// fixture, not a production identity provider.
struct LocalJwksIssuer {
    address: std::net::SocketAddr,
    document: Arc<Mutex<String>>,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl LocalJwksIssuer {
    fn start(document: String) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address");
        listener.set_nonblocking(true).expect("nonblocking");
        let document = Arc::new(Mutex::new(document));
        let stop = Arc::new(AtomicBool::new(false));
        let thread_document = document.clone();
        let thread_stop = stop.clone();
        let handle = std::thread::spawn(move || {
            while !thread_stop.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_read_timeout(Some(Duration::from_millis(200)));
                        let mut request = [0u8; 1024];
                        let _ = stream.read(&mut request);
                        let body = thread_document.lock().unwrap().clone();
                        let response = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                             Content-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = stream.write_all(response.as_bytes());
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });
        Self {
            address,
            document,
            stop,
            handle: Some(handle),
        }
    }

    fn uri(&self) -> String {
        format!("http://{}/.well-known/jwks.json", self.address)
    }

    fn rotate(&self, document: String) {
        *self.document.lock().unwrap() = document;
    }
}

impl Drop for LocalJwksIssuer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn b64(bytes: &[u8]) -> String {
    B64.encode(bytes)
}

fn config() -> OidcConfig {
    OidcConfig::new(ISSUER, AUDIENCE, JWKS_URI).unwrap()
}

struct Es256 {
    pair: EcdsaKeyPair,
    public: Vec<u8>,
}

fn es256() -> Es256 {
    let rng = SystemRandom::new();
    let pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng).unwrap();
    let pair =
        EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, pkcs8.as_ref(), &rng).unwrap();
    let public = pair.public_key().as_ref().to_vec();
    Es256 { pair, public }
}

fn es256_jwks(keys: &[(&str, &[u8])]) -> String {
    let entries: Vec<serde_json::Value> = keys
        .iter()
        .map(|(kid, public)| {
            json!({
                "kty": "EC", "crv": "P-256", "kid": kid, "alg": "ES256", "use": "sig",
                "x": b64(&public[1..33]), "y": b64(&public[33..65]),
            })
        })
        .collect();
    json!({ "keys": entries }).to_string()
}

fn es256_token(pair: &EcdsaKeyPair, kid: &str, claims: serde_json::Value) -> String {
    es256_token_with_header(
        pair,
        json!({ "alg": "ES256", "kid": kid, "typ": "JWT" }),
        claims,
    )
}

fn es256_token_with_header(
    pair: &EcdsaKeyPair,
    header: serde_json::Value,
    claims: serde_json::Value,
) -> String {
    let header = b64(&serde_json::to_vec(&header).unwrap());
    let payload = b64(&serde_json::to_vec(&claims).unwrap());
    let signing_input = format!("{header}.{payload}");
    let signature = pair
        .sign(&SystemRandom::new(), signing_input.as_bytes())
        .unwrap();
    format!("{signing_input}.{}", b64(signature.as_ref()))
}

fn claims(now: u64) -> serde_json::Value {
    json!({
        "iss": ISSUER,
        "aud": AUDIENCE,
        "sub": "subject-1",
        "tenant_id": "tenant-a",
        "roles": ["operator", "viewer", "operator"],
        "exp": now + 600,
        "iat": now,
    })
}

fn bearer(token: &str) -> Option<String> {
    Some(format!("Bearer {token}"))
}

fn build(config: OidcConfig, fetcher: Arc<Fetcher>, clock: &Arc<TestClock>) -> OidcVerifier {
    OidcVerifier::new(config, fetcher).with_clock(clock.clone())
}

#[test]
fn es256_token_yields_a_bounded_principal() {
    let clock = TestClock::new(1_700_000_000);
    let fixture = es256();
    let fetcher = Fetcher::serving([es256_jwks(&[("ec-1", &fixture.public)])]);
    let verifier = build(config(), fetcher, &clock);
    let token = es256_token(&fixture.pair, "ec-1", claims(1_700_000_000));

    let principal = verifier.authenticate(bearer(&token).as_deref()).unwrap();
    assert_eq!(principal.tenant_id, "tenant-a");
    assert_eq!(principal.subject, "subject-1");
    assert_eq!(principal.roles, vec!["operator", "viewer"]);
    assert_eq!(principal.issuer, ISSUER);
}

#[test]
fn rs256_fixture_token_verifies() {
    let clock = TestClock::new(1_700_000_000);
    let jwks = json!({
        "keys": [{
            "kty": "RSA", "kid": "rsa-1", "alg": "RS256", "use": "sig",
            "n": RSA_JWK_N, "e": RSA_JWK_E,
        }]
    })
    .to_string();
    let fetcher = Fetcher::serving([jwks]);
    let verifier = build(config(), fetcher, &clock);

    let principal = verifier.authenticate(bearer(RSA_TOKEN).as_deref()).unwrap();
    assert_eq!(principal.tenant_id, "tenant-a");
    assert_eq!(principal.subject, "alice");
    assert_eq!(principal.roles, vec!["operator", "viewer"]);
}

#[test]
fn expiry_not_before_issuer_and_audience_are_enforced() {
    let clock = TestClock::new(1_700_000_000);
    let fixture = es256();
    let fetcher = Fetcher::serving([es256_jwks(&[("ec-1", &fixture.public)])]);
    let verifier = build(config(), fetcher, &clock);

    let mut expired = claims(1_700_000_000);
    expired["exp"] = json!(1_699_999_000);
    let token = es256_token(&fixture.pair, "ec-1", expired);
    assert_eq!(
        verifier
            .authenticate(bearer(&token).as_deref())
            .unwrap_err(),
        AuthError::Expired
    );

    let mut future = claims(1_700_000_000);
    future["nbf"] = json!(1_700_001_000);
    let token = es256_token(&fixture.pair, "ec-1", future);
    assert_eq!(
        verifier
            .authenticate(bearer(&token).as_deref())
            .unwrap_err(),
        AuthError::NotYetValid
    );

    let mut wrong_issuer = claims(1_700_000_000);
    wrong_issuer["iss"] = json!("https://evil.test");
    let token = es256_token(&fixture.pair, "ec-1", wrong_issuer);
    assert_eq!(
        verifier
            .authenticate(bearer(&token).as_deref())
            .unwrap_err(),
        AuthError::WrongIssuer
    );

    let mut wrong_audience = claims(1_700_000_000);
    wrong_audience["aud"] = json!(["other", "service"]);
    let token = es256_token(&fixture.pair, "ec-1", wrong_audience);
    assert_eq!(
        verifier
            .authenticate(bearer(&token).as_deref())
            .unwrap_err(),
        AuthError::WrongAudience
    );

    let mut array_audience = claims(1_700_000_000);
    array_audience["aud"] = json!(["other", AUDIENCE]);
    let token = es256_token(&fixture.pair, "ec-1", array_audience);
    assert!(verifier.authenticate(bearer(&token).as_deref()).is_ok());
}

#[test]
fn malformed_unsupported_and_oversized_tokens_are_rejected() {
    let clock = TestClock::new(1_700_000_000);
    let fetcher = Fetcher::serving(["{}".to_owned()]);
    let verifier = build(config(), fetcher, &clock);

    for token in ["a.b", "a.b.c.d", "not-base64!.x.y", ""] {
        let error = verifier.authenticate(bearer(token).as_deref()).unwrap_err();
        assert!(matches!(
            error,
            AuthError::Malformed | AuthError::UnsupportedAlgorithm
        ));
    }
    assert_eq!(verifier.authenticate(None).unwrap_err(), AuthError::Missing);
    assert_eq!(
        verifier.authenticate(Some("Basic abc")).unwrap_err(),
        AuthError::Malformed
    );
    let oversized = "x".repeat(MAX_TOKEN_CHARS + 1);
    assert_eq!(
        verifier
            .authenticate(bearer(&oversized).as_deref())
            .unwrap_err(),
        AuthError::TooLarge
    );

    let header = b64(br#"{"alg":"none","typ":"JWT"}"#);
    let payload = b64(br#"{"iss":"https://issuer.test"}"#);
    let token = format!("{header}.{payload}.");
    assert_eq!(
        verifier
            .authenticate(bearer(&token).as_deref())
            .unwrap_err(),
        AuthError::UnsupportedAlgorithm
    );
}

#[test]
fn tampered_payload_fails_signature_verification() {
    let clock = TestClock::new(1_700_000_000);
    let fixture = es256();
    let fetcher = Fetcher::serving([es256_jwks(&[("ec-1", &fixture.public)])]);
    let verifier = build(config(), fetcher, &clock);
    let token = es256_token(&fixture.pair, "ec-1", claims(1_700_000_000));

    let mut parts: Vec<&str> = token.split('.').collect();
    let mut changed = claims(1_700_000_000);
    changed["tenant_id"] = json!("tenant-b");
    let tampered = b64(&serde_json::to_vec(&changed).unwrap());
    parts[1] = &tampered;
    let tampered = parts.join(".");
    assert_eq!(
        verifier
            .authenticate(bearer(&tampered).as_deref())
            .unwrap_err(),
        AuthError::BadSignature
    );
}

#[test]
fn unknown_key_refreshes_cache_for_rotation() {
    let clock = TestClock::new(1_700_000_000);
    let first = es256();
    let second = es256();
    let fetcher = Fetcher::serving([
        es256_jwks(&[("old", &first.public)]),
        es256_jwks(&[("new", &second.public)]),
    ]);
    let verifier = build(config(), fetcher.clone(), &clock);

    // Prime the cache with the old key.
    let old_token = es256_token(&first.pair, "old", claims(1_700_000_000));
    verifier
        .authenticate(bearer(&old_token).as_deref())
        .unwrap();
    assert_eq!(fetcher.calls(), 1);

    // A new key id triggers one refresh (after the minimum interval), then
    // verifies.
    clock.set(1_700_000_010);
    let new_token = es256_token(&second.pair, "new", claims(1_700_000_000));
    let principal = verifier
        .authenticate(bearer(&new_token).as_deref())
        .unwrap();
    assert_eq!(principal.tenant_id, "tenant-a");
    assert_eq!(fetcher.calls(), 2);

    // The same unknown key id within the minimum interval does not refetch.
    let again = es256_token(&second.pair, "missing", claims(1_700_000_000));
    assert_eq!(
        verifier
            .authenticate(bearer(&again).as_deref())
            .unwrap_err(),
        AuthError::UnknownKey
    );
    assert_eq!(fetcher.calls(), 2);
}

#[test]
fn cache_ttl_controls_refresh_and_stale_while_error_fails_closed_by_default() {
    let clock = TestClock::new(1_700_000_000);
    let fixture = es256();
    let jwks = es256_jwks(&[("ec-1", &fixture.public)]);
    let fetcher = Fetcher::serving([jwks.clone()]);
    let verifier = build(
        config().with_cache_ttl_seconds(60).unwrap(),
        fetcher.clone(),
        &clock,
    );
    let token = es256_token(&fixture.pair, "ec-1", claims(1_700_000_000));
    verifier.authenticate(bearer(&token).as_deref()).unwrap();
    assert_eq!(fetcher.calls(), 1);

    // Within the TTL the cached key is used.
    clock.set(1_700_000_030);
    verifier.authenticate(bearer(&token).as_deref()).unwrap();
    assert_eq!(fetcher.calls(), 1);

    // Past the TTL an unknown key forces a fetch; failure is fatal by default.
    clock.set(1_700_000_120);
    let failing = Fetcher::failing(AuthError::JwksUnavailable);
    let closed = build(config(), failing.clone(), &clock);
    let fresh = es256();
    let token = es256_token(&fresh.pair, "ec-1", claims(1_700_000_120));
    assert_eq!(
        closed.authenticate(bearer(&token).as_deref()).unwrap_err(),
        AuthError::JwksUnavailable
    );

    // With stale-while-error the cached key remains usable.
    let stale = OidcVerifier::new(
        config()
            .with_cache_ttl_seconds(60)
            .unwrap()
            .with_stale_while_error(true),
        failing.clone(),
    )
    .with_clock(clock.clone());
    // No cache yet, so it still fails.
    assert_eq!(
        stale.authenticate(bearer(&token).as_deref()).unwrap_err(),
        AuthError::JwksUnavailable
    );
}

#[test]
fn stale_while_error_uses_existing_cache_when_refresh_fails() {
    let clock = TestClock::new(1_700_000_000);
    let fixture = es256();
    let jwks = es256_jwks(&[("ec-1", &fixture.public)]);
    // First fetch succeeds, later fetches fail.
    let fetcher = Arc::new(Fetcher {
        responses: Mutex::new(vec![Ok(jwks.into_bytes()), Err(AuthError::JwksUnavailable)]),
        calls: AtomicUsize::new(0),
    });
    let verifier = OidcVerifier::new(
        config()
            .with_cache_ttl_seconds(60)
            .unwrap()
            .with_stale_while_error(true),
        fetcher.clone(),
    )
    .with_clock(clock.clone());
    let token = es256_token(&fixture.pair, "ec-1", claims(1_700_000_000));
    verifier.authenticate(bearer(&token).as_deref()).unwrap();

    clock.set(1_700_000_120);
    // Unknown key forces a refresh that fails; stale keys remain usable for
    // the existing key id.
    let unknown = es256_token(&fixture.pair, "other", claims(1_700_000_120));
    assert_eq!(
        verifier
            .authenticate(bearer(&unknown).as_deref())
            .unwrap_err(),
        AuthError::UnknownKey
    );
    verifier.authenticate(bearer(&token).as_deref()).unwrap();
}

#[test]
fn invalid_tenant_claim_roles_and_jwks_are_rejected() {
    let clock = TestClock::new(1_700_000_000);
    let fixture = es256();
    let fetcher = Fetcher::serving([es256_jwks(&[("ec-1", &fixture.public)])]);
    let verifier = build(config(), fetcher, &clock);

    let mut invalid_tenant = claims(1_700_000_000);
    invalid_tenant["tenant_id"] = json!("tenant with spaces");
    let token = es256_token(&fixture.pair, "ec-1", invalid_tenant);
    assert_eq!(
        verifier
            .authenticate(bearer(&token).as_deref())
            .unwrap_err(),
        AuthError::InvalidClaim
    );

    let mut invalid_roles = claims(1_700_000_000);
    invalid_roles["roles"] = json!([1, 2]);
    let token = es256_token(&fixture.pair, "ec-1", invalid_roles);
    assert_eq!(
        verifier
            .authenticate(bearer(&token).as_deref())
            .unwrap_err(),
        AuthError::InvalidClaim
    );

    let empty = Fetcher::serving([json!({ "keys": [] }).to_string()]);
    let verifier = build(config(), empty, &clock);
    let token = es256_token(&fixture.pair, "ec-1", claims(1_700_000_000));
    assert_eq!(
        verifier
            .authenticate(bearer(&token).as_deref())
            .unwrap_err(),
        AuthError::JwksInvalid
    );
}

#[test]
fn debug_output_redacts_keys_and_tokens() {
    let clock = TestClock::new(1_700_000_000);
    let fixture = es256();
    let fetcher = Fetcher::serving([es256_jwks(&[("ec-1", &fixture.public)])]);
    let verifier = build(config(), fetcher, &clock);
    let token = es256_token(&fixture.pair, "ec-1", claims(1_700_000_000));
    verifier.authenticate(bearer(&token).as_deref()).unwrap();

    let debug = format!("{verifier:?}");
    assert!(debug.contains("<redacted>"));
    assert!(!debug.contains(&b64(&fixture.public[1..33])));
    assert!(!debug.contains(&token));
    assert_eq!(verifier.cached_key_count(), 1);
}

#[test]
fn configuration_is_validated_and_algorithms_can_be_restricted() {
    assert!(OidcConfig::new("not-a-url", AUDIENCE, JWKS_URI).is_err());
    assert!(OidcConfig::new(ISSUER, "", JWKS_URI).is_err());
    assert!(
        config()
            .with_leeway_seconds(MAX_LEEWAY_SECONDS + 1)
            .is_err()
    );
    assert!(config().with_cache_ttl_seconds(0).is_err());
    assert!(config().with_claims("bad claim", "sub", "roles").is_err());

    let clock = TestClock::new(1_700_000_000);
    let fixture = es256();
    let fetcher = Fetcher::serving([es256_jwks(&[("ec-1", &fixture.public)])]);
    let verifier = build(
        config().with_algorithms([Algorithm::Rs256]),
        fetcher,
        &clock,
    );
    let token = es256_token(&fixture.pair, "ec-1", claims(1_700_000_000));
    assert_eq!(
        verifier
            .authenticate(bearer(&token).as_deref())
            .unwrap_err(),
        AuthError::UnsupportedAlgorithm
    );
}

#[test]
fn local_jwks_issuer_serves_rotation_and_roles_are_enforced() {
    let clock = TestClock::new(1_700_000_000);
    let first = es256();
    let second = es256();
    let issuer = LocalJwksIssuer::start(es256_jwks(&[("first", &first.public)]));
    let verifier = OidcVerifier::new(
        OidcConfig::new(ISSUER, AUDIENCE, issuer.uri()).unwrap(),
        Arc::new(UreqJwksFetcher),
    )
    .with_clock(clock.clone());

    let token = es256_token(&first.pair, "first", claims(1_700_000_000));
    let principal = verifier
        .authenticate(bearer(&token).as_deref())
        .expect("first key");
    assert_eq!(principal.tenant_id, "tenant-a");
    assert!(principal.has_role("operator"));
    assert!(principal.has_any_role(&["viewer", "admin"]));
    assert!(principal.require_role("operator").is_ok());
    assert_eq!(
        principal.require_role("admin").unwrap_err(),
        AuthError::InsufficientRole
    );
    assert_eq!(principal.require_role("admin").unwrap_err().code(), "role_required");

    // Rotate the issuer document and force a refresh with an unknown kid.
    issuer.rotate(es256_jwks(&[("second", &second.public)]));
    clock.set(1_700_000_010);
    let rotated = es256_token(&second.pair, "second", claims(1_700_000_010));
    let principal = verifier
        .authenticate(bearer(&rotated).as_deref())
        .expect("rotated key");
    assert!(principal.has_role("operator"));

    // The old key is no longer served; an old token fails closed after the
    // refresh interval.
    clock.set(1_700_000_020);
    let old = es256_token(&first.pair, "first", claims(1_700_000_020));
    assert_eq!(
        verifier
            .authenticate(bearer(&old).as_deref())
            .unwrap_err(),
        AuthError::UnknownKey
    );
}
