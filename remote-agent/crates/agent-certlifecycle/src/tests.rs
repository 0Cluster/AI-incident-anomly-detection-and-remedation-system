use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use rcgen::{CertificateParams, KeyPair, SerialNumber};
use time::OffsetDateTime;

use super::*;

const NOW: u64 = 1_700_000_000_000;
const DAY: u64 = 24 * 60 * 60 * 1_000;

fn identity(serial_byte: u8, not_after_ms: u64) -> CertificateIdentity {
    let key = KeyPair::generate().expect("key");
    let mut params = CertificateParams::new(vec!["agent-1".to_owned()]).expect("params");
    params.serial_number = Some(SerialNumber::from_slice(&[0x01, serial_byte]));
    params.not_after =
        OffsetDateTime::from_unix_timestamp((not_after_ms / 1_000) as i64).expect("time");
    params.not_before = OffsetDateTime::from_unix_timestamp((NOW / 1_000) as i64).expect("time");
    let certificate = params.self_signed(&key).expect("cert");
    CertificateIdentity::parse(certificate.pem(), key.serialize_pem()).expect("identity")
}

struct StaticSource(Mutex<CertificateIdentity>);

impl CertificateSource for StaticSource {
    fn current(&self) -> Result<CertificateIdentity, RenewalError> {
        Ok(self.0.lock().expect("source").clone())
    }
}

struct ScriptedClient {
    responses: Mutex<VecDeque<Result<CertificateIdentity, RenewalError>>>,
    calls: AtomicUsize,
}

impl ScriptedClient {
    fn serving(
        responses: impl IntoIterator<Item = Result<CertificateIdentity, RenewalError>>,
    ) -> Self {
        Self {
            responses: Mutex::new(responses.into_iter().collect()),
            calls: AtomicUsize::new(0),
        }
    }
}

impl RenewalClient for ScriptedClient {
    fn renew(
        &self,
        _current: &CertificateIdentity,
        _now_ms: u64,
    ) -> Result<CertificateIdentity, RenewalError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.responses
            .lock()
            .expect("client")
            .pop_front()
            .unwrap_or(Err(RenewalError::Client("no response".to_owned())))
    }
}

fn scheduler(
    policy: RenewalPolicy,
    current: CertificateIdentity,
    client: ScriptedClient,
) -> RenewalScheduler<StaticSource, ScriptedClient> {
    RenewalScheduler::new(policy, StaticSource(Mutex::new(current)), client, 7)
}

#[test]
fn identity_parses_serial_and_expiry_and_redacts_secrets() {
    let parsed = identity(3, NOW + 10 * DAY);
    assert_eq!(parsed.serial_hex(), "0103");
    assert_eq!(parsed.not_after_unix_ms(), (NOW + 10 * DAY) / 1_000 * 1_000);
    assert!(parsed.is_valid_at(NOW));
    let debug = format!("{parsed:?}");
    assert!(debug.contains("<redacted>"));
    assert!(!debug.contains("BEGIN PRIVATE KEY"));
    assert!(!debug.contains(parsed.private_key_pem()));

    assert!(matches!(
        CertificateIdentity::parse("not a pem", "also not"),
        Err(RenewalError::InvalidMaterial(_))
    ));
    assert!(matches!(
        CertificateIdentity::parse("x".repeat(MAX_PEM_BYTES + 1), "k"),
        Err(RenewalError::InvalidMaterial("size"))
    ));
}

#[test]
fn jitter_is_deterministic_and_bounded() {
    let current = identity(1, NOW + 10 * DAY);
    let policy = RenewalPolicy::new(DAY, 10, 1_000, 60_000).expect("policy");
    let first = scheduler(policy, current.clone(), ScriptedClient::serving([]));
    let second = scheduler(policy, current, ScriptedClient::serving([]));
    assert_eq!(
        first.due_at_ms(&first.current().unwrap()),
        second.due_at_ms(&second.current().unwrap())
    );

    let due = first.due_at_ms(&first.current().unwrap());
    let base = first.current().unwrap().not_after_unix_ms() - DAY;
    let window = DAY / 10;
    assert!(due >= base && due < base + window, "due={due} base={base}");
}

#[test]
fn renewal_is_due_only_after_the_threshold() {
    let current = identity(1, NOW + 2 * DAY);
    let policy = RenewalPolicy::new(DAY, 0, 1_000, 60_000).expect("policy");
    let mut scheduler = scheduler(
        policy,
        current,
        ScriptedClient::serving([Ok(identity(2, NOW + 30 * DAY))]),
    );

    assert!(!scheduler.should_renew(NOW).unwrap());
    assert!(scheduler.renew_if_due(NOW).unwrap().is_none());
    assert!(scheduler.should_renew(NOW + DAY).unwrap());
    let renewed = scheduler
        .renew_if_due(NOW + DAY)
        .expect("renew")
        .expect("some");
    assert_eq!(renewed.serial_hex(), "0102");
}

#[test]
fn expired_certificate_is_always_due() {
    let current = identity(1, NOW + DAY);
    let policy = RenewalPolicy::new(DAY, 0, 1_000, 60_000).expect("policy");
    let scheduler = scheduler(policy, current, ScriptedClient::serving([]));
    assert!(scheduler.should_renew(NOW + DAY + 1).unwrap());
}

#[test]
fn failed_renewal_keeps_the_current_identity_and_backs_off() {
    let current = identity(1, NOW + DAY);
    let policy = RenewalPolicy::new(DAY, 0, 1_000, 4_000).expect("policy");
    let mut scheduler = scheduler(
        policy,
        current.clone(),
        ScriptedClient::serving([
            Err(RenewalError::Client("down".to_owned())),
            Err(RenewalError::Client("down".to_owned())),
            Ok(identity(2, NOW + 30 * DAY)),
        ]),
    );

    assert!(scheduler.renew_if_due(NOW + DAY).is_err());
    assert_eq!(
        scheduler.current().unwrap().serial_hex(),
        current.serial_hex()
    );
    assert_eq!(scheduler.retry_delay_ms(), 2_000);
    assert!(!scheduler.should_renew(NOW + DAY + 500).unwrap());

    assert!(scheduler.renew_if_due(NOW + DAY + 1_000).is_err());
    assert_eq!(scheduler.retry_delay_ms(), 4_000);
    assert!(
        scheduler
            .renew_if_due(NOW + DAY + 1_000 + 4_000)
            .unwrap()
            .is_some()
    );
    assert_eq!(scheduler.retry_delay_ms(), 1_000);
}

#[test]
fn invalid_renewals_are_rejected_without_replacing_the_identity() {
    let current = identity(1, NOW + 2 * DAY);
    let policy = RenewalPolicy::new(DAY, 0, 1_000, 4_000).expect("policy");
    let now = NOW + DAY + 1_000;

    for (candidate, code) in [
        (identity(1, NOW + 30 * DAY), "serial_reused"),
        (identity(2, NOW + 2 * DAY - 1_000), "expiry_not_extended"),
        (identity(3, NOW - 1), "not_yet_valid"),
    ] {
        let mut scheduler = scheduler(
            policy,
            current.clone(),
            ScriptedClient::serving([Ok(candidate)]),
        );
        let error = scheduler.renew_if_due(now).expect_err("rejected");
        assert_eq!(error.code(), "certificate_renewal_rejected");
        assert!(
            format!("{error:?}").contains(code) || format!("{error}").contains(code),
            "expected {code}, got {error:?}"
        );
        assert_eq!(
            scheduler.current().unwrap().serial_hex(),
            current.serial_hex()
        );
    }
}

#[test]
fn policy_bounds_are_enforced() {
    assert!(RenewalPolicy::new(MIN_RENEW_BEFORE_MS - 1, 0, 1_000, 2_000).is_err());
    assert!(RenewalPolicy::new(MAX_RENEW_BEFORE_MS + 1, 0, 1_000, 2_000).is_err());
    assert!(RenewalPolicy::new(DAY, MAX_JITTER_PERCENT + 1, 1_000, 2_000).is_err());
    assert!(RenewalPolicy::new(DAY, 0, 0, 2_000).is_err());
    assert!(RenewalPolicy::new(DAY, 0, 3_000, 2_000).is_err());
    assert!(RenewalPolicy::new(DAY, 0, 1_000, MAX_RETRY_MS + 1).is_err());
    assert!(RenewalPolicy::new(DAY, 5, 1_000, 2_000).is_ok());
}
