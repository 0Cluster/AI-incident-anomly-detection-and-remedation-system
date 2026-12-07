use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::time::Duration;

use super::*;

fn point(name: &str, labels: &[(&str, &str)], value: f64, at: u64) -> MetricPoint {
    MetricPoint::new(
        name,
        labels
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect::<BTreeMap<_, _>>(),
        value,
        at,
    )
}

#[test]
fn renders_gauges_with_escaped_labels() {
    let mut sink = BoundedMetricSink::new(16, 60_000);
    sink.record(point(
        "service_cpu_percent",
        &[("service_id", "unit:worker"), ("reason_code", "a\"b\\c\nd")],
        12.5,
        1_000,
    ))
    .expect("record");
    sink.record(point("service_rss_kib", &[], 2_048.0, 1_000))
        .expect("record");

    let text = sink.render_prometheus();
    assert!(text.contains("# TYPE service_cpu_percent gauge"));
    assert!(text.contains(
        "service_cpu_percent{reason_code=\"a\\\"b\\\\c\\nd\",service_id=\"unit:worker\"} 12.5"
    ));
    assert!(text.contains("service_rss_kib 2048"));
}

#[test]
fn invalid_points_are_rejected_and_counted() {
    let mut sink = BoundedMetricSink::new(16, 0);
    assert!(sink.record(point("", &[], 1.0, 1)).is_err());
    assert!(sink.record(point("9bad", &[], 1.0, 1)).is_err());
    assert!(
        sink.record(point("ok_name", &[("bad label", "x")], 1.0, 1))
            .is_err()
    );
    assert!(sink.record(point("ok_name", &[], f64::NAN, 1)).is_err());
    assert_eq!(sink.dropped_invalid(), 4);
    assert_eq!(sink.series_count(), 0);
}

#[test]
fn high_cardinality_label_names_are_rejected() {
    let mut sink = BoundedMetricSink::new(16, 0);
    for name in [
        "job_id",
        "grant_id",
        "incident_id",
        "trace_id",
        "request_id",
        "session_id",
    ] {
        assert!(
            sink.record(point("some_metric", &[(name, "value")], 1.0, 1))
                .is_err(),
            "{name} must not become a Prometheus label"
        );
    }
    assert_eq!(sink.series_count(), 0);
    assert_eq!(sink.dropped_invalid(), 6);
}

#[test]
fn series_cardinality_is_bounded_and_existing_series_update() {
    let mut sink = BoundedMetricSink::new(2, 0);
    sink.record(point("a", &[("instance_id", "1")], 1.0, 1))
        .expect("a");
    sink.record(point("a", &[("instance_id", "1")], 2.0, 2))
        .expect("update");
    sink.record(point("b", &[], 1.0, 3)).expect("b");
    assert_eq!(
        sink.record(point("c", &[], 1.0, 4))
            .expect_err("limit")
            .code(),
        "metric_series_limit"
    );
    assert_eq!(sink.series_count(), 2);
    assert_eq!(sink.dropped_limit(), 1);
    assert!(sink.render_prometheus().contains("a{instance_id=\"1\"} 2"));
}

#[test]
fn stale_series_are_pruned_before_the_limit_is_applied() {
    let mut sink = BoundedMetricSink::new(1, 1_000);
    sink.record(point("a", &[], 1.0, 0)).expect("a");
    assert_eq!(sink.series_count(), 1);
    sink.record(point("b", &[], 1.0, 2_000))
        .expect("b after prune");
    assert_eq!(sink.series_count(), 1);
    assert_eq!(sink.pruned(), 1);
}

fn request(address: SocketAddr, raw: &str) -> String {
    let mut stream = TcpStream::connect(address).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    stream.write_all(raw.as_bytes()).expect("write");
    let mut response = String::new();
    stream.read_to_string(&mut response).expect("read");
    response
}

#[test]
fn http_endpoint_serves_metrics_health_and_rejects_other_requests() {
    let mut sink = BoundedMetricSink::new(16, 0);
    sink.record(point("service_threads", &[("service_id", "svc")], 7.0, 1))
        .expect("record");
    let server =
        MetricsHttpServer::start("127.0.0.1:0".parse().unwrap(), Arc::new(sink)).expect("server");
    let address = server.local_addr();

    let metrics = request(address, "GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(metrics.starts_with("HTTP/1.1 200 OK"));
    assert!(metrics.contains("service_threads{service_id=\"svc\"} 7"));

    let health = request(address, "GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(health.starts_with("HTTP/1.1 200 OK"));
    assert!(health.ends_with("ok\n"));

    let missing = request(address, "GET /secret HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(missing.starts_with("HTTP/1.1 404 Not Found"));

    let post = request(address, "POST /metrics HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(post.starts_with("HTTP/1.1 405 Method Not Allowed"));

    let oversized = format!("GET /{} HTTP/1.1\r\n\r\n", "x".repeat(MAX_REQUEST_BYTES));
    let response = request(address, &oversized);
    assert!(response.starts_with("HTTP/1.1 413 Payload Too Large"));

    server.stop();
}
