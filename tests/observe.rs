//! Metrics, health, tracing headers and stopping, seen from outside the binary.

mod common;
use common::*;
use telegraph::trace::Context;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tempfile::TempDir;

struct Pointsman {
    child: Child,
    address: String,
    config: PathBuf,
    /// What it has written to stderr after saying where it listens.
    stderr: Arc<Mutex<String>>,
}

impl Drop for Pointsman {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A config with one destination, `a`, for events of type `t`.
fn config(dir: &TempDir, url: &str, storage: &str, destination: &str) -> PathBuf {
    let path = dir.path().join("config.yaml");
    let yaml = format!(
        "server: {{ listen: '127.0.0.1:0' }}\n\
         storage: {{ path: '{}'{storage} }}\n\
         destinations: {{ a: {{ url: '{url}'{destination} }} }}\n\
         routes: [{{ match: {{ type: t }}, to: [a] }}]\n",
        dir.path().join("data").display()
    );
    std::fs::write(&path, yaml).unwrap();
    path
}

impl Pointsman {
    fn run(config: PathBuf) -> Self {
        Self::start(Command::new(env!("CARGO_BIN_EXE_pointsman")), config)
    }

    /// With a lower limit on the files it may have open, as a container usually gives.
    fn run_with_open_files(config: PathBuf, limit: u32) -> Self {
        let mut command = Command::new("sh");
        command
            .arg("-c")
            .arg(format!("ulimit -Sn {limit} && exec \"$0\" \"$@\""))
            .arg(env!("CARGO_BIN_EXE_pointsman"));
        Self::start(command, config)
    }

    fn start(mut command: Command, config: PathBuf) -> Self {
        let mut child = command
            .arg("run")
            .arg(&config)
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stderr = BufReader::new(child.stderr.take().unwrap());
        let mut first = String::new();
        stderr.read_line(&mut first).unwrap();
        // Read on, so that the process never blocks on a full pipe.
        let written = Arc::new(Mutex::new(String::new()));
        let keep = written.clone();
        std::thread::spawn(move || {
            let mut line = String::new();
            while stderr.read_line(&mut line).is_ok_and(|read| read > 0) {
                keep.lock().unwrap().push_str(&line);
                line.clear();
            }
        });
        let address = first.trim().strip_prefix("listening on ").unwrap();
        Self {
            address: address.to_string(),
            child,
            config,
            stderr: written,
        }
    }

    fn exchange(&self, request: &str) -> (u16, String) {
        let mut stream = TcpStream::connect(&self.address).unwrap();
        stream.write_all(request.as_bytes()).unwrap();
        answer(stream)
    }

    fn get(&self, path: &str) -> (u16, String) {
        self.exchange(&format!(
            "GET {path} HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n"
        ))
    }

    fn post(&self, kind: &str, headers: &str) -> u16 {
        self.exchange(&event(kind, headers, "{}")).0
    }

    /// The value of the metric line that starts with `name`, labels included.
    fn metric(&self, name: &str) -> Option<u64> {
        let (status, text) = self.get("/metrics");
        assert_eq!(status, 200, "{text}");
        let mut lines = text.lines();
        let line = lines.find_map(|line| line.strip_prefix(name)?.strip_prefix(' '));
        line.map(|value| value.parse().unwrap())
    }

    fn signal(&self, name: &str) {
        let status = Command::new("kill")
            .args([name, &self.child.id().to_string()])
            .status()
            .unwrap();
        assert!(status.success());
    }

    #[track_caller]
    fn exit(&mut self) -> ExitStatus {
        let start = Instant::now();
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(start.elapsed() < Duration::from_secs(10), "did not exit");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

fn event(kind: &str, headers: &str, body: &str) -> String {
    format!(
        "POST /events HTTP/1.1\r\nhost: x\r\nconnection: close\r\ncontent-length: {}\r\n\
         ce-specversion: 1.0\r\nce-id: 1\r\nce-source: /s\r\nce-type: {kind}\r\n{headers}\r\n{body}",
        body.len()
    )
}

fn answer(mut stream: TcpStream) -> (u16, String) {
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let status = response.split(' ').nth(1).unwrap().parse().unwrap();
    let body = response.split_once("\r\n\r\n").unwrap().1.to_string();
    (status, body)
}

#[test]
fn health_and_readiness_are_served_without_a_token() {
    let dir = TempDir::new().unwrap();
    let path = config(&dir, "http://127.0.0.1:1/in", "", "");
    let text = std::fs::read_to_string(&path).unwrap();
    let guarded = text.replace("0' }", "0', auth: { bearer_token: secret } }");
    std::fs::write(&path, guarded).unwrap();
    let pointsman = Pointsman::run(path);
    assert_eq!(pointsman.get("/healthz").0, 200);
    assert_eq!(pointsman.get("/readyz").0, 200);
    assert_eq!(pointsman.get("/metrics").0, 200);
}

#[test]
fn readiness_fails_while_the_disk_is_full() {
    let dir = TempDir::new().unwrap();
    let small = ", max_disk: 1KiB";
    let pointsman = Pointsman::run(config(&dir, "http://127.0.0.1:1/in", small, ""));
    // Less room than the largest event allowed.
    let (status, why) = pointsman.get("/readyz");
    assert_eq!(status, 503);
    assert!(why.contains("disk"), "{why}");
    assert_eq!(pointsman.get("/healthz").0, 200);
}

#[test]
fn metrics_count_what_came_in_and_what_became_of_it() {
    let receiver = Receiver::new(|number, _| status(if number == 1 { 503 } else { 200 }));
    let dir = TempDir::new().unwrap();
    let pointsman = Pointsman::run(config(&dir, &receiver.url(), "", ""));
    assert_eq!(pointsman.post("t", ""), 202);
    assert_eq!(pointsman.post("other", ""), 422);
    eventually("delivered", || receiver.requests().len() == 2);
    settle();
    let metric = |name: &str| pointsman.metric(name);
    assert_eq!(
        metric(r#"pointsman_ingest_requests_total{tenant="default",status="202"}"#),
        Some(1)
    );
    assert_eq!(
        metric(r#"pointsman_ingest_requests_total{tenant="default",status="422"}"#),
        Some(1)
    );
    let deliveries = |result: &str| {
        metric(&format!(
            r#"pointsman_deliveries_total{{tenant="default",destination="a",result="{result}"}}"#
        ))
    };
    assert_eq!(deliveries("failed"), Some(1));
    assert_eq!(deliveries("delivered"), Some(1));
    assert_eq!(
        metric(r#"pointsman_retries_pending{tenant="default",destination="a"}"#),
        Some(0)
    );
    assert_eq!(
        metric(r#"pointsman_unread_records{tenant="default",destination="a"}"#),
        Some(0)
    );
    assert!(metric("pointsman_disk_used_bytes").unwrap() > 0);
    assert_eq!(metric("pointsman_disk_limit_bytes"), Some(2 << 30));
    let (_, text) = pointsman.get("/metrics");
    assert!(
        text.contains("# TYPE pointsman_deliveries_total counter"),
        "{text}"
    );
}

#[test]
fn metrics_show_events_given_up_on_and_waiting() {
    let receiver = Receiver::new(|_, _| status(400));
    let dir = TempDir::new().unwrap();
    let pointsman = Pointsman::run(config(&dir, &receiver.url(), "", ""));
    pointsman.post("t", "");
    let letters = r#"pointsman_dead_lettered_total{tenant="default",destination="a"}"#;
    eventually("dead-lettered", || pointsman.metric(letters) == Some(1));
    let rejected =
        r#"pointsman_deliveries_total{tenant="default",destination="a",result="rejected"}"#;
    assert_eq!(pointsman.metric(rejected), Some(1));

    let dir = TempDir::new().unwrap();
    let waiting = ", retry: { backoff: 1m }";
    let pointsman = Pointsman::run(config(&dir, "http://127.0.0.1:1/in", "", waiting));
    pointsman.post("t", "");
    let pending = r#"pointsman_retries_pending{tenant="default",destination="a"}"#;
    eventually("waiting", || pointsman.metric(pending) == Some(1));

    let dir = TempDir::new().unwrap();
    let dropping = ", on_failure: drop";
    let pointsman = Pointsman::run(config(&dir, &receiver.url(), "", dropping));
    pointsman.post("t", "");
    let dropped = r#"pointsman_dropped_total{tenant="default",destination="a"}"#;
    eventually("dropped", || pointsman.metric(dropped) == Some(1));
}

#[test]
fn metrics_count_reloads() {
    let dir = TempDir::new().unwrap();
    let pointsman = Pointsman::run(config(&dir, "http://127.0.0.1:1/in", "", ""));
    let reloads = |result: &str| {
        pointsman.metric(&format!(
            r#"pointsman_config_reloads_total{{result="{result}"}}"#
        ))
    };
    assert_eq!(reloads("refused"), Some(0));
    pointsman.signal("-HUP");
    eventually("applied", || reloads("applied") == Some(1));
    std::fs::write(&pointsman.config, "nonsense").unwrap();
    pointsman.signal("-HUP");
    eventually("refused", || reloads("refused") == Some(1));
}

#[test]
fn trace_headers_are_passed_on_to_the_destination() {
    let receiver = Receiver::ok();
    let dir = TempDir::new().unwrap();
    let pointsman = Pointsman::run(config(&dir, &receiver.url(), "", ""));
    let parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    pointsman.post(
        "t",
        &format!("traceparent: {parent}\r\ntracestate: a=1\r\n"),
    );
    eventually("delivered", || receiver.requests().len() == 1);
    pointsman.post("t", "");
    eventually("delivered", || receiver.requests().len() == 2);
    let requests = receiver.requests();
    assert_eq!(requests[0].headers["traceparent"], parent);
    assert_eq!(requests[0].headers["tracestate"], "a=1");
    // Transport headers, so not attributes of the event.
    assert!(!requests[0].headers.contains_key("ce-traceparent"));
    assert!(!requests[1].headers.contains_key("traceparent"));
}

#[test]
fn stopping_finishes_what_is_in_progress_and_nothing_is_sent_twice() {
    let receiver = Receiver::new(|_, _| Reply {
        status: 200,
        delay: Duration::from_millis(800),
        ..Reply::default()
    });
    let dir = TempDir::new().unwrap();
    let path = config(&dir, &receiver.url(), "", "");
    let mut pointsman = Pointsman::run(path.clone());
    assert_eq!(pointsman.post("t", ""), 202);
    eventually("being delivered", || receiver.requests().len() == 1);

    // A request whose body is still on its way.
    let request = event("other", "", "{}");
    let mut slow = TcpStream::connect(&pointsman.address).unwrap();
    slow.write_all(&request.as_bytes()[..request.len() - 2])
        .unwrap();
    std::thread::sleep(Duration::from_millis(100));

    pointsman.signal("-TERM");
    std::thread::sleep(Duration::from_millis(200));
    assert!(
        TcpStream::connect(&pointsman.address).is_err(),
        "still accepting"
    );
    slow.write_all(b"{}").unwrap();
    assert_eq!(answer(slow).0, 422);
    assert!(pointsman.exit().success());

    let _again = Pointsman::run(path);
    settle();
    assert_eq!(receiver.requests().len(), 1);
}

#[test]
fn a_second_signal_stops_at_once() {
    let receiver = Receiver::new(|_, _| Reply {
        status: 200,
        delay: Duration::from_secs(60),
        ..Reply::default()
    });
    let dir = TempDir::new().unwrap();
    let mut pointsman = Pointsman::run(config(&dir, &receiver.url(), "", ", timeout: 30s"));
    pointsman.post("t", "");
    eventually("being delivered", || receiver.requests().len() == 1);
    pointsman.signal("-INT");
    std::thread::sleep(Duration::from_millis(200));
    assert!(
        pointsman.child.try_wait().unwrap().is_none(),
        "did not wait"
    );
    pointsman.signal("-INT");
    pointsman.exit();
}

// Tracing: the spans a collector receives, and the context a receiver is given.

const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const PARENT: &str = "00f067aa0ba902b7";

/// A config with tracing to `collector` added.
fn traced(dir: &TempDir, url: &str, collector: &str, sample: &str, destination: &str) -> PathBuf {
    let path = config(dir, url, "", destination);
    let mut yaml = std::fs::read_to_string(&path).unwrap();
    yaml += &format!("tracing: {{ endpoint: '{collector}', sample: {sample} }}\n");
    std::fs::write(&path, yaml).unwrap();
    path
}

/// Stops the process, which sends what is queued, and returns every span the collector got.
fn spans_after_stopping(mut pointsman: Pointsman, collector: &Receiver) -> Vec<serde_json::Value> {
    pointsman.signal("-TERM");
    pointsman.exit();
    collector
        .requests()
        .iter()
        .flat_map(|request| {
            let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
            assert_eq!(request.headers["content-type"], "application/json");
            let scopes = body["resourceSpans"][0]["scopeSpans"]
                .as_array()
                .unwrap()
                .clone();
            scopes
                .into_iter()
                .flat_map(|scope| scope["spans"].as_array().unwrap().clone())
        })
        .collect()
}

fn attribute<'a>(span: &'a serde_json::Value, key: &str) -> Option<&'a serde_json::Value> {
    let all = span["attributes"].as_array().unwrap();
    all.iter().find(|a| a["key"] == key).map(|a| &a["value"])
}

#[test]
fn a_request_and_its_delivery_are_spans_of_the_trace_it_arrived_with() {
    let (collector, receiver) = (Receiver::ok(), Receiver::ok());
    let dir = TempDir::new().unwrap();
    let path = traced(&dir, &receiver.url(), &collector.url(), "0", "");
    let pointsman = Pointsman::run(path);
    let parent = format!("00-{TRACE}-{PARENT}-01");
    pointsman.post(
        "t",
        &format!("traceparent: {parent}\r\ntracestate: a=1\r\n"),
    );
    eventually("delivered", || receiver.requests().len() == 1);
    let delivered = receiver.requests()[0].headers.clone();

    let spans = spans_after_stopping(pointsman, &collector);
    assert_eq!(spans.len(), 2, "{spans:?}");
    let server = spans.iter().find(|s| s["name"] == "POST /events").unwrap();
    let client = spans.iter().find(|s| s["name"] == "deliver a").unwrap();
    assert_eq!(
        (server["kind"].as_u64(), client["kind"].as_u64()),
        (Some(2), Some(3))
    );
    assert!(spans.iter().all(|s| s["traceId"] == TRACE));
    assert_eq!(server["parentSpanId"], PARENT);
    assert_eq!(client["parentSpanId"], server["spanId"]);
    assert_eq!(
        attribute(server, "http.response.status_code").unwrap()["intValue"],
        "202"
    );
    assert_eq!(
        attribute(server, "cloudevents.event.id").unwrap()["stringValue"],
        "1"
    );
    assert_eq!(
        attribute(server, "cloudevents.event.type").unwrap()["stringValue"],
        "t"
    );
    assert_eq!(
        attribute(client, "pointsman.destination").unwrap()["stringValue"],
        "a"
    );
    assert_eq!(
        attribute(client, "pointsman.attempt").unwrap()["intValue"],
        "1"
    );
    assert_eq!(
        attribute(client, "http.response.status_code").unwrap()["intValue"],
        "200"
    );
    assert!(server.get("status").is_none() && client.get("status").is_none());
    let (start, end) = (&client["startTimeUnixNano"], &client["endTimeUnixNano"]);
    assert!(
        end.as_str().unwrap().parse::<u64>().unwrap() >= start.as_str().unwrap().parse().unwrap()
    );

    // The receiver is given the attempt's own context, and the tracestate that came with it.
    let id = client["spanId"].as_str().unwrap();
    assert_eq!(delivered["traceparent"], format!("00-{TRACE}-{id}-01"));
    assert_eq!(delivered["tracestate"], "a=1");
}

#[test]
fn a_trace_that_was_not_sampled_is_passed_on_but_records_nothing() {
    let (collector, receiver) = (Receiver::ok(), Receiver::ok());
    let dir = TempDir::new().unwrap();
    // Sampling everything that starts here does not override the caller's choice.
    let path = traced(&dir, &receiver.url(), &collector.url(), "1", "");
    let pointsman = Pointsman::run(path);
    pointsman.post("t", &format!("traceparent: 00-{TRACE}-{PARENT}-00\r\n"));
    eventually("delivered", || receiver.requests().len() == 1);
    let sent = receiver.requests()[0].headers["traceparent"].clone();

    assert!(spans_after_stopping(pointsman, &collector).is_empty());
    assert!(collector.requests().is_empty());
    assert!(
        sent.starts_with(&format!("00-{TRACE}-")) && sent.ends_with("-00"),
        "{sent}"
    );
    assert!(!sent.contains(PARENT));
}

#[test]
fn a_request_with_no_trace_starts_one_at_the_sample_rate() {
    for (sample, recorded) in [("1", true), ("0", false)] {
        let (collector, receiver) = (Receiver::ok(), Receiver::ok());
        let dir = TempDir::new().unwrap();
        let path = traced(&dir, &receiver.url(), &collector.url(), sample, "");
        let pointsman = Pointsman::run(path);
        // A header that is not a valid `traceparent` is the same as none, and so is its state.
        pointsman.post("t", "traceparent: nonsense\r\ntracestate: a=1\r\n");
        eventually("delivered", || receiver.requests().len() == 1);
        let headers = receiver.requests()[0].headers.clone();

        let spans = spans_after_stopping(pointsman, &collector);
        let flag = if recorded { "01" } else { "00" };
        let sent = Context::parse(&headers["traceparent"]).expect("a valid traceparent");
        assert_eq!(sent.sampled, recorded);
        assert!(headers["traceparent"].ends_with(&format!("-{flag}")));
        assert!(!headers.contains_key("tracestate"));
        assert_eq!(spans.len(), if recorded { 2 } else { 0 });
        if recorded {
            let server = spans.iter().find(|s| s["name"] == "POST /events").unwrap();
            assert!(server.get("parentSpanId").is_none());
            assert!(spans.iter().all(|s| s["traceId"] == hex(&sent.trace_id)));
        }
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[test]
fn a_refused_request_still_has_a_span_that_says_so() {
    let (collector, receiver) = (Receiver::ok(), Receiver::ok());
    let dir = TempDir::new().unwrap();
    let path = traced(&dir, &receiver.url(), &collector.url(), "1", "");
    let pointsman = Pointsman::run(path);
    assert_eq!(pointsman.post("unrouted", ""), 422);
    let spans = spans_after_stopping(pointsman, &collector);
    assert_eq!(spans.len(), 1);
    assert_eq!(
        attribute(&spans[0], "http.response.status_code").unwrap()["intValue"],
        "422"
    );
    assert_eq!(spans[0]["status"]["code"], 2);
    assert_eq!(spans[0]["status"]["message"], "answered 422");
}

#[test]
fn every_attempt_is_a_span_and_a_failed_one_says_why() {
    let collector = Receiver::ok();
    let receiver = Receiver::new(|n, _| status(if n == 1 { 503 } else { 200 }));
    let dir = TempDir::new().unwrap();
    let retry = ", retry: { backoff: 10ms, max_backoff: 20ms }";
    let path = traced(&dir, &receiver.url(), &collector.url(), "1", retry);
    let pointsman = Pointsman::run(path);
    pointsman.post("t", "");
    eventually("retried", || receiver.requests().len() == 2);
    let sent: Vec<String> = receiver
        .requests()
        .iter()
        .map(|r| r.headers["traceparent"].clone())
        .collect();

    let spans = spans_after_stopping(pointsman, &collector);
    let server = spans.iter().find(|s| s["name"] == "POST /events").unwrap();
    let mut attempts: Vec<_> = spans.iter().filter(|s| s["name"] == "deliver a").collect();
    attempts.sort_by_key(|s| {
        attribute(s, "pointsman.attempt").unwrap()["intValue"]
            .as_str()
            .unwrap()
            .to_string()
    });
    assert_eq!(attempts.len(), 2);
    // Siblings under the span that took the event in, each with its own id.
    assert!(attempts
        .iter()
        .all(|s| s["parentSpanId"] == server["spanId"]));
    assert_ne!(attempts[0]["spanId"], attempts[1]["spanId"]);
    assert_eq!(attempts[0]["status"]["message"], "status 503");
    assert_eq!(
        attribute(attempts[0], "http.response.status_code").unwrap()["intValue"],
        "503"
    );
    assert!(attempts[1].get("status").is_none());
    for (header, span) in sent.iter().zip(&attempts) {
        assert!(
            header.contains(span["spanId"].as_str().unwrap()),
            "{header}"
        );
    }
}

#[test]
fn a_collector_that_is_down_costs_spans_and_nothing_else() {
    let receiver = Receiver::ok();
    let dir = TempDir::new().unwrap();
    let path = traced(
        &dir,
        &receiver.url(),
        "http://127.0.0.1:1/v1/traces",
        "1",
        "",
    );
    let pointsman = Pointsman::run(path);
    assert_eq!(pointsman.post("t", ""), 202);
    eventually("delivered", || receiver.requests().len() == 1);
    // Sent every five seconds.
    let dropped = || pointsman.metric(r#"pointsman_spans_total{result="dropped"}"#);
    eventually("dropped", || dropped() == Some(2));
    assert_eq!(
        pointsman.metric(r#"pointsman_spans_total{result="exported"}"#),
        Some(0)
    );
    assert!(pointsman
        .stderr
        .lock()
        .unwrap()
        .contains("cannot send spans to the collector"));
    assert_eq!(pointsman.post("t", ""), 202);
}

#[test]
fn spans_are_counted_when_they_reach_the_collector() {
    let (collector, receiver) = (Receiver::ok(), Receiver::ok());
    let dir = TempDir::new().unwrap();
    let path = traced(&dir, &receiver.url(), &collector.url(), "1", "");
    let pointsman = Pointsman::run(path);
    pointsman.post("t", "");
    eventually("exported", || {
        pointsman.metric(r#"pointsman_spans_total{result="exported"}"#) == Some(2)
    });
    assert_eq!(
        pointsman.metric(r#"pointsman_spans_total{result="dropped"}"#),
        Some(0)
    );
}

#[test]
fn nothing_about_spans_is_reported_with_tracing_off() {
    let receiver = Receiver::ok();
    let dir = TempDir::new().unwrap();
    let pointsman = Pointsman::run(config(&dir, &receiver.url(), "", ""));
    pointsman.post("t", "");
    assert_eq!(pointsman.metric("pointsman_spans_total"), None);
    assert!(!pointsman.stderr.lock().unwrap().contains("tracing"));
}

#[test]
fn a_reload_that_changes_tracing_is_refused() {
    let (collector, receiver) = (Receiver::ok(), Receiver::ok());
    let dir = TempDir::new().unwrap();
    let path = traced(&dir, &receiver.url(), &collector.url(), "0.5", "");
    let pointsman = Pointsman::run(path.clone());
    let reloads = |result: &str| {
        pointsman.metric(&format!(
            r#"pointsman_config_reloads_total{{result="{result}"}}"#
        ))
    };
    let yaml = std::fs::read_to_string(&path).unwrap();
    std::fs::write(&path, yaml.replace("sample: 0.5", "sample: 0.7")).unwrap();
    pointsman.signal("-HUP");
    eventually("refused", || reloads("refused") == Some(1));
    assert_eq!(reloads("applied"), Some(0));
    assert!(pointsman
        .stderr
        .lock()
        .unwrap()
        .contains("tracing cannot change without a restart"));
}

#[test]
fn a_line_about_an_event_given_up_on_has_its_trace_id() {
    let receiver = Receiver::new(|_, _| status(400));
    let dir = TempDir::new().unwrap();
    // Off, so the trace id is the one that came with the request.
    let pointsman = Pointsman::run(config(&dir, &receiver.url(), "", ""));
    pointsman.post("t", &format!("traceparent: 00-{TRACE}-{PARENT}-01\r\n"));
    eventually("logged", || {
        pointsman.stderr.lock().unwrap().contains("dead-lettered")
    });
    let log = pointsman.stderr.lock().unwrap().clone();
    let line = log
        .lines()
        .find(|line| line.contains("dead-lettered"))
        .unwrap();
    assert!(
        line.contains("event `1` for `a`") && line.contains("status 400"),
        "{line}"
    );
    assert!(line.ends_with(&format!("trace_id={TRACE}")), "{line}");
    assert!(
        log.lines()
            .any(|l| l.contains("is failing") && l.ends_with(&format!("trace_id={TRACE}"))),
        "{log}"
    );
}

/// Posts a 1 KiB event on a connection that stays open, and returns the status.
fn post_keeping_open(stream: &mut TcpStream) -> Result<u16, std::io::Error> {
    let body = "x".repeat(1024);
    let request = format!(
        "POST /events HTTP/1.1\r\nhost: x\r\ncontent-length: {}\r\nce-specversion: 1.0\r\n\
         ce-id: 1\r\nce-source: /s\r\nce-type: t\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes())?;
    let mut head = Vec::new();
    let mut byte = [0];
    while !head.ends_with(b"\r\n\r\n") {
        stream.read_exact(&mut byte)?;
        head.push(byte[0]);
    }
    let head = String::from_utf8(head).unwrap();
    Ok(head.split(' ').nth(1).unwrap().parse().unwrap())
}

#[test]
#[cfg_attr(not(target_os = "linux"), ignore = "the limit is only read on Linux")]
fn running_out_of_open_files_does_not_stop_it() {
    let receiver = Receiver::ok();
    let dir = TempDir::new().unwrap();
    // Small segments, so that the log must open new files while the connections are held.
    let path = config(
        &dir,
        &receiver.url(),
        ", max_disk: 256KiB",
        ", concurrency: 4",
    );
    let pointsman = Pointsman::run_with_open_files(path, 128);
    let mut busy = TcpStream::connect(&pointsman.address).unwrap();
    busy.set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    assert_eq!(post_keeping_open(&mut busy).unwrap(), 202);
    // More than the limit has files for, so the server may not accept them all. The others have to fit
    // where connections wait to be accepted, 128 on most systems: connecting would take seconds
    // otherwise, and the busy connection would be closed for being silent.
    let idle: Vec<TcpStream> = (0..140)
        .map(|_| {
            TcpStream::connect(&pointsman.address).unwrap_or_else(|problem| {
                panic!("{problem}; it wrote:\n{}", pointsman.stderr.lock().unwrap())
            })
        })
        .collect();
    std::thread::sleep(Duration::from_millis(500));
    for number in 0..150 {
        let status = post_keeping_open(&mut busy).unwrap_or_else(|problem| {
            panic!(
                "event {number}: {problem}; it wrote:\n{}",
                pointsman.stderr.lock().unwrap()
            )
        });
        assert_eq!(status, 202, "event {number}");
    }
    drop(idle);
    assert_eq!(pointsman.get("/healthz").0, 200);
    let log = pointsman.stderr.lock().unwrap().clone();
    assert!(!log.contains("fatal"), "{log}");
}
