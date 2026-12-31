//! The lines that logbook receives.

mod common;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};

use common::*;
use serde_json::Value;

struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Every record that logbook was sent, as its `about` and its text.
fn received(logbook: &Receiver) -> Vec<(String, String)> {
    let mut all = Vec::new();
    for request in logbook.requests() {
        let batch: Value = serde_json::from_slice(&request.body).unwrap();
        let records = &batch["resourceLogs"][0]["scopeLogs"][0]["logRecords"];
        for record in records.as_array().unwrap() {
            let attributes = record["attributes"].as_array().unwrap();
            let about = attributes.iter().find(|a| a["key"] == "logbook.about");
            let text = |value: &Value| value.as_str().unwrap().to_string();
            all.push((
                text(&about.unwrap()["value"]["stringValue"]),
                text(&record["body"]["stringValue"]),
            ));
        }
    }
    all
}

#[test]
fn what_pointsman_says_goes_to_logbook() {
    let logbook = Receiver::ok();
    let destination = Receiver::new(|_, _| status(503));
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("config.yaml");
    let yaml = format!(
        "server: {{ listen: '127.0.0.1:0' }}\n\
         storage: {{ path: '{}' }}\n\
         destinations: {{ a: {{ url: '{}', {FAST} }} }}\n\
         routes: [{{ match: {{}}, to: [a] }}]\n\
         logbook: {{ url: 'http://{}' }}\n",
        dir.path().join("data").display(),
        destination.url(),
        logbook.address,
    );
    std::fs::write(&config, yaml).unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_pointsman"))
        .args(["run", config.to_str().unwrap()])
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut running = Running(child);
    let mut said = BufReader::new(running.0.stderr.take().unwrap()).lines();
    let first = said.next().unwrap().unwrap();
    let address = first.strip_prefix("listening on ").unwrap().to_string();
    std::thread::spawn(move || said.for_each(drop));

    let mut stream = TcpStream::connect(address).unwrap();
    let request = "POST /events HTTP/1.1\r\nhost: x\r\nconnection: close\r\ncontent-length: 0\r\n\
                   ce-specversion: 1.0\r\nce-id: 1\r\nce-source: /s\r\nce-type: t\r\n\r\n";
    stream.write_all(request.as_bytes()).unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    assert!(response.starts_with("HTTP/1.1 202"), "{response}");
    let has = |about: &str, start: &str| {
        received(&logbook)
            .iter()
            .any(|(a, text)| a == about && text.starts_with(start))
    };
    eventually("the lines", || {
        has("stationmaster::component/pointsman", "listening on ")
            && has(
                "pointsman:default:destination/a",
                "delivery to `a` is failing",
            )
    });
}
