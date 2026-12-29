//! The real program, with telegraph's stand-in for stationmaster.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};
use telegraph::guard::component;
use telegraph::identity::{Identity, SHORT};
use telegraph::testing::{signs, Stationmaster, TIMES};
use tempfile::TempDir;
use tokio::runtime::Runtime;

use super::{eventually, Receiver};

pub const ORDER: &str =
    "ce-specversion: 1.0\r\nce-id: 1\r\nce-source: /shop\r\nce-type: order.made\r\n";

pub struct Pointsman {
    pub child: Child,
    pub address: String,
    pub log: Arc<Mutex<String>>,
}

impl Drop for Pointsman {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Pointsman {
    pub fn run(config: &PathBuf) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_pointsman"))
            .arg("run")
            .arg(config)
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stderr = BufReader::new(child.stderr.take().unwrap());
        let log = Arc::new(Mutex::new(String::new()));
        let writing = log.clone();
        std::thread::spawn(move || {
            for line in stderr.lines().map_while(Result::ok) {
                *writing.lock().unwrap() += &format!("{line}\n");
            }
        });
        let mut pointsman = Self {
            child,
            address: String::new(),
            log,
        };
        pointsman.says("listening on ");
        let log = pointsman.log.lock().unwrap().clone();
        let mut lines = log.lines();
        let address = lines.find_map(|line| line.strip_prefix("listening on "));
        pointsman.address = address.unwrap().to_string();
        pointsman
    }

    /// Waits for this in its output.
    pub fn says(&self, text: &str) {
        eventually(text, || self.log.lock().unwrap().contains(text));
    }

    /// The whole answer.
    pub fn send(&self, line: &str, headers: &str, body: &str) -> String {
        let mut stream = TcpStream::connect(&self.address).unwrap();
        let length = body.len();
        let request = format!(
            "{line} HTTP/1.1\r\nhost: x\r\nconnection: close\r\ncontent-length: {length}\r\n\
             {headers}\r\n{body}"
        );
        stream.write_all(request.as_bytes()).unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).unwrap();
        answer
    }

    pub fn post(&self, headers: &str) -> u16 {
        self.post_to("/events", headers)
    }

    pub fn post_to(&self, path: &str, headers: &str) -> u16 {
        let answer = self.send(&format!("POST {path}"), headers, "");
        answer[9..12].parse().unwrap()
    }

    pub fn metric(&self, line: &str) {
        let metrics = self.send("GET /metrics", "", "");
        assert!(metrics.contains(line), "{line} is not in {metrics}");
    }
}

/// Runs the real program with telegraph's stand-in for stationmaster.
///
/// It sends every `order.*` to `function`, signed, and to `hook`, which is someone else's.
pub struct Station {
    pub pointsman: Pointsman,
    pub stationmaster: Stationmaster,
    pub runtime: Runtime,
    pub function: Receiver,
    pub hook: Receiver,
    pub config: PathBuf,
    pub yaml: String,
    pub folder: TempDir,
}

impl Station {
    pub fn new(server: &str, more: &str) -> Self {
        let runtime = Runtime::new().unwrap();
        let folder = TempDir::new().unwrap();
        let storage = folder.path().join("data");
        // Its times do not matter: pointsman has its own.
        let stationmaster = Stationmaster::new("pointsman", &storage, folder.path(), TIMES);
        let stationmaster = runtime.block_on(stationmaster);
        let (function, hook) = (Receiver::ok(), Receiver::ok());
        let yaml = format!(
            "server: {{ listen: '127.0.0.1:0'{server} }}\n\
             storage: {{ path: '{}' }}\n\
             stationmaster: {{ url: 'http://{}', public_key: '{}' }}\n\
             destinations:\n  \
               function: {{ url: '{}', sign_for: roundhouse }}\n  \
               hook: {{ url: '{}' }}\n\
             routes: [{{ match: {{ type: 'order.*' }}, to: [function, hook] }}]\n{}",
            storage.display(),
            stationmaster.address,
            stationmaster.identity.key.public(),
            function.url(),
            hook.url(),
            more.replace("FUNCTION", &function.url())
                .replace("HOOK", &hook.url()),
        );
        let config = folder.path().join("config.yaml");
        std::fs::write(&config, &yaml).unwrap();
        Self {
            pointsman: Pointsman::run(&config),
            stationmaster,
            runtime,
            function,
            hook,
            config,
            yaml,
            folder,
        }
    }

    /// `ci` may send events, under these conditions. Returns the header that it sends.
    pub fn allow(&mut self, conditions: Value) -> String {
        self.allow_in("default", conditions)
    }

    pub fn allow_in(&mut self, tenant: &str, conditions: Value) -> String {
        let token = allow(&mut self.stationmaster, tenant, conditions);
        self.settled();
        token
    }

    pub fn settled(&self) {
        self.runtime.block_on(self.stationmaster.settled());
    }
}

/// Tells `stationmaster` that `ci` of this tenant may send events, under these conditions. Returns the
/// header that it sends.
pub fn allow(stationmaster: &mut Stationmaster, tenant: &str, conditions: Value) -> String {
    let policy = json!({"policy": {"applies_to": "holders", "statements": [
        {"effect": "allow", "actions": ["pointsman:SendEvent"],
         "resources": [format!("pointsman:{tenant}:events")], "conditions": conditions}]}});
    let policy = serde_json::from_value(policy).unwrap();
    let policy_name = format!("stationmaster:{tenant}:policy/send");
    let ci = format!("stationmaster:{tenant}:account/ci");
    stationmaster.set(&policy_name, &policy);
    let who = stationmaster.identity(&ci);
    let mut entry = signs(&who, &[]);
    entry.holds = vec![policy_name.parse().unwrap()];
    stationmaster.set(&ci, &entry);
    token(&who, &ci, "pointsman")
}

pub fn token(who: &Identity, subject: &str, to: &str) -> String {
    let token = who.token(&subject.parse().unwrap(), &[&component(to).unwrap()], SHORT);
    format!("Marshalyard-Token: {token}\r\n")
}
