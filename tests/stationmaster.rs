//! Who may send an event when stationmaster is asked, and how deliveries are signed. With the real
//! program, and telegraph's stand-in for stationmaster.

mod common;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};
use telegraph::guard::component;
use telegraph::identity::{Identity, Signer, Signers, SHORT};
use telegraph::testing::{signs, Stationmaster, TIMES};
use tempfile::TempDir;
use tokio::runtime::Runtime;

use common::{eventually, Receiver};

const CI: &str = "stationmaster:default:account/ci";
const ORDER: &str =
    "ce-specversion: 1.0\r\nce-id: 1\r\nce-source: /shop\r\nce-type: order.made\r\n";

struct Pointsman {
    child: Child,
    address: String,
    log: Arc<Mutex<String>>,
}

impl Drop for Pointsman {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Pointsman {
    fn run(config: &PathBuf) -> Self {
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
    fn says(&self, text: &str) {
        eventually(text, || self.log.lock().unwrap().contains(text));
    }

    /// The whole answer.
    fn send(&self, line: &str, headers: &str, body: &str) -> String {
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

    fn post(&self, headers: &str) -> u16 {
        self.send("POST /events", headers, "")[9..12]
            .parse()
            .unwrap()
    }

    fn metric(&self, line: &str) {
        let metrics = self.send("GET /metrics", "", "");
        assert!(metrics.contains(line), "{line} is not in {metrics}");
    }
}

/// A pointsman that sends every `order.*` to `function`, signed, and to `hook`, which is someone else's.
struct Station {
    pointsman: Pointsman,
    stationmaster: Stationmaster,
    runtime: Runtime,
    function: Receiver,
    hook: Receiver,
    config: PathBuf,
    yaml: String,
    _folder: TempDir,
}

impl Station {
    fn new(server: &str) -> Self {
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
             routes: [{{ match: {{ type: 'order.*' }}, to: [function, hook] }}]\n",
            storage.display(),
            stationmaster.address,
            stationmaster.identity.key.public(),
            function.url(),
            hook.url(),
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
            _folder: folder,
        }
    }

    /// `ci` may send events, under these conditions. Returns the header that it sends.
    fn allow(&mut self, conditions: Value) -> String {
        let policy = json!({"policy": {"applies_to": "holders", "statements": [
            {"effect": "allow", "actions": ["pointsman:SendEvent"],
             "resources": ["pointsman:default:events"], "conditions": conditions}]}});
        let policy = serde_json::from_value(policy).unwrap();
        self.stationmaster
            .set("stationmaster:default:policy/send", &policy);
        let who = self.stationmaster.identity(CI);
        let mut ci = signs(&who, &[]);
        ci.holds = vec!["stationmaster:default:policy/send".parse().unwrap()];
        self.stationmaster.set(CI, &ci);
        self.settled();
        token(&who, CI, "pointsman")
    }

    fn settled(&self) {
        self.runtime.block_on(self.stationmaster.settled());
    }
}

fn token(who: &Identity, subject: &str, to: &str) -> String {
    let token = who.token(&subject.parse().unwrap(), &[&component(to).unwrap()], SHORT);
    format!("Marshalyard-Token: {token}\r\n")
}

#[test]
fn only_those_whom_a_policy_lets_may_send() {
    let mut station = Station::new("");
    let ci = station.allow(json!({"event.type": ["order.*"], "event.source": ["/shop"]}));
    let pointsman = &station.pointsman;
    assert_eq!(pointsman.post(&format!("{ci}{ORDER}")), 202);
    // Ordinary tools can send it like this.
    let bearer = ci.replace("Marshalyard-Token: ", "Authorization: Bearer ");
    assert_eq!(pointsman.post(&format!("{bearer}{ORDER}")), 202);

    let other = ORDER.replace("/shop", "/bank");
    assert_eq!(pointsman.post(&format!("{ci}{other}")), 403);
    // Whether a route matches is not said to those who may not send.
    let other = ORDER.replace("order.made", "salary.paid");
    assert_eq!(pointsman.post(&format!("{ci}{other}")), 403);
    // The conditions are about the event itself, wherever its attributes are.
    let json = |source: &str| {
        let headers =
            format!("{ci}content-type: application/cloudevents+json\r\nce-source: /shop\r\n");
        let body = json!({"specversion": "1.0", "id": "2", "type": "order.made", "source": source});
        let answer = pointsman.send("POST /events", &headers, &body.to_string());
        answer[9..12].to_string()
    };
    assert_eq!(
        (json("/shop").as_str(), json("/bank").as_str()),
        ("202", "403")
    );

    let stranger = station
        .stationmaster
        .identity("stationmaster:default:account/eve");
    let eve = token(&stranger, "stationmaster:default:account/eve", "pointsman");
    assert_eq!(pointsman.post(&format!("{eve}{ORDER}")), 401);
    let ours = station.stationmaster.identity(CI);
    let elsewhere = token(&ours, CI, "roundhouse");
    assert_eq!(pointsman.post(&format!("{elsewhere}{ORDER}")), 401);
    let answer = pointsman.send("POST /events", ORDER, "");
    assert!(answer.starts_with("HTTP/1.1 401"), "{answer}");
    assert!(
        answer.to_lowercase().contains("www-authenticate: bearer"),
        "{answer}"
    );

    eventually("three events arrive", || station.hook.requests().len() == 3);
    pointsman.metric("pointsman_access_checks_total{result=\"allowed\"} 3\n");
    pointsman.metric("pointsman_access_checks_total{result=\"denied\"} 3\n");
    pointsman.metric("pointsman_access_checks_total{result=\"unknown\"} 3\n");
    pointsman.metric("pointsman_stationmaster_connected 1\n");
    pointsman.says("may not pointsman:SendEvent on pointsman:default:events: ");
    pointsman.says("stationmaster::component/pointsman has the public key");
}

#[test]
fn a_delivery_says_which_destination_it_is_for() {
    let mut station = Station::new("");
    let ci = station.allow(json!({}));
    assert_eq!(station.pointsman.post(&format!("{ci}{ORDER}")), 202);
    eventually("both arrive", || {
        station.function.requests().len() == 1 && station.hook.requests().len() == 1
    });
    // A token would let whoever is behind the hook call the functions.
    let hook = &station.hook.requests()[0].headers;
    assert!(!hook.contains_key("marshalyard-token") && !hook.contains_key("authorization"));

    let function = &station.function.requests()[0].headers;
    let given = &function["marshalyard-token"];
    assert!(
        !ci.contains(given.as_str()),
        "the sender's own token was passed on"
    );
    let key = station._folder.path().join("data/identity.key");
    let key = telegraph::identity::Key::open(&key).unwrap();
    let signers = Signers::new([Signer {
        name: component("pointsman").unwrap(),
        key: key.public().clone(),
        speaks_for: vec![("pointsman".into(), "destination".into())],
        longest: SHORT,
    }]);
    let caller = signers.check(given, &component("roundhouse").unwrap());
    let caller = caller.unwrap().name;
    assert_eq!(caller.as_str(), "pointsman:default:destination/function");
    assert!(signers
        .check(given, &component("pointsman").unwrap())
        .is_err());
}

#[test]
fn the_old_token_works_until_it_is_removed() {
    let mut station = Station::new(", auth: { bearer_token: old }");
    let old = "Authorization: Bearer old\r\n";
    assert_eq!(station.pointsman.post(&format!("{old}{ORDER}")), 202);
    let ci = station.allow(json!({}));
    assert_eq!(station.pointsman.post(&format!("{ci}{ORDER}")), 202);
    let wrong = "Authorization: Bearer ole\r\n";
    assert_eq!(station.pointsman.post(&format!("{wrong}{ORDER}")), 401);
    station
        .pointsman
        .metric("pointsman_old_token_requests_total 1\n");
    station
        .pointsman
        .says("the single token still lets anyone in");
}

#[test]
fn it_goes_on_without_stationmaster() {
    let mut station = Station::new("");
    let ci = station.allow(json!({}));
    let send = |pointsman: &Pointsman| pointsman.post(&format!("{ci}{ORDER}"));
    let changed = station.yaml.replace("http://127", "http://localhost:1/127");
    std::fs::write(&station.config, changed).unwrap();
    let id = station.pointsman.child.id().to_string();
    assert!(Command::new("kill")
        .args(["-HUP", &id])
        .status()
        .unwrap()
        .success());
    station
        .pointsman
        .says("stationmaster cannot change without a restart");
    drop(station.stationmaster);
    assert_eq!(send(&station.pointsman), 202);
    // From its copy, after a restart.
    drop(station.pointsman);
    std::fs::write(&station.config, &station.yaml).unwrap();
    let again = Pointsman::run(&station.config);
    assert_eq!(send(&again), 202);
    assert_eq!(again.post(ORDER), 401);
    eventually("signed as before", || {
        let all = station.function.requests();
        all.len() >= 2
            && all
                .iter()
                .all(|r| r.headers.contains_key("marshalyard-token"))
    });
}

#[test]
fn before_it_has_heard_of_anyone_senders_should_try_again() {
    let folder = TempDir::new().unwrap();
    let config = folder.path().join("config.yaml");
    let yaml = format!(
        "server: {{ listen: '127.0.0.1:0' }}\nstorage: {{ path: '{}' }}\n\
         stationmaster: {{ url: 'http://127.0.0.1:1', public_key: {} }}\n\
         destinations: {{ a: {{ url: 'http://127.0.0.1:1/in' }} }}\n\
         routes: [{{ match: {{}}, to: [a] }}]\n",
        folder.path().join("data").display(),
        "ab".repeat(32),
    );
    std::fs::write(&config, yaml).unwrap();
    let pointsman = Pointsman::run(&config);
    assert_eq!(pointsman.post(ORDER), 503);
    assert!(pointsman
        .send("GET /readyz", "", "")
        .starts_with("HTTP/1.1 200"));
    pointsman.metric("pointsman_stationmaster_connected 0\n");
}
