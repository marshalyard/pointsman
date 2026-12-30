//! Destinations and routes that signalbox says there are, with a signalbox and a stationmaster that do
//! what the test says.

mod common;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use telegraph::connection::Health;
use telegraph::testing::{Followed, Stationmaster, TIMES};
use tempfile::TempDir;
use tokio::runtime::Runtime;

use common::program::*;
use common::{eventually, settle, status, Receiver};

struct Yard {
    pointsman: Option<Pointsman>,
    signalbox: Followed,
    stationmaster: Stationmaster,
    /// Where pointsman keeps what it has.
    storage: PathBuf,
    config: PathBuf,
    /// Without what says where destinations come from.
    base: String,
    /// The header of one who may send in `default`, and of one in `shop`.
    ci: String,
    shop: String,
    runtime: Runtime,
    _folder: TempDir,
}

impl Yard {
    /// Everything but pointsman.
    fn without_pointsman() -> Self {
        let runtime = Runtime::new().unwrap();
        let folder = TempDir::new().unwrap();
        let storage = folder.path().join("data");
        let stationmaster = Stationmaster::new("pointsman", &storage, folder.path(), TIMES);
        let mut stationmaster = runtime.block_on(stationmaster);
        let signalbox = Followed::new("signalbox", "pointsman", &storage, folder.path(), TIMES);
        let signalbox = runtime.block_on(signalbox);
        let ci = allow(&mut stationmaster, "default", json!({}));
        let shop = allow(&mut stationmaster, "shop", json!({}));
        let base = format!(
            "server: {{ listen: '127.0.0.1:0' }}\n\
             storage: {{ path: '{}' }}\n\
             stationmaster: {{ url: 'http://{}', public_key: '{}' }}\n",
            storage.display(),
            stationmaster.address,
            stationmaster.identity.key.public(),
        );
        Self {
            pointsman: None,
            signalbox,
            stationmaster,
            storage,
            config: folder.path().join("config.yaml"),
            base,
            ci,
            shop,
            runtime,
            _folder: folder,
        }
    }

    fn new() -> Self {
        let mut yard = Self::without_pointsman();
        yard.start();
        yard
    }

    fn connection(&self) -> String {
        format!(
            "signalbox: {{ url: 'http://{}', public_key: '{}' }}\n",
            self.signalbox.address,
            self.signalbox.identity.key.public()
        )
    }

    fn start(&mut self) {
        let text = self.base.clone() + &self.connection();
        self.start_with(&text);
        let ci = self.ci.clone();
        // Nothing matches it.
        eventually("the list arrives", || {
            self.pointsman().post(&format!("{ci}{PING}")) == 422
        });
    }

    fn start_with(&mut self, config: &str) {
        std::fs::write(&self.config, config).unwrap();
        let pointsman = Pointsman::run(&self.config);
        self.pointsman = Some(pointsman);
        // Until it knows who may send.
        let ci = self.ci.clone();
        eventually("it knows the policies", || {
            let status = self.pointsman().post(&format!("{ci}{PING}"));
            [202, 422].contains(&status) || status == 503 && self.lacks_the_list()
        });
    }

    fn lacks_the_list(&self) -> bool {
        let answer = self.pointsman().send("GET /readyz", "", "");
        answer.contains("signalbox")
    }

    fn stop(&mut self) {
        self.pointsman = None;
    }

    fn pointsman(&self) -> &Pointsman {
        self.pointsman.as_ref().expect("it runs")
    }

    fn set(&mut self, tenant: &str, name: &str, spec: Value) {
        let name = format!("pointsman:{tenant}:subscription/{name}");
        self.signalbox.set("subscription", &name, spec);
        self.runtime.block_on(self.signalbox.settled());
    }

    fn remove(&mut self, tenant: &str, name: &str) {
        let name = format!("pointsman:{tenant}:subscription/{name}");
        self.signalbox.remove("subscription", &name);
        self.runtime.block_on(self.signalbox.settled());
    }

    /// How many changes pointsman still works on.
    fn working(&self) -> usize {
        self.signalbox.feed.seen().working.len()
    }

    fn refused(&self) -> Vec<String> {
        let refused = self.signalbox.feed.seen().refused;
        refused.into_iter().map(|refusal| refusal.reason).collect()
    }

    /// Sends an event of this type, and gives the status.
    fn send(&self, path: &str, token: &str, kind: &str) -> u16 {
        let event = ORDER.replace("order.made", kind);
        self.pointsman().post_to(path, &format!("{token}{event}"))
    }

    /// Sends one in `default`, which has to be accepted.
    fn order(&self, kind: &str) {
        assert_eq!(self.send("/events", &self.ci, kind), 202);
    }
}

const PING: &str = "ce-specversion: 1.0\r\nce-id: 0\r\nce-source: /ping\r\nce-type: ping\r\n";

/// Orders from the shop, to `receiver`, retried soon.
fn orders(receiver: &Receiver) -> Value {
    json!({"match": {"type": "order.*"}, "url": receiver.url(),
           "retry": {"max_attempts": 500, "backoff": "10ms", "max_backoff": "50ms"}})
}

/// A receiver that fails while `down` is set.
fn failing(down: &Arc<AtomicBool>) -> Receiver {
    let down = down.clone();
    Receiver::new(move |_, _| {
        status(if down.load(Ordering::SeqCst) {
            500
        } else {
            200
        })
    })
}

fn health(ready: bool, reason: &str) -> Option<Health> {
    Some(Health {
        ready,
        reason: reason.into(),
        version: env!("CARGO_PKG_VERSION").into(),
    })
}

/// Waits for a report that says this. What is true only after the first report is in the next, which
/// pointsman sends 15 s later.
fn until_told(yard: &Yard, expected: Option<Health>) {
    let start = Instant::now();
    loop {
        let told = yard.signalbox.feed.seen().health;
        if told == expected {
            return;
        }
        assert!(start.elapsed() < Duration::from_secs(40), "told {told:?}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn signalbox_is_told_how_it_is() {
    let yard = Yard::new();
    until_told(&yard, health(true, ""));
}

#[test]
fn signalbox_is_told_why_it_takes_no_events() {
    let mut yard = Yard::without_pointsman();
    // Too little for even one event.
    yard.base = yard.base.replace("/data' }", "/data', max_disk: 1KiB }");
    yard.start();
    until_told(&yard, health(false, "the disk limit is reached"));
    assert!(yard
        .pointsman()
        .send("GET /readyz", "", "")
        .contains("the disk limit is reached"));
}

#[test]
fn signalbox_is_told_what_was_used() {
    let mut yard = Yard::new();
    let receiver = Receiver::ok();
    yard.set("default", "orders", orders(&receiver));
    let down = Arc::new(AtomicBool::new(true));
    let failing = failing(&down);
    let refunds = json!({"match": {"type": "refund.*"}, "url": failing.url(),
                         "retry": {"max_attempts": 2, "backoff": "10ms", "max_backoff": "50ms"}});
    yard.set("default", "refunds", refunds);
    yard.order("order.made");
    yard.order("order.made");
    yard.order("refund.asked");
    // Not taken, so not received.
    assert_eq!(yard.send("/events", &yard.ci, "ping"), 422);

    let expected: BTreeMap<(String, String), u64> = [
        ("", "received", 3),
        ("subscription/orders", "delivered", 2),
        ("subscription/refunds", "failed_attempts", 2),
        ("subscription/refunds", "dead_lettered", 1),
    ]
    .map(|(resource, measure, number)| ((resource.into(), measure.into()), number))
    .into();
    let mut used = BTreeMap::new();
    let start = Instant::now();
    while used != expected {
        for one in yard.signalbox.feed.take_used() {
            assert_eq!(one.total.tenant, "default");
            used.insert((one.total.resource, one.total.measure), one.total.number);
        }
        // It is in the next report, which pointsman sends 15 s after the last.
        assert!(start.elapsed() < Duration::from_secs(40), "{used:?}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn what_signalbox_says_is_delivered_once() {
    let mut yard = Yard::without_pointsman();
    yard.start();
    // Nothing is known yet, so nothing may be accepted and matched to nothing.
    let receiver = Receiver::ok();
    let both = json!([{"type": "order.*"}, {"source": "/shop"}]);
    let mut spec = orders(&receiver);
    spec["match"] = both;
    spec["sign_for"] = "roundhouse".into();
    yard.set("default", "orders", spec);
    assert_eq!(yard.refused(), Vec::<String>::new());
    yard.order("order.made");
    eventually("it arrives", || receiver.requests().len() == 1);
    settle();
    assert_eq!(receiver.requests().len(), 1);
    assert!(receiver.requests()[0]
        .headers
        .contains_key("marshalyard-token"));

    // A tenant is there when it has a subscription.
    assert_eq!(
        yard.send("/tenants/shop/events", &yard.shop, "order.made"),
        404
    );
    let theirs = Receiver::ok();
    yard.set("shop", "orders", orders(&theirs));
    assert_eq!(
        yard.send("/tenants/shop/events", &yard.shop, "order.made"),
        202
    );
    eventually("it arrives", || theirs.requests().len() == 1);
    assert_eq!(receiver.requests().len(), 1);
}

#[test]
fn a_new_pointsman_accepts_nothing_before_the_first_list() {
    let mut yard = Yard::without_pointsman();
    let key = yard.signalbox.identity.key.public().clone();
    // A signalbox that is not there.
    let text = format!(
        "{}signalbox: {{ url: 'http://127.0.0.1:1', public_key: '{key}' }}\n",
        yard.base
    );
    yard.start_with(&text);
    assert_eq!(yard.send("/events", &yard.ci, "order.made"), 503);
    let answer = yard.pointsman().send("GET /readyz", "", "");
    assert!(answer.starts_with("HTTP/1.1 503"), "{answer}");

    yard.stop();
    yard.start();
    // With nothing in it, the event matches nothing.
    eventually("the list arrives", || {
        yard.send("/events", &yard.ci, "order.made") == 422
    });
}

#[test]
fn removing_one_delivers_what_waits_and_matches_nothing_new() {
    let mut yard = Yard::new();
    let down = Arc::new(AtomicBool::new(true));
    let receiver = failing(&down);
    yard.set("default", "orders", orders(&receiver));
    yard.order("order.made");
    eventually("it is tried", || !receiver.requests().is_empty());

    yard.remove("default", "orders");
    assert_eq!(yard.working(), 1);
    assert_eq!(yard.send("/events", &yard.ci, "order.late"), 422);
    down.store(false, Ordering::SeqCst);
    eventually("it is gone", || yard.working() == 0);
    let types: Vec<String> = receiver
        .requests()
        .iter()
        .map(|r| r.headers["ce-type"].clone())
        .collect();
    assert!(types.iter().all(|kind| kind == "order.made"), "{types:?}");
}

#[test]
fn a_restart_goes_on_from_the_saved_copy_also_while_removing() {
    let mut yard = Yard::new();
    let down = Arc::new(AtomicBool::new(true));
    let kept = failing(&down);
    let going = failing(&down);
    yard.set("default", "kept", orders(&kept));
    yard.set("default", "going", orders(&going));
    yard.order("order.made");
    eventually("both are tried", || {
        !kept.requests().is_empty() && !going.requests().is_empty()
    });
    yard.remove("default", "going");
    assert_eq!(yard.working(), 1);

    // Without signalbox.
    yard.stop();
    let key = yard.signalbox.identity.key.public().clone();
    let away = format!(
        "{}signalbox: {{ url: 'http://127.0.0.1:1', public_key: '{key}' }}\n",
        yard.base
    );
    yard.start_with(&away);
    // From the saved copy, in a moment.
    eventually("it accepts again", || {
        yard.send("/events", &yard.ci, "order.late") == 202
    });
    let late = |receiver: &Receiver| {
        let requests = receiver.requests();
        requests
            .iter()
            .any(|r| r.headers["ce-type"] == "order.late")
    };
    down.store(false, Ordering::SeqCst);
    eventually("the kept one gets both", || late(&kept));
    let made = |receiver: &Receiver| {
        receiver
            .requests()
            .iter()
            .filter(|r| r.headers["ce-type"] == "order.made")
            .count()
            >= 2
    };
    eventually("the other gets what waited", || made(&going));
    settle();
    assert!(!late(&going));

    yard.stop();
    yard.start();
    eventually("it is gone", || yard.working() == 0);
}

#[test]
fn what_cannot_run_is_refused_and_the_rest_goes_on() {
    let mut yard = Yard::new();
    let receiver = Receiver::ok();
    yard.set("default", "orders", orders(&receiver));
    let wrong = [
        ("no-url", json!({"match": {}}), "url"),
        ("bad-url", json!({"match": {}, "url": "ftp://x"}), "url"),
        (
            "secret",
            json!({"match": {}, "url": receiver.url(), "headers": {"x": "${HOME}"}}),
            "${",
        ),
        (
            "file",
            json!({"match": {}, "url": "${file:/etc/hostname}"}),
            "${",
        ),
        (
            "elsewhere",
            json!({"match": {}, "url": receiver.url(), "sign_for": "signalbox"}),
            "roundhouse",
        ),
        (
            "unknown",
            json!({"match": {}, "url": receiver.url(), "color": 1}),
            "color",
        ),
        ("no match", json!({"url": receiver.url()}), "match"),
        (
            "no name",
            json!({"match": {}, "url": receiver.url()}),
            "name",
        ),
    ];
    for (name, spec, why) in wrong {
        yard.set("default", name, spec);
        let refused = yard.refused();
        assert_eq!(refused.len(), 1, "{name}: {refused:?}");
        assert!(refused[0].contains(why), "{name}: {refused:?}");
        yard.remove("default", name);
        assert_eq!(yard.refused(), Vec::<String>::new());
    }
    yard.signalbox
        .set("function", "roundhouse:default:function/f", json!({}));
    yard.runtime.block_on(yard.signalbox.settled());
    assert!(yard.refused()[0].contains("function"));
    yard.order("order.made");
    eventually("it arrives", || receiver.requests().len() == 1);
}

#[test]
fn events_that_waited_for_the_file_go_to_the_subscription_of_the_same_name() {
    let mut yard = Yard::without_pointsman();
    let down = Arc::new(AtomicBool::new(true));
    let receiver = failing(&down);
    let file = format!(
        "{}destinations:\n  orders: {{ url: '{}', retry: {{ backoff: 10ms, max_backoff: 50ms, max_attempts: 500 }} }}\n\
         routes: [{{ match: {{ type: 'order.*' }}, to: [orders] }}]\n",
        yard.base,
        receiver.url()
    );
    yard.start_with(&file);
    yard.order("order.made");
    eventually("it is tried", || !receiver.requests().is_empty());
    yard.stop();

    yard.signalbox.set(
        "subscription",
        "pointsman:default:subscription/orders",
        orders(&receiver),
    );
    down.store(false, Ordering::SeqCst);
    let before = receiver.requests().len();
    yard.start();
    eventually("it arrives", || receiver.requests().len() > before);
}

#[test]
fn what_comes_from_signalbox_is_not_in_the_file_as_well() {
    let yard = Yard::without_pointsman();
    let check = |text: &str| {
        std::fs::write(&yard.config, text).unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_pointsman"))
            .arg("check")
            .arg(&yard.config)
            .output()
            .unwrap();
        (
            output.status.success(),
            String::from_utf8_lossy(&output.stderr).into_owned(),
        )
    };
    let told = yard.base.clone() + &yard.connection();
    assert!(check(&told).0, "{}", check(&told).1);
    for more in [
        "destinations: {}\n",
        "routes: []\n",
        "tenants: { shop: { destinations: {}, routes: [] } }\n",
    ] {
        let (ok, said) = check(&(told.clone() + more));
        assert!(
            !ok && said.contains("come from signalbox"),
            "{more}: {said}"
        );
    }
    let alone: String = told
        .lines()
        .filter(|l| !l.starts_with("stationmaster"))
        .map(|l| format!("{l}\n"))
        .collect();
    let (ok, said) = check(&alone);
    assert!(
        !ok && said.contains("needs the `stationmaster` section"),
        "{said}"
    );
}

// Deleted tenants.

/// Everything that pointsman keeps in files named after a destination of this tenant.
fn files_of(yard: &Yard, tenant: &str) -> Vec<String> {
    let mine = format!("{tenant}@");
    let folders = ["retry", "dead", "cursors"].into_iter();
    let files = folders.flat_map(|folder| std::fs::read_dir(yard.storage.join(folder)).unwrap());
    let names = files.map(|file| file.unwrap().file_name().into_string().unwrap());
    names.filter(|name| name.starts_with(&mine)).collect()
}

/// Whether stationmaster has been told that the deletion is done.
fn is_done(yard: &Yard) -> bool {
    let seen = yard.stationmaster.feed.seen();
    seen.working.is_empty() && seen.refused.is_empty()
}

impl Yard {
    fn delete_tenant(&mut self, tenant: &str) {
        self.stationmaster.delete_tenant(tenant);
        self.runtime.block_on(self.stationmaster.settled());
    }

    /// The header of one who may send in `shop2`, after `shop` and `shop2` have a destination each.
    fn two_shops(&mut self, ours: Value, theirs: Value) -> String {
        let other = allow(&mut self.stationmaster, "shop2", json!({}));
        self.runtime.block_on(self.stationmaster.settled());
        self.set("shop", "orders", ours);
        self.set("shop2", "orders", theirs);
        eventually("both take events", || {
            self.send("/tenants/shop/events", &self.shop, "order.made") == 202
                && self.send("/tenants/shop2/events", &other, "order.made") == 202
        });
        other
    }
}

#[test]
fn a_deleted_tenant_is_thrown_away_without_delivering() {
    let mut yard = Yard::new();
    let down = Arc::new(AtomicBool::new(true));
    let (ours, theirs) = (failing(&down), failing(&down));
    let other = yard.two_shops(orders(&ours), orders(&theirs));
    eventually("they are tried", || {
        !ours.requests().is_empty() && !theirs.requests().is_empty()
    });

    yard.delete_tenant("shop");
    eventually("it is done", || is_done(&yard));
    settle();
    let tried = ours.requests().len();
    down.store(false, Ordering::SeqCst);
    let before = theirs.requests().len();
    eventually("the other goes on", || theirs.requests().len() > before);
    settle();
    assert_eq!(ours.requests().len(), tried);
    assert_eq!(files_of(&yard, "shop"), Vec::<String>::new());
    assert!(!files_of(&yard, "shop2").is_empty());
    assert_eq!(
        yard.send("/tenants/shop/events", &yard.shop, "order.made"),
        404
    );
    assert_eq!(
        yard.send("/tenants/shop2/events", &other, "order.made"),
        202
    );

    // signalbox takes the subscription away as well, and there is nothing to wait for.
    yard.remove("shop", "orders");
    eventually("it is gone", || yard.working() == 0);

    // The events are still in the log, and a restart makes nothing of them.
    yard.stop();
    yard.start();
    settle();
    assert_eq!(ours.requests().len(), tried);
    assert_eq!(files_of(&yard, "shop"), Vec::<String>::new());
    assert_eq!(
        yard.send("/tenants/shop/events", &yard.shop, "order.made"),
        404
    );
}

#[test]
fn dead_letters_of_a_deleted_tenant_go_too() {
    let mut yard = Yard::new();
    let down = Arc::new(AtomicBool::new(true));
    let (ours, theirs) = (failing(&down), failing(&down));
    let once = |receiver: &Receiver| {
        let mut spec = orders(receiver);
        spec["retry"]["max_attempts"] = 1.into();
        spec
    };
    yard.two_shops(once(&ours), once(&theirs));
    let letters = |tenant: &str| {
        let file = yard.storage.join(format!("dead/{tenant}@orders.jsonl"));
        std::fs::metadata(file).is_ok_and(|file| file.len() > 0)
    };
    eventually("both are given up on", || {
        letters("shop") && letters("shop2")
    });

    yard.stationmaster.delete_tenant("shop");
    yard.runtime.block_on(yard.stationmaster.settled());
    let gone = || !yard.storage.join("dead/shop@orders.jsonl").exists();
    eventually("they are gone", gone);
    assert!(yard.storage.join("dead/shop2@orders.jsonl").exists());
}

#[test]
fn a_deletion_made_while_pointsman_was_down_is_done_when_it_starts() {
    let mut yard = Yard::new();
    let down = Arc::new(AtomicBool::new(true));
    let (ours, theirs) = (failing(&down), failing(&down));
    yard.two_shops(orders(&ours), orders(&theirs));
    eventually("they are tried", || !ours.requests().is_empty());

    yard.stop();
    // Nothing is there to say that it has it.
    yard.stationmaster.delete_tenant("shop");
    yard.start();
    eventually("it is done", || is_done(&yard));
    assert_eq!(files_of(&yard, "shop"), Vec::<String>::new());
    assert!(!files_of(&yard, "shop2").is_empty());
}

#[test]
fn destinations_of_the_file_are_not_served_for_a_deleted_tenant() {
    let mut yard = Yard::without_pointsman();
    let down = Arc::new(AtomicBool::new(true));
    let receiver = failing(&down);
    let shop = format!(
        "{}tenants:\n  shop:\n    destinations:\n      orders: {{ url: '{}', retry: {{ max_attempts: 500, \
         backoff: 10ms, max_backoff: 50ms }} }}\n    routes:\n      - {{ match: {{ type: order.* }}, to: [orders] }}\n",
        yard.base,
        receiver.url()
    );
    yard.start_with(&shop);
    assert_eq!(
        yard.send("/tenants/shop/events", &yard.shop, "order.made"),
        202
    );
    eventually("it is tried", || !receiver.requests().is_empty());

    yard.delete_tenant("shop");
    eventually("it is done", || is_done(&yard));
    settle();
    let tried = receiver.requests().len();
    down.store(false, Ordering::SeqCst);
    settle();
    assert_eq!(receiver.requests().len(), tried);
    assert_eq!(
        yard.send("/tenants/shop/events", &yard.shop, "order.made"),
        404
    );

    // The file still has them, and a restart is not held up by that.
    yard.stop();
    yard.start_with(&shop);
    settle();
    assert_eq!(receiver.requests().len(), tried);
    assert_eq!(files_of(&yard, "shop"), Vec::<String>::new());
}
