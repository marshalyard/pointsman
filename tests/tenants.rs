//! Tenants share one pointsman, and nothing else (ADR 11).

mod common;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use pointsman::binding::Mode;
use pointsman::config::load;
use pointsman::log::{Log, Options};
use pointsman::record::Record;
use pointsman::tenant::{Accounts, Held, Limit, Limits};
use serde_json::json;
use tempfile::TempDir;

use common::program::*;
use common::{dead, eventually, status, Receiver};

const SHOP: &str = "/tenants/shop/events";

fn shop(limits: &str) -> String {
    format!(
        "tenants: {{ shop: {{ limits: {{ {limits} }}, \
         destinations: {{ hook: {{ url: 'HOOK' }}, own: {{ url: 'FUNCTION', sign_for: roundhouse }} }}, \
         routes: [{{ match: {{ type: 'order.*' }}, to: [own] }}, {{ match: {{ type: sale }}, to: [hook] }}] }} }}\n"
    )
}

fn sale() -> String {
    ORDER.replace("order.made", "sale")
}

#[test]
fn an_event_only_meets_the_destinations_of_its_tenant() {
    let mut station = Station::new(", auth: { bearer_token: old }", &shop(""));
    let ours = station.allow(json!({}));
    let theirs = station.allow_in("shop", json!({}));
    let pointsman = &station.pointsman;

    // Both tenants have a destination called `hook`, but only `shop` has a route for sales.
    assert_eq!(pointsman.post(&format!("{ours}{}", sale())), 422);
    assert_eq!(pointsman.post_to(SHOP, &format!("{theirs}{}", sale())), 202);
    eventually("the sale arrives", || station.hook.requests().len() == 1);
    assert!(station.function.requests().is_empty());

    // It says so on disk, for when it is read again after a restart.
    let stored = || {
        let log = std::fs::read_dir(station.folder.path().join("data/log")).unwrap();
        let files = log.map(|file| std::fs::read(file.unwrap().path()).unwrap());
        String::from_utf8_lossy(&files.collect::<Vec<_>>().concat()).into_owned()
    };
    assert_eq!(stored().matches("\"tenant\":\"shop\"").count(), 1);

    // Whoever may send to one tenant may not send to another.
    assert_eq!(pointsman.post_to(SHOP, &format!("{ours}{ORDER}")), 403);
    assert_eq!(pointsman.post(&format!("{theirs}{ORDER}")), 403);
    // The old token does not say who sends, so it cannot say for whom.
    let old = "Authorization: Bearer old\r\n";
    assert_eq!(pointsman.post(&format!("{old}{ORDER}")), 202);
    assert_eq!(
        pointsman.post_to("/tenants/default/events", &format!("{old}{ORDER}")),
        202
    );
    assert_eq!(pointsman.post_to(SHOP, &format!("{old}{ORDER}")), 401);
    eventually("both arrive", || station.function.requests().len() == 2);

    assert_eq!(pointsman.post_to(SHOP, &format!("{theirs}{ORDER}")), 202);
    eventually("the third arrives", || {
        station.function.requests().len() == 3
    });
    let token = &station.function.requests()[2].headers["marshalyard-token"];
    let claims = token.split('.').nth(1).unwrap();
    let claims = base64::Engine::decode(&base64::prelude::BASE64_URL_SAFE_NO_PAD, claims).unwrap();
    let claims: serde_json::Value = serde_json::from_slice(&claims).unwrap();
    assert_eq!(claims["sub"], "pointsman:shop:destination/own");

    for line in [
        "pointsman_ingest_requests_total{tenant=\"shop\",status=\"202\"} 2\n",
        "pointsman_ingest_requests_total{tenant=\"default\",status=\"202\"} 2\n",
        "pointsman_deliveries_total{tenant=\"shop\",destination=\"hook\",result=\"delivered\"} 1\n",
        "pointsman_deliveries_total{tenant=\"default\",destination=\"hook\",result=\"delivered\"} 2\n",
    ] {
        eventually(line, || pointsman.send("GET /metrics", "", "").contains(line));
    }
}

#[test]
fn addresses_that_no_tenant_has_are_refused() {
    let mut station = Station::new("", &shop(""));
    let ours = station.allow(json!({}));
    // Allowed by stationmaster, but not served here.
    let gone = station.allow_in("gone", json!({}));
    let pointsman = &station.pointsman;
    let post = |path: &str, token: &str| pointsman.post_to(path, &format!("{token}{ORDER}"));
    assert_eq!(post("/tenants/gone/events", &gone), 404);
    // Not said to others, who learn only that they may not.
    assert_eq!(post("/tenants/gone/events", &ours), 403);
    assert_eq!(post("/tenants/gone/events", ""), 401);
    for path in [
        "/tenants//events",
        "/tenants/*/events",
        "/tenants/a:b/events",
        "/tenants/shop",
        "/tenants/shop/x",
        "/tenants",
    ] {
        assert_eq!(post(path, &ours), 404, "{path}");
    }
    let metrics = pointsman.send("GET /metrics", "", "");
    assert!(
        !metrics.contains("gone") && !metrics.contains("a:b"),
        "{metrics}"
    );
}

#[test]
fn a_tenant_that_sends_too_much_is_held_back_alone() {
    let mut station = Station::new("", &shop("events_per_second: 5"));
    let ours = station.allow(json!({}));
    let theirs = station.allow_in("shop", json!({}));
    let pointsman = &station.pointsman;
    // Those who may not send use nothing up.
    for _ in 0..10 {
        assert_eq!(pointsman.post_to(SHOP, &format!("{ours}{ORDER}")), 403);
    }
    let start = Instant::now();
    let mut answers = BTreeMap::new();
    for _ in 0..30 {
        *answers
            .entry(pointsman.post_to(SHOP, &format!("{theirs}{ORDER}")))
            .or_insert(0) += 1;
    }
    let most = 5 + (start.elapsed().as_secs_f64() * 5.0).ceil() as u64;
    let accepted = answers[&202];
    assert!((5..=most).contains(&accepted), "{answers:?}");
    assert_eq!(answers.get(&429), Some(&(30 - accepted)), "{answers:?}");
    let refused = pointsman.send(&format!("POST {SHOP}"), &format!("{theirs}{ORDER}"), "");
    if refused.contains(" 429 ") {
        assert!(
            refused.to_lowercase().contains("retry-after: 1"),
            "{refused}"
        );
    }
    assert_eq!(pointsman.post(&format!("{ours}{ORDER}")), 202);
    assert!(pointsman
        .send("GET /metrics", "", "")
        .contains("pointsman_limited_total{tenant=\"shop\",limit=\"events_per_second\"} "));
}

const SLOW: &str = "retry: { max_attempts: 50, backoff: 5m, max_backoff: 5m }";

#[test]
fn waiting_events_are_limited_also_after_a_restart() {
    let more = format!(
        "tenants: {{ shop: {{ limits: {{ max_waiting: 3 }}, \
         destinations: {{ off: {{ url: 'http://127.0.0.1:1/in', {SLOW} }} }}, \
         routes: [{{ match: {{}}, to: [off] }}] }} }}\n"
    );
    let mut station = Station::new("", &more);
    let ours = station.allow(json!({}));
    let theirs = station.allow_in("shop", json!({}));
    let order = format!("{theirs}{ORDER}");
    // Until its cursor is saved, one that has failed may count twice.
    eventually("three are accepted", || {
        station.pointsman.post_to(SHOP, &order);
        let metrics = station.pointsman.send("GET /metrics", "", "");
        metrics.contains("pointsman_retries_pending{tenant=\"shop\",destination=\"off\"} 3\n")
    });
    let settled = "pointsman_tenant_waiting_events{tenant=\"shop\"} 3\n";
    eventually(settled, || {
        station
            .pointsman
            .send("GET /metrics", "", "")
            .contains(settled)
    });
    assert_eq!(station.pointsman.post_to(SHOP, &order), 429);
    assert_eq!(station.pointsman.post(&format!("{ours}{ORDER}")), 202);

    drop(station.pointsman);
    let again = Pointsman::run(&station.config);
    assert_eq!(again.post_to(SHOP, &order), 429);
    again.metric(settled);
    assert_eq!(again.post(&format!("{ours}{ORDER}")), 202);
    assert!(station
        .folder
        .path()
        .join("data/retry/shop@off.journal")
        .exists());

    // More is allowed after a reload.
    let yaml = station.yaml.replace("max_waiting: 3", "max_waiting: 4");
    std::fs::write(&station.config, yaml).unwrap();
    let id = again.child.id().to_string();
    std::process::Command::new("kill")
        .args(["-HUP", &id])
        .status()
        .unwrap();
    again.says("reloaded the config");
    assert_eq!(again.post_to(SHOP, &order), 202);
}

#[test]
fn a_full_tenant_does_not_stop_the_others() {
    let more = "tenants: { shop: { limits: { max_disk: 8KiB }, \
         destinations: { bad: { url: 'http://127.0.0.1:1/in', retry: { max_attempts: 1 } } }, \
         routes: [{ match: {}, to: [bad] }] } }\n";
    let mut station = Station::new(", max_event_size: 2KiB", more);
    let ours = station.allow(json!({}));
    let theirs = station.allow_in("shop", json!({}));
    let pointsman = &station.pointsman;
    let order = format!("{theirs}{ORDER}ce-more: {}\r\n", "x".repeat(1000));
    // All become dead letters, which stay.
    // Until its cursor is saved, one that has become a letter counts twice.
    eventually("it stays full", || {
        std::thread::sleep(Duration::from_millis(500));
        pointsman.post_to(SHOP, &order) == 429
    });
    let letters = dead(&station.folder.path().join("data"), "shop@bad");
    assert!(
        (4..=8).contains(&letters.len()),
        "{} letters",
        letters.len()
    );
    assert_eq!(pointsman.post(&format!("{ours}{ORDER}")), 202);
    // Space comes back when an operator removes them.
    std::fs::remove_file(station.folder.path().join("data/dead/shop@bad.jsonl")).unwrap();
    eventually("there is room again", || {
        pointsman.post_to(SHOP, &order) == 202
    });
}

const STATION: &str = "stationmaster: { url: 'http://s:1', public_key: KEY }\n";

fn config(text: &str) -> Result<pointsman::config::Config, String> {
    let text = text.replace("KEY", &"ab".repeat(32));
    load(&text, &|_| None).map_err(|errors| errors.to_string())
}

fn record(tenant: &str, to: &str, body: &str) -> Record {
    Record {
        tenant: tenant.into(),
        to: vec![to.into()],
        mode: Mode::Binary,
        attributes: [
            ("specversion", "1.0"),
            ("id", body),
            ("source", "/s"),
            ("type", "t"),
        ]
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .into(),
        body: body.as_bytes().to_vec(),
        trace: BTreeMap::new(),
    }
}

#[test]
fn a_receiver_that_hangs_does_not_keep_the_events_of_others_on_disk() {
    let dir = TempDir::new().unwrap();
    let hanging = Arc::new(AtomicBool::new(true));
    let hangs = hanging.clone();
    let slow = Receiver::new(move |_, _| common::Reply {
        delay: Duration::from_millis(if hangs.load(Ordering::SeqCst) { 900 } else { 0 }),
        ..status(200)
    });
    let quick = Receiver::ok();
    let yaml = format!(
        "{STATION}storage: {{ path: '{}', max_disk: 1MiB }}\n\
         destinations: {{ a: {{ url: '{}' }} }}\nroutes: []\n\
         tenants: {{ shop: {{ routes: [], \
         destinations: {{ a: {{ url: '{}', concurrency: 1 }} }} }} }}\n",
        dir.path().display(),
        quick.url(),
        slow.url(),
    );
    let size = |name: &str| {
        let file = dir.path().join(format!("retry/{name}.journal"));
        std::fs::metadata(file).unwrap().len()
    };
    let gateway = common::try_start(&yaml.replace("KEY", &"ab".repeat(32)), false).unwrap();
    let empty = size("a");
    let send = |tenant: &str, to: &str, count: usize| {
        let queued: Vec<_> = (0..count)
            .map(|number| {
                let event = record(tenant, to, &format!("{to}-{number:03}"));
                gateway.log.append_for(tenant, event.encode()).unwrap()
            })
            .collect();
        for pending in queued {
            pending.wait().unwrap();
        }
    };
    send("shop", "shop/a", 20);
    send("default", "a", 150);
    let most = 150 * 100;
    eventually("others get their events", || quick.requests().len() == 150);
    eventually("the log is freed", || gateway.log.used_bytes() < most);
    assert!(
        slow.requests().len() < 20,
        "it did not hang for long enough"
    );
    eventually("the others use nothing", || {
        gateway.log.used_by("default") == (empty, 0)
    });
    // They were not written twice, although they came faster than they were delivered.
    assert_eq!(size("a"), empty);
    let (bytes, waiting) = gateway.log.used_by("shop");
    assert!(bytes > 0 && waiting > 0, "{bytes} {waiting}");

    hanging.store(false, Ordering::SeqCst);
    eventually("all arrive in the end", || slow.requests().len() == 20);
    let expected: Vec<String> = (0..20).map(|n| format!("shop/a-{n:03}")).collect();
    assert_eq!(slow.bodies(), expected);
    eventually("nothing is left", || gateway.log.used_by("shop").1 == 0);
}

/// Stores `events`, and starts only then.
fn start_with(yaml: &str, events: impl Iterator<Item = Record>) -> common::Gateway {
    let yaml = yaml.replace("KEY", &"ab".repeat(32));
    let mut options = Options::new(&load(&yaml, &|_| None).unwrap().storage);
    options.segment_size = 512;
    let log = Log::open(options).unwrap();
    let queued: Vec<_> = events
        .map(|event| log.append_for(&event.tenant, event.encode()).unwrap())
        .collect();
    for pending in queued {
        pending.wait().unwrap();
    }
    drop(log);
    common::try_start(&yaml, false).unwrap()
}

/// Has 30 events for a destination that takes 100 ms for each, and returns when the first of them were
/// moved out of the log, if they were.
fn moved_after(more: &str) -> Option<Duration> {
    let dir = TempDir::new().unwrap();
    let steady = Receiver::new(|_, _| common::Reply {
        delay: Duration::from_millis(100),
        ..status(200)
    });
    let yaml = format!(
        "{STATION}storage: {{ path: '{}' }}\n\
         destinations: {{ a: {{ url: '{}', concurrency: 1 }} }}\nroutes: []\n{more}",
        dir.path().display(),
        steady.url(),
    );
    let events = (0..30).map(|number| record("default", "a", &format!("{number:0200}")));
    let _gateway = start_with(&yaml, events);
    let start = Instant::now();
    let journal = dir.path().join("retry/a.journal");
    // Without events it only has a header.
    let moving = || std::fs::metadata(&journal).unwrap().len() > 100;
    let moved = std::cell::Cell::new(None);
    eventually("all arrive", || {
        if moved.get().is_none() && moving() {
            moved.set(Some(start.elapsed()));
        }
        steady.requests().len() == 30
    });
    moved.get()
}

#[test]
fn events_are_moved_only_for_others_and_only_after_a_while() {
    let shared =
        std::thread::spawn(|| moved_after("tenants: { shop: { destinations: {}, routes: [] } }\n"));
    assert_eq!(moved_after(""), None);
    let after = shared.join().unwrap().expect("others share the log");
    // A second, of which the start may have taken a little.
    assert!(after >= Duration::from_millis(900), "{after:?}");
}

#[test]
fn what_is_still_in_the_log_counts_after_a_restart() {
    let dir = TempDir::new().unwrap();
    let slow = Receiver::new(|_, _| common::Reply {
        delay: Duration::from_millis(900),
        ..status(200)
    });
    let yaml = format!(
        "{STATION}storage: {{ path: '{}' }}\ndestinations: {{}}\nroutes: []\n\
         tenants: {{ shop: {{ routes: [], destinations: {{ a: {{ url: '{}' }} }} }} }}\n",
        dir.path().display(),
        slow.url(),
    );
    let events = ["1", "2", "3"].map(|body| record("shop", "shop/a", body));
    let gateway = start_with(&yaml, events.into_iter());
    let (bytes, waiting) = gateway.log.used_by("shop");
    assert_eq!(waiting, 3);
    assert!(bytes > 0);
    assert_eq!(gateway.log.used_by("default").1, 0);
}

#[test]
fn a_record_carries_its_tenant() {
    let shop = record("shop", "shop/a", "x").encode();
    assert_eq!(Record::decode(&shop).unwrap().tenant, "shop");
    let ours = record("default", "a", "x").encode();
    assert_eq!(Record::decode(&ours).unwrap().tenant, "default");
    // As before there were tenants, so that nothing on disk has to change.
    assert!(!String::from_utf8_lossy(&ours).contains("tenant"));
}

#[test]
fn the_config_of_tenants_is_checked() {
    let a = "destinations: { a: { url: 'http://a' } }, routes: [{ match: {}, to: [a] }]";
    let good = config(&format!(
        "{STATION}tenants: {{ shop: {{ {a} }}, bank: {{ {a} }} }}\n"
    ))
    .unwrap();
    let keys: Vec<&String> = good.destinations.keys().collect();
    assert_eq!(keys, ["bank/a", "shop/a"]);
    assert_eq!(good.tenants["shop"].routes[0].to, ["shop/a"]);
    // So that one alone cannot fill the disk.
    assert_eq!(good.tenants["shop"].limits.max_disk, Some(1 << 30));
    assert_eq!(good.tenants["default"].limits.max_disk, Some(1 << 30));
    let alone = config(&format!("{}\n", a.replace(", routes", "\nroutes"))).unwrap();
    assert_eq!(alone.tenants["default"].limits, Limits::default());

    let limits =
        "limits: { max_disk: 1MiB, max_waiting: 7, events_per_second: 9, max_destinations: 1 }";
    let limited = config(&format!(
        "{STATION}tenants: {{ shop: {{ {limits}, {a} }} }}\n"
    ))
    .unwrap();
    let expected = Limits {
        max_disk: Some(1 << 20),
        max_waiting: Some(7),
        events_per_second: Some(9),
    };
    assert_eq!(limited.tenants["shop"].limits, expected);

    let b = "destinations: { a: { url: 'http://a' }, b: { url: 'http://b' } }, routes: [{ match: {}, to: [c] }]";
    for (text, problem) in [
        (format!("tenants: {{ shop: {{ {a} }} }}"), "tenants: needs the `stationmaster` section"),
        (format!("{STATION}tenants: {{ default: {{ {a} }} }}"), "tenants.default: what it has is outside"),
        (format!("{STATION}tenants: {{ Shop: {{ {a} }} }}"), "tenants.Shop: a name is up to 63"),
        (format!("{STATION}tenants: {{ shop: {{ {b} }} }}"), "tenants.shop.routes[0].to: no destination `c`"),
        (
            format!("{STATION}tenants: {{ shop: {{ limits: {{ max_destinations: 1 }}, {b} }} }}"),
            "tenants.shop.destinations: 2 are more than its limit of 1",
        ),
        (
            format!("{STATION}tenants: {{ shop: {{ limits: {{ max_waiting: 0, events_per_second: 0, max_disk: 1KiB }}, {a} }} }}"),
            "tenants.shop.limits.max_waiting: must be at least 1",
        ),
    ] {
        let problems = config(&text).unwrap_err();
        assert!(problems.contains(problem), "{problem} is not in {problems}");
    }
    // Another tenant's cannot be named.
    let across = a.replace("to: [a]", "to: [shop/a]");
    let text = format!("{STATION}tenants: {{ shop: {{ {a} }}, bank: {{ {across} }} }}");
    assert!(config(&text)
        .unwrap_err()
        .contains("tenants.bank.routes[0].to: no destination `shop/a`"));
}

#[test]
fn what_a_tenant_uses_is_counted_until_all_its_destinations_are_past_it() {
    let mut accounts = Accounts::default();
    let limits = Limits {
        max_disk: Some(100),
        max_waiting: Some(3),
        events_per_second: Some(2),
    };
    accounts.set_limits(&BTreeMap::from([("shop".to_string(), limits)]));
    assert_eq!(accounts.room("shop", 101), Err(Limit::Disk));
    assert_eq!(accounts.room("shop", 100), Ok(()));
    for offset in [4, 7, 9] {
        accounts.stored("shop", offset, 10);
    }
    assert_eq!(accounts.used("shop"), (30, 3));
    assert_eq!(accounts.room("shop", 1), Err(Limit::Waiting));
    accounts.passed("shop", 7);
    assert_eq!(accounts.used("shop"), (20, 2));
    let held = |bytes, events| Held { bytes, events };
    accounts.files("shop", held(0, 0), held(50, 1));
    assert_eq!(accounts.used("shop"), (70, 3));
    accounts.files("shop", held(50, 1), held(75, 0));
    assert_eq!(accounts.room("shop", 6), Err(Limit::Disk));
    assert_eq!(accounts.room("shop", 5), Ok(()));
    assert_eq!(accounts.room("other", 1 << 40), Ok(()));

    let now = Instant::now();
    let after = |millis| now + Duration::from_millis(millis);
    assert_eq!(accounts.arrives("shop", now), Ok(()));
    assert_eq!(accounts.arrives("shop", now), Ok(()));
    assert_eq!(accounts.arrives("shop", now), Err(Limit::Rate));
    assert_eq!(accounts.arrives("shop", after(400)), Err(Limit::Rate));
    assert_eq!(accounts.arrives("shop", after(510)), Ok(()));
    assert_eq!(accounts.arrives("shop", after(520)), Err(Limit::Rate));
    // A quiet hour does not allow for more than a second's worth.
    for expected in [Ok(()), Ok(()), Err(Limit::Rate)] {
        assert_eq!(accounts.arrives("shop", after(3_600_000)), expected);
    }
    // Without limits again.
    accounts.set_limits(&BTreeMap::new());
    assert_eq!(accounts.room("shop", 1 << 40), Ok(()));
}
