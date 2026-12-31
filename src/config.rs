//! Loading and validating the config file.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use serde::Deserialize;
use serde_json::Value;
use telegraph::config::Logbook;
use telegraph::config::SignalboxFile;
use telegraph::config::{
    address, duration, parse, size, Check, LogbookFile, StationmasterFile, TracingFile,
};
pub use telegraph::config::{Errors, Signalbox, Tracing};
use telegraph::guard;
use telegraph::identity::Name;

use crate::route::{Pattern, Route};
use crate::tenant::{key, parts, Limits, DEFAULT};

#[derive(Debug, Clone)]
pub struct Config {
    pub server: Server,
    pub storage: Storage,
    /// Of all tenants, by their [`key`].
    pub destinations: BTreeMap<String, Destination>,
    /// By name. The default one is always there.
    pub tenants: BTreeMap<String, Tenant>,
    /// Whom to ask who may send events. Without it, anyone with the token may, if one is set.
    pub stationmaster: Option<guard::Settings>,
    /// Absent unless an endpoint is named.
    pub tracing: Option<Tracing>,
    /// Where pointsman's own lines go, besides standard error.
    pub logbook: Option<Logbook>,
    /// Who says where events go. With it, the file has no destinations, routes or tenants.
    pub signalbox: Option<Signalbox>,
    /// What applies to a subscription that does not say otherwise.
    defaults: Defaults,
}

#[derive(Debug, Clone, Copy)]
struct Defaults {
    settings: Settings,
    smallest_limit: u64,
    /// Of the default tenant, the only one whose limits the file can say with signalbox.
    max_destinations: Option<usize>,
}

/// What one item of signalbox says: a destination, together with what it matches.
#[derive(Debug, Clone)]
pub struct Subscription {
    destination: Destination,
    routes: Vec<Route>,
    /// Matches nothing more, and goes when nothing waits for it.
    pub(crate) draining: bool,
}

/// The [`key`] of the destination that the item called `name` is, such as
/// `pointsman:shop:subscription/orders`.
pub(crate) fn subscription_key(name: &str) -> Option<String> {
    let (tenant, rest) = name.strip_prefix("pointsman:")?.split_once(':')?;
    Some(key(tenant, rest.strip_prefix("subscription/")?))
}

impl Config {
    pub fn limits(&self) -> BTreeMap<String, Limits> {
        let all = self.tenants.iter();
        all.map(|(name, tenant)| (name.clone(), tenant.limits))
            .collect()
    }
}

#[derive(Debug, Clone, Default)]
pub struct Tenant {
    /// They name destinations by their [`key`], and only this tenant's.
    pub routes: Vec<Route>,
    pub limits: Limits,
}

#[derive(Debug, Clone)]
pub struct Server {
    pub listen: std::net::SocketAddr,
    pub max_event_size: u64,
    pub bearer_token: Option<String>,
    pub watch_config: bool,
}

#[derive(Debug, Clone)]
pub struct Storage {
    pub path: PathBuf,
    pub max_disk: u64,
    pub durability: Durability,
    pub group_commit_wait: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Durability {
    Fsync,
    Interval,
}

#[derive(Debug, Clone)]
pub struct Destination {
    pub url: http::Uri,
    pub concurrency: u32,
    pub timeout: Duration,
    pub retry: Retry,
    pub on_failure: OnFailure,
    /// The most bytes its dead letters may take. The oldest are discarded to stay under it.
    pub dead_letter_max_size: Option<u64>,
    pub headers: BTreeMap<String, String>,
    /// Absent unless what it receives is signed.
    pub signed: Option<Signed>,
}

/// What the token of a delivery says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Signed {
    /// The destination, as a caller.
    pub caller: Name,
    /// The only component that accepts it.
    pub audience: Name,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Retry {
    pub max_attempts: u32,
    pub backoff: Duration,
    pub max_backoff: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnFailure {
    DeadLetter,
    Drop,
}

// The file as written. Values stay strings here so that `${...}` can stand in for them.

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    #[serde(default)]
    server: ServerFile,
    #[serde(default)]
    storage: StorageFile,
    #[serde(default)]
    defaults: Overrides,
    stationmaster: Option<StationmasterFile>,
    signalbox: Option<SignalboxFile>,
    #[serde(default)]
    tracing: TracingFile,
    logbook: Option<LogbookFile>,
    destinations: Option<BTreeMap<String, DestinationFile>>,
    routes: Option<Vec<RouteFile>>,
    /// Those of the default tenant.
    #[serde(default)]
    limits: LimitsFile,
    #[serde(default)]
    tenants: BTreeMap<String, TenantFile>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TenantFile {
    destinations: BTreeMap<String, DestinationFile>,
    routes: Vec<RouteFile>,
    #[serde(default)]
    limits: LimitsFile,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct LimitsFile {
    max_disk: Option<String>,
    max_waiting: Option<u64>,
    events_per_second: Option<u32>,
    max_destinations: Option<usize>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct ServerFile {
    listen: Option<String>,
    max_event_size: Option<String>,
    auth: Option<AuthFile>,
    #[serde(default)]
    watch_config: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AuthFile {
    bearer_token: String,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct StorageFile {
    path: Option<String>,
    max_disk: Option<String>,
    durability: Option<Durability>,
    group_commit_wait: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct Overrides {
    concurrency: Option<u32>,
    timeout: Option<String>,
    #[serde(default)]
    retry: RetryFile,
    on_failure: Option<OnFailure>,
    dead_letter_max_size: Option<String>,
}

// `Overrides` again plus what only one destination has: serde cannot combine `flatten` with
// `deny_unknown_fields`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DestinationFile {
    url: String,
    concurrency: Option<u32>,
    timeout: Option<String>,
    #[serde(default)]
    retry: RetryFile,
    on_failure: Option<OnFailure>,
    dead_letter_max_size: Option<String>,
    #[serde(default)]
    headers: BTreeMap<String, String>,
    sign_for: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct RetryFile {
    max_attempts: Option<u32>,
    backoff: Option<String>,
    max_backoff: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RouteFile {
    #[serde(rename = "match")]
    matches: BTreeMap<String, String>,
    to: Vec<String>,
    #[serde(default)]
    fallback: bool,
}

/// Parses and validates `text`, resolving `${NAME}` with `env`.
///
/// A syntax error or unknown key is reported alone; problems with values are all
/// reported together.
pub fn load(text: &str, env: &dyn Fn(&str) -> Option<String>) -> Result<Config, Errors> {
    let file: File = parse(text)?;
    let mut check = Check::new(env);

    let server = server(&mut check, file.server);
    let storage = storage(&mut check, file.storage);
    let connected = file.stationmaster.is_some();
    let stationmaster = check.stationmaster(file.stationmaster);
    let tracing = check.tracing(file.tracing);
    let logbook = file.logbook.and_then(|raw| check.logbook(raw));
    let told = file.signalbox.is_some();
    let signalbox = check.signalbox(file.signalbox, connected);
    if told && (file.destinations.is_some() || file.routes.is_some() || !file.tenants.is_empty()) {
        let problem = "come from signalbox; remove `destinations`, `routes` and `tenants` here";
        check.fail("destinations", problem);
    }

    let builtin = Settings {
        concurrency: 32,
        timeout: Duration::from_secs(5),
        retry: Retry {
            max_attempts: 25,
            backoff: Duration::from_millis(500),
            max_backoff: Duration::from_secs(300),
        },
        on_failure: OnFailure::DeadLetter,
        dead_letter_max_size: None,
    };
    // Each of the two files of dead letters is half the limit and must hold at least two.
    let smallest_limit = server.max_event_size.saturating_mul(4);
    let defaults = settings(
        &mut check,
        "defaults",
        file.defaults,
        builtin,
        smallest_limit,
    );

    let alone = file.tenants.is_empty();
    if alone && !told {
        // None at all is fine, but not by accident: a reload would remove them all.
        if file.destinations.is_none() {
            check.fail(
                "destinations",
                "is missing; `destinations: {}` means none yet",
            );
        }
        if file.routes.is_none() {
            check.fail("routes", "is missing; `routes: []` means none yet");
        }
    }
    if !alone && !connected {
        // Anyone could say that they are any of them.
        check.fail("tenants", "needs the `stationmaster` section");
    }
    let mut all = vec![Owned {
        tenant: DEFAULT.into(),
        at: String::new(),
        destinations: file.destinations.unwrap_or_default(),
        routes: file.routes.unwrap_or_default(),
        limits: file.limits,
    }];
    for (tenant, raw) in file.tenants {
        let at = format!("tenants.{tenant}");
        if tenant == DEFAULT {
            check.fail(&at, "what it has is outside of `tenants`");
        }
        check.short_name(&at, &tenant);
        all.push(Owned {
            tenant,
            at: format!("{at}."),
            destinations: raw.destinations,
            routes: raw.routes,
            limits: raw.limits,
        });
    }
    let mut destinations = BTreeMap::new();
    let mut tenants = BTreeMap::new();
    let max_destinations = all[0].limits.max_destinations;
    // So that one tenant alone cannot fill the disk for the others.
    let share = (!alone).then_some(storage.max_disk / 2);
    for owned in all {
        let count = owned.destinations.len();
        let limits = limits(
            &mut check,
            &owned.at,
            &owned.limits,
            count,
            share,
            smallest_limit,
        );
        let routes = tenant(
            &mut check,
            owned,
            connected,
            defaults,
            smallest_limit,
            &mut destinations,
        );
        tenants.insert(
            routes.0,
            Tenant {
                routes: routes.1,
                limits,
            },
        );
    }

    check.finish(Config {
        server,
        storage,
        destinations,
        tenants,
        stationmaster,
        tracing,
        logbook,
        signalbox,
        defaults: Defaults {
            settings: defaults,
            smallest_limit,
            max_destinations,
        },
    })
}

impl Config {
    /// Reads and checks the item called `name`, as strictly as the file is read. Nothing in it is filled
    /// in from here: it could name a file or a variable of this process.
    pub(crate) fn subscription(
        &self,
        name: &str,
        spec: &Value,
    ) -> Result<(String, Subscription), String> {
        let wrong = || format!("`{name}` is not the name of a subscription");
        let key = subscription_key(name).ok_or_else(wrong)?;
        let (tenant, own) = parts(&key);
        if spec.to_string().contains("${") {
            return Err("`${…}` cannot be used in what signalbox says".into());
        }
        let mut fields = spec
            .as_object()
            .cloned()
            .ok_or("it is not a set of fields")?;
        let matches = fields.remove("match").ok_or("it has no `match`")?;
        let matches = match matches {
            Value::Array(several) => several,
            one => vec![one],
        };
        if matches.is_empty() {
            return Err("`match` lists nothing".into());
        }
        let file: DestinationFile =
            serde_json::from_value(fields.into()).map_err(|problem| problem.to_string())?;
        let none = |_: &str| None;
        let mut check = Check::new(&none);
        if tenant != DEFAULT {
            check.short_name("tenant", tenant);
        }
        let mut routes = Vec::new();
        for matches in matches {
            let matches =
                serde_json::from_value(matches).map_err(|problem| format!("match: {problem}"))?;
            let raw = RouteFile {
                matches,
                to: vec![key.clone()],
                fallback: false,
            };
            routes.push(route(&mut check, "subscription", raw));
        }
        let destination = destination(
            &mut check,
            "subscription",
            &key,
            own,
            file,
            self.defaults.settings,
            self.defaults.smallest_limit,
        );
        let problems = |errors: Errors| errors.to_string().replace('\n', "; ");
        check.finish(()).map_err(problems)?;
        let destination = destination.ok_or("it cannot be read")?;
        let subscription = Subscription {
            destination,
            routes,
            draining: false,
        };
        Ok((key, subscription))
    }

    /// This config without what these tenants have.
    pub(crate) fn without(&self, tenant: impl Fn(&str) -> bool) -> Self {
        let mut config = self.clone();
        config.destinations.retain(|key, _| !tenant(parts(key).0));
        config.tenants.retain(|name, _| !tenant(name));
        config
    }

    /// This config with what signalbox says, or why they do not fit together.
    pub(crate) fn told<'a>(
        &self,
        subscriptions: impl Iterator<Item = (&'a String, &'a Subscription)>,
    ) -> Result<Self, String> {
        let mut config = self.clone();
        let mut folded = std::collections::BTreeSet::new();
        for (key, subscription) in subscriptions {
            // Some filesystems ignore case, so these would share a file.
            if !folded.insert(key.to_ascii_lowercase()) {
                return Err(format!("`{key}` differs from another name only in case"));
            }
            let destination = subscription.destination.clone();
            config.destinations.insert(key.clone(), destination);
            let tenant = config.tenants.entry(parts(key).0.into()).or_default();
            if !subscription.draining {
                tenant.routes.extend(subscription.routes.iter().cloned());
            }
        }
        let own = config.destinations.keys();
        let own = own.filter(|key| parts(key).0 == DEFAULT).count();
        if let Some(most) = self.defaults.max_destinations.filter(|most| own > *most) {
            return Err(format!(
                "{own} destinations are more than the limit of {most}"
            ));
        }
        // So that one tenant alone cannot fill the disk for the others.
        if config.tenants.len() > 1 {
            let share = self.storage.max_disk / 2;
            for tenant in config.tenants.values_mut() {
                tenant.limits.max_disk.get_or_insert(share);
            }
        }
        Ok(config)
    }
}

/// What the file says about one tenant.
struct Owned {
    tenant: String,
    /// What the fields of the file start with.
    at: String,
    destinations: BTreeMap<String, DestinationFile>,
    routes: Vec<RouteFile>,
    limits: LimitsFile,
}

fn limits(
    check: &mut Check,
    at: &str,
    raw: &LimitsFile,
    destinations: usize,
    share: Option<u64>,
    smallest_limit: u64,
) -> Limits {
    let field = format!("{at}limits.max_disk");
    let max_disk = raw.max_disk.clone().map(|text| {
        let limit = check.value(&field, Some(text), u64::MAX, size);
        if limit < smallest_limit {
            let problem = "must be at least four times server.max_event_size";
            check.fail(&field, problem);
        }
        limit
    });
    if raw.max_waiting == Some(0) {
        check.fail(&format!("{at}limits.max_waiting"), "must be at least 1");
    }
    if raw.events_per_second == Some(0) {
        let field = format!("{at}limits.events_per_second");
        check.fail(&field, "must be at least 1");
    }
    if let Some(most) = raw.max_destinations.filter(|most| destinations > *most) {
        let problem = format!("{destinations} are more than its limit of {most}");
        check.fail(&format!("{at}destinations"), &problem);
    }
    Limits {
        max_disk: max_disk.or(share),
        max_waiting: raw.max_waiting,
        events_per_second: raw.events_per_second,
    }
}

/// Adds the destinations of one tenant to `all`, and returns its name and routes.
fn tenant(
    check: &mut Check,
    raw: Owned,
    connected: bool,
    defaults: Settings,
    smallest_limit: u64,
    all: &mut BTreeMap<String, Destination>,
) -> (String, Vec<Route>) {
    let Owned { tenant, at, .. } = raw;
    // A destination that fails to load is still a known name to the routes.
    let names: Vec<String> = raw.destinations.keys().cloned().collect();
    // Some filesystems ignore case, so these would share a file.
    let mut folded = std::collections::BTreeSet::new();
    for name in &names {
        if !folded.insert(name.to_ascii_lowercase()) {
            check.fail(
                &format!("{at}destinations.{name}"),
                "differs from another name only in case",
            );
        }
    }
    for (name, raw) in raw.destinations {
        let field = format!("{at}destinations.{name}");
        if raw.sign_for.is_some() && !connected {
            let problem = "needs the `stationmaster` section";
            check.fail(&format!("{field}.sign_for"), problem);
        }
        let key = key(&tenant, &name);
        let made = destination(check, &field, &key, &name, raw, defaults, smallest_limit);
        all.extend(made.map(|destination| (key, destination)));
    }
    let routes = raw.routes.into_iter().enumerate().map(|(index, raw)| {
        let field = format!("{at}routes[{index}]");
        let mut route = route(check, &field, raw);
        for name in &mut route.to {
            if !names.contains(name) {
                check.fail(&format!("{field}.to"), &format!("no destination `{name}`"));
            }
            *name = self::key(&tenant, name);
        }
        route
    });
    let routes = routes.collect();
    (tenant, routes)
}

#[derive(Debug, Clone, Copy)]
struct Settings {
    concurrency: u32,
    timeout: Duration,
    retry: Retry,
    on_failure: OnFailure,
    dead_letter_max_size: Option<u64>,
}

fn server(check: &mut Check, raw: ServerFile) -> Server {
    let listen = check.value(
        "server.listen",
        raw.listen,
        std::net::SocketAddr::from(([0, 0, 0, 0], 8080)),
        address,
    );
    let max_event_size = check.value("server.max_event_size", raw.max_event_size, 64 * 1024, size);
    let bearer_token = raw
        .auth
        .and_then(|auth| check.token("server.auth.bearer_token", &auth.bearer_token));
    Server {
        listen,
        max_event_size,
        bearer_token,
        watch_config: raw.watch_config,
    }
}

fn storage(check: &mut Check, raw: StorageFile) -> Storage {
    let path = check.value(
        "storage.path",
        raw.path,
        "/var/lib/pointsman".into(),
        |text| Ok(PathBuf::from(text)),
    );
    Storage {
        path,
        max_disk: check.value("storage.max_disk", raw.max_disk, 2 << 30, size),
        durability: raw.durability.unwrap_or(Durability::Fsync),
        group_commit_wait: check.value(
            "storage.group_commit_wait",
            raw.group_commit_wait,
            Duration::from_millis(2),
            duration,
        ),
    }
}

fn settings(
    check: &mut Check,
    at: &str,
    raw: Overrides,
    base: Settings,
    smallest_limit: u64,
) -> Settings {
    let concurrency = raw.concurrency.unwrap_or(base.concurrency);
    if concurrency == 0 {
        check.fail(&format!("{at}.concurrency"), "must be at least 1");
    }
    let field = format!("{at}.timeout");
    let timeout = check.value(&field, raw.timeout, base.timeout, duration);
    if timeout.is_zero() {
        check.fail(&field, "must be longer than zero");
    }
    let max_attempts = raw.retry.max_attempts.unwrap_or(base.retry.max_attempts);
    if max_attempts == 0 {
        check.fail(&format!("{at}.retry.max_attempts"), "must be at least 1");
    }
    let backoff = check.value(
        &format!("{at}.retry.backoff"),
        raw.retry.backoff,
        base.retry.backoff,
        duration,
    );
    let field = format!("{at}.retry.max_backoff");
    let max_backoff = check.value(
        &field,
        raw.retry.max_backoff,
        base.retry.max_backoff,
        duration,
    );
    if backoff > max_backoff {
        check.fail(&field, "must not be shorter than backoff");
    }
    let field = format!("{at}.dead_letter_max_size");
    // Inherited values were checked where they were written.
    let dead_letter_max_size = match raw.dead_letter_max_size {
        None => base.dead_letter_max_size,
        Some(value) => {
            let limit = check.value(&field, Some(value), u64::MAX, size);
            if limit < smallest_limit {
                let problem = "must be at least four times server.max_event_size";
                check.fail(&field, problem);
            }
            Some(limit)
        }
    };
    Settings {
        dead_letter_max_size,
        concurrency,
        timeout,
        retry: Retry {
            max_attempts,
            backoff,
            max_backoff,
        },
        on_failure: raw.on_failure.unwrap_or(base.on_failure),
    }
}

fn destination(
    check: &mut Check,
    at: &str,
    key: &str,
    name: &str,
    raw: DestinationFile,
    defaults: Settings,
    smallest_limit: u64,
) -> Option<Destination> {
    // Names become file names on disk.
    if name.is_empty()
        || !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "_-".contains(c))
    {
        check.fail(at, "a name may hold only letters, digits, `_` and `-`");
    }
    let overrides = Overrides {
        concurrency: raw.concurrency,
        timeout: raw.timeout,
        retry: raw.retry,
        on_failure: raw.on_failure,
        dead_letter_max_size: raw.dead_letter_max_size,
    };
    let settings = settings(check, at, overrides, defaults, smallest_limit);
    let headers = check.headers(at, raw.headers);
    let signed = raw
        .sign_for
        .and_then(|component| signed(check, at, key, &component));
    let url = check.url(&format!("{at}.url"), &raw.url)?;
    Some(Destination {
        url,
        concurrency: settings.concurrency,
        timeout: settings.timeout,
        retry: settings.retry,
        on_failure: settings.on_failure,
        dead_letter_max_size: settings.dead_letter_max_size,
        headers,
        signed,
    })
}

fn signed(check: &mut Check, at: &str, key: &str, component: &str) -> Option<Signed> {
    let field = format!("{at}.sign_for");
    // Anyone else could use the token to call the functions.
    if component != "roundhouse" {
        check.fail(&field, "can only be `roundhouse`");
        return None;
    }
    let (tenant, name) = parts(key);
    let caller = format!("pointsman:{tenant}:destination/{name}").parse();
    let signed = caller.and_then(|caller| {
        let audience = guard::component(component)?;
        Ok(Signed { caller, audience })
    });
    signed.map_err(|problem| check.fail(&field, &problem)).ok()
}

fn route(check: &mut Check, at: &str, raw: RouteFile) -> Route {
    if raw.to.is_empty() {
        check.fail(&format!("{at}.to"), "names no destination");
    }
    let mut matches = Vec::new();
    for (name, pattern) in raw.matches {
        let field = format!("{at}.match.{name}");
        let valid = !name.is_empty()
            && name
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit());
        if !valid || name == "data" {
            check.fail(&field, "is not a CloudEvents attribute name");
        }
        if let Some(pattern) = check.text(&field, &pattern) {
            matches.push((name, Pattern::new(pattern)));
        }
    }
    Route {
        matches,
        to: raw.to,
        fallback: raw.fallback,
    }
}
