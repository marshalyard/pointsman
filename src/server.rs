//! The HTTP server that accepts events.

use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use http::header::{ALLOW, AUTHORIZATION, RETRY_AFTER, WWW_AUTHENTICATE};
use http::{HeaderMap, Method, Request, StatusCode};
use hyper::body::Incoming;
use telegraph::access::Ask;
use telegraph::guard::Guard;
use telegraph::identity::Name;
use telegraph::live::Live;
use telegraph::server::{answer, operate, read, same_token, serve, with, Reply};
use telegraph::trace::{self, Active, Context, Kind};
use tokio::net::TcpListener;

use crate::binding;
use crate::config::Config;
use crate::event::Attributes;
use crate::log::{AppendError, Log};
use crate::metrics;
use crate::record::Record;
use crate::route;
use crate::tenant::{split_path, Limit, DEFAULT};

/// Where events are posted, after the tenant that they are for.
const PATH: &str = "/events";
/// The most connections served at once. Further ones wait to be accepted.
const MAX_CONNECTIONS: usize = 4096;
/// Files held for things that are not connections: the log and what reads it, retry journals,
/// dead letters, the lock, the standard streams and what the runtime keeps open.
const OTHER_FILES: u64 = 64;
/// Held for each destination besides the connections that deliver to it.
const FILES_PER_DESTINATION: u64 = 8;

pub struct Server {
    /// How long a client may take to send a body.
    pub body_timeout: Duration,
    max_connections: usize,
    listener: TcpListener,
    state: State,
}

#[derive(Clone)]
struct State {
    config: Arc<Live<Config>>,
    log: Arc<Log>,
    guard: Option<Arc<Guard>>,
}

impl Server {
    /// `guard` decides who may send events. Without it, only the token in the config does.
    pub async fn bind(
        config: Arc<Live<Config>>,
        log: Arc<Log>,
        guard: Option<Guard>,
    ) -> io::Result<Self> {
        if guard.is_some() {
            log.metrics().add(metrics::OLD_TOKEN, "", 0);
        }
        let guard = guard.map(Arc::new);
        let current = config.get();
        let listener = TcpListener::bind(current.server.listen).await?;
        let max_connections = connection_limit(open_file_limit(), &current);
        drop(current);
        Ok(Self {
            body_timeout: Duration::from_secs(30),
            max_connections,
            listener,
            state: State { config, log, guard },
        })
    }

    /// How many connections are served at once. Fewer than the most when the limit on open files
    /// leaves no room for more: running out of files would stop the log or a delivery, which
    /// stops the process.
    pub fn max_connections(&self) -> usize {
        self.max_connections
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Accepts connections until the task is dropped.
    pub async fn run(self) {
        self.run_until(std::future::pending()).await;
    }

    /// Accepts connections until `stop` completes, then returns once the requests already in
    /// progress have been answered.
    pub async fn run_until(self, stop: impl Future<Output = ()>) {
        let (state, body_timeout) = (self.state, self.body_timeout);
        serve(self.listener, self.max_connections, stop, move |request| {
            respond(state.clone(), body_timeout, request)
        })
        .await;
    }
}

/// Whose events are posted at this address, if any are.
fn owner(path: &str) -> Option<&str> {
    split_path(path)
        // In the name of a permission, no tenant means the whole installation.
        .filter(|(tenant, rest)| !tenant.is_empty() && *rest == PATH)
        .map(|(tenant, _)| tenant)
}

async fn respond(state: State, body_timeout: Duration, request: Request<Incoming>) -> Reply {
    let metrics = || {
        state
            .log
            .metrics()
            .render(gauges(&state), state.guard.as_deref())
    };
    if let Some(answer) = operate(&request, || readiness(&state), metrics) {
        return answer;
    }
    let owner = owner(request.uri().path()).map(String::from);
    let posting = owner.is_some();
    let log = state.log.clone();
    // A request that fails still gets its span.
    let mut span = None;
    if posting {
        let incoming = request.headers().get("traceparent");
        let incoming = incoming
            .and_then(|v| v.to_str().ok())
            .and_then(Context::parse);
        span = log
            .tracer()
            .start_span("POST /events", Kind::Server, incoming);
    }
    // Names that nobody has are not counted, as anyone can make them up.
    let tenants = state.config.get();
    let label = owner
        .as_deref()
        .filter(|name| tenants.tenants.contains_key(*name));
    let label = label.map_or(String::new(), |name| format!("{},", metrics::tenant(name)));
    drop(tenants);
    let response = match &owner {
        Some(tenant) => handle(state, tenant, body_timeout, request, &mut span).await,
        None => answer(StatusCode::NOT_FOUND, "post events to /events"),
    };
    if posting {
        let code = response.status().as_u16();
        let status = format!("{label}status=\"{code}\"");
        log.metrics().add(metrics::INGEST, &status, 1);
        if let Some(mut span) = span {
            span.number("http.response.status_code", i64::from(code));
            let accepted = response.status() == StatusCode::ACCEPTED;
            span.end((!accepted).then(|| format!("answered {code}")));
        }
    }
    response
}

/// How many files this process may have open, if it is known and limited. Only read on Linux.
pub fn open_file_limit() -> Option<u64> {
    let limits = std::fs::read_to_string("/proc/self/limits").ok()?;
    open_files_in(&limits)
}

/// The soft limit on open files in the text of `/proc/self/limits`; `None` if there is none.
pub fn open_files_in(limits: &str) -> Option<u64> {
    let line = limits
        .lines()
        .find(|line| line.starts_with("Max open files"))?;
    // "Max open files  <soft>  <hard>  files"
    line.split_whitespace().nth(3)?.parse().ok()
}

/// How many connections to serve with `open_files` available: what is left after the files the
/// rest of the process needs, and at least a few so that it can answer at all.
pub fn connection_limit(open_files: Option<u64>, config: &Config) -> usize {
    let Some(open_files) = open_files else {
        return MAX_CONNECTIONS;
    };
    let destinations = config.destinations.values();
    let reserved = destinations
        .map(|d| u64::from(d.concurrency) + FILES_PER_DESTINATION)
        .sum::<u64>()
        + OTHER_FILES;
    let room = usize::try_from(open_files.saturating_sub(reserved)).unwrap_or(usize::MAX);
    room.clamp(16, MAX_CONNECTIONS)
}

/// Not ready when there may be no room for the next event.
fn readiness(state: &State) -> Result<(), String> {
    let largest = state.config.get().server.max_event_size;
    if state.log.used_bytes().saturating_add(largest) > state.log.max_disk() {
        return Err("the disk limit is reached".into());
    }
    Ok(())
}

fn gauges(state: &State) -> Vec<(&'static str, String, u64)> {
    let log = &state.log;
    let mut gauges = vec![
        (metrics::DISK_USED, String::new(), log.used_bytes()),
        (metrics::DISK_LIMIT, String::new(), log.max_disk()),
    ];
    for name in state.config.get().tenants.keys() {
        let (bytes, waiting) = log.used_by(name);
        gauges.push((metrics::TENANT_DISK, metrics::tenant(name), bytes));
        gauges.push((metrics::TENANT_WAITING, metrics::tenant(name), waiting));
    }
    let next = log.next_offset();
    for name in state.config.get().destinations.keys() {
        let unread = next.saturating_sub(log.cursor(name).unwrap_or(0));
        gauges.push((metrics::UNREAD, metrics::destination(name), unread));
    }
    if let Some((exported, dropped)) = log.tracer().counts() {
        gauges.push((metrics::SPANS, "result=\"exported\"".into(), exported));
        gauges.push((metrics::SPANS, "result=\"dropped\"".into(), dropped));
    }
    gauges
}

async fn handle(
    state: State,
    tenant: &str,
    body_timeout: Duration,
    request: Request<Incoming>,
    span: &mut Option<Active>,
) -> Reply {
    if request.method() != Method::POST {
        let response = answer(StatusCode::METHOD_NOT_ALLOWED, "only POST is served");
        return with(response, ALLOW, "POST");
    }
    // Held while the request is read, so that a reload does not change its limits half way.
    let config = state.config.get();
    let (mut head, body) = request.into_parts();
    let sender = match sender(&state, &config, tenant, &mut head.headers) {
        Ok(sender) => sender,
        Err(refusal) if refusal.status() == StatusCode::UNAUTHORIZED => {
            return with(refusal, WWW_AUTHENTICATE, "Bearer");
        }
        Err(refusal) => return refusal,
    };

    let limit = usize::try_from(config.server.max_event_size).unwrap_or(usize::MAX);
    let body = match read(body, limit, body_timeout).await {
        Ok(body) => body.to_vec(),
        Err(refusal) => return refusal,
    };

    let mut trace: BTreeMap<String, String> = ["traceparent", "tracestate"]
        .into_iter()
        .filter_map(|name| {
            let value = head.headers.get(name)?.to_str().ok()?;
            Some((name.to_string(), value.to_string()))
        })
        .collect();
    if let Some(span) = span.as_ref() {
        // The event is stored as a child of this request's span, so that its deliveries are
        // too. A `tracestate` means nothing without a valid parent to go with it.
        let valid = trace.get("traceparent").and_then(|v| Context::parse(v));
        if valid.is_none() {
            trace.remove("tracestate");
        }
        trace.insert("traceparent".into(), span.context().header());
    }
    let event = match binding::parse(&head.headers, body) {
        Ok(event) => event,
        Err(problem) => return answer(StatusCode::BAD_REQUEST, &problem),
    };
    if let Some(span) = span.as_mut() {
        for (key, name) in [
            ("cloudevents.event.id", "id"),
            ("cloudevents.event.type", "type"),
        ] {
            if let Some(value) = event.attributes.all().get(name) {
                span.text(key, value.as_str());
            }
        }
    }
    if let Some((guard, sender)) = sender {
        let parent = trace.get("traceparent");
        let id = parent.and_then(|parent| trace::trace_id(parent));
        if let Err(refusal) = permitted(guard, &sender, tenant, &event.attributes, id.as_deref()) {
            return refusal;
        }
    }
    if !config.tenants.contains_key(tenant) {
        return no_tenant();
    }
    // Only counted here, so that nobody can use up the events of a tenant without its permission.
    if let Err(limit) = state.log.arrives(tenant) {
        return limited(&state, tenant, limit);
    }
    // Routed by the config of this moment, which stays current until the record is queued: a
    // reload that has replaced it can then count on no more records following the old routes.
    let queued = state.config.with(|config| {
        let routes = &config.tenants.get(tenant)?.routes;
        let to = route::destinations(routes, &event.attributes);
        if to.is_empty() {
            return None;
        }
        let record = Record {
            tenant: tenant.into(),
            to: to.into_iter().map(String::from).collect(),
            mode: event.mode,
            attributes: event.attributes.all().clone(),
            body: event.body,
            trace,
        };
        Some(state.log.append_for(tenant, record.encode()))
    });
    let Some(queued) = queued else {
        return answer(
            StatusCode::UNPROCESSABLE_ENTITY,
            "no route matches the event",
        );
    };
    let stored = match queued {
        Ok(pending) => pending.stored().await,
        Err(problem) => Err(problem),
    };
    match stored {
        Ok(_) => answer(StatusCode::ACCEPTED, ""),
        Err(AppendError::Limited(limit)) => limited(&state, tenant, limit),
        Err(problem @ AppendError::Busy) => {
            answer(StatusCode::TOO_MANY_REQUESTS, &problem.to_string())
        }
        Err(problem @ (AppendError::Full | AppendError::Stopped)) => {
            answer(StatusCode::SERVICE_UNAVAILABLE, &problem.to_string())
        }
    }
}

/// Who sends a request, if stationmaster has to say whether they may, or the answer that refuses it.
fn sender<'a>(
    state: &'a State,
    config: &Config,
    tenant: &str,
    headers: &mut HeaderMap,
) -> Result<Option<(&'a Guard, Name)>, Reply> {
    let token = config.server.bearer_token.as_ref();
    // It says nothing of who sends it, so it is only good for the tenant that has always been there.
    let token = token.filter(|_| tenant == DEFAULT);
    match (&state.guard, token.map(|token| carries(headers, token))) {
        (None, Some(false)) => Err(answer(
            StatusCode::UNAUTHORIZED,
            "a valid bearer token is needed",
        )),
        (None, _) => Ok(None),
        // Senders can move to their own keys one by one.
        (Some(_), Some(true)) => {
            state.log.metrics().add(metrics::OLD_TOKEN, "", 1);
            Ok(None)
        }
        (Some(guard), _) => Ok(Some((guard, guard.caller(headers, true)?))),
    }
}

fn no_tenant() -> Reply {
    answer(StatusCode::NOT_FOUND, "there is no such tenant here")
}

/// The answer to an event that its tenant has no room for. Others are not affected.
fn limited(state: &State, tenant: &str, limit: Limit) -> Reply {
    let labels = format!("{},limit=\"{}\"", metrics::tenant(tenant), limit.as_str());
    state.log.metrics().add(metrics::LIMITED, &labels, 1);
    let problem = AppendError::Limited(limit).to_string();
    let response = answer(StatusCode::TOO_MANY_REQUESTS, &problem);
    match limit {
        Limit::Rate => with(response, RETRY_AFTER, "1"),
        Limit::Disk | Limit::Waiting => response,
    }
}

/// Whether `sender` may send this event. The facts are those that it is stored and routed with.
fn permitted(
    guard: &Guard,
    sender: &Name,
    tenant: &str,
    event: &Attributes,
    trace: Option<&str>,
) -> Result<(), Reply> {
    let events = format!("pointsman:{tenant}:events").parse::<Name>();
    // It is not a name that a tenant can have.
    let events = events.map_err(|_| no_tenant())?;
    let facts = [("event.type", "type"), ("event.source", "source")];
    let facts = facts.map(|(fact, name)| Some((fact, event.all().get(name)?.as_str())));
    let facts: Vec<(&str, &str)> = facts.into_iter().flatten().collect();
    let ask = Ask {
        caller: sender,
        action: "pointsman:SendEvent",
        resource: &events,
        facts: &facts,
    };
    guard.allow(&ask, trace)
}

/// Whether the request holds `Authorization: Bearer <token>`.
fn carries(headers: &HeaderMap, token: &str) -> bool {
    let value = headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok());
    let Some((scheme, given)) = value.and_then(|v| v.split_once(' ')) else {
        return false;
    };
    scheme.eq_ignore_ascii_case("bearer") && same_token(given.as_bytes(), token)
}
