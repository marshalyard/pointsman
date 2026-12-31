//! pointsman: a CloudEvents router. It accepts events, stores them and delivers them.

use std::process::ExitCode;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use telegraph::connection::{Follower, Health, Times};
use telegraph::deletion::Deletions;
use telegraph::guard::Guard;
use telegraph::live::Live;
use telegraph::log::Shipper;
use telegraph::process::{self, Reload};
use telegraph::trace::Tracer;
use telegraph::{info, warn};
use tokio::sync::{mpsc, oneshot};

use pointsman::config::Config;
use pointsman::delivery::{self, Delivery};
use pointsman::log::{Log, Options};
use pointsman::metrics;
use pointsman::room::{open_file_limit, Room, MAX_CONNECTIONS};
use pointsman::server::Server;
use pointsman::signalbox::{self, Told};

const USAGE: &str = "usage: pointsman run [--drop-removed] <config.yaml> | pointsman check <config.yaml> | pointsman --version | pointsman --help";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args[..] {
        ["--version" | "-V"] => {
            println!("pointsman {}", env!("CARGO_PKG_VERSION"));
            ExitCode::SUCCESS
        }
        ["--help" | "-h"] => {
            println!("{USAGE}");
            ExitCode::SUCCESS
        }
        ["check", path] => check(path),
        ["run", path] => run(path, false),
        ["run", "--drop-removed", path] => run(path, true),
        _ => {
            eprintln!("{USAGE}");
            ExitCode::from(2)
        }
    }
}

/// How often a watched config file is looked at. A change is applied once it reads the same
/// twice, so that a file is not loaded half written.
const WATCH_EVERY: Duration = Duration::from_secs(1);

fn read(path: &str) -> Result<String, String> {
    std::fs::read_to_string(path).map_err(|error| format!("{path}: {error}"))
}

fn parse(path: &str, text: &str) -> Result<Config, String> {
    pointsman::config::load(text, &|name| std::env::var(name).ok())
        .map_err(|problems| format!("{path}:\n{problems}"))
}

fn load(path: &str) -> Result<Config, String> {
    parse(path, &read(path)?)
}

fn check(path: &str) -> ExitCode {
    match load(path) {
        Ok(config) => {
            // The limit here may differ from the one where it will run, which cannot be known.
            if let Err(problem) = Room::new(open_file_limit(), &config) {
                eprintln!("{path}:\n{problem}");
                return ExitCode::FAILURE;
            }
            let count =
                |n: usize, what: &str| format!("{n} {what}{}", if n == 1 { "" } else { "s" });
            println!(
                "ok: {}, {}",
                count(config.destinations.len(), "destination"),
                count(
                    config.tenants.values().map(|t| t.routes.len()).sum(),
                    "route"
                )
            );
            ExitCode::SUCCESS
        }
        Err(problems) => {
            eprintln!("{problems}");
            ExitCode::FAILURE
        }
    }
}

fn run(path: &str, drop_removed: bool) -> ExitCode {
    match serve(path, drop_removed) {
        Ok(()) => ExitCode::SUCCESS,
        Err(problem) => {
            eprintln!("{problem}");
            ExitCode::FAILURE
        }
    }
}

fn health(readiness: Result<(), String>) -> Health {
    let reason = readiness.err();
    Health {
        ready: reason.is_none(),
        reason: reason.unwrap_or_default(),
        version: env!("CARGO_PKG_VERSION").into(),
    }
}

fn serve(path: &str, drop_removed: bool) -> Result<(), String> {
    let text = read(path)?;
    let config = parse(path, &text)?;
    let limit = open_file_limit();
    let room = Room::new(limit, &config).map_err(|problem| format!("{path}:\n{problem}"))?;
    let log = Log::open(Options::new(&config.storage)).map_err(|error| error.to_string())?;
    let runtime = tokio::runtime::Runtime::new().map_err(|error| error.to_string())?;
    runtime.block_on(async {
        let config = Arc::new(Live::new(config));
        let log = Arc::new(log);
        // Tracing is read once: a reload that changes it is refused.
        if let Some(tracing) = config.get().tracing.clone() {
            let tracer = Tracer::start("pointsman", env!("CARGO_PKG_VERSION"), &tracing)
                .map_err(|error| error.to_string())?;
            log.set_tracer(tracer);
        }
        let deletions = Deletions::default();
        let guard = match &config.get().stationmaster {
            Some(settings) => {
                let (dir, times) = (log.dir(), Times::default());
                let opened =
                    Guard::open_removing("pointsman", settings, dir, times, &deletions).await;
                let (guard, follow) = opened.map_err(|error| error.to_string())?;
                tokio::spawn(follow);
                Some(guard)
            }
            None => None,
        };
        let own = guard.as_ref().map(|guard| guard.identity().clone());
        let shipper = match &config.get().logbook {
            Some(logbook) => {
                let shipper = Shipper::start(&logbook.url, "pointsman", own.clone())
                    .map_err(|error| format!("logbook: {error}"))?;
                telegraph::log::send_to(shipper.clone());
                Some(shipper)
            }
            None => None,
        };
        // Bound first, so that nothing is delivered if the address is taken.
        let mut server = Server::bind(config.clone(), log.clone(), guard)
            .await
            .map_err(|error| format!("cannot listen: {error}"))?
            .removing(deletions.clone());
        server.max_connections = room.connections;
        // With signalbox, where events go is not known yet.
        let told = config.get().signalbox.clone();
        let start = {
            let deletions = deletions.clone();
            move |config, log, own| {
                delivery::start_removing(config, log, drop_removed, own, deletions)
            }
        };
        let mut delivery = match told {
            Some(_) => {
                server.ready().store(false, Ordering::Release);
                None
            }
            None => Some(
                start.clone()(config.clone(), log.clone(), own.clone())
                    .map_err(|error| error.to_string())?,
            ),
        };
        let ready = server.ready();
        let readiness = server.readiness();
        // Installed before saying we are listening; until then a signal ends the process.
        let (hang_up, mut end) = process::signals().map_err(|error| error.to_string())?;
        for result in ["applied", "refused"] {
            let labels = format!("result=\"{result}\"");
            log.metrics().add(metrics::RELOADS, &labels, 0);
        }
        let address = server.local_addr().map_err(|error| error.to_string())?;
        info!("listening on {address}");
        if let Some(own) = &own {
            info!("{} has the public key {}", own.name, own.key.public());
            if config.get().server.bearer_token.is_some() {
                warn!("the single token still lets anyone in who has it");
            }
        }
        if let Some(limit) = limit {
            if room.connections < MAX_CONNECTIONS {
                warn!(
                    "the limit on open files is {limit}, so at most {} connections are \
                     served at once; raise it to serve more",
                    room.connections
                );
            }
        }
        if let Some(tracing) = &config.get().tracing {
            info!(
                "tracing to {}, recording {}% of new traces",
                tracing.endpoint,
                tracing.sample * 100.0
            );
        }
        let (stop_server, stopped) = oneshot::channel::<()>();
        let server = tokio::spawn(server.run_until(async {
            let _ = stopped.await;
        }));

        let (failed, mut failure) = mpsc::channel::<String>(1);
        let following = match (&told, &own) {
            (Some(signalbox), Some(own)) => {
                let base = config.get();
                let told = Told::new(base.clone(), config.clone(), room);
                let state = told.state();
                let to_follow = signalbox.to_follow(own.clone());
                let to_follow = to_follow.map_err(|error| error.to_string())?;
                let copy = log.dir().join("signalbox.json");
                // All that was saved is taken before anything is delivered.
                let follower = tokio::select! {
                    opened = Follower::open(to_follow, copy.clone(), told) => opened,
                    () = end.asked() => return Ok(()),
                };
                let follower =
                    follower.map_err(|error| format!("{}: {error}", copy.display()))?;
                // signalbox is told how this is and what was used, with each report.
                let health = move || health(readiness());
                let follower = follower.telling(health, log.metrics().totals());
                let mut status = follower.status();
                let follow = tokio::spawn(follower.run());
                let (config, log, own) = (config.clone(), log.clone(), own.clone());
                let shared = state.clone();
                let start = tokio::spawn(async move {
                    if status.borrow().revision.is_none() {
                        info!("waiting for signalbox to say where events go");
                    }
                    // It is known once a list has arrived, now or before.
                    if status.wait_for(|now| now.revision.is_some()).await.is_err() {
                        return;
                    }
                    let mut state = shared.lock().await;
                    match start(config, log, Some(own)) {
                        Ok(delivery) => {
                            state.delivery = Some(delivery);
                            ready.store(true, Ordering::Release);
                        }
                        Err(problem) => {
                            let _ = failed.send(problem.to_string()).await;
                        }
                    }
                });
                let removal = tokio::spawn(signalbox::remove_deleted(state.clone()));
                Some((state, follow, start, removal))
            }
            _ => None,
        };

        let mut problem = None;
        tokio::select! {
            () = reload_when_asked(path, text, room, &config, &log, delivery.as_mut(), hang_up) => {}
            Some(failed) = failure.recv() => problem = Some(failed),
            () = end.asked() => {}
        }

        info!("stopping");
        let _ = stop_server.send(());
        if let Some((state, follow, start, removal)) = following {
            // With the lock, neither is in the middle of a change.
            let mut state = state.lock().await;
            follow.abort();
            start.abort();
            removal.abort();
            delivery = state.delivery.take();
        }
        let finish = async {
            let shutdown = async {
                if let Some(delivery) = &mut delivery {
                    delivery.shutdown().await;
                }
            };
            let _ = tokio::join!(server, shutdown);
            // After the last spans have ended and the last lines were written.
            let lines = async {
                if let Some(shipper) = &shipper {
                    shipper.flush().await;
                }
            };
            tokio::join!(log.tracer().flush(), lines);
        };
        end.finish(finish, "unfinished deliveries will be sent again")
            .await;
        problem.map_or(Ok(()), Err)
    })
}

/// Reloads on `SIGHUP`, and when the file changes if `server.watch_config` is set. Never returns.
async fn reload_when_asked(
    path: &str,
    mut applied: String,
    room: Room,
    config: &Live<Config>,
    log: &Log,
    mut delivery: Option<&mut Delivery>,
    mut hang_up: Reload,
) {
    let mut tick = tokio::time::interval(WATCH_EVERY);
    let mut changed: Option<String> = None;
    loop {
        let text = tokio::select! {
            () = hang_up.asked() => read(path),
            _ = tick.tick() => {
                if let Some(delivery) = delivery.as_deref_mut() {
                    delivery.remove_deleted().await;
                }
                if !config.get().server.watch_config {
                    continue;
                }
                // A file that is missing for a moment is being replaced.
                let Ok(text) = read(path) else { continue };
                if text == applied {
                    changed = None;
                    continue;
                }
                if changed.as_ref() != Some(&text) {
                    changed = Some(text);
                    continue;
                }
                Ok(text)
            }
        };
        changed = None;
        // What is served is from signalbox, and what was read here would replace it.
        let Some(delivery) = delivery.as_deref_mut() else {
            if let Ok(text) = text {
                applied = text;
            }
            warn!("reload refused: with signalbox, a change of the config needs a restart");
            continue;
        };
        let outcome = match text {
            Ok(text) => {
                // Remembered even if refused, so that the refusal is reported once.
                applied = text;
                match parse(path, &applied) {
                    Ok(new) => match room.check(&new) {
                        Ok(()) => delivery.reload(new).await,
                        Err(problem) => Err(problem),
                    },
                    Err(problem) => Err(problem),
                }
            }
            Err(problem) => Err(problem),
        };
        let result = if outcome.is_ok() {
            "result=\"applied\""
        } else {
            "result=\"refused\""
        };
        log.metrics().add(metrics::RELOADS, result, 1);
        match outcome {
            Ok(()) => info!("reloaded the config"),
            Err(problem) => warn!("reload refused, keeping the old config:\n{problem}"),
        }
    }
}
