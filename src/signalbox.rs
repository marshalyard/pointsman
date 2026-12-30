//! Takes the destinations and their routes from signalbox, one subscription at a time. telegraph holds a
//! copy on disk and tells signalbox what became of each.
//!
//! Nothing is delivered or accepted until they are all known, or events would pass the ones that wait for
//! them. A subscription that is removed matches nothing at once, and goes when nothing waits for it.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use telegraph::connection::{Apply, Id, Item, Progress};
use telegraph::live::Live;
use tokio::sync::Mutex;
use tokio::time::{sleep_until, Instant};

use crate::config::{subscription_key, Config, Subscription};
use crate::delivery::Delivery;
use crate::room::Room;

/// How often it is looked whether something still waits for a subscription that is being removed.
const LOOK_EVERY: Duration = Duration::from_millis(500);

/// What signalbox says, and what delivers it.
pub struct Told {
    /// The config of the file, which says nothing of destinations.
    base: Arc<Config>,
    live: Arc<Live<Config>>,
    room: Room,
    state: Arc<Mutex<State>>,
    look_next: Instant,
}

/// Removes what deleted tenants had, once there is a delivery. Never returns.
pub async fn remove_deleted(state: Arc<Mutex<State>>) {
    loop {
        if let Some(delivery) = &mut state.lock().await.delivery {
            delivery.remove_deleted().await;
        }
        tokio::time::sleep(LOOK_EVERY).await;
    }
}

#[derive(Default)]
pub struct State {
    subscriptions: BTreeMap<String, (Id, Subscription)>,
    /// Absent until all subscriptions are known.
    pub delivery: Option<Delivery>,
}

impl Told {
    pub fn new(base: Arc<Config>, live: Arc<Live<Config>>, room: Room) -> Self {
        Self {
            base,
            live,
            room,
            state: Arc::default(),
            look_next: Instant::now(),
        }
    }

    /// For whoever starts and stops the delivery.
    pub fn state(&self) -> Arc<Mutex<State>> {
        self.state.clone()
    }

    /// Serves these, or changes nothing and says why.
    async fn serve(
        &self,
        state: &mut State,
        subscriptions: BTreeMap<String, (Id, Subscription)>,
    ) -> Result<(), String> {
        let all = subscriptions.iter().map(|(key, (_, one))| (key, one));
        let config = self.base.told(all)?;
        self.room.check(&config)?;
        match &mut state.delivery {
            Some(delivery) => delivery.reload(config).await?,
            None => self.live.replace(config),
        }
        state.subscriptions = subscriptions;
        Ok(())
    }
}

impl Apply for Told {
    async fn set(&mut self, item: &Item) -> Result<Progress, String> {
        if item.id.kind != "subscription" {
            return Err(format!("this pointsman knows no `{}`", item.id.kind));
        }
        let (key, subscription) = self.base.subscription(&item.id.name, &item.spec)?;
        let shared = self.state.clone();
        let mut state = shared.lock().await;
        let mut all = state.subscriptions.clone();
        all.insert(key, (item.id.clone(), subscription));
        self.serve(&mut state, all).await?;
        Ok(Progress::Done)
    }

    async fn remove(&mut self, id: &Id) -> Result<Progress, String> {
        // What was refused from the start is not there.
        let Some(key) = subscription_key(&id.name) else {
            return Ok(Progress::Done);
        };
        let shared = self.state.clone();
        let mut state = shared.lock().await;
        let mut all = state.subscriptions.clone();
        let Some((_, subscription)) = all.get_mut(&key) else {
            return Ok(Progress::Done);
        };
        // First it matches nothing more.
        subscription.draining = true;
        self.serve(&mut state, all).await?;
        let waits = || Ok(Progress::Working("events are still waiting for it".into()));
        let Some(delivery) = &state.delivery else {
            return waits();
        };
        if delivery.is_waiting(&key).map_err(|p| p.to_string())? {
            return waits();
        }
        let mut all = state.subscriptions.clone();
        all.remove(&key);
        self.serve(&mut state, all).await?;
        Ok(Progress::Done)
    }

    // Dropped and called again often, so the time to look is kept, and nothing is taken.
    async fn ended(&mut self) -> Id {
        loop {
            sleep_until(self.look_next).await;
            let state = self.state.lock().await;
            self.look_next = Instant::now() + LOOK_EVERY;
            let Some(delivery) = &state.delivery else {
                continue;
            };
            let mut all = state.subscriptions.iter();
            let drained = all.find(|(key, (_, one))| {
                one.draining && matches!(delivery.is_waiting(key), Ok(false))
            });
            if let Some((_, (id, _))) = drained {
                return id.clone();
            }
        }
    }
}
