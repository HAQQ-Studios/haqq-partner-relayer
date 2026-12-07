use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, RwLock,
    },
    thread,
    thread::{Builder, JoinHandle},
    time::{Duration, Instant},
};

use crossbeam_channel::{select, tick, Receiver, Sender};
use solana_clock::Slot;
use solana_metrics::datapoint_info;

#[derive(PartialEq, Eq, Copy, Clone)]
pub enum HealthState {
    Unhealthy = 0,
    Healthy = 1,
}

pub struct HealthManager {
    state: Arc<RwLock<HealthState>>,
    manager_thread: JoinHandle<()>,
}

/// Manages health status of the relayer. Reports to metrics and other parts of system health
/// status so they can react accordingly.
impl HealthManager {
    pub fn new(
        slot_receiver: Receiver<Slot>,
        slot_sender: Sender<Slot>,
        missing_slot_unhealthy_threshold: Duration,
        exit: Arc<AtomicBool>,
    ) -> HealthManager {
        let health_state = Arc::new(RwLock::new(HealthState::Unhealthy));
        HealthManager {
            state: health_state.clone(),
            manager_thread: Builder::new()
                .name("health_manager".to_string())
                .spawn(move || {
                    let mut last_update: Option<Instant> = None;
                    let mut slot_sender_max_len = 0usize;
                    let channel_len_tick = tick(Duration::from_secs(5));
                    let check_interval = (missing_slot_unhealthy_threshold / 2)
                        .clamp(Duration::from_millis(250), Duration::from_secs(1));
                    let check_and_metrics_tick = tick(check_interval);

                    while !exit.load(Ordering::Relaxed) {
                        select! {
                            recv(check_and_metrics_tick) -> _ => {
                                let new_health_state =
                                    match last_update.is_some_and(|t| t.elapsed() <= missing_slot_unhealthy_threshold) {
                                        true => HealthState::Healthy,
                                        false => HealthState::Unhealthy,
                                    };
                                *health_state.write().unwrap() = new_health_state;
                                datapoint_info!(
                                    "relayer-health-state",
                                    ("health_state", new_health_state, i64)
                                );
                            }
                            recv(slot_receiver) -> maybe_slot => {
                                match maybe_slot {
                                    Ok(slot) => {
                                        last_update = Some(Instant::now());
                                        *health_state.write().unwrap() = HealthState::Healthy;
                                        if let Err(crossbeam_channel::TrySendError::Disconnected(_)) =
                                            slot_sender.try_send(slot)
                                        {
                                            if exit.load(Ordering::Relaxed) {
                                                break;
                                            }
                                            panic!("error forwarding slot, exiting");
                                        }
                                    }
                                    Err(_) => {
                                        if exit.load(Ordering::Relaxed) {
                                            break;
                                        }
                                        panic!("error receiving slot, exiting");
                                    }
                                }
                            }
                            recv(channel_len_tick) -> _ => {
                                datapoint_info!(
                                    "health_manager-channel_stats",
                                    ("slot_sender_len", slot_sender_max_len, i64),
                                    ("slot_sender_capacity", slot_sender.capacity().unwrap(), i64),
                                );
                                slot_sender_max_len = 0;
                            }
                        }
                        slot_sender_max_len = std::cmp::max(slot_sender_max_len, slot_sender.len());
                    }
                })
                .unwrap(),
        }
    }

    /// Return a handle to the health manager state
    pub fn handle(&self) -> Arc<RwLock<HealthState>> {
        self.state.clone()
    }

    pub fn join(self) -> thread::Result<()> {
        self.manager_thread.join()
    }
}

#[cfg(test)]
mod tests {
    use crossbeam_channel::bounded;

    use super::*;

    #[test]
    fn test_health_manager_transitions_and_nonblocking_slot_forward() {
        let (in_tx, in_rx) = bounded(4);
        let (out_tx, _out_rx) = bounded(1);
        let exit = Arc::new(AtomicBool::new(false));
        let hm = HealthManager::new(in_rx, out_tx, Duration::from_millis(300), exit.clone());
        let handle = hm.handle();

        assert!(*handle.read().unwrap() == HealthState::Unhealthy);

        // Send more slots than out_tx capacity (1) to verify non-blocking try_send.
        in_tx.send(1).unwrap();
        in_tx.send(2).unwrap();
        in_tx.send(3).unwrap();

        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline && *handle.read().unwrap() != HealthState::Healthy {
            thread::sleep(Duration::from_millis(10));
        }
        assert!(*handle.read().unwrap() == HealthState::Healthy);

        // Stops receiving slots -> reverts to Unhealthy after threshold.
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline && *handle.read().unwrap() != HealthState::Unhealthy {
            thread::sleep(Duration::from_millis(20));
        }
        assert!(*handle.read().unwrap() == HealthState::Unhealthy);

        exit.store(true, Ordering::Relaxed);
        drop(in_tx);
        hm.join().unwrap();
    }
}
