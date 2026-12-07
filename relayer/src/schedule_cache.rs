use std::{
    collections::{HashMap, HashSet},
    str::FromStr,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, RwLock,
    },
    thread,
    thread::{sleep, Builder, JoinHandle},
    time::Duration,
};

use jito_core::sanitize_error_message;
use jito_rpc::load_balancer::LoadBalancer;
use log::{debug, error};
use solana_clock::{Slot, DEFAULT_SLOTS_PER_EPOCH};
use solana_metrics::datapoint_info;
use solana_pubkey::Pubkey;

#[derive(Default)]
struct LeaderScheduleData {
    slot_to_leader: HashMap<Slot, Pubkey>,
    scheduled_validators: HashSet<Pubkey>,
}

pub struct LeaderScheduleCacheUpdater {
    schedules: Arc<RwLock<LeaderScheduleData>>,
    refresh_thread: JoinHandle<()>,
}

#[derive(Clone)]
pub struct LeaderScheduleUpdatingHandle {
    schedule: Arc<RwLock<LeaderScheduleData>>,
}

impl LeaderScheduleUpdatingHandle {
    #[cfg(test)]
    pub fn from_slot_map(slot_to_leader: HashMap<Slot, Pubkey>) -> LeaderScheduleUpdatingHandle {
        let scheduled_validators = slot_to_leader.values().copied().collect();
        LeaderScheduleUpdatingHandle {
            schedule: Arc::new(RwLock::new(LeaderScheduleData {
                slot_to_leader,
                scheduled_validators,
            })),
        }
    }

    #[cfg(test)]
    pub fn leader_for_slot(&self, slot: &Slot) -> Option<Pubkey> {
        self.schedule
            .read()
            .unwrap()
            .slot_to_leader
            .get(slot)
            .cloned()
    }

    pub fn leaders_for_slots(&self, slots: &[Slot]) -> HashSet<Pubkey> {
        let schedule = self.schedule.read().unwrap();
        slots
            .iter()
            .filter_map(|s| schedule.slot_to_leader.get(s).cloned())
            .collect()
    }

    pub fn is_scheduled_validator(&self, pubkey: &Pubkey) -> bool {
        self.schedule
            .read()
            .unwrap()
            .scheduled_validators
            .contains(pubkey)
    }
}

impl LeaderScheduleCacheUpdater {
    pub fn new(
        load_balancer: &Arc<LoadBalancer>,
        exit: &Arc<AtomicBool>,
    ) -> LeaderScheduleCacheUpdater {
        let schedules = Arc::new(RwLock::new(LeaderScheduleData::default()));
        let refresh_thread = Self::refresh_thread(schedules.clone(), load_balancer.clone(), exit);
        LeaderScheduleCacheUpdater {
            schedules,
            refresh_thread,
        }
    }

    /// Gets a handle to a constantly updating leader schedule handler
    pub fn handle(&self) -> LeaderScheduleUpdatingHandle {
        LeaderScheduleUpdatingHandle {
            schedule: self.schedules.clone(),
        }
    }

    pub fn join(self) -> thread::Result<()> {
        self.refresh_thread.join()
    }

    fn refresh_thread(
        schedule: Arc<RwLock<LeaderScheduleData>>,
        load_balancer: Arc<LoadBalancer>,
        exit: &Arc<AtomicBool>,
    ) -> JoinHandle<()> {
        let exit = exit.clone();
        Builder::new()
            .name("leader-schedule-refresh".to_string())
            .spawn(move || {
                while !exit.load(Ordering::Relaxed) {
                    let mut update_ok_count = 0;
                    let mut update_fail_count = 0;

                    match Self::update_leader_cache(&load_balancer, &schedule) {
                        true => update_ok_count += 1,
                        false => update_fail_count += 1,
                    }

                    let slots_in_schedule = schedule.read().unwrap().slot_to_leader.len();

                    datapoint_info!(
                        "schedule-cache-update",
                        ("update_ok_count", update_ok_count, i64),
                        ("update_fail_count", update_fail_count, i64),
                        ("slots_in_schedule", slots_in_schedule, i64),
                    );

                    for _ in 0..100 {
                        if exit.load(Ordering::Relaxed) {
                            break;
                        }
                        sleep(Duration::from_millis(100));
                    }
                }
            })
            .unwrap()
    }

    fn insert_epoch_schedule(
        slot_to_leader: &mut HashMap<Slot, Pubkey>,
        scheduled_validators: &mut HashSet<Pubkey>,
        epoch_offset: Slot,
        leader_schedule: &HashMap<String, Vec<usize>>,
    ) {
        for (pk_str, slots) in leader_schedule {
            let Ok(pubkey) = Pubkey::from_str(pk_str) else {
                continue;
            };
            if !slots.is_empty() {
                scheduled_validators.insert(pubkey);
            }
            for &slot in slots {
                slot_to_leader.insert(epoch_offset.saturating_add(slot as u64), pubkey);
            }
        }
    }

    fn update_leader_cache(
        load_balancer: &Arc<LoadBalancer>,
        schedule: &Arc<RwLock<LeaderScheduleData>>,
    ) -> bool {
        let rpc_client = load_balancer.rpc_client();

        let epoch_info = match rpc_client.get_epoch_info() {
            Ok(info) => info,
            Err(e) => {
                error!(
                    "failed to fetch epoch info from RPC: {}",
                    sanitize_error_message(&e.to_string())
                );
                return false;
            }
        };
        let leader_schedule = match rpc_client.get_leader_schedule(Some(epoch_info.absolute_slot)) {
            Ok(Some(schedule)) => schedule,
            Ok(None) => {
                error!(
                    "leader schedule unavailable for slot {}",
                    epoch_info.absolute_slot
                );
                return false;
            }
            Err(e) => {
                error!(
                    "failed to fetch leader schedule from RPC: {}",
                    sanitize_error_message(&e.to_string())
                );
                return false;
            }
        };

        let epoch_offset = epoch_info
            .absolute_slot
            .saturating_sub(epoch_info.slot_index);
        debug!("read leader schedule of length: {}", leader_schedule.len());

        let mut slot_to_leader = HashMap::with_capacity(DEFAULT_SLOTS_PER_EPOCH as usize);
        let mut scheduled_validators = HashSet::with_capacity(leader_schedule.len());
        Self::insert_epoch_schedule(
            &mut slot_to_leader,
            &mut scheduled_validators,
            epoch_offset,
            &leader_schedule,
        );

        // Pre-fetch next epoch near the epoch boundary so slot lookahead stays populated across rollover.
        if epoch_info.slot_index.saturating_add(100) >= epoch_info.slots_in_epoch {
            let next_epoch_start = epoch_offset.saturating_add(epoch_info.slots_in_epoch);
            if let Ok(Some(next_schedule)) = rpc_client.get_leader_schedule(Some(next_epoch_start))
            {
                Self::insert_epoch_schedule(
                    &mut slot_to_leader,
                    &mut scheduled_validators,
                    next_epoch_start,
                    &next_schedule,
                );
            }
        }

        *schedule.write().unwrap() = LeaderScheduleData {
            slot_to_leader,
            scheduled_validators,
        };
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_leader_schedule_handle_o1_lookup_and_slot_queries() {
        let v1 = Pubkey::new_unique();
        let v2 = Pubkey::new_unique();
        let unscheduled = Pubkey::new_unique();

        let mut map = HashMap::new();
        map.insert(100, v1);
        map.insert(101, v1);
        map.insert(102, v2);
        let handle = LeaderScheduleUpdatingHandle::from_slot_map(map);

        assert_eq!(handle.leader_for_slot(&100), Some(v1));
        assert_eq!(handle.leader_for_slot(&102), Some(v2));
        assert_eq!(handle.leader_for_slot(&999), None);

        let leaders = handle.leaders_for_slots(&[100, 101, 102, 103]);
        assert_eq!(leaders.len(), 2);
        assert!(leaders.contains(&v1));
        assert!(leaders.contains(&v2));

        assert!(handle.is_scheduled_validator(&v1));
        assert!(handle.is_scheduled_validator(&v2));
        assert!(!handle.is_scheduled_validator(&unscheduled));
    }
}
