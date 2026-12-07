use std::{
    collections::HashMap,
    str::FromStr,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, RwLock,
    },
    thread::{self, sleep, Builder, JoinHandle},
    time::{Duration, Instant},
};

use jito_rpc::load_balancer::LoadBalancer;
use log::warn;
use solana_client::client_error;
use solana_pubkey::Pubkey;
use solana_streamer::streamer::StakedNodes;

const PK_TO_STAKE_REFRESH_DURATION: Duration = Duration::from_secs(5);

pub struct StakedNodesUpdaterService {
    thread_hdl: JoinHandle<()>,
}

impl StakedNodesUpdaterService {
    pub fn new(
        exit: Arc<AtomicBool>,
        rpc_load_balancer: Arc<LoadBalancer>,
        shared_staked_nodes: Arc<RwLock<StakedNodes>>,
        staked_nodes_overrides: HashMap<Pubkey, u64>,
    ) -> Self {
        let thread_hdl = Builder::new()
            .name("staked_nodes_updater_thread".to_string())
            .spawn(move || {
                let mut last_stakes: Option<Instant> = None;
                while !exit.load(Ordering::Relaxed) {
                    match Self::try_refresh_pk_to_stake(&mut last_stakes, &rpc_load_balancer) {
                        Ok(Some(stake_map)) => {
                            let shared =
                                StakedNodes::new(stake_map, staked_nodes_overrides.clone());
                            *shared_staked_nodes.write().unwrap() = shared;
                        }
                        Ok(None) => {}
                        Err(err) => {
                            warn!(
                                "Failed to refresh pk to stake map! Error: {}",
                                crate::sanitize_error_message(&err.to_string())
                            );
                            let deadline = Instant::now() + PK_TO_STAKE_REFRESH_DURATION;
                            while !exit.load(Ordering::Relaxed) && Instant::now() < deadline {
                                sleep(Duration::from_millis(100));
                            }
                        }
                    }
                }
            })
            .unwrap();

        Self { thread_hdl }
    }

    fn try_refresh_pk_to_stake(
        last_stakes: &mut Option<Instant>,
        rpc_load_balancer: &Arc<LoadBalancer>,
    ) -> client_error::Result<Option<Arc<HashMap<Pubkey, u64>>>> {
        let should_refresh =
            last_stakes.map_or(true, |last| last.elapsed() >= PK_TO_STAKE_REFRESH_DURATION);
        if should_refresh {
            let client = rpc_load_balancer.rpc_client();
            let vote_accounts = client.get_vote_accounts()?;

            let mut map: HashMap<Pubkey, u64> = HashMap::new();
            for vote_account in vote_accounts
                .current
                .iter()
                .chain(vote_accounts.delinquent.iter())
            {
                if let Ok(node_pubkey) = Pubkey::from_str(&vote_account.node_pubkey) {
                    let entry = map.entry(node_pubkey).or_insert(0);
                    *entry = entry.saturating_add(vote_account.activated_stake);
                }
            }

            *last_stakes = Some(Instant::now());
            Ok(Some(Arc::new(map)))
        } else {
            sleep(Duration::from_millis(100));
            Ok(None)
        }
    }

    pub fn join(self) -> thread::Result<()> {
        self.thread_hdl.join()
    }
}
