//! The `tpu` module implements the Transaction Processing Unit, a
//! multi-stage transaction processing pipeline in software.
use std::{
    collections::HashMap,
    net::UdpSocket,
    num::NonZeroUsize,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, RwLock,
    },
    thread,
    thread::JoinHandle,
    time::Duration,
};

use crossbeam_channel::Receiver;
use jito_rpc::load_balancer::LoadBalancer;
use solana_keypair::Keypair;
use solana_message::v1::MAX_TRANSACTION_SIZE;
use solana_pubkey::Pubkey;
use solana_streamer::{
    nonblocking::swqos::SwQosConfig,
    quic::{
        default_num_tpu_transaction_receive_threads, spawn_stake_weighted_qos_server,
        QuicStreamerConfig, SpawnServerResult,
    },
    streamer::StakedNodes,
};
use tokio_util::sync::CancellationToken;

use crate::{
    fetch_stage::FetchStage, sigverify_stage::SigVerifyStage,
    staked_nodes_updater_service::StakedNodesUpdaterService, BankingPacketBatch,
};

pub const MAX_CONNECTIONS_PER_IPADDR_PER_MIN: u64 = 64;

#[derive(Debug)]
pub struct TpuSockets {
    pub transactions_quic_sockets: Vec<UdpSocket>,
    pub transactions_forwards_quic_sockets: Vec<UdpSocket>,
}

pub struct Tpu {
    fetch_stage: FetchStage,
    staked_nodes_updater_service: StakedNodesUpdaterService,
    sigverify_stage: SigVerifyStage,
    thread_handles: Vec<JoinHandle<()>>,
}

impl Tpu {
    pub const TPU_QUEUE_CAPACITY: usize = 10_000;

    pub fn new(
        sockets: TpuSockets,
        exit: &Arc<AtomicBool>,
        keypair: &Keypair,
        rpc_load_balancer: &Arc<LoadBalancer>,
        max_unstaked_connections: usize,
        max_staked_connections: usize,
        staked_nodes_overrides: HashMap<Pubkey, u64>,
    ) -> (Self, Receiver<BankingPacketBatch>) {
        let TpuSockets {
            transactions_quic_sockets,
            transactions_forwards_quic_sockets,
        } = sockets;

        let staked_nodes = Arc::new(RwLock::new(StakedNodes::new(
            Arc::new(HashMap::new()),
            staked_nodes_overrides.clone(),
        )));
        let staked_nodes_updater_service = StakedNodesUpdaterService::new(
            exit.clone(),
            rpc_load_balancer.clone(),
            staked_nodes.clone(),
            staked_nodes_overrides,
        );

        // sender tracked as fetch_stage-channel_stats.tpu_sender_len
        let (tpu_sender, tpu_receiver) = crossbeam_channel::bounded(Tpu::TPU_QUEUE_CAPACITY);

        // receiver tracked as fetch_stage-channel_stats.tpu_forwards_receiver_len
        let (tpu_forwards_sender, tpu_forwards_receiver) =
            crossbeam_channel::bounded(Tpu::TPU_QUEUE_CAPACITY);

        // The QUIC servers stop on this token; cancel it once the relayer starts shutting down.
        let cancel = CancellationToken::new();
        let exit_watcher = {
            let exit = exit.clone();
            let cancel = cancel.clone();
            thread::Builder::new()
                .name("tpu_exit_watcher".to_string())
                .spawn(move || {
                    while !exit.load(Ordering::Relaxed) {
                        thread::sleep(Duration::from_millis(100));
                    }
                    cancel.cancel();
                })
                .unwrap()
        };

        // Accept streams up to the v1 transaction size limit (SIMD-0296/0385), like the
        // validator's TPU. The streamer's default is the legacy 1232-byte packet size.
        let quic_streamer_config = QuicStreamerConfig {
            max_connections_per_ipaddr_per_min: MAX_CONNECTIONS_PER_IPADDR_PER_MIN,
            num_threads: NonZeroUsize::new(default_num_tpu_transaction_receive_threads())
                .expect("non-zero QUIC threads"),
            stream_receive_window_size: MAX_TRANSACTION_SIZE as u32,
            max_stream_data_bytes: MAX_TRANSACTION_SIZE as u32,
            ..QuicStreamerConfig::default()
        };

        let SpawnServerResult {
            thread: tpu_quic_t, ..
        } = spawn_stake_weighted_qos_server(
            "solRlyQuicTpu",
            "quic_streamer_tpu",
            transactions_quic_sockets.into_iter().map(Into::into),
            keypair,
            tpu_sender.clone(),
            staked_nodes.clone(),
            quic_streamer_config.clone(),
            SwQosConfig {
                max_staked_connections,
                max_unstaked_connections,
                ..SwQosConfig::default()
            },
            cancel.clone(),
        )
        .unwrap();

        let SpawnServerResult {
            thread: tpu_forwards_quic_t,
            ..
        } = spawn_stake_weighted_qos_server(
            "solRlyQuicTpuFwd",
            "quic_streamer_tpu_forwards",
            transactions_forwards_quic_sockets
                .into_iter()
                .map(Into::into),
            keypair,
            tpu_forwards_sender,
            staked_nodes,
            quic_streamer_config,
            SwQosConfig {
                max_staked_connections,
                max_unstaked_connections: 0, // Prevent unstaked nodes from forwarding transactions
                ..SwQosConfig::default()
            },
            cancel,
        )
        .unwrap();

        let fetch_stage = FetchStage::new(tpu_forwards_receiver, tpu_sender, exit.clone());

        let (verified_sender, verified_receiver) =
            crossbeam_channel::bounded(Tpu::TPU_QUEUE_CAPACITY);
        let sigverify_stage = SigVerifyStage::new(tpu_receiver, verified_sender, exit.clone());

        (
            Tpu {
                fetch_stage,
                staked_nodes_updater_service,
                sigverify_stage,
                thread_handles: vec![exit_watcher, tpu_quic_t, tpu_forwards_quic_t],
            },
            verified_receiver,
        )
    }

    pub fn join(self) -> thread::Result<()> {
        self.fetch_stage.join()?;
        self.staked_nodes_updater_service.join()?;
        self.sigverify_stage.join()?;
        for t in self.thread_handles {
            t.join()?
        }
        Ok(())
    }
}
