use std::{
    collections::VecDeque,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread::{Builder, JoinHandle},
    time::{Duration, Instant, SystemTime},
};

use crossbeam_channel::{Receiver, RecvTimeoutError, Sender};
use jito_block_engine::block_engine::BlockEnginePackets;
use jito_core::BankingPacketBatch;
use jito_relayer::relayer::RelayerPacketBatches;
use solana_metrics::datapoint_info;
use tokio::sync::mpsc::error::TrySendError;

pub const BLOCK_ENGINE_FORWARDER_QUEUE_CAPACITY: usize = 5_000;

pub fn start_forward_and_delay_thread(
    verified_receiver: Receiver<BankingPacketBatch>,
    delay_packet_sender: Sender<RelayerPacketBatches>,
    packet_delay_ms: u32,
    block_engine_sender: tokio::sync::mpsc::Sender<BlockEnginePackets>,
    disable_mempool: bool,
    exit: &Arc<AtomicBool>,
) -> JoinHandle<()> {
    const MAX_IDLE_RECV_TIMEOUT: Duration = Duration::from_millis(5);
    let packet_delay = Duration::from_millis(packet_delay_ms as u64);
    let exit = exit.clone();

    Builder::new()
        .name("forwarder_thread".to_string())
        .spawn(move || {
            let mut buffered_packet_batches: VecDeque<RelayerPacketBatches> =
                VecDeque::with_capacity(100_000);

            let metrics_interval = Duration::from_secs(1);
            let be_capacity = block_engine_sender.max_capacity();
            let mut forwarder_metrics = ForwarderMetrics::new(
                buffered_packet_batches.capacity(),
                verified_receiver.capacity().unwrap_or_default(),
                be_capacity,
            );
            let mut last_metrics_upload = Instant::now();

            while !exit.load(Ordering::Relaxed) {
                if last_metrics_upload.elapsed() >= metrics_interval {
                    forwarder_metrics.report(0, packet_delay_ms);

                    forwarder_metrics = ForwarderMetrics::new(
                        buffered_packet_batches.capacity(),
                        verified_receiver.capacity().unwrap_or_default(),
                        be_capacity,
                    );
                    last_metrics_upload = Instant::now();
                }

                // Wake when the oldest batch matures (capped for exit/metrics responsiveness).
                let recv_timeout = buffered_packet_batches
                    .front()
                    .map(|front| {
                        packet_delay
                            .saturating_sub(front.stamp.elapsed())
                            .min(MAX_IDLE_RECV_TIMEOUT)
                    })
                    .unwrap_or(MAX_IDLE_RECV_TIMEOUT);

                match verified_receiver.recv_timeout(recv_timeout) {
                    Ok(banking_packet_batch) => {
                        let instant = Instant::now();
                        let system_time = SystemTime::now();
                        let num_packets = banking_packet_batch
                            .iter()
                            .map(|b| b.len() as u64)
                            .sum::<u64>();
                        forwarder_metrics.num_batches_received += 1;
                        forwarder_metrics.num_packets_received += num_packets;

                        // try_send because the block engine receiver only drains when it's connected
                        // and we don't want to OOM on packet_receiver
                        if !disable_mempool {
                            match block_engine_sender.try_send(BlockEnginePackets {
                                banking_packet_batch: banking_packet_batch.clone(),
                                stamp: system_time,
                                expiration: packet_delay_ms,
                            }) {
                                Ok(_) => {
                                    forwarder_metrics.num_be_packets_forwarded += num_packets;
                                }
                                Err(TrySendError::Closed(_)) => {
                                    if exit.load(Ordering::Relaxed) {
                                        break;
                                    }
                                    panic!("error sending packet batch to block engine handler");
                                }
                                Err(TrySendError::Full(_)) => {
                                    // block engine most likely not connected
                                    forwarder_metrics.num_be_packets_dropped += num_packets;
                                    forwarder_metrics.num_be_sender_full += 1;
                                }
                            }
                        }
                        buffered_packet_batches.push_back(RelayerPacketBatches {
                            stamp: instant,
                            banking_packet_batch,
                        });
                    }
                    Err(RecvTimeoutError::Timeout) => {}
                    Err(RecvTimeoutError::Disconnected) => {
                        if exit.load(Ordering::Relaxed) {
                            break;
                        }
                        panic!("packet receiver disconnected");
                    }
                }

                while let Some(packet_batches) = buffered_packet_batches.front() {
                    if packet_batches.stamp.elapsed() < packet_delay {
                        break;
                    }
                    let batch = buffered_packet_batches.pop_front().unwrap();

                    let num_packets = batch
                        .banking_packet_batch
                        .iter()
                        .map(|b| b.len() as u64)
                        .sum::<u64>();

                    match delay_packet_sender.try_send(batch) {
                        Ok(()) => {
                            forwarder_metrics.num_relayer_packets_forwarded += num_packets;
                        }
                        Err(crossbeam_channel::TrySendError::Full(_)) => {
                            forwarder_metrics.num_relayer_packets_dropped += num_packets;
                        }
                        Err(crossbeam_channel::TrySendError::Disconnected(e)) => {
                            if exit.load(Ordering::Relaxed) {
                                return;
                            }
                            panic!(
                                "exiting forwarding delayed packets: disconnected ({} batches)",
                                e.banking_packet_batch.len()
                            );
                        }
                    }
                }

                forwarder_metrics.update_queue_lengths(
                    buffered_packet_batches.len(),
                    buffered_packet_batches.capacity(),
                    verified_receiver.len(),
                    if disable_mempool {
                        0
                    } else {
                        be_capacity.saturating_sub(block_engine_sender.capacity())
                    },
                );
            }
        })
        .unwrap()
}

struct ForwarderMetrics {
    pub num_batches_received: u64,
    pub num_packets_received: u64,

    pub num_be_packets_forwarded: u64,
    pub num_be_packets_dropped: u64,
    pub num_be_sender_full: u64,

    pub num_relayer_packets_forwarded: u64,
    pub num_relayer_packets_dropped: u64,

    // high water mark on queue lengths
    pub buffered_packet_batches_max_len: usize,
    pub buffered_packet_batches_capacity: usize,
    pub verified_receiver_max_len: usize,
    pub verified_receiver_capacity: usize,
    pub block_engine_sender_max_len: usize,
    pub block_engine_sender_capacity: usize,
}

impl ForwarderMetrics {
    pub fn new(
        buffered_packet_batches_capacity: usize,
        verified_receiver_capacity: usize,
        block_engine_sender_capacity: usize,
    ) -> Self {
        ForwarderMetrics {
            num_batches_received: 0,
            num_packets_received: 0,
            num_be_packets_forwarded: 0,
            num_be_packets_dropped: 0,
            num_be_sender_full: 0,
            num_relayer_packets_forwarded: 0,
            num_relayer_packets_dropped: 0,
            buffered_packet_batches_max_len: 0,
            buffered_packet_batches_capacity,
            verified_receiver_max_len: 0,
            verified_receiver_capacity,
            block_engine_sender_max_len: 0,
            block_engine_sender_capacity,
        }
    }

    pub fn update_queue_lengths(
        &mut self,
        buffered_packet_batches_len: usize,
        buffered_packet_batches_capacity: usize,
        verified_receiver_len: usize,
        block_engine_sender_len: usize,
    ) {
        self.buffered_packet_batches_max_len = std::cmp::max(
            self.buffered_packet_batches_max_len,
            buffered_packet_batches_len,
        );
        self.buffered_packet_batches_capacity = std::cmp::max(
            self.buffered_packet_batches_capacity,
            buffered_packet_batches_capacity,
        );
        self.verified_receiver_max_len =
            std::cmp::max(self.verified_receiver_max_len, verified_receiver_len);

        self.block_engine_sender_max_len =
            std::cmp::max(self.block_engine_sender_max_len, block_engine_sender_len);
    }

    pub fn report(&self, thread_id: u64, delay: u32) {
        datapoint_info!(
            "forwarder_metrics",
            ("thread_id", thread_id, i64),
            ("delay", delay, i64),
            ("num_batches_received", self.num_batches_received, i64),
            ("num_packets_received", self.num_packets_received, i64),
            // Relayer -> Block Engine Metrics
            (
                "num_be_packets_forwarded",
                self.num_be_packets_forwarded,
                i64
            ),
            ("num_be_packets_dropped", self.num_be_packets_dropped, i64),
            ("num_be_sender_full", self.num_be_sender_full, i64),
            // Relayer -> validator metrics
            (
                "num_relayer_packets_forwarded",
                self.num_relayer_packets_forwarded,
                i64
            ),
            (
                "num_relayer_packets_dropped",
                self.num_relayer_packets_dropped,
                i64
            ),
            // Channel stats
            (
                "buffered_packet_batches_len",
                self.buffered_packet_batches_max_len,
                i64
            ),
            (
                "buffered_packet_batches_capacity",
                self.buffered_packet_batches_capacity,
                i64
            ),
            ("verified_receiver_len", self.verified_receiver_max_len, i64),
            (
                "verified_receiver_capacity",
                self.verified_receiver_capacity,
                i64
            ),
            (
                "block_engine_sender_len",
                self.block_engine_sender_max_len,
                i64
            ),
            (
                "block_engine_sender_capacity",
                self.block_engine_sender_capacity,
                i64
            ),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_forwarder_immediate_router_and_30ms_validator_delay() {
        let (verified_tx, verified_rx) = crossbeam_channel::unbounded();
        let (delay_tx, delay_rx) = crossbeam_channel::bounded(16);
        let (be_tx, mut be_rx) = tokio::sync::mpsc::channel(16);
        let exit = Arc::new(AtomicBool::new(false));

        let thread = start_forward_and_delay_thread(verified_rx, delay_tx, 30, be_tx, false, &exit);

        let sent_at = Instant::now();
        verified_tx.send(Arc::new(Vec::new())).unwrap();

        let be_packets = be_rx.blocking_recv().expect("router receives immediately");
        let router_elapsed = sent_at.elapsed();
        assert_eq!(be_packets.expiration, 30);
        assert!(
            router_elapsed < Duration::from_millis(20),
            "expected immediate router delivery, got {router_elapsed:?}"
        );

        let _delayed = delay_rx
            .recv_timeout(Duration::from_millis(200))
            .expect("validator receives after delay");
        let validator_elapsed = sent_at.elapsed();
        assert!(
            validator_elapsed >= Duration::from_millis(29),
            "released too early: {validator_elapsed:?}"
        );
        assert!(
            validator_elapsed < Duration::from_millis(45),
            "excessive release jitter: {validator_elapsed:?}"
        );

        exit.store(true, Ordering::Relaxed);
        drop(verified_tx);
        thread.join().expect("clean shutdown without panic");
    }
}
