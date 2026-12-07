//! Dedups and signature-verifies packets coming out of the TPU before they are relayed.
//!
//! solana-core's `SigVerifyStage` now needs a bank and the validator's vote/forwarding channels,
//! so the relayer runs its own copy of the loop on top of the same `solana-perf` primitives.
//! `solana_perf::sigverify` parses packets with `SanitizedTransactionView`, so legacy, v0 and v1
//! transactions are all verified.

use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread::{self, Builder, JoinHandle},
    time::{Duration, Instant},
};

use crossbeam_channel::{Receiver, RecvTimeoutError, Sender};
use solana_metrics::datapoint_info;
use solana_perf::{
    deduper::{self, Deduper},
    packet::PacketBatch,
    sigverify::{count_valid_packets, ed25519_verify},
};

use crate::BankingPacketBatch;

// Same dedup settings as solana-core's sigverify stage.
const DEDUPER_NUM_BITS: u64 = 63_999_979;
const DEDUPER_FALSE_POSITIVE_RATE: f64 = 0.001;
const MAX_DEDUPER_AGE: Duration = Duration::from_secs(2);

/// Upper bound on packets pulled off the channel and verified in one pass.
const MAX_PACKETS_PER_ITERATION: usize = 16_000;
const RECV_TIMEOUT: Duration = Duration::from_millis(100);
const METRICS_INTERVAL: Duration = Duration::from_secs(1);

pub struct SigVerifyStage {
    thread_hdl: JoinHandle<()>,
}

impl SigVerifyStage {
    pub fn new(
        packet_receiver: Receiver<PacketBatch>,
        verified_sender: Sender<BankingPacketBatch>,
        exit: Arc<AtomicBool>,
    ) -> Self {
        let thread_hdl = Builder::new()
            .name("sigverify_stage".to_string())
            .spawn(move || {
                let thread_pool = rayon::ThreadPoolBuilder::new()
                    .thread_name(|i| format!("sigverify_{i}"))
                    .build()
                    .expect("build sigverify thread pool");
                let mut rng = rand::rng();
                let deduper = Deduper::<2, [u8]>::new(&mut rng, DEDUPER_NUM_BITS);
                let mut stats = SigVerifyStats::default();
                let mut last_report = Instant::now();

                while !exit.load(Ordering::Relaxed) {
                    if deduper.maybe_reset(&mut rng, DEDUPER_FALSE_POSITIVE_RATE, MAX_DEDUPER_AGE) {
                        stats.num_deduper_saturations += 1;
                    }

                    match Self::verify_and_send(
                        &packet_receiver,
                        &verified_sender,
                        &deduper,
                        &thread_pool,
                        &mut stats,
                    ) {
                        Ok(()) | Err(RecvTimeoutError::Timeout) => {}
                        Err(RecvTimeoutError::Disconnected) => break,
                    }

                    if last_report.elapsed() >= METRICS_INTERVAL {
                        stats.report();
                        stats = SigVerifyStats::default();
                        last_report = Instant::now();
                    }
                }
            })
            .unwrap();

        Self { thread_hdl }
    }

    fn verify_and_send(
        packet_receiver: &Receiver<PacketBatch>,
        verified_sender: &Sender<BankingPacketBatch>,
        deduper: &Deduper<2, [u8]>,
        thread_pool: &rayon::ThreadPool,
        stats: &mut SigVerifyStats,
    ) -> Result<(), RecvTimeoutError> {
        let mut batches = vec![packet_receiver.recv_timeout(RECV_TIMEOUT)?];
        let mut num_packets = batches[0].len();
        while num_packets < MAX_PACKETS_PER_ITERATION {
            match packet_receiver.try_recv() {
                Ok(batch) => {
                    num_packets += batch.len();
                    batches.push(batch);
                }
                Err(_) => break,
            }
        }

        let start = Instant::now();
        let num_dups = deduper::dedup_packets_and_count_discards(deduper, &mut batches) as usize;
        stats.dedup_us += start.elapsed().as_micros() as u64;

        let remaining = num_packets.saturating_sub(num_dups);
        if remaining > 0 {
            let start = Instant::now();
            ed25519_verify(thread_pool, &mut batches, false, remaining);
            stats.verify_us += start.elapsed().as_micros() as u64;
        }

        batches.retain_mut(|batch| match batch {
            PacketBatch::Bytes(b) => {
                b.retain(|p| !p.meta().discard());
                !b.is_empty()
            }
            PacketBatch::Single(p) => !p.meta().discard(),
            PacketBatch::Pinned(b) => b.iter().any(|p| !p.meta().discard()),
        });

        let num_valid = count_valid_packets(&batches);
        stats.num_batches += batches.len();
        stats.num_packets += num_packets;
        stats.num_dups += num_dups;
        stats.num_valid += num_valid;

        if num_valid > 0 && verified_sender.send(Arc::new(batches)).is_err() {
            return Err(RecvTimeoutError::Disconnected);
        }
        Ok(())
    }

    pub fn join(self) -> thread::Result<()> {
        self.thread_hdl.join()
    }
}

#[derive(Default)]
struct SigVerifyStats {
    num_batches: usize,
    num_packets: usize,
    num_dups: usize,
    num_valid: usize,
    num_deduper_saturations: usize,
    dedup_us: u64,
    verify_us: u64,
}

impl SigVerifyStats {
    fn report(&self) {
        datapoint_info!(
            "relayer-sigverify_stage",
            ("num_batches", self.num_batches, i64),
            ("num_packets", self.num_packets, i64),
            ("num_dups", self.num_dups, i64),
            ("num_valid", self.num_valid, i64),
            ("num_deduper_saturations", self.num_deduper_saturations, i64),
            ("dedup_us", self.dedup_us, i64),
            ("verify_us", self.verify_us, i64),
        );
    }
}
