use std::{
    panic,
    panic::PanicHookInfo,
    process,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

use log::*;
use solana_perf::packet::PacketBatch;
use solana_transaction::versioned::VersionedTransaction;

mod fetch_stage;
pub mod ofac;
mod sigverify_stage;
mod staked_nodes_updater_service;
pub mod tpu;

/// Packet batches that passed dedup and signature verification. Packets that failed are still
/// present but marked `discard`.
pub type BankingPacketBatch = Arc<Vec<PacketBatch>>;

/// Decodes a legacy, v0 or v1 (SIMD-0385) transaction from its wire bytes.
///
/// Uses the wincode schema because the serde/bincode schema of `VersionedTransaction` cannot read
/// the v1 layout (version byte first, signatures last).
pub fn deserialize_transaction(data: &[u8]) -> Option<VersionedTransaction> {
    wincode::deserialize(data).ok()
}

/// Returns an exit boolean to let other threads gracefully shut down
pub fn graceful_panic(callback: Option<fn(&PanicHookInfo)>) -> Arc<AtomicBool> {
    let exit = Arc::new(AtomicBool::new(false));
    // Fail fast!
    let panic_hook = panic::take_hook();
    {
        let exit = exit.clone();
        panic::set_hook(Box::new(move |panic_info| {
            error!("process panicked: {}", panic_info);
            if let Some(f) = callback {
                f(panic_info);
            }
            exit.store(true, Ordering::Relaxed);
            // let other loops finish up
            std::thread::sleep(Duration::from_secs(5));
            // invoke the default handler and exit the process
            panic_hook(panic_info); // print the panic backtrace. default exit code is 101

            process::exit(1); // bail us out if thread blocks/refuses to join main thread
        }));
    }
    exit
}
