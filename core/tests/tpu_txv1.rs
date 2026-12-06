//! End-to-end check of the relayer TPU: transactions are sent over QUIC to a real `Tpu` and must
//! come out of the sigverify stage. Covers v1 (SIMD-0385) transactions, including one larger than
//! the legacy 1232-byte packet limit.

use std::{
    collections::{HashMap, HashSet},
    net::UdpSocket,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use jito_core::{
    deserialize_transaction,
    tpu::{Tpu, TpuSockets},
};
use jito_rpc::load_balancer::LoadBalancer;
use solana_client::connection_cache::ConnectionCache;
use solana_connection_cache::client_connection::ClientConnection;
use solana_hash::Hash;
use solana_instruction::{AccountMeta, Instruction};
use solana_keypair::Keypair;
use solana_message::{
    v1::{self, TransactionConfig, V1_PREFIX},
    VersionedMessage,
};
use solana_packet::PACKET_DATA_SIZE;
use solana_pubkey::Pubkey;
use solana_signature::Signature;
use solana_signer::Signer;
use solana_transaction::{versioned::VersionedTransaction, Transaction};

fn v1_tx(payer: &Keypair, data_len: usize) -> VersionedTransaction {
    let message = v1::Message::try_compile_with_config(
        &payer.pubkey(),
        &[Instruction::new_with_bytes(
            Pubkey::new_unique(),
            &vec![7; data_len],
            vec![AccountMeta::new(Pubkey::new_unique(), false)],
        )],
        Hash::new_unique(),
        TransactionConfig::empty()
            .with_compute_unit_limit(200_000)
            .with_priority_fee(5_000),
    )
    .expect("compile v1 message");
    VersionedTransaction::try_new(VersionedMessage::V1(message), &[payer]).expect("sign v1 tx")
}

fn legacy_tx(payer: &Keypair) -> VersionedTransaction {
    Transaction::new_signed_with_payer(
        &[Instruction::new_with_bytes(
            Pubkey::new_unique(),
            &[1, 2, 3],
            vec![AccountMeta::new(Pubkey::new_unique(), false)],
        )],
        Some(&payer.pubkey()),
        &[payer],
        Hash::new_unique(),
    )
    .into()
}

#[test]
fn tpu_receives_and_verifies_v1_transactions() {
    let exit = Arc::new(AtomicBool::new(false));

    // No RPC is needed for this test; the stake updater just logs failed refreshes.
    let (rpc_load_balancer, _slot_receiver) = LoadBalancer::new(
        &[(
            "http://127.0.0.1:1".to_string(),
            "ws://127.0.0.1:1".to_string(),
        )],
        &exit,
    );
    let tpu_socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let tpu_addr = tpu_socket.local_addr().unwrap();
    let (tpu, verified_receiver) = Tpu::new(
        TpuSockets {
            transactions_quic_sockets: vec![tpu_socket],
            transactions_forwards_quic_sockets: vec![UdpSocket::bind("127.0.0.1:0").unwrap()],
        },
        &exit,
        &Keypair::new(),
        &Arc::new(rpc_load_balancer),
        500,
        2000,
        HashMap::new(),
    );

    let payer = Keypair::new();
    let small_v1 = wincode::serialize(&v1_tx(&payer, 16)).unwrap();
    let large_v1 = wincode::serialize(&v1_tx(&payer, 3_000)).unwrap();
    let bad_sig_v1 = {
        let mut tx = v1_tx(&payer, 3_000);
        tx.signatures[0] = Signature::from([1u8; 64]);
        wincode::serialize(&tx).unwrap()
    };
    let legacy = wincode::serialize(&legacy_tx(&payer)).unwrap();
    assert_eq!(small_v1[0], V1_PREFIX);
    assert!(
        large_v1.len() > PACKET_DATA_SIZE,
        "{} bytes",
        large_v1.len()
    );

    let connection_cache = ConnectionCache::new_quic("relayer_txv1_test", 1);
    let connection = connection_cache.get_connection(&tpu_addr);
    for data in [&small_v1, &large_v1, &bad_sig_v1, &legacy] {
        connection.send_data(data).expect("send over quic");
    }

    let expected: HashSet<Vec<u8>> = [small_v1, large_v1, legacy].into_iter().collect();
    let mut verified = HashSet::new();
    let deadline = Instant::now() + Duration::from_secs(20);
    // Keep reading a little past the last expected packet so a wrongly-verified bad tx shows up.
    let mut quiet_until = None;
    while Instant::now() < deadline && quiet_until.is_none_or(|t| Instant::now() < t) {
        let Ok(batches) = verified_receiver.recv_timeout(Duration::from_millis(100)) else {
            continue;
        };
        for batch in batches.iter() {
            for packet in batch.iter().filter(|p| !p.meta().discard()) {
                verified.insert(packet.data(..).unwrap().to_vec());
            }
        }
        if quiet_until.is_none() && expected.is_subset(&verified) {
            quiet_until = Some(Instant::now() + Duration::from_millis(500));
        }
    }

    exit.store(true, Ordering::Relaxed);
    tpu.join().unwrap();

    assert_eq!(
        verified, expected,
        "verified packets do not match what was sent"
    );
    for data in &verified {
        let tx = deserialize_transaction(data).expect("verified packet decodes");
        assert_eq!(&wincode::serialize(&tx).unwrap(), data);
    }
    assert!(!verified.contains(&bad_sig_v1));
}
