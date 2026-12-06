use std::collections::HashSet;

use dashmap::DashMap;
use solana_message::AddressLookupTableAccount;
use solana_pubkey::Pubkey;
use solana_transaction::versioned::VersionedTransaction;

/// Returns true if transaction is ofac-related, false if not
pub fn is_tx_ofac_related(
    tx: &VersionedTransaction,
    ofac_addresses: &HashSet<Pubkey>,
    address_lookup_table_cache: &DashMap<Pubkey, AddressLookupTableAccount>,
) -> bool {
    is_ofac_address_in_static_keys(tx, ofac_addresses)
        || is_ofac_address_in_lookup_table(tx, ofac_addresses, address_lookup_table_cache)
}

/// Returns true if an ofac address is in the static keys for an account
fn is_ofac_address_in_static_keys(
    tx: &VersionedTransaction,
    ofac_addresses: &HashSet<Pubkey>,
) -> bool {
    tx.message
        .static_account_keys()
        .iter()
        .any(|acc| ofac_addresses.contains(acc))
}

/// Returns true if an ofac address is in the dynamic keys (lookup table) for an account
fn is_ofac_address_in_lookup_table(
    tx: &VersionedTransaction,
    ofac_addresses: &HashSet<Pubkey>,
    address_lookup_table_cache: &DashMap<Pubkey, AddressLookupTableAccount>,
) -> bool {
    if let Some(lookup_tables) = tx.message.address_table_lookups() {
        for table in lookup_tables {
            if let Some(lookup_info) = address_lookup_table_cache.get(&table.account_key) {
                for idx in table
                    .writable_indexes
                    .iter()
                    .chain(table.readonly_indexes.iter())
                {
                    if let Some(account) = lookup_info.addresses.get(*idx as usize) {
                        if ofac_addresses.contains(account) {
                            return true;
                        }
                    }
                }
            }
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use dashmap::DashMap;
    use solana_hash::Hash;
    use solana_instruction::{AccountMeta, Instruction};
    use solana_keypair::Keypair;
    use solana_message::{
        compiled_instruction::CompiledInstruction,
        v0,
        v0::MessageAddressTableLookup,
        v1::{self, TransactionConfig, MAX_TRANSACTION_SIZE, V1_PREFIX},
        AddressLookupTableAccount, MessageHeader, VersionedMessage,
    };
    use solana_packet::PACKET_DATA_SIZE;
    use solana_pubkey::Pubkey;
    use solana_signer::Signer;
    use solana_transaction::{versioned::VersionedTransaction, Transaction};

    use crate::{
        deserialize_transaction,
        ofac::{
            is_ofac_address_in_lookup_table, is_ofac_address_in_static_keys, is_tx_ofac_related,
        },
    };

    /// Signed v1 transaction with one instruction touching `account`, padded with
    /// `data_len` bytes of instruction data.
    fn v1_tx(payer: &Keypair, account: Pubkey, data_len: usize) -> VersionedTransaction {
        let message = v1::Message::try_compile_with_config(
            &payer.pubkey(),
            &[Instruction::new_with_bytes(
                Pubkey::new_unique(),
                &vec![7; data_len],
                vec![AccountMeta::new(account, false)],
            )],
            Hash::new_unique(),
            TransactionConfig::empty().with_compute_unit_limit(200_000),
        )
        .expect("compile v1 message");
        VersionedTransaction::try_new(VersionedMessage::V1(message), &[payer]).expect("valid tx")
    }

    #[test]
    fn test_is_ofac_address_in_static_keys() {
        let ofac_signer = Keypair::new();
        let ofac_pubkey = ofac_signer.pubkey();
        let ofac_addresses: HashSet<Pubkey> = HashSet::from_iter([ofac_pubkey]);

        let payer = Keypair::new();

        // random address passes
        let tx = Transaction::new_signed_with_payer(
            &[Instruction::new_with_bytes(
                Pubkey::new_unique(),
                &[0],
                vec![AccountMeta {
                    pubkey: Pubkey::new_unique(),
                    is_signer: false,
                    is_writable: false,
                }],
            )],
            Some(&payer.pubkey()),
            &[&payer],
            Hash::default(),
        );
        let tx = VersionedTransaction::from(tx);
        assert!(!is_ofac_address_in_static_keys(&tx, &ofac_addresses));

        // transaction with ofac account as writable
        let tx = Transaction::new_signed_with_payer(
            &[Instruction::new_with_bytes(
                Pubkey::new_unique(),
                &[0],
                vec![AccountMeta {
                    pubkey: ofac_pubkey,
                    is_signer: false,
                    is_writable: true,
                }],
            )],
            Some(&payer.pubkey()),
            &[&payer],
            Hash::default(),
        );
        let tx = VersionedTransaction::from(tx);
        assert!(is_ofac_address_in_static_keys(&tx, &ofac_addresses));

        // transaction with ofac account as readonly
        let tx = Transaction::new_signed_with_payer(
            &[Instruction::new_with_bytes(
                Pubkey::new_unique(),
                &[0],
                vec![AccountMeta {
                    pubkey: ofac_pubkey,
                    is_signer: false,
                    is_writable: false,
                }],
            )],
            Some(&payer.pubkey()),
            &[&payer],
            Hash::default(),
        );
        let tx = VersionedTransaction::from(tx);

        assert!(is_ofac_address_in_static_keys(&tx, &ofac_addresses));

        // transaction with ofac account as signer
        let tx = Transaction::new_signed_with_payer(
            &[Instruction::new_with_bytes(
                Pubkey::new_unique(),
                &[0],
                vec![AccountMeta {
                    pubkey: Pubkey::new_unique(),
                    is_signer: false,
                    is_writable: true,
                }],
            )],
            Some(&ofac_signer.pubkey()),
            &[&ofac_signer],
            Hash::default(),
        );
        let tx = VersionedTransaction::from(tx);
        assert!(is_ofac_address_in_static_keys(&tx, &ofac_addresses));
    }

    #[test]
    fn test_is_ofac_address_in_lookup_table() {
        let ofac_pubkey = Pubkey::new_unique();
        let ofac_addresses: HashSet<Pubkey> = HashSet::from_iter([ofac_pubkey]);

        let payer = Keypair::new();

        let lookup_table_pubkey = Pubkey::new_unique();
        let lookup_table = AddressLookupTableAccount {
            key: lookup_table_pubkey,
            addresses: vec![ofac_pubkey, Pubkey::new_unique()],
        };

        let address_lookup_table_cache = DashMap::from_iter([(lookup_table_pubkey, lookup_table)]);

        // test read-only ofac address
        let message = VersionedMessage::V0(v0::Message {
            header: MessageHeader {
                num_required_signatures: 1,
                num_readonly_signed_accounts: 0,
                num_readonly_unsigned_accounts: 0,
            },
            recent_blockhash: Hash::new_unique(),
            account_keys: vec![payer.pubkey(), Pubkey::new_unique()],
            address_table_lookups: vec![MessageAddressTableLookup {
                account_key: lookup_table_pubkey,
                writable_indexes: vec![],
                readonly_indexes: vec![0],
            }],
            instructions: vec![CompiledInstruction {
                program_id_index: 1,
                accounts: vec![0],
                data: vec![],
            }],
        });
        let tx = VersionedTransaction::try_new(message, &[&payer]).expect("valid tx");

        assert!(is_ofac_address_in_lookup_table(
            &tx,
            &ofac_addresses,
            &address_lookup_table_cache
        ));

        // test writeable ofac
        let message = VersionedMessage::V0(v0::Message {
            header: MessageHeader {
                num_required_signatures: 1,
                num_readonly_signed_accounts: 0,
                num_readonly_unsigned_accounts: 0,
            },
            recent_blockhash: Hash::new_unique(),
            account_keys: vec![payer.pubkey(), Pubkey::new_unique()],
            address_table_lookups: vec![MessageAddressTableLookup {
                account_key: lookup_table_pubkey,
                writable_indexes: vec![0],
                readonly_indexes: vec![],
            }],
            instructions: vec![CompiledInstruction {
                program_id_index: 1,
                accounts: vec![0],
                data: vec![],
            }],
        });
        let tx = VersionedTransaction::try_new(message, &[&payer]).expect("valid tx");
        assert!(is_ofac_address_in_lookup_table(
            &tx,
            &ofac_addresses,
            &address_lookup_table_cache
        ));

        // test proximate ofac (in same lookup table, but not referenced)
        let message = VersionedMessage::V0(v0::Message {
            header: MessageHeader {
                num_required_signatures: 1,
                num_readonly_signed_accounts: 0,
                num_readonly_unsigned_accounts: 0,
            },
            recent_blockhash: Hash::new_unique(),
            account_keys: vec![payer.pubkey(), Pubkey::new_unique()],
            address_table_lookups: vec![MessageAddressTableLookup {
                account_key: lookup_table_pubkey,
                writable_indexes: vec![1],
                readonly_indexes: vec![],
            }],
            instructions: vec![CompiledInstruction {
                program_id_index: 1,
                accounts: vec![1],
                data: vec![],
            }],
        });
        let tx = VersionedTransaction::try_new(message, &[&payer]).expect("valid tx");
        assert!(!is_ofac_address_in_lookup_table(
            &tx,
            &ofac_addresses,
            &address_lookup_table_cache
        ));
    }

    #[test]
    fn test_discard_ofac_packets() {
        let ofac_pubkey = Pubkey::new_unique();
        let ofac_addresses: HashSet<Pubkey> = HashSet::from_iter([ofac_pubkey]);

        let address_lookup_table_cache = DashMap::new();

        let payer = Keypair::new();

        // random address packet
        let random_tx = Transaction::new_signed_with_payer(
            &[Instruction::new_with_bytes(
                Pubkey::new_unique(),
                &[0],
                vec![AccountMeta {
                    pubkey: Pubkey::new_unique(),
                    is_signer: false,
                    is_writable: false,
                }],
            )],
            Some(&payer.pubkey()),
            &[&payer],
            Hash::default(),
        );
        let random_tx = VersionedTransaction::from(random_tx);
        let random_packet = wincode::serialize(&random_tx).expect("serialize tx");

        let ofac_tx = Transaction::new_signed_with_payer(
            &[Instruction::new_with_bytes(
                Pubkey::new_unique(),
                &[0],
                vec![AccountMeta {
                    pubkey: ofac_pubkey,
                    is_signer: false,
                    is_writable: true,
                }],
            )],
            Some(&payer.pubkey()),
            &[&payer],
            Hash::default(),
        );
        let ofac_tx = VersionedTransaction::from(ofac_tx);
        let ofac_packet = wincode::serialize(&ofac_tx).expect("serialize tx");

        assert!(!is_tx_ofac_related(
            &deserialize_transaction(&random_packet).unwrap(),
            &ofac_addresses,
            &address_lookup_table_cache
        ));
        assert!(is_tx_ofac_related(
            &deserialize_transaction(&ofac_packet).unwrap(),
            &ofac_addresses,
            &address_lookup_table_cache
        ));
    }

    #[test]
    fn test_discard_ofac_v1_packets() {
        let ofac_pubkey = Pubkey::new_unique();
        let ofac_addresses: HashSet<Pubkey> = HashSet::from_iter([ofac_pubkey]);
        let address_lookup_table_cache = DashMap::new();
        let payer = Keypair::new();

        let random_packet =
            wincode::serialize(&v1_tx(&payer, Pubkey::new_unique(), 1)).expect("serialize tx");
        let ofac_packet = wincode::serialize(&v1_tx(&payer, ofac_pubkey, 1)).expect("serialize tx");
        assert_eq!(random_packet[0], V1_PREFIX);
        assert_eq!(ofac_packet[0], V1_PREFIX);

        assert!(!is_tx_ofac_related(
            &deserialize_transaction(&random_packet).unwrap(),
            &ofac_addresses,
            &address_lookup_table_cache
        ));
        assert!(is_tx_ofac_related(
            &deserialize_transaction(&ofac_packet).unwrap(),
            &ofac_addresses,
            &address_lookup_table_cache
        ));
    }

    #[test]
    fn test_deserialize_transaction_v1_larger_than_legacy_packet() {
        let payer = Keypair::new();
        let tx = v1_tx(&payer, Pubkey::new_unique(), 3_000);
        let bytes = wincode::serialize(&tx).expect("serialize tx");
        assert!(bytes.len() > PACKET_DATA_SIZE && bytes.len() <= MAX_TRANSACTION_SIZE);
        // v1 layout: version byte first, signatures last
        assert_eq!(bytes[0], V1_PREFIX);
        assert_eq!(&bytes[bytes.len() - 64..], tx.signatures[0].as_ref());

        let decoded = deserialize_transaction(&bytes).expect("decode v1 tx");
        assert_eq!(decoded, tx);
        assert!(decoded.message.address_table_lookups().is_none());
    }

    #[test]
    fn test_deserialize_transaction_rejects_garbage() {
        assert!(deserialize_transaction(&[]).is_none());
        assert!(deserialize_transaction(&[V1_PREFIX]).is_none());
        assert!(deserialize_transaction(&[0xff; 64]).is_none());
    }
}
