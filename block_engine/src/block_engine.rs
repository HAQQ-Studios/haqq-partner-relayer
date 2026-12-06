use std::{
    collections::HashSet,
    str::FromStr,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    thread::{Builder, JoinHandle},
    time::{Duration, Instant, SystemTime},
};

use cached::{Cached, TimedCache};
use dashmap::DashMap;
use jito_core::{deserialize_transaction, ofac::is_tx_ofac_related, BankingPacketBatch};
use jito_protos::{
    auth::{
        auth_service_client::AuthServiceClient, GenerateAuthChallengeRequest,
        GenerateAuthTokensRequest, GenerateAuthTokensResponse, RefreshAccessTokenRequest, Role,
        Token,
    },
    block_engine::{
        block_engine_relayer_client::BlockEngineRelayerClient, packet_batch_update::Msg,
        AccountsOfInterestRequest, AccountsOfInterestUpdate, ExpiringPacketBatch,
        PacketBatchUpdate, ProgramsOfInterestRequest, ProgramsOfInterestUpdate,
    },
    convert::packet_to_proto_packet,
    haqq::{
        haqq_relayer_client::HaqqRelayerClient, Meta as HaqqMeta, Packet as HaqqPacket,
        PacketBatch as HaqqPacketBatch, PacketBatchEntry as HaqqPacketBatchEntry,
        PacketBatchUpdate as HaqqPacketBatchUpdate,
    },
    packet::PacketBatch as ProtoPacketBatch,
    shared::{Header, Heartbeat},
};
use log::{error, *};
use prost_types::Timestamp;
use solana_keypair::Keypair;
use solana_message::AddressLookupTableAccount;
use solana_metrics::{datapoint_error, datapoint_info};
use solana_perf::packet::PacketRef;
use solana_pubkey::Pubkey;
use solana_signer::Signer;
use solana_transaction::versioned::VersionedTransaction;
use thiserror::Error;
use tokio::{
    runtime::Runtime,
    select,
    sync::mpsc::{channel, Receiver, Sender},
    time::{interval, sleep},
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{
    codegen::InterceptedService,
    service::Interceptor,
    transport::{Channel, Endpoint},
    Response, Status, Streaming,
};

use crate::block_engine_stats::BlockEngineStats;

pub struct BlockEngineConfig {
    pub block_engine_url: String,
    pub auth_service_url: String,
    pub protocol: UpstreamProtocol,
    pub revshare_address: Option<String>,
    pub forward_all: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UpstreamProtocol {
    BlockEngine,
    Haqq,
}

impl UpstreamProtocol {
    pub fn as_str(self) -> &'static str {
        match self {
            UpstreamProtocol::BlockEngine => "block_engine",
            UpstreamProtocol::Haqq => "haqq",
        }
    }
}

#[derive(Clone)]
struct AuthInterceptor {
    access_token: Arc<Mutex<Token>>,
}

impl AuthInterceptor {
    pub fn new(access_token: Arc<Mutex<Token>>) -> Self {
        AuthInterceptor { access_token }
    }
}

impl Interceptor for AuthInterceptor {
    fn call(&mut self, mut request: tonic::Request<()>) -> Result<tonic::Request<()>, Status> {
        request.metadata_mut().insert(
            "authorization",
            format!("Bearer {}", self.access_token.lock().unwrap().value)
                .parse()
                .unwrap(),
        );
        Ok(request)
    }
}

pub struct BlockEnginePackets {
    pub banking_packet_batch: BankingPacketBatch,
    pub stamp: SystemTime,
    pub expiration: u32,
}

#[derive(Error, Debug)]
pub enum BlockEngineError {
    #[error("auth service failed: {0}")]
    AuthServiceFailure(String),

    #[error("block engine failed: {0}")]
    BlockEngineFailure(String),
}

pub type BlockEngineResult<T> = Result<T, BlockEngineError>;

/// Attempts to maintain a connection to a Block Engine and forward packets to it
pub struct BlockEngineRelayerHandler {
    block_engine_forwarder: Option<JoinHandle<()>>,
}

impl BlockEngineRelayerHandler {
    const BLOCK_ENGINE_PACKET_QUEUE_CAPACITY: usize = 1_000;

    #[allow(clippy::too_many_arguments)]
    pub fn new(
        block_engine_config: Option<BlockEngineConfig>,
        mut block_engine_receiver: Receiver<BlockEnginePackets>,
        keypair: Arc<Keypair>,
        exit: Arc<AtomicBool>,
        aoi_cache_ttl_s: u64,
        address_lookup_table_cache: Arc<DashMap<Pubkey, AddressLookupTableAccount>>,
        is_connected_to_block_engine: &Arc<AtomicBool>,
        ofac_addresses: HashSet<Pubkey>,
    ) -> BlockEngineRelayerHandler {
        let is_connected_to_block_engine = is_connected_to_block_engine.clone();
        let block_engine_forwarder = block_engine_config.map(|config| {
            Builder::new()
                .name("block_engine_relayer_handler_thread".into())
                .spawn(move || {
                    let rt = Runtime::new().unwrap();
                    rt.block_on(async move {
                        while !exit.load(Ordering::Relaxed) {
                            let result = Self::auth_and_connect(
                                &config,
                                &mut block_engine_receiver,
                                &keypair,
                                &exit,
                                aoi_cache_ttl_s,
                                &address_lookup_table_cache,
                                &is_connected_to_block_engine,
                                &ofac_addresses,
                            )
                            .await;
                            is_connected_to_block_engine.store(false, Ordering::Relaxed);

                            if let Err(e) = result {
                                error!("error authenticating and connecting: {:?}", e);
                                datapoint_error!("block_engine_relayer-error",
                                    "block_engine_url" => &config.block_engine_url,
                                    "auth_service_url" => &config.auth_service_url,
                                    "protocol" => config.protocol.as_str(),
                                    ("error", e.to_string(), String)
                                );
                                sleep(Duration::from_secs(2)).await;
                            }
                        }
                    });
                })
                .unwrap()
        });
        BlockEngineRelayerHandler {
            block_engine_forwarder,
        }
    }

    pub fn join(self) {
        if let Some(forwarder) = self.block_engine_forwarder {
            forwarder.join().unwrap()
        }
    }

    /// Relayers are whitelisted in the block engine. In order to auth, a challenge-response handshake
    /// is performed. After that, the relayer can fetch an access and refresh JWT token that's provided
    /// in request headers to the block engine.
    async fn auth(
        auth_client: &mut AuthServiceClient<Channel>,
        keypair: &Arc<Keypair>,
    ) -> BlockEngineResult<(Token, Token)> {
        let auth_response = auth_client
            .generate_auth_challenge(GenerateAuthChallengeRequest {
                role: Role::Relayer.into(),
                pubkey: keypair.pubkey().to_bytes().to_vec(),
            })
            .await
            .map_err(|e| BlockEngineError::AuthServiceFailure(e.to_string()))?;

        let challenge = format!(
            "{}-{}",
            keypair.pubkey(),
            auth_response.into_inner().challenge
        );
        let signed_challenge = keypair.sign_message(challenge.as_bytes()).as_ref().to_vec();

        let GenerateAuthTokensResponse {
            access_token: maybe_access_token,
            refresh_token: maybe_refresh_token,
        } = auth_client
            .generate_auth_tokens(GenerateAuthTokensRequest {
                challenge,
                client_pubkey: keypair.pubkey().as_ref().to_vec(),
                signed_challenge,
            })
            .await
            .map_err(|e| BlockEngineError::AuthServiceFailure(e.to_string()))?
            .into_inner();

        if maybe_access_token.is_none() || maybe_refresh_token.is_none() {
            return Err(BlockEngineError::AuthServiceFailure(
                "failed to get valid auth tokens".to_string(),
            ));
        }
        let access_token = maybe_access_token.unwrap();
        let refresh_token = maybe_refresh_token.unwrap();

        if access_token.expires_at_utc.is_none() || refresh_token.expires_at_utc.is_none() {
            return Err(BlockEngineError::AuthServiceFailure(
                "auth tokens don't have valid expiration time".to_string(),
            ));
        }

        Ok((access_token, refresh_token))
    }

    /// Authenticates the relayer with the block engine and connects to the forwarding service
    #[allow(clippy::too_many_arguments)]
    async fn auth_and_connect(
        config: &BlockEngineConfig,
        block_engine_receiver: &mut Receiver<BlockEnginePackets>,
        keypair: &Arc<Keypair>,
        exit: &Arc<AtomicBool>,
        aoi_cache_ttl_s: u64,
        address_lookup_table_cache: &Arc<DashMap<Pubkey, AddressLookupTableAccount>>,
        is_connected_to_block_engine: &Arc<AtomicBool>,
        ofac_addresses: &HashSet<Pubkey>,
    ) -> BlockEngineResult<()> {
        let block_engine_url = &config.block_engine_url;
        let auth_service_url = &config.auth_service_url;
        let mut auth_endpoint = Endpoint::from_str(auth_service_url).expect("valid auth url");
        if auth_service_url.contains("https") {
            auth_endpoint = auth_endpoint
                .tls_config(tonic::transport::ClientTlsConfig::new())
                .expect("invalid tls config");
        }
        let channel = auth_endpoint
            .connect()
            .await
            .map_err(|e| BlockEngineError::AuthServiceFailure(e.to_string()))?;
        let mut auth_client = AuthServiceClient::new(channel);

        let (access_token, mut refresh_token) = Self::auth(&mut auth_client, keypair).await?;

        let access_token_expiration =
            SystemTime::try_from(access_token.expires_at_utc.as_ref().unwrap().clone()).unwrap();
        let refresh_token_expiration =
            SystemTime::try_from(refresh_token.expires_at_utc.as_ref().unwrap().clone()).unwrap();

        info!(
            "access_token_expiration: {:?}, refresh_token_expiration: {:?}",
            access_token_expiration
                .duration_since(SystemTime::now())
                .unwrap(),
            refresh_token_expiration
                .duration_since(SystemTime::now())
                .unwrap()
        );

        let shared_access_token = Arc::new(Mutex::new(access_token));
        let auth_interceptor = AuthInterceptor::new(shared_access_token.clone());

        let mut block_engine_endpoint =
            Endpoint::from_str(block_engine_url).expect("valid block engine url");
        if block_engine_url.contains("https") {
            block_engine_endpoint = block_engine_endpoint
                .tls_config(tonic::transport::ClientTlsConfig::new())
                .expect("invalid tls config");
        }
        let block_engine_channel = block_engine_endpoint
            .connect()
            .await
            .map_err(|e| BlockEngineError::BlockEngineFailure(e.to_string()))?;

        datapoint_info!("block_engine-connection_stats",
            "block_engine_url" => block_engine_url,
            "auth_service_url" => auth_service_url,
            "protocol" => config.protocol.as_str(),
            ("connected", 1, i64)
        );

        match config.protocol {
            UpstreamProtocol::BlockEngine => {
                let block_engine_client = BlockEngineRelayerClient::with_interceptor(
                    block_engine_channel,
                    auth_interceptor,
                );
                Self::start_event_loop(
                    block_engine_client,
                    block_engine_receiver,
                    auth_client,
                    keypair,
                    &mut refresh_token,
                    shared_access_token,
                    exit,
                    aoi_cache_ttl_s,
                    address_lookup_table_cache,
                    is_connected_to_block_engine,
                    ofac_addresses,
                    config.forward_all,
                )
                .await
            }
            UpstreamProtocol::Haqq => {
                let block_engine_client = BlockEngineRelayerClient::with_interceptor(
                    block_engine_channel.clone(),
                    auth_interceptor.clone(),
                );
                let haqq_client =
                    HaqqRelayerClient::with_interceptor(block_engine_channel, auth_interceptor);
                Self::start_haqq_event_loop(
                    block_engine_client,
                    haqq_client,
                    block_engine_receiver,
                    auth_client,
                    keypair,
                    &mut refresh_token,
                    shared_access_token,
                    exit,
                    aoi_cache_ttl_s,
                    address_lookup_table_cache,
                    is_connected_to_block_engine,
                    ofac_addresses,
                    config.revshare_address.clone(),
                    config.forward_all,
                )
                .await
            }
        }
    }

    /// Starts the bi-directional packet stream.
    /// The relayer will send heartbeats and packets to the block engine.
    /// The block engine will send heartbeats back to the relayer.
    /// If there's a missed heartbeat or any issues responding to each other, they'll disconnect and
    /// try to re-establish connection
    #[allow(clippy::too_many_arguments)]
    async fn start_event_loop(
        mut client: BlockEngineRelayerClient<InterceptedService<Channel, AuthInterceptor>>,
        block_engine_receiver: &mut Receiver<BlockEnginePackets>,
        auth_client: AuthServiceClient<Channel>,
        keypair: &Arc<Keypair>,
        refresh_token: &mut Token,
        shared_access_token: Arc<Mutex<Token>>,
        exit: &Arc<AtomicBool>,
        aoi_cache_ttl_s: u64,
        address_lookup_table_cache: &Arc<DashMap<Pubkey, AddressLookupTableAccount>>,
        is_connected_to_block_engine: &Arc<AtomicBool>,
        ofac_addresses: &HashSet<Pubkey>,
        forward_all: bool,
    ) -> BlockEngineResult<()> {
        let subscribe_aoi_stream = client
            .subscribe_accounts_of_interest(AccountsOfInterestRequest {})
            .await
            .map_err(|e| BlockEngineError::BlockEngineFailure(e.to_string()))?;
        let subscribe_poi_stream = client
            .subscribe_programs_of_interest(ProgramsOfInterestRequest {})
            .await
            .map_err(|e| BlockEngineError::BlockEngineFailure(e.to_string()))?;

        // sender tracked as block_engine_relayer-loop_stats.block_engine_packet_sender_len
        let (block_engine_packet_sender, block_engine_packet_receiver) =
            channel(Self::BLOCK_ENGINE_PACKET_QUEUE_CAPACITY);
        let _response = client
            .start_expiring_packet_stream(ReceiverStream::new(block_engine_packet_receiver))
            .await
            .map_err(|e| BlockEngineError::BlockEngineFailure(e.to_string()))?;

        Self::handle_packet_stream(
            block_engine_packet_sender,
            block_engine_receiver,
            subscribe_aoi_stream,
            subscribe_poi_stream,
            auth_client,
            keypair,
            refresh_token,
            shared_access_token,
            exit,
            aoi_cache_ttl_s,
            address_lookup_table_cache,
            is_connected_to_block_engine,
            ofac_addresses,
            forward_all,
        )
        .await
    }

    /// Starts the partner-router HAQQ stream.
    ///
    /// The router's block-engine-compatible service is still used for account/program
    /// interest updates. Matching packets are delivered over HAQQ so each packet can
    /// carry partner revshare metadata.
    #[allow(clippy::too_many_arguments)]
    async fn start_haqq_event_loop(
        mut interest_client: BlockEngineRelayerClient<InterceptedService<Channel, AuthInterceptor>>,
        mut haqq_client: HaqqRelayerClient<InterceptedService<Channel, AuthInterceptor>>,
        block_engine_receiver: &mut Receiver<BlockEnginePackets>,
        auth_client: AuthServiceClient<Channel>,
        keypair: &Arc<Keypair>,
        refresh_token: &mut Token,
        shared_access_token: Arc<Mutex<Token>>,
        exit: &Arc<AtomicBool>,
        aoi_cache_ttl_s: u64,
        address_lookup_table_cache: &Arc<DashMap<Pubkey, AddressLookupTableAccount>>,
        is_connected_to_block_engine: &Arc<AtomicBool>,
        ofac_addresses: &HashSet<Pubkey>,
        revshare_address: Option<String>,
        forward_all: bool,
    ) -> BlockEngineResult<()> {
        let subscribe_aoi_stream = interest_client
            .subscribe_accounts_of_interest(AccountsOfInterestRequest {})
            .await
            .map_err(|e| BlockEngineError::BlockEngineFailure(e.to_string()))?;
        let subscribe_poi_stream = interest_client
            .subscribe_programs_of_interest(ProgramsOfInterestRequest {})
            .await
            .map_err(|e| BlockEngineError::BlockEngineFailure(e.to_string()))?;

        let (haqq_packet_sender, haqq_packet_receiver) =
            channel(Self::BLOCK_ENGINE_PACKET_QUEUE_CAPACITY);
        let (stream_result_sender, stream_result_receiver) = channel(1);
        tokio::spawn(async move {
            let result = haqq_client
                .create_stream(ReceiverStream::new(haqq_packet_receiver))
                .await
                .map(|_| ())
                .map_err(|e| e.to_string());
            let _ = stream_result_sender.send(result).await;
        });

        Self::handle_haqq_packet_stream(
            haqq_packet_sender,
            stream_result_receiver,
            block_engine_receiver,
            subscribe_aoi_stream,
            subscribe_poi_stream,
            auth_client,
            keypair,
            refresh_token,
            shared_access_token,
            exit,
            aoi_cache_ttl_s,
            address_lookup_table_cache,
            is_connected_to_block_engine,
            ofac_addresses,
            revshare_address,
            forward_all,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_packet_stream(
        block_engine_packet_sender: Sender<PacketBatchUpdate>,
        block_engine_receiver: &mut Receiver<BlockEnginePackets>,
        subscribe_aoi_stream: Response<Streaming<AccountsOfInterestUpdate>>,
        subscribe_poi_stream: Response<Streaming<ProgramsOfInterestUpdate>>,
        mut auth_client: AuthServiceClient<Channel>,
        keypair: &Arc<Keypair>,
        refresh_token: &mut Token,
        shared_access_token: Arc<Mutex<Token>>,
        exit: &Arc<AtomicBool>,
        aoi_cache_ttl_s: u64,
        address_lookup_table_cache: &Arc<DashMap<Pubkey, AddressLookupTableAccount>>,
        is_connected_to_block_engine: &Arc<AtomicBool>,
        ofac_addresses: &HashSet<Pubkey>,
        forward_all: bool,
    ) -> BlockEngineResult<()> {
        let mut aoi_stream = subscribe_aoi_stream.into_inner();
        let mut poi_stream = subscribe_poi_stream.into_inner();

        // drain old buffered packets before streaming packets to the block engine
        while block_engine_receiver.try_recv().is_ok() {}

        is_connected_to_block_engine.store(true, Ordering::Relaxed);

        let mut accounts_of_interest: TimedCache<Pubkey, u8> =
            TimedCache::with_lifespan_and_capacity(aoi_cache_ttl_s, 1_000_000);

        let mut programs_of_interest: TimedCache<Pubkey, u8> =
            TimedCache::with_lifespan_and_capacity(aoi_cache_ttl_s, 1_000_000);

        let mut block_engine_stats = BlockEngineStats::default();

        let mut heartbeat_interval = interval(Duration::from_millis(500));
        let mut auth_refresh_interval = interval(Duration::from_secs(60));
        let mut metrics_interval = interval(Duration::from_secs(1));

        let mut heartbeat_count = 0;
        while !exit.load(Ordering::Relaxed) {
            select! {
                _ = heartbeat_interval.tick() => {
                    trace!("sending heartbeat");

                    let now = Instant::now();

                    Self::check_and_send_heartbeat(&block_engine_packet_sender, &heartbeat_count).await?;

                    block_engine_stats.increment_heartbeat_elapsed_us(now.elapsed().as_micros() as u64);
                    block_engine_stats.increment_heartbeat_count(1);

                    heartbeat_count += 1;
                }
                maybe_aoi = aoi_stream.message() => {
                    trace!("received aoi message");

                    let now = Instant::now();

                    let num_pubkeys = Self::handle_aoi(maybe_aoi, &mut accounts_of_interest)?;

                    block_engine_stats.increment_aoi_update_elapsed_us(now.elapsed().as_micros() as u64);
                    block_engine_stats.increment_aoi_update_count(1);
                    block_engine_stats.increment_aoi_accounts_received(num_pubkeys as u64);
                }
                maybe_poi = poi_stream.message() => {
                    trace!("received poi message");

                    let now = Instant::now();

                    let num_pubkeys = Self::handle_poi(maybe_poi, &mut programs_of_interest)?;

                    block_engine_stats.increment_poi_update_elapsed_us(now.elapsed().as_micros() as u64);
                    block_engine_stats.increment_poi_update_count(1);
                    block_engine_stats.increment_poi_accounts_received(num_pubkeys as u64);
                }
                block_engine_batches = block_engine_receiver.recv() => {
                    trace!("received block engine batches");
                    let block_engine_batches = block_engine_batches
                        .ok_or_else(|| BlockEngineError::BlockEngineFailure("block engine packet receiver disconnected".to_string()))?;

                    let now = Instant::now();

                    // note: this contains discarded packets too
                    let num_packets: u64 = block_engine_batches.banking_packet_batch.iter().map(|b|b.len() as u64).sum::<u64>();
                    block_engine_stats.increment_num_packets_received(num_packets);

                    let filtered_packets = Self::filter_packets(block_engine_batches, num_packets, &mut accounts_of_interest, &mut programs_of_interest, address_lookup_table_cache, ofac_addresses, forward_all);
                    block_engine_stats.increment_packet_filter_elapsed_us(now.elapsed().as_micros() as u64);

                    if let Some(filtered_packets) = filtered_packets {
                        let now = Instant::now();
                        let packet_forward_count = Self::forward_packets(&block_engine_packet_sender, filtered_packets).await?;
                        block_engine_stats.increment_packet_forward_count(packet_forward_count as u64);
                        block_engine_stats.increment_packet_forward_elapsed_us(now.elapsed().as_micros() as u64);
                    }
                }
                _ = auth_refresh_interval.tick() => {
                    trace!("refreshing auth interval");
                    let now = Instant::now();

                    let did_refresh = Self::maybe_refresh_auth(&mut auth_client, keypair, refresh_token, &shared_access_token).await?;
                    if did_refresh {
                        block_engine_stats.increment_auth_refresh_count(1);
                    }
                    block_engine_stats.increment_refresh_auth_elapsed_us(now.elapsed().as_micros() as u64);
                }
                rx = metrics_interval.tick() => {
                    trace!("flushing metrics");
                    block_engine_stats.increment_metrics_delay_us(rx.elapsed().as_micros() as u64);

                    // removes expired items from aoi cache
                    let flush_start = Instant::now();
                    accounts_of_interest.flush();
                    programs_of_interest.flush();

                    block_engine_stats.increment_flush_elapsed_us(flush_start.elapsed().as_micros() as u64);
                    block_engine_stats.increment_accounts_of_interest_len(accounts_of_interest.cache_size() as u64);
                    block_engine_stats.increment_programs_of_interest_len(programs_of_interest.cache_size() as u64);

                    block_engine_stats.report();
                    block_engine_stats = BlockEngineStats::default();
                }
            }

            block_engine_stats.update_block_engine_packet_sender_len(
                (Self::BLOCK_ENGINE_PACKET_QUEUE_CAPACITY - block_engine_packet_sender.capacity())
                    as u64,
            );
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_haqq_packet_stream(
        haqq_packet_sender: Sender<HaqqPacketBatchUpdate>,
        mut haqq_stream_result_receiver: Receiver<Result<(), String>>,
        block_engine_receiver: &mut Receiver<BlockEnginePackets>,
        subscribe_aoi_stream: Response<Streaming<AccountsOfInterestUpdate>>,
        subscribe_poi_stream: Response<Streaming<ProgramsOfInterestUpdate>>,
        mut auth_client: AuthServiceClient<Channel>,
        keypair: &Arc<Keypair>,
        refresh_token: &mut Token,
        shared_access_token: Arc<Mutex<Token>>,
        exit: &Arc<AtomicBool>,
        aoi_cache_ttl_s: u64,
        address_lookup_table_cache: &Arc<DashMap<Pubkey, AddressLookupTableAccount>>,
        is_connected_to_block_engine: &Arc<AtomicBool>,
        ofac_addresses: &HashSet<Pubkey>,
        revshare_address: Option<String>,
        forward_all: bool,
    ) -> BlockEngineResult<()> {
        let mut aoi_stream = subscribe_aoi_stream.into_inner();
        let mut poi_stream = subscribe_poi_stream.into_inner();

        while block_engine_receiver.try_recv().is_ok() {}

        is_connected_to_block_engine.store(true, Ordering::Relaxed);

        let mut accounts_of_interest: TimedCache<Pubkey, u8> =
            TimedCache::with_lifespan_and_capacity(aoi_cache_ttl_s, 1_000_000);

        let mut programs_of_interest: TimedCache<Pubkey, u8> =
            TimedCache::with_lifespan_and_capacity(aoi_cache_ttl_s, 1_000_000);

        let mut block_engine_stats = BlockEngineStats::default();

        let mut auth_refresh_interval = interval(Duration::from_secs(60));
        let mut metrics_interval = interval(Duration::from_secs(1));

        while !exit.load(Ordering::Relaxed) {
            select! {
                maybe_stream_result = haqq_stream_result_receiver.recv() => {
                    return match maybe_stream_result {
                        Some(Ok(())) => Err(BlockEngineError::BlockEngineFailure(
                            "haqq packet stream closed".to_string(),
                        )),
                        Some(Err(e)) => Err(BlockEngineError::BlockEngineFailure(format!(
                            "haqq packet stream failed: {e}"
                        ))),
                        None => Err(BlockEngineError::BlockEngineFailure(
                            "haqq packet stream result channel closed".to_string(),
                        )),
                    };
                }
                maybe_aoi = aoi_stream.message() => {
                    trace!("received haqq aoi message");

                    let now = Instant::now();

                    let num_pubkeys = Self::handle_aoi(maybe_aoi, &mut accounts_of_interest)?;

                    block_engine_stats.increment_aoi_update_elapsed_us(now.elapsed().as_micros() as u64);
                    block_engine_stats.increment_aoi_update_count(1);
                    block_engine_stats.increment_aoi_accounts_received(num_pubkeys as u64);
                }
                maybe_poi = poi_stream.message() => {
                    trace!("received haqq poi message");

                    let now = Instant::now();

                    let num_pubkeys = Self::handle_poi(maybe_poi, &mut programs_of_interest)?;

                    block_engine_stats.increment_poi_update_elapsed_us(now.elapsed().as_micros() as u64);
                    block_engine_stats.increment_poi_update_count(1);
                    block_engine_stats.increment_poi_accounts_received(num_pubkeys as u64);
                }
                block_engine_batches = block_engine_receiver.recv() => {
                    trace!("received haqq batches");
                    let block_engine_batches = block_engine_batches
                        .ok_or_else(|| BlockEngineError::BlockEngineFailure("block engine packet receiver disconnected".to_string()))?;

                    let now = Instant::now();

                    let num_packets: u64 = block_engine_batches.banking_packet_batch.iter().map(|b|b.len() as u64).sum::<u64>();
                    block_engine_stats.increment_num_packets_received(num_packets);

                    let filtered_packets = Self::filter_haqq_packets(
                        block_engine_batches,
                        num_packets,
                        &mut accounts_of_interest,
                        &mut programs_of_interest,
                        address_lookup_table_cache,
                        ofac_addresses,
                        revshare_address.as_deref(),
                        forward_all,
                    );
                    block_engine_stats.increment_packet_filter_elapsed_us(now.elapsed().as_micros() as u64);

                    if let Some(filtered_packets) = filtered_packets {
                        let now = Instant::now();
                        let packet_forward_count = Self::forward_haqq_packets(&haqq_packet_sender, filtered_packets).await?;
                        block_engine_stats.increment_packet_forward_count(packet_forward_count as u64);
                        block_engine_stats.increment_packet_forward_elapsed_us(now.elapsed().as_micros() as u64);
                    }
                }
                _ = auth_refresh_interval.tick() => {
                    trace!("refreshing haqq auth interval");
                    let now = Instant::now();

                    let did_refresh = Self::maybe_refresh_auth(&mut auth_client, keypair, refresh_token, &shared_access_token).await?;
                    if did_refresh {
                        block_engine_stats.increment_auth_refresh_count(1);
                    }
                    block_engine_stats.increment_refresh_auth_elapsed_us(now.elapsed().as_micros() as u64);
                }
                rx = metrics_interval.tick() => {
                    trace!("flushing haqq metrics");
                    block_engine_stats.increment_metrics_delay_us(rx.elapsed().as_micros() as u64);

                    let flush_start = Instant::now();
                    accounts_of_interest.flush();
                    programs_of_interest.flush();

                    block_engine_stats.increment_flush_elapsed_us(flush_start.elapsed().as_micros() as u64);
                    block_engine_stats.increment_accounts_of_interest_len(accounts_of_interest.cache_size() as u64);
                    block_engine_stats.increment_programs_of_interest_len(programs_of_interest.cache_size() as u64);

                    block_engine_stats.report();
                    block_engine_stats = BlockEngineStats::default();
                }
            }

            block_engine_stats.update_block_engine_packet_sender_len(
                (Self::BLOCK_ENGINE_PACKET_QUEUE_CAPACITY - haqq_packet_sender.capacity()) as u64,
            );
        }
        Ok(())
    }

    /// Refresh authentication tokens if they're about to expire
    async fn maybe_refresh_auth(
        auth_client: &mut AuthServiceClient<Channel>,
        keypair: &Arc<Keypair>,
        refresh_token: &mut Token,
        shared_access_token: &Arc<Mutex<Token>>,
    ) -> BlockEngineResult<bool> {
        // expires_at_utc is checked for None when establishing connection
        let access_token_expiration_time = shared_access_token
            .lock()
            .unwrap()
            .expires_at_utc
            .as_ref()
            .unwrap()
            .clone();

        let access_token_expiration_time =
            SystemTime::try_from(access_token_expiration_time).unwrap();
        let access_token_duration_left =
            access_token_expiration_time.duration_since(SystemTime::now());

        let refresh_token_expiration_time =
            SystemTime::try_from(refresh_token.expires_at_utc.as_ref().unwrap().clone()).unwrap();
        let refresh_token_duration_left =
            refresh_token_expiration_time.duration_since(SystemTime::now());

        let is_access_token_expiring_soon = match access_token_duration_left {
            Ok(dur) => dur < Duration::from_secs(5 * 60),
            Err(_) => true,
        };
        let is_refresh_token_expiring_soon = match refresh_token_duration_left {
            Ok(dur) => dur < Duration::from_secs(5 * 60),
            Err(_) => true,
        };

        match (
            is_refresh_token_expiring_soon,
            is_access_token_expiring_soon,
        ) {
            (true, _) => {
                // re-run the authentication process from the beginning
                let (access_token, new_refresh_token) = Self::auth(auth_client, keypair).await?;

                *refresh_token = new_refresh_token;
                *shared_access_token.lock().unwrap() = access_token;
                info!("access and refresh token were refreshed");

                Ok(true)
            }
            (false, true) => {
                // fetch a new access token
                let response = auth_client
                    .refresh_access_token(RefreshAccessTokenRequest {
                        refresh_token: refresh_token.value.clone(),
                    })
                    .await
                    .map_err(|e| BlockEngineError::AuthServiceFailure(e.to_string()))?;

                let maybe_access_token = response.into_inner().access_token;
                if maybe_access_token.is_none() {
                    return Err(BlockEngineError::AuthServiceFailure(
                        "missing access token".to_string(),
                    ));
                }

                *shared_access_token.lock().unwrap() = maybe_access_token.unwrap();
                info!("access token was refreshed");

                Ok(true)
            }
            (false, false) => Ok(false),
        }
    }

    fn handle_aoi(
        maybe_msg: Result<Option<AccountsOfInterestUpdate>, Status>,
        accounts_of_interest: &mut TimedCache<Pubkey, u8>,
    ) -> BlockEngineResult<usize> {
        match maybe_msg {
            Ok(Some(aoi_update)) => {
                let pubkeys: Vec<Pubkey> = aoi_update
                    .accounts
                    .iter()
                    .filter_map(|a| Pubkey::from_str(a).ok())
                    .collect();

                let num_pubkeys = pubkeys.len();

                pubkeys.into_iter().for_each(|pubkey| {
                    accounts_of_interest.cache_set(pubkey, 0);
                });

                Ok(num_pubkeys)
            }
            Ok(None) => Err(BlockEngineError::BlockEngineFailure(
                "aoi updates disconnected".to_string(),
            )),
            Err(e) => Err(BlockEngineError::BlockEngineFailure(e.to_string())),
        }
    }

    fn handle_poi(
        maybe_msg: Result<Option<ProgramsOfInterestUpdate>, Status>,
        programs_of_interest: &mut TimedCache<Pubkey, u8>,
    ) -> BlockEngineResult<usize> {
        match maybe_msg {
            Ok(Some(poi_update)) => {
                let pubkeys: Vec<Pubkey> = poi_update
                    .programs
                    .iter()
                    .filter_map(|a| Pubkey::from_str(a).ok())
                    .collect();

                let num_pubkeys = pubkeys.len();

                pubkeys.into_iter().for_each(|pubkey| {
                    programs_of_interest.cache_set(pubkey, 0);
                });

                Ok(num_pubkeys)
            }
            Ok(None) => Err(BlockEngineError::BlockEngineFailure(
                "poi disconnected".to_string(),
            )),
            Err(e) => Err(BlockEngineError::BlockEngineFailure(e.to_string())),
        }
    }

    /// Forwards packets to the Block Engine
    async fn forward_packets(
        block_engine_packet_sender: &Sender<PacketBatchUpdate>,
        batch: ExpiringPacketBatch,
    ) -> BlockEngineResult<usize> {
        let num_packets = batch.batch.as_ref().unwrap().packets.len();

        if let Err(e) = block_engine_packet_sender
            .send(PacketBatchUpdate {
                msg: Some(Msg::Batches(batch)),
            })
            .await
        {
            error!("error forwarding packets {}", e);
            Err(BlockEngineError::BlockEngineFailure(
                "error forwarding packets".to_string(),
            ))
        } else {
            Ok(num_packets)
        }
    }

    async fn forward_haqq_packets(
        haqq_packet_sender: &Sender<HaqqPacketBatchUpdate>,
        update: HaqqPacketBatchUpdate,
    ) -> BlockEngineResult<usize> {
        let num_packets = update
            .batches
            .iter()
            .filter_map(|entry| entry.batch.as_ref())
            .map(|batch| batch.packets.len())
            .sum();

        if let Err(e) = haqq_packet_sender.send(update).await {
            error!("error forwarding haqq packets {}", e);
            Err(BlockEngineError::BlockEngineFailure(
                "error forwarding haqq packets".to_string(),
            ))
        } else {
            Ok(num_packets)
        }
    }

    /// Filters out packets that aren't on list of interest
    fn filter_packets(
        block_engine_batches: BlockEnginePackets,
        num_packets: u64,
        accounts_of_interest: &mut TimedCache<Pubkey, u8>,
        programs_of_interest: &mut TimedCache<Pubkey, u8>,
        address_lookup_table_cache: &DashMap<Pubkey, AddressLookupTableAccount>,
        ofac_addresses: &HashSet<Pubkey>,
        forward_all: bool,
    ) -> Option<ExpiringPacketBatch> {
        let mut filtered_packets = Vec::with_capacity(num_packets as usize);

        for batch in block_engine_batches.banking_packet_batch.iter() {
            for packet in batch {
                if packet.meta().discard() {
                    continue;
                }

                if let Some(tx) = packet.data(..).and_then(deserialize_transaction) {
                    let is_forwardable = if forward_all {
                        ofac_addresses.is_empty()
                            || !is_tx_ofac_related(&tx, ofac_addresses, address_lookup_table_cache)
                    } else if ofac_addresses.is_empty() {
                        is_aoi_in_static_keys(&tx, accounts_of_interest, programs_of_interest)
                            || is_aoi_in_lookup_table(
                                &tx,
                                accounts_of_interest,
                                programs_of_interest,
                                address_lookup_table_cache,
                            )
                    } else {
                        !is_tx_ofac_related(&tx, ofac_addresses, address_lookup_table_cache)
                            && (is_aoi_in_static_keys(
                                &tx,
                                accounts_of_interest,
                                programs_of_interest,
                            ) || is_aoi_in_lookup_table(
                                &tx,
                                accounts_of_interest,
                                programs_of_interest,
                                address_lookup_table_cache,
                            ))
                    };

                    if is_forwardable {
                        if let Some(packet) = packet_to_proto_packet(packet) {
                            filtered_packets.push(packet)
                        }
                    }
                }
            }
        }

        if !filtered_packets.is_empty() {
            Some(ExpiringPacketBatch {
                header: Some(Header {
                    ts: Some(Timestamp::from(block_engine_batches.stamp)),
                }),
                batch: Some(ProtoPacketBatch {
                    packets: filtered_packets,
                }),
                expiry_ms: block_engine_batches.expiration,
            })
        } else {
            None
        }
    }

    /// Filters out packets that aren't on list of interest and converts them to HAQQ.
    fn filter_haqq_packets(
        block_engine_batches: BlockEnginePackets,
        num_packets: u64,
        accounts_of_interest: &mut TimedCache<Pubkey, u8>,
        programs_of_interest: &mut TimedCache<Pubkey, u8>,
        address_lookup_table_cache: &DashMap<Pubkey, AddressLookupTableAccount>,
        ofac_addresses: &HashSet<Pubkey>,
        revshare_address: Option<&str>,
        forward_all: bool,
    ) -> Option<HaqqPacketBatchUpdate> {
        let mut filtered_packets = Vec::with_capacity(num_packets as usize);

        for batch in block_engine_batches.banking_packet_batch.iter() {
            for packet in batch {
                if packet.meta().discard() {
                    continue;
                }

                if let Some(tx) = packet.data(..).and_then(deserialize_transaction) {
                    let is_forwardable = if forward_all {
                        ofac_addresses.is_empty()
                            || !is_tx_ofac_related(&tx, ofac_addresses, address_lookup_table_cache)
                    } else if ofac_addresses.is_empty() {
                        is_aoi_in_static_keys(&tx, accounts_of_interest, programs_of_interest)
                            || is_aoi_in_lookup_table(
                                &tx,
                                accounts_of_interest,
                                programs_of_interest,
                                address_lookup_table_cache,
                            )
                    } else {
                        !is_tx_ofac_related(&tx, ofac_addresses, address_lookup_table_cache)
                            && (is_aoi_in_static_keys(
                                &tx,
                                accounts_of_interest,
                                programs_of_interest,
                            ) || is_aoi_in_lookup_table(
                                &tx,
                                accounts_of_interest,
                                programs_of_interest,
                                address_lookup_table_cache,
                            ))
                    };

                    if is_forwardable {
                        if let Some(packet) = packet_to_haqq_packet(packet, revshare_address) {
                            filtered_packets.push(packet)
                        }
                    }
                }
            }
        }

        if !filtered_packets.is_empty() {
            Some(HaqqPacketBatchUpdate {
                batches: vec![HaqqPacketBatchEntry {
                    batch: Some(HaqqPacketBatch {
                        packets: filtered_packets,
                    }),
                    expiry_ms: block_engine_batches.expiration as u64,
                }],
            })
        } else {
            None
        }
    }

    /// Checks the heartbeat timeout and errors out if the heartbeat didn't come in time.
    /// Assuming that's okay, sends a heartbeat back and if that fails, disconnect.
    async fn check_and_send_heartbeat(
        block_engine_packet_sender: &Sender<PacketBatchUpdate>,
        heartbeat_count: &u64,
    ) -> BlockEngineResult<()> {
        if let Err(e) = block_engine_packet_sender
            .send(PacketBatchUpdate {
                msg: Some(Msg::Heartbeat(Heartbeat {
                    count: *heartbeat_count,
                })),
            })
            .await
        {
            error!("error sending heartbeat {}", e);
            return Err(BlockEngineError::BlockEngineFailure(
                "error sending heartbeat".to_string(),
            ));
        }

        Ok(())
    }
}

fn packet_to_haqq_packet(p: PacketRef<'_>, revshare_address: Option<&str>) -> Option<HaqqPacket> {
    Some(HaqqPacket {
        data: p.data(..)?.to_vec(),
        meta: Some(HaqqMeta {
            size: p.meta().size as u64,
            addr: p.meta().addr.to_string(),
            port: p.meta().port as u32,
        }),
        revshare_address: revshare_address.map(str::to_string),
    })
}

fn is_aoi_in_static_keys(
    tx: &VersionedTransaction,
    accounts_of_interest: &mut TimedCache<Pubkey, u8>,
    programs_of_interest: &mut TimedCache<Pubkey, u8>,
) -> bool {
    tx.message
        .static_account_keys()
        .iter()
        .enumerate()
        .any(|(idx, acc)| {
            (tx.message.is_maybe_writable_with_reserved_addresses(idx, None::<&HashSet<Pubkey>>) && accounts_of_interest.cache_get(acc).is_some())
                // note: can't detect CPIs without execution, so aggressively forward txs than contain account in POI
                || programs_of_interest.cache_get(acc).is_some()
        })
}

/// For each lookup table, look at the writable_indexes and do a lookup in the address_lookup_table_cache
/// to find the address. Then determine if in accounts_of_interest
fn is_aoi_in_lookup_table(
    tx: &VersionedTransaction,
    accounts_of_interest: &mut TimedCache<Pubkey, u8>,
    programs_of_interest: &mut TimedCache<Pubkey, u8>,
    address_lookup_table_cache: &DashMap<Pubkey, AddressLookupTableAccount>,
) -> bool {
    if let Some(lookup_tables) = tx.message.address_table_lookups() {
        for table in lookup_tables {
            if let Some(lookup_info) = address_lookup_table_cache.get(&table.account_key) {
                for idx in &table.writable_indexes {
                    if let Some(writable_account) = lookup_info.addresses.get(*idx as usize) {
                        if accounts_of_interest.cache_get(writable_account).is_some()
                            // note: can't detect CPIs without execution, so aggressively forward txs than contain account in POI
                            // also txs can say programs are write-locked, but they're demoted to read-locked when loaded. 
                            || programs_of_interest.cache_get(writable_account).is_some()
                        {
                            return true;
                        }
                    }
                }

                for idx in &table.readonly_indexes {
                    if let Some(readonly_account) = lookup_info.addresses.get(*idx as usize) {
                        // note: can't detect CPIs without execution, so aggressively forward txs than contain account in POI
                        // also txs can say programs are write-locked, but they're demoted to read-locked when loaded.
                        if programs_of_interest.cache_get(readonly_account).is_some() {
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
    use solana_hash::Hash;
    use solana_instruction::{AccountMeta, Instruction};
    use solana_message::{
        v1::{self, TransactionConfig},
        VersionedMessage,
    };
    use solana_perf::packet::{bytes::Bytes, BytesPacket, Meta, PacketBatch, PACKET_DATA_SIZE};

    use super::*;

    /// Wire bytes of a signed v1 transaction that writes to `account`, bigger than a legacy packet.
    fn large_v1_tx_bytes(account: Pubkey) -> Vec<u8> {
        let payer = Keypair::new();
        let message = v1::Message::try_compile_with_config(
            &payer.pubkey(),
            &[Instruction::new_with_bytes(
                Pubkey::new_unique(),
                &[7; 3_000],
                vec![AccountMeta::new(account, false)],
            )],
            Hash::new_unique(),
            TransactionConfig::empty().with_compute_unit_limit(200_000),
        )
        .unwrap();
        let tx = VersionedTransaction::try_new(VersionedMessage::V1(message), &[&payer]).unwrap();
        let bytes = wincode::serialize(&tx).unwrap();
        assert!(bytes.len() > PACKET_DATA_SIZE);
        bytes
    }

    fn block_engine_packets(data: &[u8]) -> BlockEnginePackets {
        let mut meta = Meta::default();
        meta.size = data.len();
        let packet = BytesPacket::new(Bytes::copy_from_slice(data), meta);
        BlockEnginePackets {
            banking_packet_batch: Arc::new(vec![PacketBatch::from(vec![packet])]),
            stamp: SystemTime::now(),
            expiration: 100,
        }
    }

    fn interest_caches(
        account: Option<Pubkey>,
    ) -> (TimedCache<Pubkey, u8>, TimedCache<Pubkey, u8>) {
        let mut accounts_of_interest = TimedCache::with_lifespan_and_capacity(300, 1_000);
        if let Some(account) = account {
            accounts_of_interest.cache_set(account, 0);
        }
        (
            accounts_of_interest,
            TimedCache::with_lifespan_and_capacity(300, 1_000),
        )
    }

    #[test]
    fn test_filter_packets_forwards_large_v1_tx() {
        let account = Pubkey::new_unique();
        let data = large_v1_tx_bytes(account);
        let lookup_tables = DashMap::new();
        let ofac = HashSet::new();

        // account of interest touched -> forwarded unchanged
        let (mut aoi, mut poi) = interest_caches(Some(account));
        let batch = BlockEngineRelayerHandler::filter_packets(
            block_engine_packets(&data),
            1,
            &mut aoi,
            &mut poi,
            &lookup_tables,
            &ofac,
            false,
        )
        .expect("v1 tx is forwarded");
        let packets = batch.batch.unwrap().packets;
        assert_eq!(packets.len(), 1);
        assert_eq!(packets[0].data, data);

        // nothing of interest -> dropped
        let (mut aoi, mut poi) = interest_caches(None);
        assert!(BlockEngineRelayerHandler::filter_packets(
            block_engine_packets(&data),
            1,
            &mut aoi,
            &mut poi,
            &lookup_tables,
            &ofac,
            false,
        )
        .is_none());

        // forward_all -> forwarded, unless OFAC-related
        assert!(BlockEngineRelayerHandler::filter_packets(
            block_engine_packets(&data),
            1,
            &mut aoi,
            &mut poi,
            &lookup_tables,
            &ofac,
            true,
        )
        .is_some());
        let ofac = HashSet::from([account]);
        assert!(BlockEngineRelayerHandler::filter_packets(
            block_engine_packets(&data),
            1,
            &mut aoi,
            &mut poi,
            &lookup_tables,
            &ofac,
            true,
        )
        .is_none());
    }

    #[test]
    fn test_filter_haqq_packets_forwards_large_v1_tx() {
        let account = Pubkey::new_unique();
        let data = large_v1_tx_bytes(account);
        let (mut aoi, mut poi) = interest_caches(Some(account));

        let update = BlockEngineRelayerHandler::filter_haqq_packets(
            block_engine_packets(&data),
            1,
            &mut aoi,
            &mut poi,
            &DashMap::new(),
            &HashSet::new(),
            Some("revshare"),
            false,
        )
        .expect("v1 tx is forwarded");
        let packets = &update.batches[0].batch.as_ref().unwrap().packets;
        assert_eq!(packets.len(), 1);
        assert_eq!(packets[0].data, data);
        assert_eq!(packets[0].meta.as_ref().unwrap().size, data.len() as u64);
        assert_eq!(packets[0].revshare_address.as_deref(), Some("revshare"));
    }
}
