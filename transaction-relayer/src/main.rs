use std::{
    collections::{HashMap, HashSet},
    fs,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    ops::Range,
    path::PathBuf,
    str::FromStr,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread,
    thread::JoinHandle,
    time::{Duration, Instant},
};

use clap::{Parser, ValueEnum};
use crossbeam_channel::tick;
use dashmap::DashMap;
use env_logger::Env;
use haqq_partner_relayer::forwarder::start_forward_and_delay_thread;
use jito_block_engine::block_engine::{
    BlockEngineConfig, BlockEngineRelayerHandler, UpstreamProtocol,
};
use jito_core::{
    graceful_panic, redact_url, sanitize_error_message,
    tpu::{Tpu, TpuSockets},
};
use jito_protos::{
    auth::auth_service_server::AuthServiceServer, relayer::relayer_server::RelayerServer,
};
use jito_relayer::{
    auth_interceptor::AuthInterceptor,
    auth_service::{AuthServiceImpl, ValidatorAuther},
    health_manager::HealthManager,
    relayer::RelayerImpl,
    schedule_cache::{LeaderScheduleCacheUpdater, LeaderScheduleUpdatingHandle},
};
use jito_relayer_web::{start_relayer_web_server, RelayerState};
use jito_rpc::load_balancer::LoadBalancer;
use jwt::{AlgorithmType, PKeyWithDigest};
use log::{debug, error, info, warn};
use openssl::{hash::MessageDigest, pkey::PKey};
use serde::Deserialize;
use solana_address_lookup_table_interface::state::AddressLookupTable;
use solana_keypair::read_keypair_file;
use solana_message::AddressLookupTableAccount;
use solana_metrics::{datapoint_error, datapoint_info};
use solana_net_utils::sockets::{multi_bind_in_range_with_config, SocketConfiguration};
use solana_pubkey::Pubkey;
use solana_signer::Signer;
use tikv_jemallocator::Jemalloc;
use tokio::{runtime::Builder, signal, sync::mpsc::channel};
use tonic::transport::Server;

#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

#[derive(Parser, Debug)]
#[clap(name = "haqq-partner-relayer-agave", author, version, about, long_about = None)]
struct Args {
    /// Port to bind to for TPU QUIC packets (binds tpu_quic_port..tpu_quic_port + num_tpu_quic_servers).
    /// Note: get_tpu_configs returns this port - 6 to validators to match the legacy UDP TPU offset.
    #[arg(long, env, default_value_t = 11_228)]
    tpu_quic_port: u16,

    /// Number of TPU QUIC servers to spawn.
    #[arg(long, env, default_value_t = 1)]
    num_tpu_quic_servers: u16,

    /// Port to bind to for TPU forward QUIC packets (must not overlap the tpu_quic_port range).
    /// Note: get_tpu_configs returns this port - 6 to validators to match the legacy UDP TPU offset.
    #[arg(long, env, default_value_t = 11_229)]
    tpu_quic_fwd_port: u16,

    /// Number of TPU forward QUIC servers to spawn.
    #[arg(long, env, default_value_t = 1)]
    num_tpu_fwd_quic_servers: u16,

    /// Bind IP address for GRPC server
    #[arg(long, env, default_value_t = IpAddr::V4(Ipv4Addr::LOCALHOST))]
    grpc_bind_ip: IpAddr,

    /// Bind port address for GRPC server
    #[arg(long, env, default_value_t = 11_226)]
    grpc_bind_port: u16,

    /// RPC servers as a space-separated list. Shall be same position as websocket equivalent below
    #[arg(
        long,
        env,
        value_delimiter = ' ',
        default_value = "http://127.0.0.1:8899"
    )]
    rpc_servers: Vec<String>,

    /// Websocket servers as a space-separated list. Shall be same position as RPC equivalent above
    #[arg(
        long,
        env,
        value_delimiter = ' ',
        default_value = "ws://127.0.0.1:8900"
    )]
    websocket_servers: Vec<String>,

    #[arg(long, env, default_value = "entrypoint.mainnet-beta.solana.com:8001")]
    entrypoint_address: String,

    /// This is the IP address that will be shared with the validator. The validator will
    /// tell the rest of the network to send packets here.
    #[arg(long, env)]
    public_ip: Option<IpAddr>,

    /// Packet delay in milliseconds
    #[arg(long, env, default_value_t = 30)]
    packet_delay_ms: u32,

    /// Legacy alias for `--partner-router-url`.
    #[arg(long, env)]
    block_engine_url: Option<String>,

    /// Legacy alias for `--partner-router-auth-service-url`.
    #[arg(long, env)]
    block_engine_auth_service_url: Option<String>,

    /// Address for a partner-txn-router endpoint that implements the Jito
    /// BlockEngineRelayer gRPC API. This is an alias for `--block-engine-url`
    /// with clearer public onboarding terminology.
    #[arg(long, env = "PARTNER_ROUTER_URL")]
    partner_router_url: Option<String>,

    /// Manual override for the partner-txn-router AuthService endpoint.
    /// Defaults to `--partner-router-url`.
    #[arg(long, env = "PARTNER_ROUTER_AUTH_SERVICE_URL")]
    partner_router_auth_service_url: Option<String>,

    /// Upstream partner-router protocol (defaults to `block-engine`).
    #[arg(long, env = "PARTNER_ROUTER_PROTOCOL")]
    partner_router_protocol: Option<PartnerRouterProtocol>,

    /// Forward all non-vote, non-OFAC transactions to the partner router so it can filter locally.
    #[arg(
        long,
        env = "PARTNER_ROUTER_FORWARD_ALL",
        default_value_t = true,
        action = clap::ArgAction::Set
    )]
    partner_router_forward_all: bool,

    /// Optional revenue-sharing address attached to outbound partner-router packets.
    #[arg(long, env = "REVSHARE_ADDRESS")]
    revshare_address: Option<String>,

    /// Path to keypair file used to authenticate with the backend.
    #[arg(long, env)]
    keypair_path: PathBuf,

    /// Validators allowed to authenticate and connect to the relayer, comma separated.
    /// If null then all validators on the leader schedule shall be permitted.
    #[arg(long, env, value_delimiter = ',')]
    allowed_validators: Option<Vec<String>>,

    /// The private key used to sign tokens by this server.
    #[arg(long, env)]
    signing_key_pem_path: PathBuf,

    /// The public key used to verify tokens by this and other services.
    #[arg(long, env)]
    verifying_key_pem_path: PathBuf,

    /// Access token TTL in seconds.
    #[arg(long, env, default_value_t = 1_800)]
    access_token_ttl_secs: u64,

    /// Refresh token TTL in seconds.
    #[arg(long, env, default_value_t = 180_000)]
    refresh_token_ttl_secs: u64,

    /// Auth challenge TTL in seconds.
    #[arg(long, env, default_value_t = 1_800)]
    challenge_ttl_secs: u64,

    /// Challenge expiration sweep interval in seconds.
    #[arg(long, env, default_value_t = 180)]
    challenge_expiration_sleep_interval_secs: u64,

    /// Seconds without a new slot before the relayer marks itself unhealthy.
    #[arg(long, env, default_value_t = 10)]
    missing_slot_unhealthy_secs: u64,

    /// Accounts of interest cache TTL. Note this must play nicely with the refresh period that
    /// block engine uses to send full updates.
    #[arg(long, env, default_value_t = 300)]
    aoi_cache_ttl_secs: u64,

    /// How frequently to refresh the address lookup table accounts
    #[arg(long, env, default_value_t = 600)]
    lookup_table_refresh_secs: u64,

    /// Enables lookup table refreshes
    #[arg(long, env, default_value_t = false)]
    enable_lookup_table_refresh: bool,

    /// Space-separated addresses to drop transactions for OFAC
    /// If any transaction mentions these addresses, the transaction will be dropped.
    #[arg(long, env, value_delimiter = ' ')]
    ofac_addresses: Vec<String>,

    /// Webserver bind address that exposes diagnostic information
    #[arg(long, env, default_value_t = SocketAddr::from_str("127.0.0.1:11227").unwrap())]
    webserver_bind_addr: SocketAddr,

    /// Max unstaked connections for the QUIC server
    #[arg(long, env, default_value_t = 500)]
    max_unstaked_quic_connections: usize,

    /// Max staked connections for the QUIC server
    #[arg(long, env, default_value_t = 2000)]
    max_staked_quic_connections: usize,

    /// Number of packets to send in each packet batch to the validator
    #[arg(long, env, default_value_t = 4)]
    validator_packet_batch_size: usize,

    /// Disable Mempool forwarding
    #[arg(long, env, default_value_t = false)]
    disable_mempool: bool,

    /// Forward all received packets to all connected validators,
    /// regardless of leader schedule.  
    /// Note: This is required to be true for Stake Weighted Quality of Service (SWQOS)!
    #[arg(long, env, default_value_t = false)]
    forward_all: bool,

    /// YAML file overriding peer stake for QUIC SWQoS:
    /// `staked_map_id: {<pubkey>: <stake in lamports>}`
    #[arg(long, env)]
    staked_nodes_overrides: Option<PathBuf>,

    /// The slot lookahead to use when forwarding transactions
    #[arg(long, env, default_value_t = 5)]
    slot_lookahead: u64,

    /// Time in milliseconds between heartbeat ticks
    #[arg(long, env, default_value_t = 100)]
    heartbeat_tick_time: u64,
}

/// Contents of the `--staked-nodes-overrides` yaml file, same format as agave-validator:
/// `staked_map_id: {<pubkey>: <stake>}`
#[derive(Default, Deserialize)]
struct StakedNodesOverrides {
    staked_map_id: HashMap<String, u64>,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum PartnerRouterProtocol {
    #[value(name = "block-engine", alias = "block_engine")]
    BlockEngine,
    #[value(name = "haqq")]
    Haqq,
}

impl From<PartnerRouterProtocol> for UpstreamProtocol {
    fn from(value: PartnerRouterProtocol) -> Self {
        match value {
            PartnerRouterProtocol::BlockEngine => UpstreamProtocol::BlockEngine,
            PartnerRouterProtocol::Haqq => UpstreamProtocol::Haqq,
        }
    }
}

fn get_sockets(args: &Args) -> TpuSockets {
    assert!(
        args.num_tpu_quic_servers > 0,
        "num_tpu_quic_servers must be > 0"
    );
    assert!(
        args.num_tpu_fwd_quic_servers > 0,
        "num_tpu_fwd_quic_servers must be > 0"
    );
    assert!(args.num_tpu_quic_servers < u16::MAX);
    assert!(args.num_tpu_fwd_quic_servers < u16::MAX);
    assert!(args.tpu_quic_port >= 6, "tpu_quic_port must be >= 6");
    assert!(
        args.tpu_quic_fwd_port >= 6,
        "tpu_quic_fwd_port must be >= 6"
    );

    let tpu_ports = Range {
        start: args.tpu_quic_port,
        end: args
            .tpu_quic_port
            .checked_add(args.num_tpu_quic_servers)
            .unwrap(),
    };
    let tpu_fwd_ports = Range {
        start: args.tpu_quic_fwd_port,
        end: args
            .tpu_quic_fwd_port
            .checked_add(args.num_tpu_fwd_quic_servers)
            .unwrap(),
    };

    for tpu_port in tpu_ports.start..tpu_ports.end {
        assert!(!tpu_fwd_ports.contains(&tpu_port));
    }

    let (tpu_p, tpu_quic_sockets): (Vec<_>, Vec<_>) = (0..args.num_tpu_quic_servers)
        .map(|i| {
            let (port, mut sock) = multi_bind_in_range_with_config(
                IpAddr::V4(Ipv4Addr::from([0, 0, 0, 0])),
                (tpu_ports.start + i, tpu_ports.start + 1 + i),
                SocketConfiguration::default(),
                1,
            )
            .unwrap();

            (port, sock.pop().unwrap())
        })
        .unzip();

    let (tpu_fwd_p, tpu_fwd_quic_sockets): (Vec<_>, Vec<_>) = (0..args.num_tpu_fwd_quic_servers)
        .map(|i| {
            let (port, mut sock) = multi_bind_in_range_with_config(
                IpAddr::V4(Ipv4Addr::from([0, 0, 0, 0])),
                (tpu_fwd_ports.start + i, tpu_fwd_ports.start + 1 + i),
                SocketConfiguration::default(),
                1,
            )
            .unwrap();

            (port, sock.pop().unwrap())
        })
        .unzip();

    assert_eq!(tpu_ports.collect::<Vec<_>>(), tpu_p);
    assert_eq!(tpu_fwd_ports.collect::<Vec<_>>(), tpu_fwd_p);

    TpuSockets {
        transactions_quic_sockets: tpu_quic_sockets,
        transactions_forwards_quic_sockets: tpu_fwd_quic_sockets,
    }
}

fn normalize_optional_value(value: Option<String>) -> Option<String> {
    value.and_then(|raw| {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        }
    })
}

fn main() {
    const MAX_BUFFERED_REQUESTS: usize = 10;
    const REQUESTS_PER_SECOND: u64 = 5;

    // one can override the default log level by setting the env var RUST_LOG
    env_logger::Builder::from_env(Env::new().default_filter_or("info"))
        .format_timestamp_millis()
        .init();

    let args: Args = Args::parse();
    let rpc_servers: Vec<String> = args
        .rpc_servers
        .iter()
        .flat_map(|s| s.split_whitespace())
        .map(str::to_string)
        .collect();
    let websocket_servers: Vec<String> = args
        .websocket_servers
        .iter()
        .flat_map(|s| s.split_whitespace())
        .map(str::to_string)
        .collect();

    info!(
        "starting haqq-partner-relayer-agave: tpu={}:{} (+{}), tpu_fwd={} (+{}), grpc={}:{}, \
         web={}, delay_ms={}, router_forward_all={}, validator_forward_all={}, \
         rpc={:?}, ws={:?}",
        args.public_ip
            .map(|ip| ip.to_string())
            .unwrap_or_else(|| "auto".to_string()),
        args.tpu_quic_port,
        args.num_tpu_quic_servers,
        args.tpu_quic_fwd_port,
        args.num_tpu_fwd_quic_servers,
        args.grpc_bind_ip,
        args.grpc_bind_port,
        args.webserver_bind_addr,
        args.packet_delay_ms,
        args.partner_router_forward_all,
        args.forward_all,
        rpc_servers
            .iter()
            .map(|u| redact_url(u))
            .collect::<Vec<_>>(),
        websocket_servers
            .iter()
            .map(|u| redact_url(u))
            .collect::<Vec<_>>(),
    );

    assert!(
        !rpc_servers.is_empty(),
        "at least one rpc server must be configured"
    );
    assert_eq!(
        rpc_servers.len(),
        websocket_servers.len(),
        "number of rpc servers must match number of websocket servers"
    );
    assert!(
        args.validator_packet_batch_size > 0,
        "validator_packet_batch_size must be > 0"
    );
    assert!(
        args.missing_slot_unhealthy_secs > 0,
        "missing_slot_unhealthy_secs must be > 0"
    );
    assert!(
        args.packet_delay_ms <= 500,
        "packet_delay_ms ({}) must be <= 500",
        args.packet_delay_ms
    );
    assert!(
        args.heartbeat_tick_time > 0,
        "heartbeat_tick_time must be > 0"
    );
    assert!(
        args.challenge_expiration_sleep_interval_secs > 0,
        "challenge_expiration_sleep_interval_secs must be > 0"
    );
    assert!(
        args.access_token_ttl_secs > 0
            && args.refresh_token_ttl_secs > 0
            && args.challenge_ttl_secs > 0,
        "token and challenge TTLs must be > 0"
    );
    assert!(
        args.aoi_cache_ttl_secs > 0,
        "aoi_cache_ttl_secs must be > 0"
    );
    assert!(
        args.slot_lookahead > 0 && args.slot_lookahead <= 1_000,
        "slot_lookahead must be in 1..=1000"
    );
    let revshare_address = normalize_optional_value(args.revshare_address.clone());
    if let Some(addr) = revshare_address.as_deref() {
        Pubkey::from_str(addr)
            .expect("--revshare-address must be a valid Solana pubkey when provided");
    }

    let public_ip = if let Some(ip) = args.public_ip {
        ip
    } else {
        let entrypoint = solana_net_utils::parse_host_port(args.entrypoint_address.as_str())
            .expect("parse entrypoint");
        info!(
            "Contacting {} to determine the validator's public IP address",
            entrypoint
        );
        solana_net_utils::get_public_ip_addr_with_binding(
            &entrypoint,
            IpAddr::V4(Ipv4Addr::UNSPECIFIED),
        )
        .expect("get public ip address")
    };

    info!("public ip: {:?}", public_ip);
    assert!(
        public_ip.is_ipv4(),
        "Your public IP address needs to be IPv4 but is currently listed as {}. \
    If you are seeing this error and not passing in --public-ip, \
    please find your public ip address and pass it in on the command line",
        public_ip
    );
    assert!(
        !public_ip.is_loopback() && !public_ip.is_unspecified(),
        "Your public IP can't be loopback or unspecified (0.0.0.0)"
    );

    // Supporting IPV6 addresses is a DOS vector since they are cheap and there's a much larger amount of them.
    // The DOS is specifically with regards to the challenges queue filling up and starving other legitimate
    // challenge requests.
    assert!(args.grpc_bind_ip.is_ipv4(), "must bind to IPv4 address");

    let tpu_sockets = get_sockets(&args);
    let tpu_quic_ports: Vec<u16> = tpu_sockets
        .transactions_quic_sockets
        .iter()
        .map(|s| s.local_addr().unwrap().port())
        .collect();
    let tpu_quic_fwd_ports: Vec<u16> = tpu_sockets
        .transactions_forwards_quic_sockets
        .iter()
        .map(|s| s.local_addr().unwrap().port())
        .collect();

    // make sure to allow your firewall to accept UDP packets on these ports
    // if you're using staked overrides, you can provide one of these addresses
    // to --rpc-send-transaction-tpu-peer
    for port in &tpu_quic_ports {
        info!(
            "TPU quic socket is listening at: {}:{}",
            public_ip.to_string(),
            port
        );
    }
    for port in &tpu_quic_fwd_ports {
        info!(
            "TPU forward quic socket is listening at: {}:{}",
            public_ip.to_string(),
            port
        );
    }

    let keypair =
        Arc::new(read_keypair_file(args.keypair_path).expect("keypair file does not exist"));
    solana_metrics::set_host_id(format!(
        "{}_{}",
        hostname::get().unwrap().to_str().unwrap(), // hostname should follow RFC1123
        keypair.pubkey()
    ));
    info!("Relayer started with pubkey: {}", keypair.pubkey());

    let exit = graceful_panic();

    let servers: Vec<(String, String)> = rpc_servers.into_iter().zip(websocket_servers).collect();

    let ofac_addresses: HashSet<Pubkey> = args
        .ofac_addresses
        .iter()
        .flat_map(|s| s.split_whitespace())
        .map(|addr| {
            Pubkey::from_str(addr)
                .unwrap_or_else(|e| panic!("invalid pubkey '{addr}' in OFAC_ADDRESSES: {e}"))
        })
        .collect();
    info!("ofac addresses: {:?}", ofac_addresses);

    let (rpc_load_balancer, slot_receiver) = LoadBalancer::new(&servers, &exit);
    let rpc_load_balancer = Arc::new(rpc_load_balancer);

    // Lookup table refresher (auto-enabled when OFAC addresses are configured so v0 ALT accounts are checked)
    let address_lookup_table_cache: Arc<DashMap<Pubkey, AddressLookupTableAccount>> =
        Arc::new(DashMap::new());
    let enable_alt_refresh = args.enable_lookup_table_refresh || !ofac_addresses.is_empty();
    if !args.enable_lookup_table_refresh && !ofac_addresses.is_empty() {
        info!("OFAC addresses configured; automatically enabling lookup table refresh");
    }
    let lookup_table_refresher = if enable_alt_refresh {
        Some(start_lookup_table_refresher(
            &rpc_load_balancer,
            &address_lookup_table_cache,
            Duration::from_secs(args.lookup_table_refresh_secs.max(1)),
            &exit,
        ))
    } else {
        None
    };

    let staked_nodes_overrides = match args.staked_nodes_overrides {
        None => StakedNodesOverrides::default(),
        Some(p) => {
            let file = fs::File::open(&p).expect(&format!(
                "Failed to open staked nodes overrides file: {:?}",
                &p
            ));
            serde_yaml::from_reader(file).expect(&format!(
                "Failed to read staked nodes overrides file: {:?}",
                &p,
            ))
        }
    };
    let staked_nodes_overrides: HashMap<Pubkey, u64> = staked_nodes_overrides
        .staked_map_id
        .into_iter()
        .map(|(pubkey, stake)| {
            let pubkey = Pubkey::from_str(&pubkey).unwrap_or_else(|e| {
                panic!("invalid pubkey {pubkey} in staked nodes overrides file: {e}")
            });
            (pubkey, stake)
        })
        .collect();
    let (tpu, verified_receiver) = Tpu::new(
        tpu_sockets,
        &exit,
        &keypair,
        &rpc_load_balancer,
        args.max_unstaked_quic_connections,
        args.max_staked_quic_connections,
        staked_nodes_overrides,
    );

    let leader_cache = LeaderScheduleCacheUpdater::new(&rpc_load_balancer, &exit);

    // receiver tracked as relayer_metrics.delay_packet_receiver_len
    let (delay_packet_sender, delay_packet_receiver) =
        crossbeam_channel::bounded(Tpu::TPU_QUEUE_CAPACITY);

    // NOTE: make sure the channel here isn't too big because it will get backed up
    // with packets when the block engine isn't connected
    // tracked as forwarder_metrics.block_engine_sender_len
    let (block_engine_sender, block_engine_receiver) =
        channel(haqq_partner_relayer::forwarder::BLOCK_ENGINE_FORWARDER_QUEUE_CAPACITY);

    let is_connected_to_block_engine = Arc::new(AtomicBool::new(false));
    let upstream_router_url = normalize_optional_value(args.partner_router_url)
        .or_else(|| normalize_optional_value(args.block_engine_url));
    let upstream_auth_service_url = normalize_optional_value(args.partner_router_auth_service_url)
        .or_else(|| normalize_optional_value(args.block_engine_auth_service_url));
    let upstream_protocol = args
        .partner_router_protocol
        .map(UpstreamProtocol::from)
        .unwrap_or(UpstreamProtocol::BlockEngine);
    let block_engine_config = if !args.disable_mempool && upstream_router_url.is_some() {
        let block_engine_url = upstream_router_url.unwrap();
        let auth_service_url = upstream_auth_service_url.unwrap_or(block_engine_url.clone());
        Some(BlockEngineConfig {
            block_engine_url,
            auth_service_url,
            protocol: upstream_protocol,
            revshare_address,
            forward_all: args.partner_router_forward_all,
        })
    } else {
        if !args.disable_mempool {
            warn!("neither PARTNER_ROUTER_URL nor BLOCK_ENGINE_URL is set; outbound partner-router forwarding is disabled");
        }
        None
    };

    let mempool_enabled = block_engine_config.is_some();
    datapoint_info!(
        "relayer-info",
        ("mempool_enabled", mempool_enabled, bool),
        ("version", env!("CARGO_PKG_VERSION"), String),
    );

    let forward_and_delay_thread = start_forward_and_delay_thread(
        verified_receiver,
        delay_packet_sender,
        args.packet_delay_ms,
        block_engine_sender,
        !mempool_enabled,
        &exit,
    );

    let block_engine_forwarder = BlockEngineRelayerHandler::new(
        block_engine_config,
        block_engine_receiver,
        keypair,
        exit.clone(),
        args.aoi_cache_ttl_secs,
        address_lookup_table_cache.clone(),
        &is_connected_to_block_engine,
        ofac_addresses.clone(),
    );

    // receiver tracked as relayer_metrics.slot_receiver_len
    // downstream channel gets data that was duplicated by HealthManager
    let (downstream_slot_sender, downstream_slot_receiver) =
        crossbeam_channel::bounded(LoadBalancer::SLOT_QUEUE_CAPACITY);
    let health_manager = HealthManager::new(
        slot_receiver,
        downstream_slot_sender,
        Duration::from_secs(args.missing_slot_unhealthy_secs),
        exit.clone(),
    );

    let server_addr = SocketAddr::new(args.grpc_bind_ip, args.grpc_bind_port);
    let relayer_svc = RelayerImpl::new(
        downstream_slot_receiver,
        delay_packet_receiver,
        leader_cache.handle(),
        public_ip,
        tpu_quic_ports,
        tpu_quic_fwd_ports,
        health_manager.handle(),
        exit.clone(),
        ofac_addresses,
        address_lookup_table_cache,
        args.validator_packet_batch_size,
        args.forward_all,
        args.slot_lookahead,
        args.heartbeat_tick_time,
    );

    let priv_key = fs::read(&args.signing_key_pem_path).unwrap_or_else(|_| {
        panic!(
            "Failed to read signing key file: {:?}",
            &args.signing_key_pem_path
        )
    });
    let signing_key = PKeyWithDigest {
        digest: MessageDigest::sha256(),
        key: PKey::private_key_from_pem(&priv_key).unwrap(),
    };

    let key = fs::read(&args.verifying_key_pem_path).unwrap_or_else(|_| {
        panic!(
            "Failed to read verifying key file: {:?}",
            &args.verifying_key_pem_path
        )
    });
    let verifying_key = Arc::new(PKeyWithDigest {
        digest: MessageDigest::sha256(),
        key: PKey::public_key_from_pem(&key).unwrap(),
    });

    let allowed_validators: Option<HashSet<Pubkey>> = args.allowed_validators.and_then(|list| {
        let parsed: HashSet<Pubkey> = list
            .iter()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .map(|addr| {
                Pubkey::from_str(addr).unwrap_or_else(|e| {
                    panic!("invalid pubkey '{addr}' in ALLOWED_VALIDATORS: {e}")
                })
            })
            .collect();
        (!parsed.is_empty()).then_some(parsed)
    });
    let validator_store = match allowed_validators {
        Some(pubkeys) => ValidatorStore::UserDefined(pubkeys),
        None => ValidatorStore::LeaderSchedule(leader_cache.handle()),
    };

    let relayer_state = Arc::new(RelayerState::new(
        health_manager.handle(),
        &is_connected_to_block_engine,
        mempool_enabled,
        relayer_svc.handle(),
    ));

    let rt = Builder::new_multi_thread().enable_all().build().unwrap();
    rt.spawn({
        let relayer_state = relayer_state.clone();
        let web_exit = exit.clone();
        start_relayer_web_server(
            relayer_state,
            args.webserver_bind_addr,
            MAX_BUFFERED_REQUESTS,
            REQUESTS_PER_SECOND,
            web_exit,
        )
    });

    rt.block_on(async {
        let auth_svc = AuthServiceImpl::new(
            ValidatorAutherImpl {
                store: validator_store,
            },
            signing_key,
            verifying_key.clone(),
            Duration::from_secs(args.access_token_ttl_secs),
            Duration::from_secs(args.refresh_token_ttl_secs),
            Duration::from_secs(args.challenge_ttl_secs),
            Duration::from_secs(args.challenge_expiration_sleep_interval_secs),
            &exit,
            health_manager.handle(),
        );

        info!("starting relayer at: {:?}", server_addr);
        Server::builder()
            .add_service(RelayerServer::with_interceptor(
                relayer_svc,
                AuthInterceptor::new(verifying_key.clone(), AlgorithmType::Rs256),
            ))
            .add_service(AuthServiceServer::new(auth_svc))
            .serve_with_shutdown(server_addr, shutdown_signal(exit.clone()))
            .await
            .expect("serve relayer");
    });

    exit.store(true, Ordering::Relaxed);

    tpu.join().unwrap();
    health_manager.join().unwrap();
    leader_cache.join().unwrap();
    forward_and_delay_thread.join().unwrap();
    if let Some(lookup_table_refresher) = lookup_table_refresher {
        lookup_table_refresher.join().unwrap();
    }
    block_engine_forwarder.join();
}

pub async fn shutdown_signal(exit: Arc<AtomicBool>) {
    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("failed to install signal handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    let exit_flag = exit.clone();
    let exit_watch = async move {
        while !exit_flag.load(Ordering::Relaxed) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };

    tokio::select! {
        _ = ctrl_c => { warn!("SIGINT received, starting graceful shutdown"); },
        _ = terminate => { warn!("SIGTERM received, starting graceful shutdown"); },
        _ = exit_watch => { warn!("exit flag set, starting graceful shutdown"); },
    }
    exit.store(true, Ordering::Relaxed);
}

enum ValidatorStore {
    LeaderSchedule(LeaderScheduleUpdatingHandle),
    UserDefined(HashSet<Pubkey>),
}

struct ValidatorAutherImpl {
    store: ValidatorStore,
}

impl ValidatorAuther for ValidatorAutherImpl {
    fn is_authorized(&self, pubkey: &Pubkey) -> bool {
        match &self.store {
            ValidatorStore::LeaderSchedule(cache) => cache.is_scheduled_validator(pubkey),
            ValidatorStore::UserDefined(pubkeys) => pubkeys.contains(pubkey),
        }
    }
}

fn start_lookup_table_refresher(
    rpc_load_balancer: &Arc<LoadBalancer>,
    lookup_table: &Arc<DashMap<Pubkey, AddressLookupTableAccount>>,
    refresh_duration: Duration,
    exit: &Arc<AtomicBool>,
) -> JoinHandle<()> {
    let rpc_load_balancer = rpc_load_balancer.clone();
    let exit = exit.clone();
    let lookup_table = lookup_table.clone();

    thread::Builder::new()
        .name("lookup_table_refresher".to_string())
        .spawn(move || {
            // seed lookup table
            if let Err(e) = refresh_address_lookup_table(&rpc_load_balancer, &lookup_table) {
                error!(
                    "error refreshing address lookup table: {}",
                    sanitize_error_message(&e.to_string())
                );
            }

            let tick_receiver = tick(Duration::from_millis(100));
            let mut last_refresh = Instant::now();

            while !exit.load(Ordering::Relaxed) {
                let _ = tick_receiver.recv();
                if exit.load(Ordering::Relaxed) || last_refresh.elapsed() < refresh_duration {
                    continue;
                }

                let now = Instant::now();
                let refresh_result =
                    refresh_address_lookup_table(&rpc_load_balancer, &lookup_table);
                let updated_elapsed = now.elapsed().as_micros();
                match refresh_result {
                    Ok(_) => {
                        datapoint_info!(
                            "lookup_table_refresher-ok",
                            ("count", 1, i64),
                            ("lookup_table_size", lookup_table.len(), i64),
                            ("updated_elapsed_us", updated_elapsed, i64),
                        );
                    }
                    Err(e) => {
                        let clean = sanitize_error_message(&e.to_string());
                        datapoint_error!(
                            "lookup_table_refresher-error",
                            ("count", 1, i64),
                            ("lookup_table_size", lookup_table.len(), i64),
                            ("updated_elapsed_us", updated_elapsed, i64),
                            ("error", clean, String),
                        );
                    }
                }
                last_refresh = Instant::now();
            }
        })
        .unwrap()
}

fn refresh_address_lookup_table(
    rpc_load_balancer: &Arc<LoadBalancer>,
    lookup_table: &DashMap<Pubkey, AddressLookupTableAccount>,
) -> solana_client::client_error::Result<()> {
    let rpc_client = rpc_load_balancer.rpc_client();

    let address_lookup_table =
        Pubkey::from_str("AddressLookupTab1e1111111111111111111111111").unwrap();
    let start = Instant::now();
    let accounts = rpc_client.get_program_accounts(&address_lookup_table)?;
    info!(
        "Fetched {} lookup tables from RPC in {:?}",
        accounts.len(),
        start.elapsed()
    );

    let mut new_pubkeys = HashSet::new();
    for (pubkey, account_data) in accounts {
        match AddressLookupTable::deserialize(&account_data.data) {
            Err(e) => {
                error!("error deserializing AddressLookupTable pubkey: {pubkey}, error: {e}");
            }
            Ok(table) => {
                debug!("lookup table loaded pubkey: {pubkey:?}, table: {table:?}");
                new_pubkeys.insert(pubkey);
                lookup_table.insert(
                    pubkey,
                    AddressLookupTableAccount {
                        key: pubkey,
                        addresses: table.addresses.to_vec(),
                    },
                );
            }
        }
    }

    // remove all the closed lookup tables
    lookup_table.retain(|pubkey, _| new_pubkeys.contains(pubkey));

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cli_defaults_and_partner_router_forward_all_override() {
        let args = Args::try_parse_from([
            "haqq-partner-relayer",
            "--keypair-path",
            "id.json",
            "--signing-key-pem-path",
            "priv.pem",
            "--verifying-key-pem-path",
            "pub.pem",
        ])
        .unwrap();
        assert_eq!(args.packet_delay_ms, 30);
        assert!(args.partner_router_forward_all);
        assert!(!args.forward_all);
        assert!(!args.enable_lookup_table_refresh);
        assert_eq!(args.webserver_bind_addr.to_string(), "127.0.0.1:11227");

        let overridden = Args::try_parse_from([
            "haqq-partner-relayer",
            "--keypair-path",
            "id.json",
            "--signing-key-pem-path",
            "priv.pem",
            "--verifying-key-pem-path",
            "pub.pem",
            "--partner-router-forward-all=false",
            "--ofac-addresses",
            "",
            "--allowed-validators",
            "",
        ])
        .unwrap();
        assert!(!overridden.partner_router_forward_all);
        assert!(overridden
            .ofac_addresses
            .iter()
            .flat_map(|s| s.split_whitespace())
            .next()
            .is_none());
    }
}
