use std::{
    cmp::Reverse,
    net::IpAddr,
    ops::Add,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, RwLock,
    },
    time::Duration as StdDuration,
};

use chrono::{Duration, Utc};
use ed25519_dalek::{Signature, Verifier, VerifyingKey};
use jito_protos::auth::{
    auth_service_server::AuthService, GenerateAuthChallengeRequest, GenerateAuthChallengeResponse,
    GenerateAuthTokensRequest, GenerateAuthTokensResponse, RefreshAccessTokenRequest,
    RefreshAccessTokenResponse, Role, Token as PbToken,
};
use jwt::{AlgorithmType, Header, PKeyWithDigest, SignWithKey, Token, VerifyWithKey};
use log::*;
use openssl::pkey::{Private, Public};
use prost_types::Timestamp;
use rand::{distr::Alphanumeric, Rng};
use solana_pubkey::{Pubkey, PUBKEY_BYTES};
use tokio::{task::JoinHandle, time::interval};
use tonic::{Request, Response, Status};

use crate::{
    auth_challenges::{AuthChallenge, AuthChallenges},
    auth_interceptor::{Claims, DeSerClaims, TokenType},
    health_manager::HealthState,
};

pub trait ValidatorAuther: Send + Sync + 'static {
    fn is_authorized(&self, pubkey: &Pubkey) -> bool;
}

pub struct AuthServiceImpl<V: ValidatorAuther> {
    validator_auther: V,

    _t_hdl: JoinHandle<()>,

    /// Keeps track of generated challenges. Generating a challenge requires no authentication which
    /// opens up a DOS vector. In order to mitigate we'll allow one challenge per IP, so that an
    /// attacker would be required to rent many IPs to overload the system. Using a PQ where items
    /// priority is based on age. This makes expiring items more efficient since we don't need to
    /// iterate over the entire collection.
    ///
    /// NOTE: The order is reversed so that older (lesser) timestamps are prioritized.
    auth_challenges: AuthChallenges,

    /// The key used to sign JWT access & refresh tokens.
    signing_key: PKeyWithDigest<Private>,
    /// The key used to verify tokens. This same key must be shared with all services that
    /// perform token based auth.
    verifying_key: Arc<PKeyWithDigest<Public>>,

    /// Each token's respective TTLs.
    access_token_ttl: Duration,
    refresh_token_ttl: Duration,

    /// How long challenges are valid for DOS mitigation purposes.
    challenge_ttl: Duration,

    health_state: Arc<RwLock<HealthState>>,
}

// The capacity of the auth_challenges map.
const AUTH_CHALLENGES_CAPACITY: usize = 100_000;

impl<V: ValidatorAuther> AuthServiceImpl<V> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        validator_auther: V,
        signing_key: PKeyWithDigest<Private>,
        verifying_key: Arc<PKeyWithDigest<Public>>,
        access_token_ttl: StdDuration,
        refresh_token_ttl: StdDuration,
        challenge_ttl: StdDuration,
        challenge_expiration_sleep_interval: StdDuration,
        exit: &Arc<AtomicBool>,
        health_state: Arc<RwLock<HealthState>>,
    ) -> Self {
        let auth_challenges = AuthChallenges::default();
        let _t_hdl = Self::start_challenge_expiration_task(
            auth_challenges.clone(),
            challenge_expiration_sleep_interval,
            exit,
        );

        Self {
            auth_challenges,
            validator_auther,
            signing_key,
            verifying_key,
            _t_hdl,
            access_token_ttl: Duration::from_std(access_token_ttl).unwrap(),
            refresh_token_ttl: Duration::from_std(refresh_token_ttl).unwrap(),
            challenge_ttl: Duration::from_std(challenge_ttl).unwrap(),
            health_state,
        }
    }

    fn start_challenge_expiration_task(
        auth_challenges: AuthChallenges,
        sleep_interval: StdDuration,
        exit: &Arc<AtomicBool>,
    ) -> JoinHandle<()> {
        let exit = exit.clone();
        tokio::task::spawn(async move {
            let mut interval = interval(sleep_interval);
            while !exit.load(Ordering::Relaxed) {
                let _ = interval.tick().await;
                auth_challenges.remove_all_expired().await;
            }
        })
    }

    // NOTE: if this is behind a proxy, the remote_addr will be the proxy, which may mess with the
    // authentication scheme
    fn client_ip<T>(req: &Request<T>) -> Result<IpAddr, Status> {
        Ok(req
            .remote_addr()
            .ok_or_else(|| Status::internal("request is missing IP address"))?
            .ip())
    }

    fn generate_challenge_token() -> String {
        rand::rng()
            .sample_iter(&Alphanumeric)
            .take(9)
            .map(char::from)
            .collect()
    }

    /// Prevent validators from authenticating if the relayer is unhealthy
    fn check_health(health_state: &Arc<RwLock<HealthState>>) -> Result<(), Status> {
        if *health_state.read().unwrap() != HealthState::Healthy {
            Err(Status::internal("relayer is unhealthy"))
        } else {
            Ok(())
        }
    }
}

impl<V: ValidatorAuther> Drop for AuthServiceImpl<V> {
    fn drop(&mut self) {
        self._t_hdl.abort();
    }
}

#[tonic::async_trait]
impl<V: ValidatorAuther> AuthService for AuthServiceImpl<V> {
    async fn generate_auth_challenge(
        &self,
        req: Request<GenerateAuthChallengeRequest>,
    ) -> Result<Response<GenerateAuthChallengeResponse>, Status> {
        Self::check_health(&self.health_state)?;
        let auth_challenges = &self.auth_challenges;
        let client_ip = Self::client_ip(&req)?;
        let inner_req = req.into_inner();

        if inner_req.role != Role::Validator as i32 {
            return Err(Status::invalid_argument("Role must be validator."));
        }

        if inner_req.pubkey.len() != PUBKEY_BYTES {
            return Err(Status::invalid_argument(
                "Pubkey must be 32 bytes in length",
            ));
        }

        let pubkey = Pubkey::try_from(inner_req.pubkey)
            .map_err(|_| Status::invalid_argument("Invalid pubkey supplied."))?;

        if !self.validator_auther.is_authorized(&pubkey) {
            return Err(Status::permission_denied(
                "The supplied pubkey is not authorized to generate a challenge.",
            ));
        }

        if let Some(auth_challenge) = auth_challenges.get_priority(&client_ip).await {
            if !auth_challenge.0.is_expired() && auth_challenge.0.client_pubkey == pubkey {
                return Ok(Response::new(GenerateAuthChallengeResponse {
                    challenge: auth_challenge.0.challenge,
                }));
            }
        }

        if auth_challenges.len().await >= AUTH_CHALLENGES_CAPACITY {
            auth_challenges.remove_all_expired().await;
            if auth_challenges.len().await >= AUTH_CHALLENGES_CAPACITY {
                return Err(Status::resource_exhausted("System overloaded."));
            }
        }

        let challenge = Self::generate_challenge_token();
        auth_challenges
            .push(
                client_ip,
                Reverse(AuthChallenge {
                    challenge: challenge.clone(),
                    client_pubkey: pubkey,
                    expires_at_utc: Utc::now().add(self.challenge_ttl).naive_utc(),
                }),
            )
            .await;

        Ok(Response::new(GenerateAuthChallengeResponse { challenge }))
    }

    async fn generate_auth_tokens(
        &self,
        req: Request<GenerateAuthTokensRequest>,
    ) -> Result<Response<GenerateAuthTokensResponse>, Status> {
        Self::check_health(&self.health_state)?;
        let auth_challenges = &self.auth_challenges;

        let client_ip = Self::client_ip(&req)?;
        let inner_req = req.into_inner();

        let client_pubkey = <[u8; PUBKEY_BYTES]>::try_from(&inner_req.client_pubkey[..])
            .map_err(|_| Status::invalid_argument("Invalid pubkey supplied."))
            .and_then(|bytes| {
                VerifyingKey::from_bytes(&bytes).map_err(|e| {
                    warn!("Failed to create pubkey from bytes: {}", e);
                    Status::invalid_argument("Invalid pubkey supplied.")
                })
            })?;
        let solana_pubkey = Pubkey::from(client_pubkey.to_bytes());

        if !self.validator_auther.is_authorized(&solana_pubkey) {
            return Err(Status::permission_denied(
                "The supplied pubkey is not authorized.",
            ));
        }

        let auth_challenge = auth_challenges
            .get_priority(&client_ip)
            .await
            .ok_or_else(|| {
                Status::permission_denied(
                    "Must invoke the GenerateAuthChallenge method before calling any method.",
                )
            })?;

        if auth_challenge.0.is_expired() {
            auth_challenges.remove(&client_ip).await;
            return Err(Status::permission_denied(
                "Auth challenge has expired. Please generate a new auth challenge.",
            ));
        }

        // check the client passed in public key against the originally requested public key
        if auth_challenge.0.client_pubkey != solana_pubkey {
            return Err(Status::permission_denied(
                "The pubkey provided does not match the pubkey that generated the challenge.",
            ));
        }

        // Prepended with the pubkey to invalidate any tx this server could maliciously send.
        let expected_challenge = format!("{}-{}", solana_pubkey, auth_challenge.0.challenge);
        if expected_challenge != inner_req.challenge {
            return Err(Status::invalid_argument(format!(
                "The provided challenge does not match the expected challenge: {expected_challenge}"
            )));
        }

        if inner_req.signed_challenge.len() != solana_signature::SIGNATURE_BYTES {
            return Err(Status::invalid_argument("Signature must be 64 bytes."));
        }
        let signed_challenge = {
            let sig_bytes =
                &<[u8; 64]>::try_from(&inner_req.signed_challenge[..]).map_err(|e| {
                    error!("Invalid signature: {}", e);
                    Status::invalid_argument("Invalid signature.")
                })?;

            Signature::from_bytes(sig_bytes)
        };

        client_pubkey
            .verify(inner_req.challenge.as_bytes(), &signed_challenge)
            .map_err(|e| {
                warn!("Challenge verification failed: {}", e);
                Status::invalid_argument("Failed challenge verification. Did you sign with the supplied pubkey's corresponding private key?")
            })?;

        if !auth_challenges
            .take_matching(&client_ip, &auth_challenge.0.challenge, &solana_pubkey)
            .await
        {
            return Err(Status::permission_denied(
                "Auth challenge has expired or was already used.",
            ));
        }

        let now = Utc::now();
        let access_expiry = now.add(self.access_token_ttl).naive_utc();
        let refresh_expiry = now.add(self.refresh_token_ttl).naive_utc();

        let access_token = {
            let header = Header {
                algorithm: AlgorithmType::Rs256,
                ..Default::default()
            };
            let claims: DeSerClaims = Claims {
                client_ip,
                client_pubkey: solana_pubkey,
                expires_at_utc: access_expiry,
                token_type: TokenType::Access,
            }
            .into();
            Token::new(header, claims)
                .sign_with_key(&self.signing_key)
                .map_err(|e| {
                    error!("Error signing access_token claims: {}", e);
                    Status::internal("Error signing access_token.")
                })
        }?
        .as_str()
        .to_string();

        let refresh_token = {
            let header = Header {
                algorithm: AlgorithmType::Rs256,
                ..Default::default()
            };
            let claims: DeSerClaims = Claims {
                client_ip,
                client_pubkey: solana_pubkey,
                expires_at_utc: refresh_expiry,
                token_type: TokenType::Refresh,
            }
            .into();
            Token::new(header, claims)
                .sign_with_key(&self.signing_key)
                .map_err(|e| {
                    error!("Error signing refresh_token claims: {}", e);
                    Status::internal("Error signing refresh_token.")
                })
        }?
        .as_str()
        .to_string();

        Ok(Response::new(GenerateAuthTokensResponse {
            access_token: Some(PbToken {
                value: access_token,
                expires_at_utc: Some(Timestamp {
                    seconds: access_expiry.and_utc().timestamp(),
                    nanos: 0,
                }),
            }),
            refresh_token: Some(PbToken {
                value: refresh_token,
                expires_at_utc: Some(Timestamp {
                    seconds: refresh_expiry.and_utc().timestamp(),
                    nanos: 0,
                }),
            }),
        }))
    }

    async fn refresh_access_token(
        &self,
        req: Request<RefreshAccessTokenRequest>,
    ) -> Result<Response<RefreshAccessTokenResponse>, Status> {
        Self::check_health(&self.health_state)?;
        let client_ip = Self::client_ip(&req)?;
        let inner_req = req.into_inner();

        let refresh_token: &str = inner_req.refresh_token.as_str();
        let jwt_token: Token<Header, DeSerClaims, jwt::Verified> =
            VerifyWithKey::verify_with_key(refresh_token, self.verifying_key.as_ref()).map_err(
                |e| {
                    warn!("refresh_token failed to verify: {}", e);
                    Status::permission_denied("Invalid refresh_token supplied")
                },
            )?;
        if jwt_token.header().algorithm != AlgorithmType::Rs256 {
            return Err(Status::permission_denied(
                "Unexpected refresh_token signing algorithm.",
            ));
        }

        let refresh_claims = Claims::try_from(jwt_token.claims())?;
        if refresh_claims.token_type != TokenType::Refresh {
            return Err(Status::permission_denied(
                "Invalid token type; refresh_token required.",
            ));
        }
        if refresh_claims.client_ip != client_ip {
            return Err(Status::permission_denied(
                "Client IP does not match refresh_token.",
            ));
        }
        if refresh_claims.is_expired() {
            return Err(Status::permission_denied("Client refresh_token has expired, please generate a new auth challenge to obtain a set of new access tokens."));
        }
        if !self
            .validator_auther
            .is_authorized(&refresh_claims.client_pubkey)
        {
            return Err(Status::permission_denied(
                "The validator pubkey is no longer authorized.",
            ));
        }

        let expires_at_utc = Utc::now().add(self.access_token_ttl).naive_utc();
        let access_claims: DeSerClaims = Claims {
            client_ip: refresh_claims.client_ip,
            client_pubkey: refresh_claims.client_pubkey,
            expires_at_utc,
            token_type: TokenType::Access,
        }
        .into();
        let access_token = {
            let header = Header {
                algorithm: AlgorithmType::Rs256,
                ..Default::default()
            };
            Token::new(header, access_claims)
                .sign_with_key(&self.signing_key)
                .map_err(|e| {
                    error!("Error signing access_token claims: {}", e);
                    Status::internal("Error signing access_token.")
                })
        }?
        .as_str()
        .to_string();

        Ok(Response::new(RefreshAccessTokenResponse {
            access_token: Some(PbToken {
                value: access_token,
                expires_at_utc: Some(Timestamp {
                    seconds: expires_at_utc.and_utc().timestamp(),
                    nanos: 0,
                }),
            }),
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::{
        net::Ipv4Addr,
        pin::Pin,
        sync::atomic::AtomicBool,
        task::{Context, Poll},
    };

    use ed25519_dalek::{Signer, SigningKey};
    use jito_protos::auth::{
        auth_service_client::AuthServiceClient, auth_service_server::AuthServiceServer,
    };
    use openssl::{hash::MessageDigest, pkey::PKey, rsa::Rsa};
    use tokio_stream::Stream;
    use tonic::{service::Interceptor, transport::Server, Code};

    use super::*;
    use crate::auth_interceptor::AuthInterceptor;

    struct TcpListenerStream(tokio::net::TcpListener);
    impl Stream for TcpListenerStream {
        type Item = std::io::Result<tokio::net::TcpStream>;
        fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            match self.0.poll_accept(cx) {
                Poll::Ready(Ok((stream, _))) => Poll::Ready(Some(Ok(stream))),
                Poll::Ready(Err(err)) => Poll::Ready(Some(Err(err))),
                Poll::Pending => Poll::Pending,
            }
        }
    }

    struct ToggleAuther {
        allowed_pubkey: Pubkey,
        enabled: Arc<AtomicBool>,
    }

    impl ValidatorAuther for ToggleAuther {
        fn is_authorized(&self, pubkey: &Pubkey) -> bool {
            self.enabled.load(Ordering::Relaxed) && *pubkey == self.allowed_pubkey
        }
    }

    #[tokio::test]
    async fn test_auth_service_token_isolation_replay_expiry_ip_and_revocation() {
        let rsa = Rsa::generate(2048).unwrap();
        let signing_key = PKeyWithDigest {
            digest: MessageDigest::sha256(),
            key: PKey::from_rsa(rsa.clone()).unwrap(),
        };
        let test_signer = PKeyWithDigest {
            digest: MessageDigest::sha256(),
            key: PKey::from_rsa(rsa.clone()).unwrap(),
        };
        let pub_pem = rsa.public_key_to_pem().unwrap();
        let verifying_key = Arc::new(PKeyWithDigest {
            digest: MessageDigest::sha256(),
            key: PKey::public_key_from_pem(&pub_pem).unwrap(),
        });

        let validator_sk = SigningKey::from_bytes(&[7u8; 32]);
        let validator_pk = Pubkey::from(validator_sk.verifying_key().to_bytes());
        let unauthorized_pk = Pubkey::new_unique();
        let enabled = Arc::new(AtomicBool::new(true));
        let exit = Arc::new(AtomicBool::new(false));
        let health = Arc::new(RwLock::new(HealthState::Healthy));

        let auth_svc = AuthServiceImpl::new(
            ToggleAuther {
                allowed_pubkey: validator_pk,
                enabled: enabled.clone(),
            },
            signing_key,
            verifying_key.clone(),
            StdDuration::from_secs(300),
            StdDuration::from_secs(3600),
            StdDuration::from_secs(60),
            StdDuration::from_secs(60),
            &exit,
            health.clone(),
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let server_task = tokio::spawn(async move {
            Server::builder()
                .add_service(AuthServiceServer::new(auth_svc))
                .serve_with_incoming_shutdown(TcpListenerStream(listener), async {
                    let _ = shutdown_rx.await;
                })
                .await
                .unwrap();
        });

        let mut client = AuthServiceClient::connect(format!("http://{addr}"))
            .await
            .unwrap();

        // 1. Authorized validator gets challenge; unauthorized validator on SAME IP is denied
        //    and cannot read the cached challenge.
        let c1 = client
            .generate_auth_challenge(GenerateAuthChallengeRequest {
                role: Role::Validator as i32,
                pubkey: validator_pk.to_bytes().to_vec(),
            })
            .await
            .unwrap()
            .into_inner()
            .challenge;
        let err = client
            .generate_auth_challenge(GenerateAuthChallengeRequest {
                role: Role::Validator as i32,
                pubkey: unauthorized_pk.to_bytes().to_vec(),
            })
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::PermissionDenied);

        // 2. Redeem challenge once; replay must fail.
        let full_challenge = format!("{validator_pk}-{c1}");
        let sig = validator_sk
            .sign(full_challenge.as_bytes())
            .to_bytes()
            .to_vec();
        let tokens = client
            .generate_auth_tokens(GenerateAuthTokensRequest {
                challenge: full_challenge.clone(),
                client_pubkey: validator_pk.to_bytes().to_vec(),
                signed_challenge: sig.clone(),
            })
            .await
            .unwrap()
            .into_inner();
        let access = tokens.access_token.unwrap().value;
        let refresh = tokens.refresh_token.unwrap().value;

        let replay_err = client
            .generate_auth_tokens(GenerateAuthTokensRequest {
                challenge: full_challenge,
                client_pubkey: validator_pk.to_bytes().to_vec(),
                signed_challenge: sig,
            })
            .await
            .unwrap_err();
        assert_eq!(replay_err.code(), Code::PermissionDenied);

        // 3. Token type isolation: access accepted by interceptor, refresh rejected by interceptor,
        //    and access rejected by refresh_access_token.
        let mut interceptor = AuthInterceptor::new(verifying_key.clone(), AlgorithmType::Rs256);
        let mut ok_req = Request::new(());
        ok_req
            .metadata_mut()
            .insert("authorization", format!("Bearer {access}").parse().unwrap());
        assert_eq!(
            interceptor
                .call(ok_req)
                .unwrap()
                .extensions()
                .get::<Pubkey>(),
            Some(&validator_pk)
        );

        let mut bad_req = Request::new(());
        bad_req.metadata_mut().insert(
            "authorization",
            format!("Bearer {refresh}").parse().unwrap(),
        );
        assert_eq!(
            interceptor.call(bad_req).unwrap_err().code(),
            Code::PermissionDenied
        );

        let access_as_refresh_err = client
            .refresh_access_token(RefreshAccessTokenRequest {
                refresh_token: access.clone(),
            })
            .await
            .unwrap_err();
        assert_eq!(access_as_refresh_err.code(), Code::PermissionDenied);

        // 4. Valid refresh succeeds and yields an access token accepted by AuthInterceptor.
        let refreshed = client
            .refresh_access_token(RefreshAccessTokenRequest {
                refresh_token: refresh.clone(),
            })
            .await
            .unwrap()
            .into_inner()
            .access_token
            .unwrap()
            .value;
        let mut refreshed_req = Request::new(());
        refreshed_req.metadata_mut().insert(
            "authorization",
            format!("Bearer {refreshed}").parse().unwrap(),
        );
        assert!(interceptor.call(refreshed_req).is_ok());

        // 5. Wrong client IP on refresh token is rejected.
        let wrong_ip_refresh = Token::new(
            Header {
                algorithm: AlgorithmType::Rs256,
                ..Default::default()
            },
            DeSerClaims::from(Claims {
                client_ip: IpAddr::V4(Ipv4Addr::new(198, 51, 100, 1)),
                client_pubkey: validator_pk,
                expires_at_utc: (Utc::now() + Duration::seconds(3600)).naive_utc(),
                token_type: TokenType::Refresh,
            }),
        )
        .sign_with_key(&test_signer)
        .unwrap()
        .as_str()
        .to_string();
        let wrong_ip_err = client
            .refresh_access_token(RefreshAccessTokenRequest {
                refresh_token: wrong_ip_refresh,
            })
            .await
            .unwrap_err();
        assert_eq!(wrong_ip_err.code(), Code::PermissionDenied);

        // 6. Revoking validator authorization blocks refresh_access_token immediately.
        enabled.store(false, Ordering::Relaxed);
        let revoked_err = client
            .refresh_access_token(RefreshAccessTokenRequest {
                refresh_token: refresh,
            })
            .await
            .unwrap_err();
        assert_eq!(revoked_err.code(), Code::PermissionDenied);

        exit.store(true, Ordering::Relaxed);
        let _ = shutdown_tx.send(());
        server_task.await.unwrap();

        // 7. Expired challenge cannot be redeemed.
        let exit2 = Arc::new(AtomicBool::new(false));
        let enabled2 = Arc::new(AtomicBool::new(true));
        let auth_svc_short = AuthServiceImpl::new(
            ToggleAuther {
                allowed_pubkey: validator_pk,
                enabled: enabled2,
            },
            PKeyWithDigest {
                digest: MessageDigest::sha256(),
                key: PKey::from_rsa(rsa).unwrap(),
            },
            verifying_key,
            StdDuration::from_secs(300),
            StdDuration::from_secs(3600),
            StdDuration::from_millis(30),
            StdDuration::from_secs(60),
            &exit2,
            health,
        );
        let listener2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr2 = listener2.local_addr().unwrap();
        let (tx2, rx2) = tokio::sync::oneshot::channel::<()>();
        let server2 = tokio::spawn(async move {
            Server::builder()
                .add_service(AuthServiceServer::new(auth_svc_short))
                .serve_with_incoming_shutdown(TcpListenerStream(listener2), async {
                    let _ = rx2.await;
                })
                .await
                .unwrap();
        });
        let mut client2 = AuthServiceClient::connect(format!("http://{addr2}"))
            .await
            .unwrap();
        let c_short = client2
            .generate_auth_challenge(GenerateAuthChallengeRequest {
                role: Role::Validator as i32,
                pubkey: validator_pk.to_bytes().to_vec(),
            })
            .await
            .unwrap()
            .into_inner()
            .challenge;
        tokio::time::sleep(StdDuration::from_millis(80)).await;
        let msg = format!("{validator_pk}-{c_short}");
        let sig_short = validator_sk.sign(msg.as_bytes()).to_bytes().to_vec();
        let expired_err = client2
            .generate_auth_tokens(GenerateAuthTokensRequest {
                challenge: msg,
                client_pubkey: validator_pk.to_bytes().to_vec(),
                signed_challenge: sig_short,
            })
            .await
            .unwrap_err();
        assert_eq!(expired_err.code(), Code::PermissionDenied);

        exit2.store(true, Ordering::Relaxed);
        let _ = tx2.send(());
        server2.await.unwrap();
    }
}
