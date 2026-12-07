use std::{net::IpAddr, str::FromStr, sync::Arc};

use chrono::{DateTime, NaiveDateTime, Utc};
use jwt::{AlgorithmType, Header, PKeyWithDigest, Token, Verified, VerifyWithKey};
use log::*;
use openssl::pkey::Public;
use serde::{Deserialize, Serialize};
use solana_pubkey::Pubkey;
use tonic::{metadata::MetadataMap, service::Interceptor, Request, Status};

#[derive(Copy, Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TokenType {
    Access,
    Refresh,
}

#[derive(Copy, Clone)]
pub struct Claims {
    pub client_ip: IpAddr,
    pub client_pubkey: Pubkey,
    pub expires_at_utc: NaiveDateTime,
    pub token_type: TokenType,
}

impl Claims {
    pub fn is_expired(&self) -> bool {
        self.expires_at_utc.le(&Utc::now().naive_utc())
    }
}

impl TryFrom<&DeSerClaims> for Claims {
    type Error = Status;

    fn try_from(de_ser_claims: &DeSerClaims) -> Result<Self, Self::Error> {
        let client_ip = IpAddr::from_str(&de_ser_claims.client_ip)
            .map_err(|_| Status::permission_denied("Invalid client_ip claim."))?;
        let client_pubkey = Pubkey::from_str(&de_ser_claims.client_pubkey)
            .map_err(|_| Status::permission_denied("Invalid client_pubkey claim."))?;
        let expires_at_utc = DateTime::from_timestamp(de_ser_claims.expires_at_unix_ts, 0)
            .ok_or_else(|| Status::permission_denied("Invalid expires_at_unix_ts claim."))?
            .naive_utc();
        Ok(Self {
            client_ip,
            client_pubkey,
            expires_at_utc,
            token_type: de_ser_claims.token_type,
        })
    }
}

#[derive(Deserialize, Serialize)]
pub struct DeSerClaims {
    pub client_ip: String,
    pub client_pubkey: String,
    pub expires_at_unix_ts: i64,
    pub token_type: TokenType,
}

impl From<Claims> for DeSerClaims {
    fn from(claims: Claims) -> Self {
        Self {
            client_ip: claims.client_ip.to_string(),
            client_pubkey: claims.client_pubkey.to_string(),
            expires_at_unix_ts: claims.expires_at_utc.and_utc().timestamp(),
            token_type: claims.token_type,
        }
    }
}

#[derive(Clone)]
pub struct AuthInterceptor {
    verifying_key: Arc<PKeyWithDigest<Public>>,
    expected_signing_algo: AlgorithmType,
}

impl AuthInterceptor {
    pub fn new(
        verifying_key: Arc<PKeyWithDigest<Public>>,
        expected_signing_algo: AlgorithmType,
    ) -> Self {
        Self {
            verifying_key,
            expected_signing_algo,
        }
    }

    fn jwt_from_header(
        &self,
        meta: &MetadataMap,
    ) -> Result<Token<Header, DeSerClaims, Verified>, Status> {
        if let Some(auth_header) = meta.get(AUTHORIZATION_HEADER) {
            let auth_header = auth_header.to_str().map_err(|e| {
                warn!("error parsing authorization header {}", e);
                Status::invalid_argument("Failed to parse authorization header.")
            })?;

            let Some(token_str) = auth_header.strip_prefix(BEARER) else {
                return Err(Status::permission_denied(
                    "Invalid authorization header format. Must conform to `Authorization: Bearer ${token}`.",
                ));
            };
            if token_str.is_empty() {
                return Err(Status::permission_denied("Missing jwt token."));
            }

            let jwt_token: Token<Header, DeSerClaims, Verified> =
                VerifyWithKey::verify_with_key(token_str, self.verifying_key.as_ref()).map_err(
                    |e| {
                        warn!("error verifying token: {}", e);
                        Status::permission_denied("Token failed verification.")
                    },
                )?;

            if jwt_token.header().algorithm != self.expected_signing_algo {
                return Err(Status::permission_denied(
                    "Unexpected token signing algorithm.",
                ));
            }

            Ok(jwt_token)
        } else {
            Err(Status::permission_denied(
                "The authorization header is missing.",
            ))
        }
    }
}

const AUTHORIZATION_HEADER: &str = "authorization";
const BEARER: &str = "Bearer ";

impl Interceptor for AuthInterceptor {
    fn call(&mut self, mut req: Request<()>) -> Result<Request<()>, Status> {
        let jwt_token = self.jwt_from_header(req.metadata())?;
        let claims = Claims::try_from(jwt_token.claims())?;
        if claims.token_type != TokenType::Access {
            return Err(Status::permission_denied("Invalid token type."));
        }
        if claims.is_expired() {
            return Err(Status::permission_denied("Token has expired."));
        }
        req.extensions_mut().insert(claims.client_pubkey);

        Ok(req)
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use jwt::SignWithKey;
    use openssl::{hash::MessageDigest, pkey::PKey, rsa::Rsa};
    use tonic::Code;

    use super::*;

    fn req_with_bearer(token: &str) -> Request<()> {
        let mut req = Request::new(());
        req.metadata_mut().insert(
            AUTHORIZATION_HEADER,
            format!("{BEARER}{token}").parse().unwrap(),
        );
        req
    }

    #[test]
    fn test_auth_interceptor_valid_expired_tampered_and_malformed_claims() {
        let rsa = Rsa::generate(2048).unwrap();
        let priv_key = PKeyWithDigest {
            digest: MessageDigest::sha256(),
            key: PKey::from_rsa(rsa.clone()).unwrap(),
        };
        let pub_pem = rsa.public_key_to_pem().unwrap();
        let pub_key = Arc::new(PKeyWithDigest {
            digest: MessageDigest::sha256(),
            key: PKey::public_key_from_pem(&pub_pem).unwrap(),
        });
        let mut interceptor = AuthInterceptor::new(pub_key, AlgorithmType::Rs256);
        let validator = Pubkey::new_unique();

        // Valid non-expired access token passes and populates validator Pubkey extension.
        let valid_claims = DeSerClaims::from(Claims {
            client_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
            client_pubkey: validator,
            expires_at_utc: (Utc::now() + chrono::Duration::seconds(300)).naive_utc(),
            token_type: TokenType::Access,
        });
        let valid_jwt = valid_claims.sign_with_key(&priv_key).unwrap();
        let ok_req = interceptor.call(req_with_bearer(&valid_jwt)).unwrap();
        assert_eq!(ok_req.extensions().get::<Pubkey>(), Some(&validator));

        // Refresh token must NOT be accepted as a Bearer access token.
        let refresh_claims = DeSerClaims::from(Claims {
            client_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
            client_pubkey: validator,
            expires_at_utc: (Utc::now() + chrono::Duration::seconds(3600)).naive_utc(),
            token_type: TokenType::Refresh,
        });
        let refresh_jwt = refresh_claims.sign_with_key(&priv_key).unwrap();
        assert_eq!(
            interceptor
                .call(req_with_bearer(&refresh_jwt))
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );

        // Expired access token is rejected with PermissionDenied.
        let expired_claims = DeSerClaims::from(Claims {
            client_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
            client_pubkey: validator,
            expires_at_utc: (Utc::now() - chrono::Duration::seconds(10)).naive_utc(),
            token_type: TokenType::Access,
        });
        let expired_jwt = expired_claims.sign_with_key(&priv_key).unwrap();
        let err = interceptor.call(req_with_bearer(&expired_jwt)).unwrap_err();
        assert_eq!(err.code(), Code::PermissionDenied);

        // Tampered token is rejected without panicking.
        let tampered = format!("{valid_jwt}x");
        assert_eq!(
            interceptor
                .call(req_with_bearer(&tampered))
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );

        // Malformed claims are rejected via TryFrom without panicking.
        let bad_claims = DeSerClaims {
            client_ip: "not-an-ip".to_string(),
            client_pubkey: "not-a-pubkey".to_string(),
            expires_at_unix_ts: i64::MAX,
            token_type: TokenType::Access,
        };
        let bad_jwt = bad_claims.sign_with_key(&priv_key).unwrap();
        assert_eq!(
            interceptor
                .call(req_with_bearer(&bad_jwt))
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
    }
}
