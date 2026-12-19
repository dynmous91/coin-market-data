//! Customer authentication. The token travels in the `Authorization` header,
//! or in an HttpOnly cookie because browsers' `EventSource` cannot set headers.
//! It is never accepted in the URL.

use anyhow::{Context, Result, ensure};
use axum::http::{HeaderMap, StatusCode, header};
use chrono::{DateTime, Utc};
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use serde::Deserialize;

use super::problem::Problem;
use crate::config::AuthConfig;

pub const SESSION_COOKIE: &str = "market_session";
const MIN_SECRET_BYTES: usize = 32;

pub enum Authenticator {
    Disabled,
    Jwt { key: DecodingKey, validation: Box<Validation> },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Identity {
    /// `None` when authentication is disabled for development.
    pub user: Option<String>,
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Deserialize)]
struct Claims {
    sub: String,
    exp: i64,
}

impl Authenticator {
    pub fn from_config(config: &AuthConfig) -> Result<Self> {
        match config {
            AuthConfig::Disabled => Ok(Self::Disabled),
            AuthConfig::Jwt { secret_env } => {
                let secret = std::env::var(secret_env).with_context(|| format!("{secret_env} is not set"))?;
                Self::jwt(&secret)
            }
        }
    }

    pub fn jwt(secret: &str) -> Result<Self> {
        ensure!(secret.len() >= MIN_SECRET_BYTES, "the JWT secret must be at least {MIN_SECRET_BYTES} bytes");
        let mut validation = Validation::new(Algorithm::HS256);
        validation.set_required_spec_claims(&["exp", "sub"]);
        validation.leeway = 0;
        Ok(Self::Jwt { key: DecodingKey::from_secret(secret.as_bytes()), validation: Box::new(validation) })
    }

    pub fn authenticate(&self, headers: &HeaderMap) -> Result<Identity, Problem> {
        let Self::Jwt { key, validation } = self else {
            return Ok(Identity { user: None, expires_at: None });
        };
        let token = bearer(headers).or_else(|| cookie(headers)).ok_or_else(|| unauthorized("missing credentials"))?;
        let claims = jsonwebtoken::decode::<Claims>(token, key, validation)
            .map_err(|_| unauthorized("invalid or expired credentials"))?
            .claims;
        Ok(Identity { user: Some(claims.sub), expires_at: DateTime::from_timestamp(claims.exp, 0) })
    }
}

fn unauthorized(detail: &str) -> Problem {
    Problem::new(StatusCode::UNAUTHORIZED, detail)
}

fn bearer(headers: &HeaderMap) -> Option<&str> {
    headers.get(header::AUTHORIZATION)?.to_str().ok()?.strip_prefix("Bearer ")
}

fn cookie(headers: &HeaderMap) -> Option<&str> {
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(';'))
        .find_map(|pair| pair.trim().strip_prefix(SESSION_COOKIE)?.strip_prefix('='))
}

#[cfg(test)]
mod tests {
    use axum::http::HeaderValue;
    use jsonwebtoken::{EncodingKey, Header, encode};
    use serde_json::json;

    use super::*;

    const SECRET: &str = "unit-test-secret-unit-test-secret";

    fn token(secret: &str, expires_in: i64) -> String {
        let claims = json!({"sub": "rina", "exp": Utc::now().timestamp() + expires_in});
        encode(&Header::default(), &claims, &EncodingKey::from_secret(secret.as_bytes())).unwrap()
    }

    fn try_with(name: header::HeaderName, value: String) -> Result<Identity, Problem> {
        let headers = HeaderMap::from_iter([(name, HeaderValue::from_str(&value).unwrap())]);
        Authenticator::jwt(SECRET).unwrap().authenticate(&headers)
    }

    #[test]
    fn accepts_bearer_and_cookie() {
        let good = token(SECRET, 60);
        for (name, value) in [
            (header::AUTHORIZATION, format!("Bearer {good}")),
            (header::COOKIE, format!("theme=dark; {SESSION_COOKIE}={good}")),
        ] {
            assert_eq!(try_with(name, value).unwrap().user.as_deref(), Some("rina"));
        }
    }

    #[test]
    fn rejects_expired_forged_and_missing_tokens() {
        for bad in [token(SECRET, -60), token(&"x".repeat(32), 60), "garbage".into()] {
            assert!(try_with(header::AUTHORIZATION, format!("Bearer {bad}")).is_err());
        }
        assert!(Authenticator::jwt(SECRET).unwrap().authenticate(&HeaderMap::new()).is_err());
        assert!(Authenticator::jwt("short").is_err());
    }
}
