//! Caller authentication for the ingest and read APIs (ADR 0018).
//!
//! [`CallerAuth`] is what [`http::router`](crate::http::router) puts in front of
//! the API routes. In [`AuthMode::Anonymous`] (the default) it does nothing. In
//! [`AuthMode::OlaiAuth`] every API request needs `Authorization: Bearer` with
//! a JWT from the configured issuer (Neon Auth) or an `olk_` API key, checked by
//! [`olai_auth`] the way mangrove's Unity Catalog server checks them. Requests
//! that fail get olai-auth's answer: 401 with a `WWW-Authenticate: Bearer`
//! challenge, 403 for a banned user, 503 when the identity database is down.
//!
//! This is authentication only: an authenticated caller may ingest and read
//! everything. The verified [`olai_auth::Principal`] is in the request
//! extensions for a later authorization step.

use axum::Router;

use crate::config::{AuthConfig, AuthMode, ConfigError, PostgresConfig};

/// Authenticates callers of the API routes, or lets every caller through.
/// Cheap to clone.
#[derive(Clone, Default)]
pub struct CallerAuth {
    #[cfg(feature = "olai-auth")]
    olai: Option<olai::OlaiAuth>,
}

impl CallerAuth {
    /// Lets every caller through ([`AuthMode::Anonymous`]).
    pub fn anonymous() -> Self {
        Self::default()
    }

    /// The authentication `auth` configures. `postgres` supplies the identity
    /// database when `auth.olai.database_url` is unset.
    ///
    /// Opens no connection: the identity pool connects on first use. Fails when a
    /// required setting is missing or the build lacks the `olai-auth` feature.
    pub fn from_config(auth: &AuthConfig, postgres: &PostgresConfig) -> Result<Self, ConfigError> {
        match auth.mode {
            AuthMode::Anonymous => Ok(Self::anonymous()),
            #[cfg(feature = "olai-auth")]
            AuthMode::OlaiAuth => {
                let resolved = auth.olai.resolve(postgres)?;
                Ok(Self {
                    olai: Some(olai::OlaiAuth::connect(&resolved)?),
                })
            }
            #[cfg(not(feature = "olai-auth"))]
            AuthMode::OlaiAuth => {
                let _ = postgres;
                Err(ConfigError::AuthNotCompiled)
            }
        }
    }

    /// Whether requests are authenticated at all.
    pub fn is_enabled(&self) -> bool {
        #[cfg(feature = "olai-auth")]
        return self.olai.is_some();
        #[cfg(not(feature = "olai-auth"))]
        false
    }

    /// `router` with every route added so far behind authentication, plus the
    /// public protected-resource metadata document when configured. Routes
    /// merged afterwards stay public.
    pub fn protect(&self, router: Router) -> Router {
        #[cfg(feature = "olai-auth")]
        if let Some(olai) = &self.olai {
            return olai.protect(router);
        }
        router
    }
}

#[cfg(feature = "olai-auth")]
mod olai {
    use std::time::Duration;

    use axum::Router;
    use olai_auth::{
        ApiKeyStore, Authenticator, BoxError, JwkSet, JwtVerifier, KeySource, PgApiKeyStore,
        PgNeonUserStatus, ProtectedResourceMetadata, UserStatusStore, async_trait, auth_layer,
    };
    use sqlx::postgres::PgPoolOptions;

    use crate::config::{ConfigError, ResolvedOlaiAuth};

    /// Connections the identity pool holds: each request looks up at most one
    /// user or API key, and olai-auth caches the answers.
    const MAX_IDENTITY_CONNECTIONS: u32 = 4;

    /// How long a request waits for an identity connection before it gets a 503.
    const IDENTITY_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(5);

    /// How long a JWKS fetch may take. A fetch happens only for a token with an
    /// unknown `kid`, at most every 30 s (olai-auth's refresh interval).
    const JWKS_TIMEOUT: Duration = Duration::from_secs(10);

    /// Fetches the issuer's JWKS document, like olai-auth's `HttpKeySource`,
    /// but over the reqwest 0.12 + rustls/ring stack headwaters already links
    /// rather than olai-auth's reqwest 0.13 (see `Cargo.toml`).
    #[derive(Debug, Clone)]
    struct JwksUrl {
        client: reqwest::Client,
        url: String,
    }

    impl JwksUrl {
        fn new(url: &str) -> Result<Self, ConfigError> {
            let client = reqwest::Client::builder()
                .timeout(JWKS_TIMEOUT)
                .build()
                .map_err(|e| ConfigError::InvalidAuthSetting {
                    field: "jwks_url",
                    reason: e.to_string(),
                })?;
            Ok(Self {
                client,
                url: url.to_string(),
            })
        }
    }

    #[async_trait]
    impl KeySource for JwksUrl {
        async fn fetch(&self) -> Result<JwkSet, BoxError> {
            let body = self
                .client
                .get(&self.url)
                .header(reqwest::header::ACCEPT, "application/json")
                .send()
                .await?
                .error_for_status()?
                .bytes()
                .await?;
            Ok(JwkSet::from_json(&body)?)
        }
    }

    #[derive(Clone)]
    pub(super) struct OlaiAuth {
        authenticator: Authenticator,
        /// The public metadata document, when `resource` is set.
        metadata: Option<ProtectedResourceMetadata>,
    }

    impl OlaiAuth {
        /// Builds the authenticator over the issuer's JWKS and the identity
        /// database (`neon_auth."user"`, `authz.api_keys`).
        pub(super) fn connect(cfg: &ResolvedOlaiAuth) -> Result<Self, ConfigError> {
            let pool = PgPoolOptions::new()
                .max_connections(MAX_IDENTITY_CONNECTIONS)
                .acquire_timeout(IDENTITY_ACQUIRE_TIMEOUT)
                .connect_lazy(&cfg.database_url)
                .map_err(|e| ConfigError::InvalidAuthSetting {
                    field: "database_url",
                    reason: e.to_string(),
                })?;
            let api_keys = cfg
                .api_keys
                .then(|| PgApiKeyStore::new(pool.clone()).with_schema(&cfg.authz_schema));
            Self::build(
                cfg,
                JwksUrl::new(&cfg.jwks_url)?,
                PgNeonUserStatus::new(pool).with_schema(&cfg.users_schema),
                api_keys,
            )
        }

        /// Builds the authenticator over the given stores: the seam the tests
        /// use to push keys and stub the identity database.
        ///
        /// Tokens of `cfg.issuer` are accepted for any of `cfg.audiences`. With
        /// `accept_session_tokens`, Neon Auth session tokens are too: their `iss`
        /// and `aud` are both the issuer's origin.
        pub(super) fn build<K: KeySource + Clone>(
            cfg: &ResolvedOlaiAuth,
            keys: K,
            user_status: impl UserStatusStore,
            api_keys: Option<impl ApiKeyStore>,
        ) -> Result<Self, ConfigError> {
            let invalid = |field: &'static str, reason: String| ConfigError::InvalidAuthSetting {
                field,
                reason,
            };
            let mut access = JwtVerifier::new(&cfg.issuer, keys.clone());
            for audience in &cfg.audiences {
                access = access.with_audience(audience);
            }

            let mut builder = Authenticator::builder(user_status);
            if cfg.accept_session_tokens {
                let origin = origin(&cfg.issuer).map_err(|e| invalid("issuer", e))?;
                if origin == cfg.issuer {
                    // The issuer is an origin already: one verifier, with the
                    // origin as one more audience.
                    access = access.with_audience(origin);
                } else {
                    builder =
                        builder.issuer(JwtVerifier::new(&origin, keys).with_audience(&origin));
                }
            }
            builder = builder.issuer(access);
            if let Some(store) = api_keys {
                builder = builder.api_keys(store);
            }
            if let Some(url) = &cfg.resource_metadata_url {
                builder = builder.resource_metadata_url(url);
            }
            let authenticator = builder.build().map_err(|e| {
                let field = match e {
                    olai_auth::ConfigError::ResourceMetadataUrl(_) => "resource_metadata_url",
                    _ => "issuer",
                };
                invalid(field, e.to_string())
            })?;
            let metadata = cfg
                .resource
                .as_ref()
                .map(|resource| ProtectedResourceMetadata::new(resource, &cfg.issuer));
            Ok(Self {
                authenticator,
                metadata,
            })
        }

        pub(super) fn protect(&self, router: Router) -> Router {
            let protected = auth_layer(router, self.authenticator.clone());
            match &self.metadata {
                Some(metadata) => protected.merge(metadata.router()),
                None => protected,
            }
        }
    }

    /// The origin (`scheme://host[:port]`) of `url`.
    fn origin(url: &str) -> Result<String, String> {
        let parsed = url::Url::parse(url).map_err(|e| format!("`{url}`: {e}"))?;
        match parsed.origin() {
            origin @ url::Origin::Tuple(..) => Ok(origin.ascii_serialization()),
            url::Origin::Opaque(_) => Err(format!("`{url}` has no origin")),
        }
    }

    #[cfg(test)]
    mod tests {
        use axum::routing::get;

        use super::*;

        /// Serves `router` on an ephemeral loopback port; returns its base URL.
        async fn serve(router: Router) -> String {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
            format!("http://{addr}")
        }

        #[tokio::test]
        async fn fetches_the_jwks_over_http() {
            let base = serve(Router::new().route(
                "/.well-known/jwks.json",
                get(|| async { test_support::jwks() }),
            ))
            .await;
            let keys = JwksUrl::new(&format!("{base}/.well-known/jwks.json"))
                .unwrap()
                .fetch()
                .await
                .expect("fetch");
            let expected = JwkSet::from_json(test_support::jwks().as_bytes()).unwrap();
            assert_eq!(keys.len(), 1);
            assert_eq!(keys.get("k1"), expected.get("k1"));

            // An error status is a fetch error, not an empty key set.
            let missing = JwksUrl::new(&format!("{base}/missing"))
                .unwrap()
                .fetch()
                .await;
            assert!(missing.is_err());
        }
    }

    #[cfg(test)]
    pub(crate) mod test_support {
        //! Pushed keys, hand-signed tokens and stub identity stores, after
        //! olai-auth's own (crate-private) test support.

        use base64::Engine as _;
        use base64::engine::general_purpose::URL_SAFE_NO_PAD;
        use ed25519_dalek::{Signer as _, SigningKey};
        use olai_auth::{
            ApiKeyRecord, ApiKeyStore, BoxError, PushKeySource, UserStatus, UserStatusStore,
            api_key_digest, async_trait,
        };
        use serde_json::{Value, json};

        use super::OlaiAuth;
        use crate::auth::CallerAuth;
        use crate::config::ResolvedOlaiAuth;

        pub const ISSUER: &str = "https://auth.example.com/neondb/auth";
        pub const ORIGIN: &str = "https://auth.example.com";
        pub const AUDIENCE: &str = "https://headwaters.example.com";
        pub const USER: &str = "8c1d0f5e-3b7a-4c55-9f40-2d6f1e9b7a10";
        pub const BANNED: &str = "00000000-0000-0000-0000-00000000dead";
        pub const API_KEY: &str = concat!(
            "olk_0123456789abcdef_",
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
        );

        fn signing_key() -> SigningKey {
            SigningKey::from_bytes(&[7; 32])
        }

        /// A JWKS document holding the test signing key as `k1`.
        pub fn jwks() -> String {
            let jwk = json!({
                "kty": "OKP", "crv": "Ed25519", "alg": "EdDSA", "kid": "k1",
                "x": URL_SAFE_NO_PAD.encode(signing_key().verifying_key().as_bytes()),
            });
            json!({ "keys": [jwk] }).to_string()
        }

        fn keys() -> PushKeySource {
            let keys = PushKeySource::new();
            keys.set_jwks(jwks().as_bytes()).unwrap();
            keys
        }

        pub fn now() -> i64 {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs() as i64
        }

        /// Claims that pass the test verifier: issued a moment ago, valid ten
        /// minutes.
        pub fn claims(iss: &str, aud: &str, sub: &str) -> Value {
            json!({ "iss": iss, "aud": [aud], "sub": sub, "iat": now() - 10, "exp": now() + 600 })
        }

        /// `claims` signed with the pushed key.
        pub fn token(claims: &Value) -> String {
            let header = json!({ "alg": "EdDSA", "kid": "k1", "typ": "at+jwt" });
            let input = format!(
                "{}.{}",
                URL_SAFE_NO_PAD.encode(header.to_string()),
                URL_SAFE_NO_PAD.encode(claims.to_string())
            );
            let signature = signing_key().sign(input.as_bytes());
            format!("{input}.{}", URL_SAFE_NO_PAD.encode(signature.to_bytes()))
        }

        struct Users;

        #[async_trait]
        impl UserStatusStore for Users {
            async fn status(&self, _iss: &str, sub: &str) -> Result<Option<UserStatus>, BoxError> {
                Ok(match sub {
                    USER => Some(UserStatus::from_role(Some("user"), false)),
                    BANNED => Some(UserStatus::from_role(None, true)),
                    _ => None,
                })
            }
        }

        struct Keys;

        #[async_trait]
        impl ApiKeyStore for Keys {
            async fn lookup(&self, id: &str) -> Result<Option<ApiKeyRecord>, BoxError> {
                Ok((id == "0123456789abcdef").then(|| ApiKeyRecord {
                    sha256: api_key_digest(API_KEY),
                    account_id: "sa-1".into(),
                    account_name: "airflow".into(),
                    scopes: vec![],
                }))
            }
        }

        pub fn config(accept_session_tokens: bool) -> ResolvedOlaiAuth {
            ResolvedOlaiAuth {
                issuer: ISSUER.into(),
                jwks_url: "unused".into(),
                audiences: vec![AUDIENCE.into()],
                accept_session_tokens,
                api_keys: true,
                authz_schema: "authz".into(),
                users_schema: "neon_auth".into(),
                database_url: "unused".into(),
                resource: Some(AUDIENCE.into()),
                resource_metadata_url: Some(format!(
                    "{AUDIENCE}/.well-known/oauth-protected-resource"
                )),
            }
        }

        /// olai-auth over pushed keys and the stub stores.
        pub fn caller_auth(accept_session_tokens: bool) -> CallerAuth {
            CallerAuth {
                olai: Some(
                    OlaiAuth::build(&config(accept_session_tokens), keys(), Users, Some(Keys))
                        .expect("authenticator"),
                ),
            }
        }
    }
}

#[cfg(all(test, feature = "olai-auth"))]
pub(crate) use olai::test_support;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn anonymous_by_default() {
        let auth = CallerAuth::from_config(&AuthConfig::default(), &PostgresConfig::default())
            .expect("anonymous needs no settings");
        assert!(!auth.is_enabled());
    }

    #[cfg(not(feature = "olai-auth"))]
    #[test]
    fn olai_auth_needs_the_feature() {
        let auth = AuthConfig {
            mode: AuthMode::OlaiAuth,
            ..AuthConfig::default()
        };
        assert!(matches!(
            CallerAuth::from_config(&auth, &PostgresConfig::default()),
            Err(ConfigError::AuthNotCompiled)
        ));
    }

    #[cfg(feature = "olai-auth")]
    #[tokio::test]
    async fn olai_auth_builds_from_config_without_connecting() {
        let auth = AuthConfig {
            mode: AuthMode::OlaiAuth,
            olai: crate::config::OlaiAuthConfig {
                issuer: Some(test_support::ISSUER.into()),
                jwks_url: Some(format!("{}/.well-known/jwks.json", test_support::ISSUER)),
                audiences: vec![test_support::AUDIENCE.into()],
                ..Default::default()
            },
        };
        let postgres = PostgresConfig {
            url: Some("postgres://localhost:1/lineage".into()),
            ..PostgresConfig::default()
        };
        let caller = CallerAuth::from_config(&auth, &postgres).expect("lazy pool, no connect");
        assert!(caller.is_enabled());
    }
}
