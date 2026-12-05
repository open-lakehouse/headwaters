# 0018 — Optional caller authentication with olai-auth

> Status: **Accepted** (2026-12). Builds on
> [0015](0015-neon-functions-deployment-via-napi.md) (Neon Functions) and
> [0016](0016-projection-liveness-and-topology-on-neon.md) (the trigger route).
> For open-lakehouse/trestle#511 (step 2) and
> open-lakehouse/luminescent-lakehouse#289.

## Context

Until now headwaters accepted every caller. Standalone deployments put it
behind their own gateway. luminescent-lakehouse's `headwaters-neon` forwards
every Neon Function request into the `embed` router without checking who sent
it.

trestle v0.0.45's deploy engine (`check_callers` in olai-stack-host,
trestle#525) now refuses any Neon Function whose release manifest doesn't
declare `callers` (`"neon-auth"` or `"token"`), and there is no opt-out. Before
luminescent can declare `callers: "neon-auth"` for headwaters, headwaters has to
authenticate its callers itself.

The other services on the stack already do this with
[olai-auth](https://crates.io/crates/olai-auth). mangrove's Unity Catalog
server has `auth.mode: olai-auth`, and luminescent's `authz` tables hold the
service-account API keys. Callers send `Authorization: Bearer` with one of two
credentials:

- a Neon Auth JWT. This is an OAuth access token for the service's resource
  or, if enabled, a session token. It is EdDSA-signed, and the keys come from
  the branch's JWKS.
- an `olk_` API key of a service account. The key is checked against
  `authz.api_keys`.

Size is a constraint. luminescent ships headwaters as a fat-LTO Neon addon of
about 3.6 MiB, and Neon caps the deploy zip at 10 MiB.

## Decision

1. **olai-auth, configured like mangrove.**
   - `auth.mode` is `anonymous` (the default) or `olai-auth`.
   - `[auth.olai]` holds the settings: `issuer`, `jwks_url`, `audiences`,
     `accept_session_tokens`, `api_keys`, `authz_schema`, `users_schema`,
     `database_url`, `resource` and `resource_metadata_url`. They are
     snake_case like the rest of headwaters' config, so the
     `HEADWATERS__AUTH__OLAI__*` env overlay reaches every one of them.
     `audiences` is read as a comma-separated list.
   - A user's ban status comes from `neon_auth."user"`, never from token claims.
   - We use olai-auth 0.0.6, the version mangrove and breakwater pin, so
     luminescent's lockfile keeps a single olai-auth.
2. **Neon defaults from the environment.** These follow the existing
   `DATABASE_URL` overlay:
   - `issuer` falls back to `NEON_AUTH_BASE_URL`.
   - `jwks_url` falls back to `NEON_AUTH_JWKS_URL`.
   - The identity database falls back to the lineage database.

   On Neon, then, a host sets only the mode and its audience. luminescent's is
   `https://headwaters.luminescent-lakehouse.dev`.
3. **Authentication covers the API, nothing else.**
   - The layer wraps the ingest routes (`POST /api/v1/lineage`, `/batch`), the
     REST read API and the ConnectRPC dispatcher. It is applied before the base
     path is mounted, so it covers those routes under any `ui.base_path`.
   - `/health` and `/version` stay public, because trestle probes `/health`
     after every deploy and orchestrators probe it too.
   - The projection trigger keeps its own `projection_trigger_secret`. On Neon,
     cron deliveries are settled by headwaters-neon's handler, which checks
     Neon's trigger header, and they never reach the router.
   - The bundled UI's static files stay public, because they hold no data.
   - CORS preflight is answered by the outer `CorsLayer`, before
     authentication runs.
   - With `resource` set, `/.well-known/oauth-protected-resource` (RFC 9728)
     is served publicly.
4. **Behind a cargo feature, off by default.**
   - The `olai-auth` feature pulls in olai-auth with only `postgres` (the
     identity stores, on the sqlx that headwaters already links). The JWKS is
     fetched with headwaters' own reqwest 0.12 client rather than olai-auth's
     `http` feature (see Consequences).
   - A build without the feature treats `auth.mode = "olai-auth"` as a
     configuration error, so a server never runs open when it was configured
     to authenticate.
   - The Docker image enables the feature.
   - `embed::Service::start` builds the authentication from `Config`, so an
     embedding host turns it on with the feature and its config. Nothing else
     changes in the embed API.
5. **Authentication only.** Any authenticated principal can ingest and read
   every namespace. olai-auth puts the verified `Principal` into the request
   extensions, so an authorization step can be added later without changing
   this design.

## Consequences

- Existing standalone deployments behave the same: `auth.mode` defaults to
  `anonymous`, and without the feature nothing new is linked.
- Rejected requests get olai-auth's responses:
  - 401 with a `WWW-Authenticate: Bearer` challenge;
  - 403 for a banned user;
  - 503 when the identity database is unreachable.

  The identity pool connects lazily, holds at most 4 connections, and times out
  in 5 s. olai-auth caches user status for 30 s and live API keys for 10 s.
- Addon size (`headwaters-neon` with luminescent's `release-neon` profile:
  fat LTO, one codegen unit, stripped, `aarch64-unknown-linux-gnu`):

  | Build | `.so` | zipped |
  |---|---|---|
  | main | 7.41 MiB | 3.48 MiB |
  | this change, feature off | 7.44 MiB | 3.49 MiB |
  | this change, `olai-auth` on | 9.23 MiB | 4.27 MiB (+0.79) |

  The sizes are for the `.so` alone, with `zip -9`. The first version used
  olai-auth's `http` feature (`HttpKeySource`). It came to 5.17 MiB zipped
  (+1.69), because reqwest 0.13 links aws-lc-rs as a second TLS crypto provider
  next to the ring that sqlx already uses. headwaters now leaves `http` off and
  fetches the JWKS with its own reqwest 0.12 + rustls/ring client, a small
  `KeySource` in `auth.rs`. If the addon ever has to shrink further, a
  `PushKeySource` fed by the JS handler's `fetch` would drop the HTTP client
  entirely.
- The bundled UI sends no token, so with auth on it works only behind a gateway
  that adds one.
- `headwaters-client` sends a token as `Authorization: Bearer`. The token is a
  Neon Auth access token minted for one of the server's audiences, or an `olk_`
  API key. `with_token` / `HEADWATERS_TOKEN` work over plain HTTP. Over TLS,
  which a Neon deployment needs, use the `cloud-auth` feature:
  `HeadwatersClient::new_with_token`, or `from_env` with
  `HEADWATERS_AUTH=token`. Both run on olai-http's
  `CloudClient::new_with_token`.

## Follow-ups

- **Authorization.** Check `Headwaters::Namespace` grants for the principal
  through the `authz` Cedar PDP (olai-auth's `HttpAuthorizer`) on ingest and
  reads.
- **UI token forwarding.** Have the bundled UI send the caller's token, so it
  works with auth on and no gateway.
- **luminescent.**
  - Bump the headwaters pin and enable `features = ["olai-auth"]` for
    headwaters-neon.
  - Set `HEADWATERS__AUTH__MODE=olai-auth` and
    `HEADWATERS__AUTH__OLAI__AUDIENCES=https://headwaters.luminescent-lakehouse.dev`
    in `release.ts`.
  - Declare `callers: "neon-auth"`.

## Sources

- mangrove `crates/server/src/rest/olai_auth.rs` (the authenticator wiring this
  mirrors) and `crates/server/src/config.rs` (`OlaiAuthConfig`).
- olai-auth 0.0.6: `Authenticator`, `JwtVerifier`, `auth_layer`,
  `PgApiKeyStore`, `PgNeonUserStatus`, `ProtectedResourceMetadata`.
- trestle#525 (`check_callers`), trestle#511, luminescent-lakehouse#289, and
  luminescent `docs/auth.md`.
