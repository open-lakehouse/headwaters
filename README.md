<div align="center">

<img src="docs/assets/headwaters-logo.png" alt="Headwaters" width="120" />

# Headwaters

**Trace data lineage back to its source — OpenLineage for the Rust data ecosystem.**

[![CI](https://github.com/open-lakehouse/headwaters/actions/workflows/ci.yml/badge.svg)](https://github.com/open-lakehouse/headwaters/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/open-lakehouse/headwaters/branch/main/graph/badge.svg)](https://codecov.io/gh/open-lakehouse/headwaters)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache--2.0-blue.svg)](LICENSE)
[![OpenLineage](https://img.shields.io/badge/OpenLineage-compatible-blue.svg)](https://openlineage.io)
[![Open Lakehouse](https://img.shields.io/badge/Open%20Lakehouse-2e2e2e.svg)](https://openlakehouse.io)

</div>

> [!NOTE]
> Headwaters stands on the shoulders of the [Marquez](https://marquezproject.ai)
> project, whose read API and data model inspired this work. Marquez is the
> mature, production-ready OpenLineage metadata service — **if you need a
> production solution today, use [Marquez](https://marquezproject.ai).**
> Headwaters is an experimental, Rust-native take for the open lakehouse stack
> and does not aim to be a drop-in Marquez replacement.

Headwaters is a set of Rust building blocks for [OpenLineage](https://openlineage.io)
on the open lakehouse stack. It ingests OpenLineage events into a queryable
lineage store that serves a read API for visualization, inspired by
[Marquez](https://marquezproject.ai). To emit column-level lineage from
[Apache DataFusion](https://datafusion.apache.org) sessions, use
[datafusion-openlineage](https://github.com/datafusion-contrib/datafusion-openlineage).

## Crates

| Crate | Package | What it does |
|---|---|---|
| [`crates/headwaters`](crates/headwaters) | `headwaters` | An HTTP service that ingests OpenLineage events into an append-only Postgres event log, projects them asynchronously into normalized read tables, and serves a read API for visualization (inspired by [Marquez](https://marquezproject.ai)). |

## Build & test

This is a standard Cargo workspace ([`just`](https://just.systems) wraps the
common recipes):

```sh
just build       # cargo build --workspace --all-features
just test        # cargo nextest run --workspace --all-features
```

The default test suite needs no external services; live-integration tests are
`#[ignore]`d, and the Docker-backed suites are gated behind features (see
[CONTRIBUTING.md](CONTRIBUTING.md)).

## Running the server

The `headwaters` binary takes a subcommand and resolves its Postgres DSN from
`postgres.url` (config file) or the `DATABASE_URL` env var:

```sh
headwaters migrate      # apply pending database migrations, then exit
headwaters serve        # run the service (HTTP + read API) on :8091
headwaters healthcheck  # probe /health; exit 0 if healthy (used by Docker)
```

`serve` does **not** apply migrations: it refuses to start against a schema that
is behind and tells you to run `migrate` first. This keeps schema changes an
explicit, one-shot step (run `migrate` once before/at deploy time) and out of
the startup path, so several instances booting at once don't race to migrate.

A complete, runnable stack — Postgres, a one-shot `migrate` job, then the server
— is in [`examples/compose/docker-compose.yml`](examples/compose/docker-compose.yml)
(`docker compose up`).

### Authenticating callers

Authentication is off by default: every caller may ingest and read. Built with
the `olai-auth` cargo feature (the Docker image is), headwaters can require
`Authorization: Bearer` on the ingest endpoints (`/api/v1/lineage`,
`/api/v1/lineage/batch`), the REST read API and ConnectRPC. A caller presents
either a Neon Auth JWT or an `olk_` service-account API key, checked by
[olai-auth](https://crates.io/crates/olai-auth) the same way mangrove's Unity
Catalog server checks them:

```toml
[auth]
mode = "olai-auth"            # default: "anonymous"

[auth.olai]
issuer = "https://ep-example.neonauth.us-east-2.aws.neon.tech/neondb/auth"   # or NEON_AUTH_BASE_URL
jwks_url = "https://ep-example.neonauth.us-east-2.aws.neon.tech/neondb/auth/.well-known/jwks.json"  # or NEON_AUTH_JWKS_URL
audiences = ["https://lineage.example.com"]   # HEADWATERS__AUTH__OLAI__AUDIENCES=a,b
# accept_session_tokens = false  # also accept Neon Auth session tokens
# api_keys = true                # olk_ keys from authz.api_keys
# database_url = "postgres://…"  # the identity database; defaults to postgres.url
# resource = "https://lineage.example.com"    # serves /.well-known/oauth-protected-resource
```

A JWT must be EdDSA-signed by a key from `jwks_url`, carry `issuer` as `iss` and
one of `audiences` in `aud`, and be unexpired. Its user must exist in
`neon_auth."user"` and not be banned (403 otherwise). API keys must be live in
`authz.api_keys`, the tables olai-auth's `authz` migrations create. A request
that fails gets a 401 with a `WWW-Authenticate: Bearer` challenge. A
misconfigured `[auth]` stops the server at startup.

These routes stay public: `/health`, `/version`, the projection trigger (which
keeps its own `projection_trigger_secret`) and the bundled UI's static files.
The bundled UI doesn't send a token yet, so with auth on, its API calls need a
gateway that adds one. This is authentication only: any authenticated caller can
read and write every namespace. See [ADR 0018](docs/adr/0018-caller-authentication-olai-auth.md).

## Protobuf

Two protobuf packages define the service surface:

- **`proto/lineage/v1`** — the OpenLineage-aligned event/facet model and the
  ingest endpoints (`IngestService`, the spec `POST /lineage` surface).
- **`proto/headwaters/read/v1`** — headwaters' own (non-spec) read API the web UI
  consumes (`ReadService`: namespace/job/dataset browse, the lineage graph,
  search, events, run facets, dataset versions, tags, PII propagation, stats).

The generated Rust types are committed under
`crates/headwaters/src/proto/` (`lineage.v1.rs`, `headwaters.read.v1.rs`) so
the workspace builds without a codegen step. Regenerate with `just proto-gen`
(uses [`buf`](https://buf.build) + the remote `buffa` plugin).

The read API is served by a hand-written Axum server (`src/read/`); the proto is
the canonical shape it (and the future generated clients) agree on. See ADR
[0010](docs/adr/0010-read-api-proto-source-of-truth.md) for why serving is kept
hand-written for now and the Trestle-codegen follow-ups that would let it be
generated.

## Web UI

A TypeScript/React lineage UI lives under [`node/`](node) — an npm-workspaces
monorepo with a generated ConnectRPC client (`@open-lakehouse/lineage-client`), a
reusable component package (`@open-lakehouse/lineage-ui`: graph canvas, browsers,
detail panels, search, stats), and a thin scaffold app + Storybook. The client
is generated from the same `proto/` module as the Rust crate — one proto, two
language clients. See [`node/README.md`](node/README.md).

```bash
just ui-install   # install workspace deps
just ui-dev       # dev server (proxies ConnectRPC to a local headwaters instance)
just ui-sb        # Storybook (mocked, no backend)
```

### Serving under a URL prefix

By default the UI and all API routes are served from the service root (`/`). To
put Headwaters behind a gateway at a sub-path (the "static prefix" pattern), set
a base path at startup — no rebuild needed, one image serves at any prefix:

```bash
# env var (config key is ui.base_path; HEADWATERS__<SECTION>__<KEY>)
HEADWATERS__UI__BASE_PATH=/lineage
```

```toml
# or in the config file
[ui]
base_path = "/lineage"
```

The value is normalized to a single leading slash and no trailing slash
(`lineage`, `/lineage`, and `/lineage/` are equivalent); empty means "serve at
root". With a prefix set, the UI, the REST read API (`/api/v1`), the OpenLineage
ingest endpoints, and the ConnectRPC service all move under it, e.g.
`https://platform.example.com/lineage/`.

The operational endpoints `/health` and `/version` are the exception: they always
stay at the service root, regardless of the base path, so container/orchestrator
liveness probes (and the `healthcheck` subcommand) don't need to know the prefix.

**Gateway contract: forward the full prefixed path; do not strip the prefix.**
Headwaters mounts every route under the prefix and serves an `index.html` that
carries it (via `<base href>` and a `window.__HEADWATERS_BASE_PATH__` global), so
the simplest and most robust setup is to pass the path through unchanged:

```nginx
location /lineage/ {
    proxy_pass http://headwaters:8091;   # no trailing path -> prefix preserved
    proxy_set_header Host $host;
}
```

## Documentation

Design records and decisions live under [`docs/`](docs) — start with the
[docs index](docs/README.md).

## License

Apache-2.0. See [LICENSE](LICENSE).
