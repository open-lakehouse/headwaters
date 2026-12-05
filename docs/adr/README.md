# Architecture Decision Records

Design decisions for the Headwaters crates, in [MADR-lite](https://adr.github.io/madr/)
format (Title, Status, Context, Decision, Consequences).

These were extracted from [`open-lakehouse`](https://github.com/open-lakehouse)
and renumbered contiguously for this independent repo. Some records build on
decisions that remain in the upstream host service (e.g. per-session credential
isolation, per-query agent-governance context, principal-resolution headers);
those are referenced inline as prose rather than as numbered ADRs here.

| ADR | Decision | Status |
|---|---|---|
| [0001](0001-per-statement-run-id-correlation.md) | Per-statement `run_id` correlation | Accepted |
| [0002](0002-headwaters-unity-catalog-write-path.md) | headwaters Unity Catalog write path & credential vending | Superseded by 0006 |
| [0003](0003-client-forwarded-lineage-metadata.md) | Client-forwarded lineage metadata (gRPC headers) | Accepted |
| [0004](0004-column-level-lineage-positional-resolution.md) | Column-level lineage via positional resolution | Accepted |
| [0005](0005-openlineage-planner-vs-rule.md) | OpenLineage planner vs rule (plan-carried marker) | Accepted |
| [0006](0006-hybrid-cqrs-postgres-storage.md) | Hybrid-CQRS Postgres storage (raw event log + async projection) | Accepted |
| [0007](0007-mutation-ir-projection-pipeline.md) | Facet processing as a backend-agnostic Mutation IR | Accepted |
| [0008](0008-tags-as-discovered-facts.md) | Tags are discovered facts carried as OpenLineage events | Accepted |
| [0009](0009-tag-pii-propagation.md) | Tag / PII propagation as a query-time graph traversal | Accepted |
| [0010](0010-read-api-proto-source-of-truth.md) | Read API modeled in protobuf (`headwaters.read.v1`); REST stays hand-written for now | Accepted |
| [0011](0011-envoy-postgres-lineage-via-proxy-wasm.md) | Envoy → PostgreSQL lineage via a custom `proxy-wasm` filter | Proposed |
| [0012](0012-emission-client-crate-extraction.md) | Engine-agnostic emission client crate (`openlineage-client`) | Accepted |
| [0013](0013-read-api-typed-enums-and-client-prep.md) | Read-API enums, additive `Search` filters, consumer-focused docs | Accepted |
| [0014](0014-agent-facing-cli-question-verbs.md) | Agent-facing CLI as task-shaped question-verbs (not scenario- or endpoint-commands) | Accepted |
| [0015](0015-neon-functions-deployment-via-napi.md) | Deploy to Neon Functions as a Node-API addon (napi-rs) wrapping the in-process router | Accepted |
| [0016](0016-projection-liveness-and-topology-on-neon.md) | Projection below the visibility watermark; on-demand projection settled after ingest + a cron trigger on Neon | Accepted |
| [0017](0017-ui-host-contract-adoption.md) | The lineage UI packages bind through `@open-lakehouse/host` and publish to GitHub Packages | Accepted |
| [0018](0018-caller-authentication-olai-auth.md) | Optional caller authentication with olai-auth (Neon Auth JWTs, `olk_` API keys), behind a cargo feature | Accepted |

See also [`docs/marquez-compatibility.md`](../marquez-compatibility.md) — a
living reference for where the service matches, diverges from, and goes beyond
the Marquez reference implementation.
