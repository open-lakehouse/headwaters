# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.0.13](https://github.com/open-lakehouse/headwaters/compare/headwaters-v0.0.12...headwaters-v0.0.13) - 2026-12-05

### Added

- authenticate callers with olai-auth (#96)

## [0.0.12](https://github.com/open-lakehouse/headwaters/compare/headwaters-v0.0.11...headwaters-v0.0.12) - 2026-11-10

### Build

- peer on @open-lakehouse/host 0.0.2 (#94)

## [0.0.11](https://github.com/open-lakehouse/headwaters/compare/headwaters-v0.0.10...headwaters-v0.0.11) - 2026-11-08

### Added

- [**breaking**] fall back to the host's headwaters binding (#90)
- [**breaking**] adopt the @open-lakehouse/host contract (#89)
- configurable UI base path (static prefix) (#45)
- lineage UI — reusable ConnectRPC components, scaffold app, Storybook (#11)
- hydrofoil-aligned theme tokens + dark mode toggle (#13)
- rich demo lineage seed, Dockerized dev env, Marquez UI, graph fixes (#12)

### Changed

- rename lineage-service component to headwaters (#19)

## [0.0.10](https://github.com/open-lakehouse/headwaters/compare/headwaters-v0.0.9...headwaters-v0.0.10) - 2026-11-01

### Chore

- *(server)* [**breaking**] upgrade axum 0.7 → 0.8 (#81)

## [0.0.9](https://github.com/open-lakehouse/headwaters/compare/headwaters-v0.0.8...headwaters-v0.0.9) - 2026-10-30

### Added

- drive projection from waitUntil settles and a cron trigger (#74)
- *(server)* add on-demand projection mode and trigger route (#73)
- deploy headwaters as a Neon Function via a napi-rs addon (#66)
- configurable UI base path (static prefix) (#45)
- *(service)* serve the bundled web UI as static assets (#17)
- hydrofoil-aligned theme tokens + dark mode toggle (#13)
- rich demo lineage seed, Dockerized dev env, Marquez UI, graph fixes (#12)
- lineage UI — reusable ConnectRPC components, scaffold app, Storybook (#11)

### Changed

- rename lineage-service component to headwaters (#19)

### Fixed

- *(server)* project only below the visibility watermark (#72)
- *(server)* lock the projection cursor so concurrent projectors don't re-fold (#67)

## [0.0.8](https://github.com/open-lakehouse/headwaters/compare/headwaters-v0.0.7...headwaters-v0.0.8) - 2026-07-03

### Fixed

- *(server)* keep /health and /version at root under a base path (#57)

## [0.0.7](https://github.com/open-lakehouse/headwaters/compare/headwaters-v0.0.6...headwaters-v0.0.7) - 2026-06-30

### Added

- *(server)* add `migrate` command; serve checks schema instead of migrating (#55)

## [0.0.6](https://github.com/open-lakehouse/headwaters/compare/headwaters-v0.0.5...headwaters-v0.0.6) - 2026-06-29

### Added

- make web UI serving configurable (--no-ui / ui.serve) (#53)
- CLI with serve + self-healthcheck for distroless Compose healthchecks (#51)

## [0.0.5](https://github.com/open-lakehouse/headwaters/compare/headwaters-v0.0.4...headwaters-v0.0.5) - 2026-06-29

### Added

- configurable UI base path (static prefix) (#45)

### Fixed

- *(writer)* retain events on sink failure instead of dropping them (#49)
- *(projection)* upsert dataset meta so a DROP isn't lost before the row exists (#50)
- correctness fixes from full crate review (#48)

## [0.0.3](https://github.com/open-lakehouse/headwaters/compare/headwaters-v0.0.2...headwaters-v0.0.3) - 2026-06-28

### Added

- Rust read-API client + shared headwaters-proto crate (#37)

### Changed

- refine read API for client generation (enums, Search filters, docs) (#35)

## [0.0.2](https://github.com/open-lakehouse/headwaters/compare/headwaters-v0.0.1...headwaters-v0.0.2) - 2026-06-27

### Added

- log which signal triggered graceful shutdown (#32)

## [0.0.1](https://github.com/open-lakehouse/headwaters/releases/tag/headwaters-v0.0.1) - 2026-06-27

### Changed

- rename lineage-service component to headwaters (#19)

### Fixed

- release headwaters (incl. its bundled UI) so the Docker image ships (#30)
