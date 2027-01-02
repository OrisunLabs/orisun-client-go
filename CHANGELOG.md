# Changelog

All notable changes to the Orisun Go client will be documented in this file.

## Unreleased

- Added `Query`, which reads pages, the latest match of each criterion, and the
  rows of views, and follows new events.
- Added `DryRunRule`, `PreviewView`, and `PreviewReaction`, and `NeedsRule` on
  events to save. They need Orisun v0.19.0 or later.
- Fixed save conflicts: they are now an `OptimisticConcurrencyException`, as
  documented. Before, `errors.As` never found one.
- **Breaking:** removed `WithCredentials`, `ClientBuilder.WithBasicAuth`,
  `TokenCache`, and `CreateBasicAuthCredentials`. The server no longer
  authenticates requests; use network controls or mutual TLS through
  `WithTransportCredentials`.
- **Breaking:** removed `CreateUser`, `DeleteUser`, `ChangePassword`,
  `SetUserBoundaryPermissions`, `ListUsers`, `ValidateCredentials`, and
  `GetUserCount`, along with their request validators and protobuf messages.
- Added `GetServerInfo` for build, backend, node identity, and capability
  discovery.
- Added `ListIndexes` and `GetIndex` for inspecting managed index definitions
  and readiness.
- Added create, import, list, and get APIs for dynamic consistency boundaries.
- Regenerated protobuf bindings for the event-backed boundary catalog.
- Updated the module and CI/release toolchains to Go 1.26.5.

## v0.2.1 - 2026-06-05

- Rebuilt and validated the module with an updated Go toolchain to pick up
  standard library security fixes.

## v0.2.0 - 2026-06-05

- Prepared the module for public Go package indexing with package documentation
  and release metadata.
