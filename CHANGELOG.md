# CHANGELOG

## Emoji Cheatsheet
- :pencil2: doc updates
- :bug: when fixing a bug
- :rocket: when making general improvements
- :white_check_mark: when adding tests
- :arrow_up: when upgrading dependencies
- :tada: when adding new features

## Version History

### Pending Release

### v2.17.0 - 2026-11-17

- :bug: The configured `URL` was requested with the global `fetch`, so a Layer could be pointed at an internal address - requests now go through `@tak-ps/node-safeurl`, which refuses internal addresses and checks every redirect
- :arrow_up: Update `@tak-ps/node-safeurl` to v1.11.0 - guards the connect address against DNS rebinding and drops credential headers on a cross-origin redirect
- :rocket: Pass the tag name to the release workflow through the environment & add a `.dockerignore`

### v2.16.0

- :arrow_up: Update Core Dependencies

### v2.15.0 - 2026-11-17

- :arrow_up: Update `@tak-ps/etl` to 11.x - Output schemas are published as named schemas, as required by CloudTAK v14
- :arrow_up: Migrate to TS7 for blazing build times
- :arrow_up: Migrate off ESLint onto OXLint for blazing lint times
- :bug: Fix numerous small bugs in the codebase surfaced by OXLint

### v2.14.0

- :arrow_up: Update Core Dependencies

### v2.13.0

- :arrow_up: Update Core Dependencies

### v2.12.0

- :rocket: Add Capabilities document
- :arrow_up: Update GH Actions

### v2.11.0

- :arrow_up: Update Core Dependencies

### v2.10.0

- :arrow_up: Update Core Dependencies

### v2.9.0

- :arrow_up: Update Core Dependencies

### v2.8.0

- :arrow_up: Update Core Dependencies

### v2.7.0

- :arrow_up: Update Core Dependencies

### v2.6.0

- :arrow_up: Update Core Dependencies

### v2.5.0

- :arrow_up: Update Core Deps

### v2.4.0

- :arrow_up: Update Core Deps

### v2.3.0

- :arrow_up: Update Core Deps

### v2.2.0

- :tada: Handle MultiGeometries

### v2.1.0

- :tada: Add Invalid Geometry Filtering

### v2.0.0

- :tada: Update to `CloudTAK@v6`

### v1.4.0

- :tada: Add Capabilities API

### v1.3.0

- :rocket: Add ability to remove ID

### v1.2.0

- :rocket: Add Fallback ID

### v1.1.0

- :rocket: Make Query Params and Headers Optional

### v1.0.1

- :bug: Fix Build error

### v1.0.0

- :tada: Initial Commit
