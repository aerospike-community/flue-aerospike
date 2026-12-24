---
{ "kind": "database", "version": 1, "website": "https://aerospike.com" }
---

# Add Aerospike Persistence to Flue

You are an AI coding agent configuring the `@flue/aerospike`
adapter for a Node-target Flue project. The adapter persists accepted
submissions, canonical conversation streams, and immutable attachment payloads.
It does not store application business data.

## Check the target first

`db.ts` is a Node-target concern. Cloudflare deployments use Durable Object
SQLite and reject a custom `db.ts`. If this project targets Cloudflare, stop
and tell the user.

## Inspect the project

Read and follow local instructions (`AGENTS.md` and similar), detect the package
manager, and select the first existing source root: `<root>/.flue/`, then
`<root>/src/`, then `<root>/`. Check for an existing `db.ts` in that root and
confirm with the user before replacing its persistence adapter. Inspect how the
project reads configuration and secrets so the integration follows the same
conventions.

## Check adapter availability and install the client

Before configuring `db.ts`, confirm the project can resolve `@flue/aerospike`
from a Flue distribution or workspace that includes it. The package is not
available from public npm; its source is in the
[Aerospike community fork](https://github.com/aerospike-community/flue-aerospike/tree/aerospike/packages/aerospike).
If the project does not have access to the adapter, stop and tell the user.

Install the official [`aerospike@8.0.0` Node.js client](https://www.npmjs.com/package/aerospike/v/8.0.0)
with the project's package manager if it is not already installed. When
upgrading the client, check the [8.0.0 breaking changes](https://github.com/aerospike/aerospike-client-nodejs/blob/v8.0.0/incompatible.md#800)
for any other application code that uses it. The adapter does not bundle or
create the client: the application owns its cluster configuration, credentials,
client policies, connection lifecycle, and one client per process.

## Configure `db.ts`

Create or update `<source-root>/db.ts` in the selected root, replacing an
existing adapter only with the user's confirmation. Read configuration in
`db.ts`, not inside an adapter wrapper. Connect once, then pass both the client
and its matching SDK module:

```ts title="src/db.ts"
// flue-blueprint: database/aerospike@1
import Aerospike from 'aerospike';
import { aerospike } from '@flue/aerospike';

const client = await Aerospike.connect({
  hosts: process.env.AEROSPIKE_HOSTS,
});

export default aerospike(
  { client, api: Aerospike },
  { namespace: process.env.AEROSPIKE_NAMESPACE ?? 'flue' },
);
```

- Set `AEROSPIKE_HOSTS` to the cluster's seed endpoint, for example
  `127.0.0.1:3000` for local development. The Node.js client accepts multiple
  seed endpoints separated by commas.
- `AEROSPIKE_NAMESPACE` is optional and defaults to `flue`. The selected
  namespace must already exist and meet the strong-consistency and
  multi-record transaction (MRT) requirements below.

Update the project's existing `.env.example` or other environment documentation
where applicable. Follow the project's secret conventions; do not hardcode or
commit credentials.

## Server requirements

Use an Enterprise Edition deployment with MRT support and a strong-consistency
namespace. Community Edition does not provide strong consistency and is not
supported by this adapter. Migration checks that every node reports strong
consistency for the selected namespace before creating indexes or recording
the schema version.

For production, verify the current released Enterprise container reference
with Aerospike before provisioning; this blueprint intentionally does not
guess an Enterprise image tag.

## Migrations and ownership

Flue calls `migrate()` before connecting the stores. Migration creates the
adapter-prefixed secondary indexes idempotently, checks the format version,
and records the schema marker only after index setup. Keep the default `flue_`
set prefix unless multiple independent Flue databases share a namespace.

The app owns the client and passes it in the runner. Flue calls the adapter's
`close()` during shutdown; do not create another Aerospike client per request.
All adapter data remains in the configured namespace and prefixed sets.

For an existing Aerospike-backed Flue deployment, drain old admission writers
before starting the updated adapter. Old writers do not advance the new
per-session admission watermarks. No backfill is needed.

## Verify

1. Confirm the target is Node.js and the namespace is strong-consistency.
2. Typecheck and build the application.
3. Start against a non-production Enterprise namespace and confirm
   `migrate()` creates the indexes.
4. Restart and verify accepted submissions and conversation history remain
   available.

Do not use vector search or Aerospike Graph APIs for this adapter; Flue's
persistence access patterns are key/value and bounded stream operations.

When updating an existing integration with no usable marker, inspect and compare
it against this complete current blueprint. Apply every relevant change while
preserving customizations, then add or update the marker in `db.ts`.

## Upgrade Guide

### Version 1 — 2026-10-21

Initial version.
