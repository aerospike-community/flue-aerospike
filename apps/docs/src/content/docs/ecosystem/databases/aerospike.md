---
title: Aerospike
description: Persist Flue submissions, conversations, and attachments in Aerospike.
lastReviewedAt: 2026-12-22
---

## Quickstart

Before configuring a Node-target Flue project, make sure it can resolve
`@flue/aerospike` from a Flue distribution or workspace that includes the
adapter. The adapter source is in the
[Aerospike community fork](https://github.com/aerospike-community/flue-aerospike/tree/aerospike/packages/aerospike);
the package is not available from the public npm registry.

Follow the [Aerospike blueprint](https://github.com/aerospike-community/flue-aerospike/blob/aerospike/blueprints/database--aerospike.md)
to configure a source-root `db.ts`. If both your Flue CLI and its blueprint
registry include the Aerospike guide, you can also fetch and print it:

```sh
flue add database aerospike --print
```

The command does not install dependencies or modify project files.
Install the official [`aerospike@8.0.0` Node.js client](https://www.npmjs.com/package/aerospike/v/8.0.0)
in your application if it is not already installed. If you are upgrading an
existing application, check the [8.0.0 breaking changes](https://github.com/aerospike/aerospike-client-nodejs/blob/v8.0.0/incompatible.md#800)
for other uses of the client in your application.

## Server requirements

This adapter publishes conversation appends with Aerospike multi-record
transactions (MRT). Use an Enterprise Edition deployment with MRT support
and a strong-consistency namespace. Community Edition does not provide strong
consistency and is not supported. Migration checks that every node reports
strong consistency for the selected namespace before changing the schema.

For production, use a licensed Enterprise deployment and verify its current
released container reference and namespace configuration directly with
Aerospike. The adapter does not select a server edition or container tag.

## Configure

The app constructs and owns one Aerospike client, then injects both the client
and its SDK module. This keeps connection, TLS, credentials, and policy
decisions in the application's configuration layer:

```ts title="src/db.ts"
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
  namespace must already exist and meet the strong-consistency and MRT
  requirements above.

Use the application's established secret convention instead of committing
credentials. Keep the default `flue_` set prefix unless several independent
Flue databases share the namespace.

## What gets stored

The adapter persists Flue runtime state only:

- accepted direct prompts and dispatched submissions;
- durable attempt, lease, abort, join, and settlement state;
- canonical conversation batches and their bounded UTF-8 chunks;
- immutable attachment manifests and content chunks.

Application business data, model credentials, and external tool side effects
remain application-owned. The adapter uses primary-key reads for exact
lookups, secondary-index queries for status/session/stream access paths, batch
operations for attachment chunks, and an MRT for each stream append. The
12 MiB Flue append bound requires at most 146 transaction writes with the
current chunk size.

## Migrations and lifecycle

Flue calls `migrate()` before connecting the stores. Migration creates
adapter-prefixed indexes idempotently and verifies the persisted format
version. The adapter closes the injected client when Flue shuts down. Use one
client per process; do not construct one per request.

When upgrading an existing Flue deployment, drain the old adapter's admission
writers before starting the new adapter. The new adapter uses per-session
admission watermarks; the old writers do not update them. Existing records
need no backfill.

## Deployment target

This package is for Node.js deployments. Cloudflare deployments use Flue's
built-in Durable Object SQLite persistence and reject a custom `db.ts`.

The adapter does not use Aerospike vector or graph features.
[`aerospike-sdk` v1.1.0](https://github.com/aerospike/aerospike-client-python-sdk/releases/tag/v1.1.0)
is a Python SDK release, not a version of the Node.js client. For separate,
application-managed vector workloads in Python, see the
[Python SDK vector guide](https://github.com/aerospike/aerospike-client-python-sdk/blob/v1.1.0/docs/guide/vectors.md).
Native vectors and Top-K queries require Aerospike Server 8.2.1 or later on every
cluster node. This is not a Flue persistence requirement.
