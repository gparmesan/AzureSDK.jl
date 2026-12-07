# Release notes

All notable changes to AzureSDK.jl are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[semantic versioning](https://semver.org/).

## [Unreleased]

Changes ported from the Azure SDK for Python releases of September to
November 2026 (azure-servicebus 7.15.0, azure-identity 1.26.0–1.27.0,
azure-storage-blob 12.31.0 and 12.32.0b1).

### Added

- Identity: `ManagedIdentityCredential` supports user-assigned identities on
  Azure Arc-enabled servers (by `client_id`, `object_id` or `resource_id`). A
  token is accepted only if the agent's response confirms the requested
  identity, since older agents silently return the system-assigned one.
- Blob Storage: `BlobSasPermissions` has a `list` permission (`l`), and
  `generate_blob_sas(...; is_directory=true)` creates a directory-scoped SAS
  (`sr=d`, with `sdd` set to the directory depth).

### Fixed

- Service Bus: batches are limited by the entity's batch size limit
  (`com.microsoft:max-message-batch-size`, 1 MB on Premium) instead of its
  message size limit, which is up to 100 MB on Premium entities that allow
  large messages, so `send_messages` no longer builds batches the service
  rejects. Single messages can still be as large as the entity allows.
- Service Bus and Event Hubs: a namespace given as a URL, such as
  `https://myns.servicebus.windows.net:443/` (the form Azure reports when a
  namespace is created), is reduced to its host name. The URL's port was used
  as the AMQP port, and a path was rejected. The port of an `sb://`,
  `amqp://` or `amqps://` URL or of a bare `host:port`, and any port of a
  development emulator namespace, is still used as the AMQP port.
- Blob Storage: a SAS for a blob name containing a backslash is now valid. The
  service reads `\` as `/`, and the SAS is signed for that name.
- Identity: `AzureDeveloperCliCredential` reports the message of azd's JSON
  error output (azd 1.23.7 and later, and the older `consoleMessage` format)
  instead of the raw JSON.

- The package now loads on macOS and Windows. `src/storage/blob/blob.jl` and
  `src/storage/blob/Blob.jl` were the same file on their case-insensitive
  filesystems; the former is now `blob_client.jl`, and a test rejects file
  names that clash by case or are invalid on Windows.
- Service Bus: a late reply to a drain request no longer makes
  `receive_messages` exceed `max_wait_time` in `PEEK_LOCK` mode, or lose
  messages in `RECEIVE_AND_DELETE` mode. Closing a `PEEK_LOCK` receiver
  releases messages that were delivered but never received.

### Performance

- AMQP: frames larger than the 64 KiB read buffer are read straight into the
  frame instead of through a new temporary buffer per socket read (a 1 MiB
  frame over TLS allocated about 33 MiB; now 1 MiB). Coalesced writes no
  longer copy the write buffer.
- Blob downloads write each range straight into its place in the result:
  `readall` of a 256 MiB blob allocates about 1.2× its size instead of 2.8×,
  and returns the first response without copying when it holds the whole
  blob. `readinto` keeps `max_concurrency` requests in flight instead of
  waiting for each group of them to finish.
- Service Bus: `try_add_message!` / `add_message!` are O(1) (they re-summed
  the whole batch on every add).
- Blob listings convert to `BlobProperties` about 2.7× faster, and Shared Key
  signing decodes the account key once.
- The precompile workload now exercises Service Bus and Event Hubs over a
  loopback TCP socket and real Blob requests against an in-process server.
  The first Blob upload/download and the first AMQP connection no longer
  compile for seconds. (The workload's messaging part previously failed
  silently because the loopback peer's deliveries had no lock token.)

## [0.1.0]

First version (not registered yet).

- Event Hubs: producer and consumer clients, batches, partitions, checkpoints
  in Blob Storage
- Service Bus: queues, topics and subscriptions, sessions, peek-lock and
  receive-and-delete, settlement, scheduled messages, raw AMQP messages
- Blob Storage: service, container and blob clients
- Microsoft Entra ID authentication: client secret, certificate, client
  assertion, workload identity, managed identity, Azure CLI, Azure Developer
  CLI, chained and default credentials, continuous access evaluation
- Shared access keys and signatures
- AMQP 1.0, AMQP over WebSockets and HTTP transports; automatic reconnection,
  retries and token refresh
