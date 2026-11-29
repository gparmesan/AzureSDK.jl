# Release notes

All notable changes to AzureSDK.jl are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[semantic versioning](https://semver.org/).

## [Unreleased]

### Fixed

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
