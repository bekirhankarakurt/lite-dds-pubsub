# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Fragmentation and reassembly of samples larger than one datagram. `Config::fragment_size` (default 1300)
  is the payload budget per fragment; `Config::max_sample_size` (default 4 MiB) is the publish limit.
  Samples that fit in one datagram are still sent as `DATA`. New packet types `DATA_FRAG` and `FRAG_NACK`
  keep protocol version 1; older peers drop unknown types. Reliable readers request only missing fragments.
- `WriterStats::fragments_sent`, `WriterStats::fragments_retransmitted`, `ReaderStats::reassembled` and
  `ReaderStats::dropped`.
- `Transport::send_to()` and `Transport::last_source()`, with defaults that keep custom transports on multicast.
- `WriterStats::unicast_repairs`.
- `Durability::TransientLocal` for reliable readers: a late joiner receives the samples the writer still holds in its
  history, in order, before live ones. The reader requests them with ordinary NACKs, so the wire format is unchanged
  and writers need no upgrade. `logger_subscriber --durable` uses it.
- End-to-end test of late-joiner history with the example programs over loopback UDP.

### Changed
- The UDP transport raises socket send and receive buffers so a burst of fragments is less likely to be dropped.
- Repairs go by unicast to the participant that sent the NACK, and fall back to multicast when it has no
  verified unicast address or asks for the same sample again. The wire format is unchanged.
- The UDP transport sends from a socket with its own port instead of the group port.

### Fixed
- A reliable reader no longer discards samples it had already received when an earlier gap becomes unrecoverable.
- Heartbeats with an empty or inverted sequence range are ignored.
- `logger_subscriber --count N` stops at exactly N samples when several arrive at once, as in a history or capture
  replay. It printed and logged the whole batch before.
- `logger_subscriber` flushes its output as samples arrive, so a pipe or log file is no longer delayed by buffering.

## [1.0.0] - 2026-11-04

### Added
- Participant discovery over UDP multicast with periodic announce, lease expiry and graceful BYE.
- Typed topics through the `Serializer<T>` trait, with built-ins for arithmetic types, strings and vectors.
- Best-effort and reliable QoS: NACK-based retransmit, in-order delivery, heartbeats, history depth.
- Reader deadline and peer liveliness events, plus per-endpoint statistics.
- Local loopback shortcut that bypasses the network for endpoints in the same participant.
- In-memory bus, manual clock, and record/replay transports for deterministic simulation.
- `sensor_publisher`, `logger_subscriber`, `dds_spy`, `lossy_link_demo`, `hello_pubsub` and `ldds_bench`.
- Unit tests under CTest, and CI with GCC, Clang, ASan/UBSan, clang-tidy, cppcheck, CodeQL and coverage.

[Unreleased]: https://github.com/bekirhankarakurt/lite-dds-pubsub/compare/v1.0.0...HEAD
[1.0.0]: https://github.com/bekirhankarakurt/lite-dds-pubsub/releases/tag/v1.0.0
