# Handoff

Running log for [weirdnet-streaming](https://github.com/WeirdBrains/weirdnet-streaming), newest first. Shared rules: the collective `AGENTS.md` and this repo's [AGENTS.md](AGENTS.md).

## 2026-12-14 - v0.2.0 released

- What changed: released v0.2.0 with the release tool from [967c1f4](https://github.com/WeirdBrains/weirdnet-streaming/commit/967c1f47ddccd2f61d8ca487d415e7e8f2671a83): release commit [547355e](https://github.com/WeirdBrains/weirdnet-streaming/commit/547355ee8fb2ad7580fb02fb98269df3c65e741a), tag [v0.2.0](https://github.com/WeirdBrains/weirdnet-streaming/releases/tag/v0.2.0), on [crates.io](https://crates.io/crates/weirdnet-streaming/0.2.0) and [docs.rs](https://docs.rs/weirdnet-streaming/0.2.0).
- Checks run: the release tool checks before the commit; CI on the release commit passed (CI run 49357362204).
- Not tested: live networks and devices.
- What's left and next: nothing for this release; the Weirdnet site lists v0.2.0.

## 2026-12-14 - weirdnet-net 0.9 (release 0.2.0)

- What changed: weirdnet-net requirement 0.8.2 → 0.9.0; no code changes were needed. Commit: the one that adds this entry.
- Checks run: `cargo fmt --check`, `cargo clippy --locked --all-targets --all-features -- -D warnings`, `cargo test --locked --all-features` and `cargo test --locked`, against the published weirdnet-net 0.9.0.
- Not tested: live networks and devices.
- What's left and next: release v0.2.0 with the release tool from this commit once CI is green, then update the version on the Weirdnet site.

## 2026-12-04 - Released 0.1.0

Tag v0.1.0, published on crates.io after green CI on 005587d and c0706ee (ubuntu, macos, windows). The prep commit 85e3ea6 failed once on macOS: the real-time alignment test measured a 140 ms delay against 80 ms on a loaded runner, so its non-strict bound is now 80 ms. weirdnet-audio-stream 0.3.2 re-exports it, weirdnet-audio-record 0.3.0 uses it, and the four SongNotes apps are next.

## 2026-12-04 - Created from weirdnet-audio-stream and the SongNotes apps

**What changed:** one crate for SongNotes streaming. It starts from `weirdnet-audio-stream` 0.3.1 (modules, tests, example and release tooling unchanged apart from the name) and takes in what the apps had built on top of it: the follow-transport protocol (drummachine-live `follow`, now `transport`), the stage metadata and loop grid, the aligner, the audio-thread bus, listen-along and record-along, the manual-clock sink, and the `PeerTable` the controller and the monitor each had a copy of. `weirdnet-audio-stream` 0.4.0 is a deprecation shim that re-exports this crate.

**Decisions:** a shim rather than a plain re-export or a yank, so every existing dependent keeps building and sees the same types as the new crate; the moved modules keep their app-side names so the apps change only their imports. App-specific glue (the drum machine's engine hookup, the controller's and monitor's service names) stays in the apps.

**Checks:** fmt, clippy `-D warnings` with all features, `cargo test --all-features` (the audio-stream tests, the transport simulator tests, and new integration tests for transport, stage and the peer table), `cargo doc` with warnings denied, `cargo run --example transport`.
