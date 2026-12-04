# weirdnet-streaming agents

The collective `AGENTS.md` in `WeirdBrains/agent-rules` is mandatory and wins on conflict.
- App-agnostic: no SongNotes (or other app) types or names. The crate never reads codec payloads or app metadata beyond its own stage metadata (`stage`, `listen`), which an app names itself (`StageStreamMeta::app`).
- The publisher never blocks: a slow listener follows its own overflow policy. The audio-thread side (`bus`) never locks or allocates in the render callback.
- This crate replaces `weirdnet-audio-stream` (kept as a deprecation shim that re-exports it). Keep the audio-stream 0.3 API source-compatible; breaking changes are a MINOR bump while pre-1.0.
- Transport messages are plain serde values; the crate never opens a service. The app names the service and carries the messages.
- Public repo: the public-content rules apply (no host names, home paths or IPs; the owner is m3talsmith; clickable links).
- Build outside the source checkout, with `CARGO_TARGET_DIR` on a scratch disk; clean targets afterwards.
