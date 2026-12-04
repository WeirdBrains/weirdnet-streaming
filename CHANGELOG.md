# Changelog

## [Unreleased]

## [0.1.0] - 2026-12-04

- First release, the one home for SongNotes streaming. It takes over `weirdnet-audio-stream` 0.3.1 whole (publisher, hub, recorded sources, `net`, `clock`, and `remote` under feature `route`; `weirdnet-audio-stream` 0.4.0 re-exports this crate).

- `transport`: the follow-transport protocol (`Transport` messages `Prepare`, `Ready`, `Start`, `Stop`, `Locate`, `Tempo`, `Beacon`), `SessionClock`, and `Follower`, which turns them into engine `Action`s on the right audio block and corrects drift without jumping over a hit.

- `stage`: stage stream and frame metadata (`StageStreamMeta`, `LoopMarker`) and `Grid` to place a collaborator's frames on your loop at any sample rate; `take_stream` makes a dry take a recorded stream.

- `align`: `Source` and `Mode` (recorded, live in whole bars, immediate) and `bars_for`.

- `bus`, `listen`, `along`, `clocked`: the audio-thread tap and mix, listen-along, record-along, and a manual sink on its own clock.

- `remote::PeerTable`: a shared `Peers` table apps fill as they learn where nodes are.
