//! Loop-positioned streams: a take's frames carry exact loop markers, a listener at another sample rate places them by ratio,
//! and the aligner plays the take where the sender put it.
use weirdnet_streaming::align::{Mode, Source, bars_for};
use weirdnet_streaming::stage::{Grid, StageKind, StageStreamMeta, marker_of, take_stream};
use weirdnet_streaming::{FrameSource, StreamKind};

fn meta() -> StageStreamMeta {
    StageStreamMeta {
        app: "example".into(),
        project: "song".into(),
        tempo_bpm: 120.0,
        beats_per_bar: 4,
        loop_bars: 2,
        loop_ticks: 3_840,
        kind: StageKind::Dry,
        lineage: vec!["peer".into()],
        start_tick: None,
    }
}

#[test]
fn a_take_stream_stamps_every_frame_with_its_loop_position() {
    let grid = Grid { loop_frames: 192_000, loop_ticks: 3_840, loop_bars: 2 };
    let samples: Vec<f32> = (0..96_000).map(|i| i as f32).collect();
    let take = take_stream("take-1", &samples, 48_000, 1, grid, meta(), 10_000);
    assert!(matches!(take.info().kind, StreamKind::Recorded { .. }));
    let m: StageStreamMeta = serde_json::from_slice(take.info().meta.as_deref().unwrap()).unwrap();
    assert_eq!(m.start_tick, Some(grid.frame_to_tick(10_000)));
    let frames = take.frames();
    assert_eq!(frames.len(), 200, "10 ms frames");
    let first = marker_of(&frames[0]).unwrap();
    assert_eq!((first.loop_index, first.frame, first.loop_frames), (0, 10_000, 192_000));
    let tenth = marker_of(&frames[10]).unwrap();
    assert_eq!(grid.abs(tenth), 10_000 + 10 * 480);
}

#[test]
fn a_listener_at_another_sample_rate_places_a_marker_by_ratio() {
    let sender = Grid { loop_frames: 96_000, loop_ticks: 1_920, loop_bars: 1 };
    let listener = Grid { loop_frames: 88_200, loop_ticks: 1_920, loop_bars: 1 };
    let m = sender.marker(96_000 + 48_000); // half way through the second pass
    assert_eq!(m.loop_index, 1);
    assert_eq!(listener.abs(m), 88_200 + 44_100);
    assert_eq!(listener.frame_to_tick(listener.tick_to_frame(960)), 960);
}

#[test]
fn a_take_plays_where_the_sender_put_it() {
    let mut s = Source::new(Mode::Recorded, 1);
    let take: Vec<f32> = (1..=100).map(|i| i as f32).collect();
    s.set_take(&take, 30, 100);
    let mut out = vec![0.0; 100];
    s.render(&mut out, Some(0), 100, 25);
    assert_eq!(out[30], 1.0);
    assert_eq!(out[99], 70.0);
}

#[test]
fn live_delay_is_the_smallest_whole_bar_count_that_covers_it() {
    // 48 kHz, 2 s bars: 40 ms delay fits in one bar; 5 s needs four.
    assert_eq!(bars_for(40.0, 5.0, 256, 96_000, 48_000), 1);
    assert_eq!(bars_for(5_000.0, 5.0, 256, 96_000, 48_000), 4);
}
