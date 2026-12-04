//! In-process streams: fan-out, overflow policies, key frames, recorded seeking, wire and stats.
use weirdnet_streaming::wire::{Hello, Msg};
use weirdnet_streaming::*;

fn info() -> StreamInfo {
    StreamInfo::pcm_f32("master", "Master out", 48_000, 2)
}

fn frame(seq: u64, key: bool) -> Frame {
    Frame { key, ..Frame::pcm_f32(seq, seq * 480, 2, &[seq as f32; 960]) }
}

fn drain(l: &mut Listener) -> Vec<StreamEvent> {
    let mut v = Vec::new();
    while let Ok(Some(e)) = l.try_next() {
        v.push(e);
    }
    v
}

fn seqs(evs: &[StreamEvent]) -> Vec<u64> {
    evs.iter().filter_map(|e| if let StreamEvent::Frame(f) = e { Some(f.seq) } else { None }).collect()
}

#[test]
fn pcm_frames_round_trip_and_info_params() {
    let f = Frame::pcm_f32(3, 1440, 2, &[0.5, -0.25, 1.0, 0.0]);
    assert_eq!(f.duration, 2);
    assert_eq!(f.f32_samples(), [0.5, -0.25, 1.0, 0.0]);
    let i = info();
    assert_eq!(i.param("sample_rate"), Some("48000"));
    assert_eq!(i.param("channels"), Some("2"));
    assert_eq!(i.codec.0, PCM_F32LE);
    assert_eq!(i.clock_rate, 48_000);
}

#[test]
fn every_listener_gets_every_frame_in_order() {
    let p = Publisher::new(info());
    let mut a = p.listen(BufferPolicy::default());
    let mut b = p.listen(BufferPolicy::default());
    for s in 0..10 {
        p.send(frame(s, true)).unwrap();
    }
    assert_eq!(seqs(&drain(&mut a)), (0..10).collect::<Vec<_>>());
    assert_eq!(seqs(&drain(&mut b)), (0..10).collect::<Vec<_>>());
}

#[test]
fn a_slow_listener_does_not_stall_the_others() {
    let p = Publisher::new(info());
    let mut fast = p.listen(BufferPolicy { max_frames: 4, overflow: Overflow::DropOldest });
    let mut slow = p.listen(BufferPolicy { max_frames: 4, overflow: Overflow::DropOldest });
    let mut got = Vec::new();
    for s in 0..100 {
        p.send(frame(s, true)).unwrap(); // never blocks
        got.extend(seqs(&drain(&mut fast)));
    }
    assert_eq!(got, (0..100).collect::<Vec<_>>(), "the fast listener got everything");
    let evs = drain(&mut slow);
    assert_eq!(seqs(&evs), [96, 97, 98, 99], "the slow one keeps the newest four");
}

#[test]
fn drop_oldest_keeps_the_newest_and_reports_the_gap() {
    let p = Publisher::new(info());
    let mut slow = p.listen(BufferPolicy { max_frames: 4, overflow: Overflow::DropOldest });
    p.send(frame(0, true)).unwrap();
    assert_eq!(seqs(&drain(&mut slow)), [0]);
    for s in 1..=10 {
        p.send(frame(s, true)).unwrap();
    }
    let evs = drain(&mut slow);
    assert_eq!(evs[0], StreamEvent::Gap { missed: 6 }, "frames 1 to 6 were dropped");
    assert_eq!(seqs(&evs), [7, 8, 9, 10]);
    assert_eq!(p.listeners()[0].dropped, 6);
}

#[test]
fn skip_to_key_waits_for_the_next_key_frame() {
    let p = Publisher::new(info());
    let mut l = p.listen(BufferPolicy { max_frames: 3, overflow: Overflow::SkipToKey });
    p.send(frame(0, true)).unwrap();
    assert_eq!(seqs(&drain(&mut l)), [0]);
    for s in 1..=6 {
        p.send(frame(s, false)).unwrap();
    }
    p.send(frame(7, true)).unwrap();
    p.send(frame(8, false)).unwrap();
    let evs = drain(&mut l);
    // 1,2,3 fill the queue; 4 overflows and is not a key: everything is dropped until key 7
    assert_eq!(evs[0], StreamEvent::Gap { missed: 6 });
    assert_eq!(seqs(&evs), [7, 8]);
}

#[test]
fn disconnect_drops_a_listener_that_falls_behind() {
    let p = Publisher::new(info());
    let mut l = p.listen(BufferPolicy { max_frames: 2, overflow: Overflow::Disconnect });
    let mut ok = p.listen(BufferPolicy::default());
    for s in 0..5 {
        p.send(frame(s, true)).unwrap();
    }
    assert_eq!(l.try_next(), Err(StreamError::Overrun));
    assert!(l.overrun());
    assert_eq!(seqs(&drain(&mut ok)).len(), 5);
}

#[test]
fn a_late_listener_starts_at_the_next_key_frame() {
    let p = Publisher::new(info());
    p.send(frame(0, true)).unwrap();
    let mut l = p.listen(BufferPolicy::default());
    p.send(frame(1, false)).unwrap();
    p.send(frame(2, false)).unwrap();
    p.send(frame(3, true)).unwrap();
    p.send(frame(4, false)).unwrap();
    assert_eq!(seqs(&drain(&mut l)), [3, 4], "no gap is reported before the first frame");
}

#[test]
fn info_changes_and_the_end_reach_listeners_in_order() {
    let p = Publisher::new(info());
    let mut l = p.listen(BufferPolicy::default());
    p.send(frame(0, true)).unwrap();
    let mut i2 = info();
    i2.name = "Renamed".into();
    p.set_info(i2.clone());
    p.send(frame(1, true)).unwrap();
    p.finish();
    assert_eq!(p.send(frame(2, true)), Err(StreamError::Ended));
    let evs = drain(&mut l);
    assert!(matches!(&evs[0], StreamEvent::Frame(f) if f.seq == 0));
    assert_eq!(evs[1], StreamEvent::InfoChanged(i2));
    assert!(matches!(&evs[2], StreamEvent::Frame(f) if f.seq == 1));
    assert_eq!(evs[3], StreamEvent::Ended);
    assert_eq!(l.try_next(), Err(StreamError::Ended));
}

#[test]
fn a_dropped_listener_leaves_the_stream() {
    let p = Publisher::new(info());
    let a = p.listen_as("a", BufferPolicy::default());
    let _b = p.listen_as("b", BufferPolicy::default());
    assert_eq!(p.listeners().len(), 2);
    drop(a);
    p.send(frame(0, true)).unwrap();
    let ls = p.listeners();
    assert_eq!(ls.len(), 1);
    assert_eq!(ls[0].label, "b");
}

#[tokio::test]
async fn next_waits_for_a_frame() {
    let p = Publisher::new(info());
    let mut l = p.listen(BufferPolicy::default());
    let p2 = p.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        p2.send(frame(0, true)).unwrap();
        p2.finish();
    });
    assert!(matches!(l.next().await, Some(StreamEvent::Frame(_))));
    assert_eq!(l.next().await, Some(StreamEvent::Ended));
    assert_eq!(l.next().await, None);
}

#[test]
fn a_recording_replays_and_seeks_to_key_frames() {
    let mut r = Recording::new(info());
    for s in 0..10 {
        r.push(frame(s, s % 4 == 0));
    }
    let mut src = r.finish();
    assert_eq!(src.info().kind, StreamKind::Recorded { duration_ticks: 10 * 480 });
    assert_eq!(src.read().unwrap().seq, 0);
    src.seek(6 * 480 + 10);
    assert_eq!(src.read().unwrap().seq, 4, "the key frame at or before the position");
    src.seek(8 * 480);
    assert_eq!(src.read().unwrap().seq, 8);
    let mut n = 1;
    while src.read().is_some() {
        n += 1;
    }
    assert_eq!(n, 2);
}

#[test]
fn wire_messages_round_trip() {
    let msgs = [
        Msg::Hello(Hello { stream: StreamId::new("s"), options: SubscribeOptions { start: Start::At(9), buffer: BufferPolicy::default() } }),
        Msg::Info(info().with_meta(b"voice".to_vec())),
        Msg::Frame(frame(5, false)),
        Msg::Frame(Frame { meta: Some(vec![1, 2, 3]), ..frame(6, true) }),
        Msg::Frame(Frame { meta: Some(vec![]), payload: vec![], ..frame(7, true) }),
        Msg::Ended,
        Msg::Refused("not a member".into()),
    ];
    for m in msgs {
        let bytes = m.encode();
        let n = u32::from_be_bytes(bytes[0..4].try_into().unwrap()) as usize;
        assert_eq!(n, bytes.len() - 4);
        assert_eq!(Msg::decode(&bytes[4..]).unwrap(), m);
    }
    let mut short_meta = [3u8; 22];
    short_meta[21] = 2;
    for bad in [&[][..], &[9][..], &[3, 0, 0][..], &short_meta[..]] {
        assert!(Msg::decode(bad).is_err(), "{bad:?}");
    }
}

#[test]
fn stats_count_loss_delay_and_jitter() {
    let mut s = Stats::default();
    // 10 ms frames at 1 kHz ticks; arrivals 50 ms after pts, one late by 20 ms, then a gap
    assert_eq!(s.observe(0, 0, 4, 1000, 50.0), 0);
    assert_eq!(s.observe(1, 10, 4, 1000, 60.0), 0);
    assert_eq!(s.observe(2, 20, 4, 1000, 90.0), 0);
    assert_eq!(s.observe(5, 50, 4, 1000, 100.0), 2);
    assert_eq!((s.frames, s.gaps, s.missed, s.bytes, s.last_seq), (4, 1, 2, 16, Some(5)));
    assert_eq!(s.max_delay_ms, 20.0);
    assert!((s.mean_delay_ms - 5.0).abs() < 1e-9);
    assert!(s.jitter_ms > 0.0 && s.jitter_ms < 20.0);
}
