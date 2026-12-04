//! The follow-transport protocol: messages survive the wire, and a follower on another clock starts on the master's frame.
use weirdnet_streaming::transport::{Action, Follower, Observed, Transport};

fn all() -> Vec<Transport> {
    vec![
        Transport::Prepare { project: "song".into(), bpm: 120.0, master_ns: 1 },
        Transport::Ready { instance: "a".into(), output_latency: 480, sample_rate: 48_000, loop_frames: 96_000 },
        Transport::Start { at_ns: 2_000_000_000, frame: 0, master_ns: 1_000 },
        Transport::Stop { at_ns: 3_000_000_000, master_ns: 2_000 },
        Transport::Locate { at_ns: 2_500_000_000, frame: 48_000, master_ns: 3_000 },
        Transport::Tempo { bpm: 97.5, master_ns: 4_000 },
        Transport::Beacon { master_ns: 5_000, plan: Some((2_000_000_000, 0)) },
        Transport::Beacon { master_ns: 6_000, plan: None },
    ]
}

#[test]
fn every_message_survives_json() {
    for m in all() {
        let bytes = serde_json::to_vec(&m).unwrap();
        assert_eq!(serde_json::from_slice::<Transport>(&bytes).unwrap(), m);
    }
}

fn observed(now_ns: u64, transport_frame: u64, playing: bool) -> Observed {
    Observed {
        now_ns,
        callback_ns: now_ns - 1_000_000,
        output_frame: 0,
        transport_frame,
        playing,
        block_frames: 256,
        sample_rate: 48_000,
        loop_frames: 96_000,
    }
}

#[test]
fn a_follower_on_another_clock_starts_on_the_masters_frame() {
    // This process's clock runs 7 s ahead of the master's.
    let skew = 7_000_000_000u64;
    let mut f = Follower::new(128);
    let master_now = 1_000_000_000u64;
    assert_eq!(f.on_message(&Transport::Start { at_ns: 1_500_000_000, frame: 0, master_ns: master_now }, master_now + skew), None);
    assert!(f.clock().known());
    assert_eq!(f.plan(), Some((1_500_000_000, 0)));

    // Before the start time nothing happens; at it, the follower starts at about frame 0.
    assert_eq!(f.step(&observed(master_now + skew + 100_000_000, 0, false)), None);
    let at = 1_500_000_000 + skew;
    match f.step(&observed(at, 0, false)) {
        Some(Action::Start(frame)) => assert!(frame < 512, "start frame {frame}"),
        other => panic!("expected a start, got {other:?}"),
    }
}

#[test]
fn tempo_acts_at_once_and_stop_ends_the_plan() {
    let mut f = Follower::new(128);
    assert_eq!(f.on_message(&Transport::Tempo { bpm: 90.0, master_ns: 10 }, 10), Some(Action::Tempo(90.0)));
    f.on_message(&Transport::Start { at_ns: 100, frame: 0, master_ns: 10 }, 10);
    f.on_message(&Transport::Stop { at_ns: 200, master_ns: 20 }, 20);
    assert_eq!(f.step(&observed(1_000_000_000, 4_000, true)), Some(Action::Stop));
}
