//! Publish a second of a 440 Hz tone as raw PCM to one fast and one slow listener.
use weirdnet_streaming::*;

fn main() {
    let rate = 48_000u32;
    let p = Publisher::new(StreamInfo::pcm_f32("tone", "440 Hz", rate, 1));
    let mut fast = p.listen(BufferPolicy::default());
    let mut slow = p.listen(BufferPolicy { max_frames: 5, overflow: Overflow::DropOldest });
    let block = 480usize;
    let mut got = 0;
    for seq in 0..(rate as usize / block) as u64 {
        let start = seq as usize * block;
        let samples: Vec<f32> = (start..start + block).map(|n| (n as f32 * 440.0 * std::f32::consts::TAU / rate as f32).sin() * 0.2).collect();
        p.send(Frame::pcm_f32(seq, start as u64, 1, &samples)).expect("send");
        while let Ok(Some(StreamEvent::Frame(_))) = fast.try_next() {
            got += 1;
        }
    }
    p.finish();
    let mut slow_got = 0;
    while let Ok(Some(e)) = slow.try_next() {
        if let StreamEvent::Frame(_) = e {
            slow_got += 1;
        }
    }
    println!("fast listener: {got} frames; slow listener: {slow_got} (it kept the newest)");
    for l in p.listeners() {
        println!("listener {}: delivered {}, dropped {}", l.id, l.delivered, l.dropped);
    }
}
