//! Two senders on different paths aligned at one receiver: clicks made at the same moment leave the receiver's inputs together.
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use weirdnet_audio_engine::router::{RouterAudio, RouterTap, router};
use weirdnet_audio_engine::{RenderFn, SinkConfig};
use weirdnet_audio_route::{ConnectOptions, Direction, Executor, Graph, NodeId, PortFormat, PortId, PortInfo};
use weirdnet_net::{DiscoveryMode, Handler, Keypair, Multiaddr, Node, NodeConfig, PeerId, WEIRDNET};
use weirdnet_streaming::clock::{ClockFn, monotonic};
use weirdnet_streaming::net::AllowAll;
use weirdnet_streaming::remote::{LinkReport, Peers, RemoteExecutor, RemoteOptions};

/// Tight timing bounds hold on Linux; shared macOS and Windows CI runners have coarse, loaded timers, so there only the
/// behaviour is checked, with wide bounds. `WEIRDNET_TIMING_TESTS=1` asks for the tight bounds anywhere.
fn strict() -> bool {
    cfg!(target_os = "linux") || std::env::var_os("WEIRDNET_TIMING_TESTS").is_some()
}

struct H;
impl Handler<String, String> for H {
    fn request(&self, _: &PeerId, q: String) -> String {
        q
    }
}
type N = Arc<Node<String, String>>;

fn node() -> N {
    let cfg = NodeConfig { listen: vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()], discovery: DiscoveryMode::Disabled, ..Default::default() };
    Arc::new(Node::start(&WEIRDNET, Keypair::generate_ed25519(), cfg, Arc::new(H)).unwrap())
}

fn addr(n: &N) -> Vec<Multiaddr> {
    vec![n.reachable_addrs().iter().find(|a| a.contains("/127.0.0.1/") && !a.contains("p2p-circuit")).expect("a loopback address").parse().unwrap()]
}

fn device(mut audio: RouterAudio, rate: u32, block: usize, stop: Arc<AtomicBool>) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let mut buf = vec![0.0f32; block * 2];
        let start = Instant::now();
        let mut done = 0u64;
        while !stop.load(Ordering::Relaxed) {
            audio.render(&mut buf);
            done += block as u64;
            if let Some(wait) = Duration::from_secs_f64(done as f64 / f64::from(rate)).checked_sub(start.elapsed()) {
                std::thread::sleep(wait);
            }
        }
    })
}

/// A click at every 100 ms boundary of `clock`, placed by when the block is rendered.
fn clicks(clock: ClockFn, rate: u32) -> RenderFn {
    let mut last: Option<u64> = None;
    Box::new(move |out: &mut [f32]| {
        let now = clock();
        for (i, f) in out.as_chunks_mut::<2>().0.iter_mut().enumerate() {
            let t = now + i as u64 * 1_000_000_000 / u64::from(rate);
            let slot = t / 100_000_000;
            let v = if last.is_some_and(|l| l != slot) { 1.0 } else { 0.0 };
            last = Some(slot);
            *f = [v, v];
        }
    })
}

/// Frames of the receiver's tap where clicks start.
fn onsets(tap: &RouterTap, into: &mut Vec<f32>) -> Vec<usize> {
    let mut buf = vec![0.0f32; 48_000 * 2];
    loop {
        let n = tap.read(&mut buf);
        if n == 0 {
            break;
        }
        into.extend_from_slice(&buf[..n]);
    }
    let mut v = Vec::new();
    let mut quiet = 0usize;
    for (i, f) in into.as_chunks::<2>().0.iter().enumerate() {
        if f[0].abs() > 0.3 && quiet > 2000 {
            v.push(i);
        }
        quiet = if f[0].abs() > 0.3 { 0 } else { quiet + 1 };
    }
    v
}

/// The median distance from each onset of `a` to the nearest of `b`, frames.
fn median_gap(a: &[usize], b: &[usize]) -> f64 {
    let mut d: Vec<i64> = a.iter().filter_map(|&x| b.iter().map(|&y| y as i64 - x as i64).min_by_key(|g| g.abs())).collect();
    d.sort();
    d[d.len() / 2] as f64
}

fn run(align: Option<f64>) -> (f64, Vec<LinkReport>) {
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    let _g = rt.enter();
    let (na, nb, nc) = (node(), node(), node());
    let peers: Arc<dyn Peers> = {
        let table = [("a", na.peer_id(), addr(&na)), ("b", nb.peer_id(), addr(&nb))];
        Arc::new(move |n: &NodeId| table.iter().find(|(id, ..)| *id == n.as_str()).map(|(_, p, a)| (*p, a.clone())))
    };
    let base = monotonic();
    let stop = Arc::new(AtomicBool::new(false));
    let mut threads = Vec::new();
    let mut senders = Vec::new();
    // the senders' devices use different block sizes, so a capture time off by a block would show
    for (name, n, ahead_s, hold, block) in [("a", &na, 3u64, 0.0, 128), ("b", &nb, 5u64, 30.0, 512)] {
        // each sender's clock is a whole number of seconds off, so its 100 ms boundaries are the same moments
        let clock: ClockFn = {
            let base = base.clone();
            Arc::new(move || base() + ahead_s * 1_000_000_000)
        };
        let (mut c, a) = router(SinkConfig::new(48_000, 2));
        c.add_source(&format!("{name}/out"), clicks(clock.clone(), 48_000)).unwrap();
        let opts = RemoteOptions { send_hold_ms: hold, ..Default::default() };
        let e =
            RemoteExecutor::start(n.clone(), Arc::new(Mutex::new(c)), peers.clone(), Arc::new(AllowAll), clock, rt.handle().clone(), opts).unwrap();
        threads.push(device(a, 48_000, block, stop.clone()));
        senders.push(e);
    }
    let (mut c, a) = router(SinkConfig::new(48_000, 2));
    let tap_a = c.add_tap("c/a", 48_000 * 20).unwrap();
    let tap_b = c.add_tap("c/b", 48_000 * 20).unwrap();
    let opts = RemoteOptions { align_ms: align, ..Default::default() };
    let mut ec =
        RemoteExecutor::start(nc.clone(), Arc::new(Mutex::new(c)), peers, Arc::new(AllowAll), base.clone(), rt.handle().clone(), opts).unwrap();
    threads.push(device(a, 48_000, 256, stop.clone()));

    let mut g = Graph::new();
    for (from, to) in [("a", "a"), ("b", "b")] {
        g.add_port(PortInfo::audio(from, "out", Direction::Out, PortFormat::STEREO)).unwrap();
        g.add_port(PortInfo::audio("c", to, Direction::In, PortFormat::STEREO)).unwrap();
        g.connect(&PortId::of(&NodeId::new(from), "out"), &PortId::of(&NodeId::new("c"), to), ConnectOptions::default()).unwrap();
    }
    for e in &mut senders {
        e.apply(&g).unwrap();
    }
    ec.apply(&g).unwrap();
    // each tap keeps everything since it was made, so frame numbers are the same moments on both; the first 3 s are the start
    // settling
    let (mut sa, mut sb) = (Vec::new(), Vec::new());
    for _ in 0..12 {
        std::thread::sleep(Duration::from_millis(500));
        onsets(&tap_a, &mut sa);
        onsets(&tap_b, &mut sb);
    }
    let settled = |o: Vec<usize>| o.into_iter().filter(|&f| f >= 3 * 48_000).collect::<Vec<_>>();
    let (oa, ob) = (settled(onsets(&tap_a, &mut sa)), settled(onsets(&tap_b, &mut sb)));
    let reports = ec.reports();
    stop.store(true, Ordering::Relaxed);
    for t in threads {
        t.join().unwrap();
    }
    assert!(oa.len() >= 20 && ob.len() >= 20, "{} and {} clicks", oa.len(), ob.len());
    (median_gap(&oa, &ob) / 48.0, reports)
}

#[test]
fn a_held_path_is_late_without_alignment_and_on_time_with_it() {
    let (late, r) = run(None);
    eprintln!("without alignment: b is {late:.2} ms behind a; {r:#?}");
    assert!(if strict() { (25.0..35.0).contains(&late) } else { late > 10.0 }, "{late}");
    let (gap, r) = run(Some(80.0));
    eprintln!("aligned at 80 ms: b is {gap:.2} ms behind a; {r:#?}");
    assert!(gap.abs() < if strict() { 3.0 } else { 25.0 }, "{gap}");
    assert!(r.iter().all(|l| l.aligned == Some(true)), "{r:#?}");
    for l in &r {
        let ms = f64::from(l.delay_frames.unwrap()) / 48.0;
        assert!((ms - 80.0).abs() < if strict() { 8.0 } else { 80.0 }, "{} delay {ms}", l.to);
    }
}
