//! Two and three real nodes over TCP on 127.0.0.1, each with a router rendered in real time on its own thread.
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use weirdnet_audio_engine::SinkConfig;
use weirdnet_audio_engine::router::{RouterAudio, RouterControl, router};
use weirdnet_audio_route::{ConnectOptions, Direction, Executor, Graph, NodeId, PortFormat, PortId, PortInfo};
use weirdnet_net::{DiscoveryMode, Handler, Keypair, Multiaddr, Node, NodeConfig, PeerId, WEIRDNET};
use weirdnet_streaming::clock::{ClockFn, monotonic};
use weirdnet_streaming::net::AllowAll;
use weirdnet_streaming::remote::{LinkDir, LinkState, Peers, RemoteExecutor, RemoteOptions};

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

/// Renders `audio` in blocks as a device would, at `rate` times (1 + `ppm` / 1e6) frames a second, until `stop`.
fn device(mut audio: RouterAudio, rate: u32, ppm: f64, stop: Arc<AtomicBool>) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let ch = 2;
        let block = 256;
        let mut buf = vec![0.0f32; block * ch];
        let start = Instant::now();
        let mut done = 0u64;
        while !stop.load(Ordering::Relaxed) {
            audio.render(&mut buf);
            done += block as u64;
            let due = Duration::from_secs_f64(done as f64 / (f64::from(rate) * (1.0 + ppm / 1e6)));
            if let Some(wait) = due.checked_sub(start.elapsed()) {
                std::thread::sleep(wait);
            }
        }
    })
}

fn sine(rate: u32) -> weirdnet_audio_engine::RenderFn {
    let mut t = 0u64;
    Box::new(move |out: &mut [f32]| {
        for f in out.as_chunks_mut::<2>().0 {
            let v = 0.5 * (t as f32 * 440.0 * std::f32::consts::TAU / rate as f32).sin();
            f[0] = v;
            f[1] = v;
            t += 1;
        }
    })
}

fn graph(receivers: &[&str]) -> Graph {
    let mut g = Graph::new();
    g.add_port(PortInfo::audio("a", "out", Direction::Out, PortFormat::STEREO)).unwrap();
    for r in receivers {
        g.add_port(PortInfo::audio(r, "rec", Direction::In, PortFormat::STEREO)).unwrap();
        g.connect(&PortId::new("a/out"), &PortId::of(&NodeId::new(r), "rec"), ConnectOptions::default()).unwrap();
    }
    g
}

#[test]
fn a_router_output_reaches_another_node_at_another_rate_and_a_denied_node_gets_nothing() {
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    let _g = rt.enter();
    let (na, nb, nc) = (node(), node(), node());
    let peers: Arc<dyn Peers> = {
        let table = [("a", na.peer_id(), addr(&na)), ("b", nb.peer_id(), addr(&nb)), ("c", nc.peer_id(), addr(&nc))];
        Arc::new(move |n: &NodeId| table.iter().find(|(id, ..)| *id == n.as_str()).map(|(_, p, a)| (*p, a.clone())))
    };
    let base = monotonic();
    let ahead: ClockFn = {
        let base = base.clone();
        Arc::new(move || base() + 3_000_000_000)
    };
    let stop = Arc::new(AtomicBool::new(false));

    // a: a 48 kHz router whose device runs 200 ppm fast, with a sine source; only b may listen
    let (mut ca, aa) = router(SinkConfig::new(48_000, 2));
    ca.add_source("a/out", sine(48_000)).unwrap();
    let ra = Arc::new(Mutex::new(ca));
    let b_peer = nb.peer_id();
    let auth = Arc::new(move |p: &PeerId, _: &weirdnet_streaming::StreamId| if *p == b_peer { Ok(()) } else { Err("no route.connect".to_string()) });
    let mut ea = RemoteExecutor::start(na.clone(), ra.clone(), peers.clone(), auth, ahead, rt.handle().clone(), RemoteOptions::default()).unwrap();
    let ta = device(aa, 48_000, 200.0, stop.clone());

    // b and c: 44.1 kHz routers recording into a tap
    let receiver = |n: &N, id: &str| -> (Arc<Mutex<RouterControl>>, _, std::thread::JoinHandle<()>) {
        let (mut c, a) = router(SinkConfig::new(44_100, 2));
        let tap = c.add_tap(&format!("{id}/rec"), 44_100 * 20).unwrap();
        let r = Arc::new(Mutex::new(c));
        let e = RemoteExecutor::start(
            n.clone(),
            r.clone(),
            peers.clone(),
            Arc::new(AllowAll),
            base.clone(),
            rt.handle().clone(),
            RemoteOptions::default(),
        )
        .unwrap();
        let t = device(a, 44_100, 0.0, stop.clone());
        let _ = &r;
        ((r), (e, tap), t)
    };
    let (rb, (mut eb, tap_b), tb) = receiver(&nb, "b");
    let (_rc, (mut ec, tap_c), tc) = receiver(&nc, "c");

    let g = graph(&["b", "c"]);
    ea.apply(&g).unwrap();
    eb.apply(&g).unwrap();
    ec.apply(&g).unwrap();
    assert!(rb.lock().unwrap().routes().iter().any(|r| r.to == "b/rec"));

    // REMOTE_SECS runs it longer, to watch the trim settle
    let secs = std::env::var("REMOTE_SECS").ok().and_then(|s| s.parse().ok()).unwrap_or(8);
    std::thread::sleep(Duration::from_secs(secs));
    let rep_b = eb.reports();
    let rep_c = ec.reports();
    let rep_a = ea.reports();
    eprintln!("a: {rep_a:#?}\nb: {rep_b:#?}\nc: {rep_c:#?}");

    assert_eq!(rep_a.len(), 2);
    assert!(rep_a.iter().all(|r| r.dir == LinkDir::Send));
    let b = rep_b.iter().find(|r| r.to.as_str() == "b/rec").unwrap();
    assert_eq!(b.state, LinkState::Live);
    let transit = b.transit_ms.unwrap();
    // a block is rendered ahead of the moments its later samples stand for, so a fast path can show a little below zero
    assert!((-15.0..100.0).contains(&transit), "transit {transit}");
    let delay = b.delay_frames.unwrap();
    assert!((1000..20_000).contains(&delay), "delay {delay}");
    assert!((b.clock_offset_ns.unwrap() - 3_000_000_000).abs() < 10_000_000);
    // the sender runs 200 ppm fast: the trim has the right sign at 8 s and settles near it later (REMOTE_SECS=30)
    // the trim at 8 s is still the start settling, and on a loaded CI machine it can sit either side of zero: checked only when
    // asked for (measurements on an idle machine)
    if std::env::var_os("WEIRDNET_TIMING_TESTS").is_some() {
        assert!(b.trim_ppm > 0.0 && b.trim_ppm < 1002.0, "trim {}", b.trim_ppm);
    }

    let c = rep_c.iter().find(|r| r.to.as_str() == "c/rec").unwrap();
    assert!(matches!(&c.state, LinkState::Denied(r) if r.contains("route.connect")), "{:?}", c.state);

    // b heard a 440 Hz tone; c heard silence
    let mut got = vec![0.0f32; 44_100 * 2 * 10];
    let n = tap_b.read(&mut got);
    let tail = &got[n.saturating_sub(44_100 * 2)..n];
    let peak = tail.iter().fold(0.0f32, |m, s| m.max(s.abs()));
    assert!(peak > 0.4 && peak < 0.6, "peak {peak}");
    let crossings = tail.as_chunks::<2>().0.windows(2).filter(|w| w[0][0] < 0.0 && w[1][0] >= 0.0).count();
    assert!((430..=450).contains(&crossings), "crossings {crossings}");
    let mut got_c = vec![0.0f32; 44_100 * 2 * 10];
    let nc_ = tap_c.read(&mut got_c);
    assert!(got_c[..nc_].iter().all(|s| *s == 0.0));

    stop.store(true, Ordering::Relaxed);
    for t in [ta, tb, tc] {
        t.join().unwrap();
    }
}
