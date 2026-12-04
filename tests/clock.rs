//! The clock offset between two real nodes over TCP on 127.0.0.1.
use std::sync::Arc;
use weirdnet_net::{DiscoveryMode, Handler, Keypair, Multiaddr, Node, NodeConfig, PeerId, WEIRDNET};
use weirdnet_streaming::clock::{ClockFn, DriftFit, measure, monotonic, serve_clock};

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

#[tokio::test(flavor = "multi_thread")]
async fn the_offset_of_a_clock_seven_seconds_ahead_is_found_within_the_round_trip() {
    let (a, b) = (node(), node());
    let base = monotonic();
    let ahead: ClockFn = {
        let base = base.clone();
        Arc::new(move || base() + 7_000_000_000)
    };
    let _server = serve_clock(&b, ahead).unwrap();
    let s = measure(&a, b.peer_id(), &addr(&b), &base, 8).await.unwrap();
    assert!(s.rtt_ns < 200_000_000, "{s:?}");
    assert!((s.offset_ns - 7_000_000_000).abs() <= (s.rtt_ns / 2) as i64 + 1, "{s:?}");
    let mut fit = DriftFit::new(8);
    fit.push(s);
    fit.push(measure(&a, b.peer_id(), &addr(&b), &base, 8).await.unwrap());
    assert!(fit.drift_ppm().is_some());
    assert!((fit.offset_at(base()).unwrap() - 7_000_000_000).abs() < 5_000_000);
}
