//! Two and three real nodes over TCP on 127.0.0.1.
use std::sync::Arc;
use std::time::Duration;
use weirdnet_net::{DiscoveryMode, Handler, Keypair, Multiaddr, Node, NodeConfig, PeerId, WEIRDNET};
use weirdnet_streaming::net::{Subscriber, serve};
use weirdnet_streaming::*;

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

fn frame(seq: u64) -> Frame {
    Frame::pcm_f32(seq, seq * 480, 2, &[seq as f32; 960])
}

async fn frames_until_end(s: &mut Subscriber) -> (Vec<u64>, bool) {
    let mut v = Vec::new();
    let mut ended = false;
    while let Some(e) = tokio::time::timeout(Duration::from_secs(20), s.next()).await.expect("no stall") {
        match e {
            StreamEvent::Frame(f) => v.push(f.seq),
            StreamEvent::Ended => ended = true,
            _ => {}
        }
    }
    (v, ended)
}

/// Wait until the publisher sees `n` listeners (subscriptions are set up asynchronously).
async fn listeners(p: &Publisher, n: usize) {
    for _ in 0..200 {
        if p.listeners().len() >= n {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("listeners did not arrive");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_live_stream_reaches_two_subscribers_and_a_stranger_is_refused() {
    let (host, a, b, stranger) = (node(), node(), node(), node());
    let hub = Arc::new(Hub::new());
    let p = Publisher::new(StreamInfo::pcm_f32("master", "Master out", 48_000, 2));
    hub.publish(&p);
    let allowed = [a.peer_id(), b.peer_id()];
    let _server = serve(
        &host,
        hub.clone(),
        Arc::new(move |peer: &PeerId, _: &StreamId| if allowed.contains(peer) { Ok(()) } else { Err("not a member".into()) }),
    )
    .unwrap();

    let id = StreamId::new("master");
    let mut sa = Subscriber::connect(&a, host.peer_id(), &addr(&host), &id, SubscribeOptions::default()).await.unwrap();
    let mut sb = Subscriber::connect(&b, host.peer_id(), &addr(&host), &id, SubscribeOptions::default()).await.unwrap();
    assert_eq!(sa.info().param("sample_rate"), Some("48000"));
    let refused = Subscriber::connect(&stranger, host.peer_id(), &addr(&host), &id, SubscribeOptions::default()).await;
    assert_eq!(refused.err(), Some(StreamError::Refused("not a member".into())));
    let unknown = Subscriber::connect(&a, host.peer_id(), &addr(&host), &StreamId::new("nope"), SubscribeOptions::default()).await;
    assert_eq!(unknown.err(), Some(StreamError::UnknownStream));

    listeners(&p, 2).await;
    for s in 0..50 {
        p.send(frame(s)).unwrap();
    }
    p.finish();
    let ((fa, ea), (fb, eb)) = tokio::join!(frames_until_end(&mut sa), frames_until_end(&mut sb));
    assert_eq!(fa, (0..50).collect::<Vec<_>>());
    assert_eq!(fb, fa);
    assert!(ea && eb);
    assert_eq!(sa.stats().frames, 50);
    assert_eq!(sa.stats().missed, 0);
    assert_eq!(sa.stats().bytes, 50 * 960 * 4);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_subscriber_that_never_reads_does_not_stall_another() {
    let (host, fast, slow) = (node(), node(), node());
    let hub = Arc::new(Hub::new());
    let p = Publisher::new(StreamInfo::pcm_f32("m", "m", 48_000, 2));
    hub.publish(&p);
    let _server = serve(&host, hub, Arc::new(AllowAll)).unwrap();
    let opts = SubscribeOptions { start: Start::Live, buffer: BufferPolicy { max_frames: 8, overflow: Overflow::DropOldest } };
    let id = StreamId::new("m");
    let mut sf = Subscriber::connect(&fast, host.peer_id(), &addr(&host), &id, opts).await.unwrap();
    let _ss = Subscriber::connect(&slow, host.peer_id(), &addr(&host), &id, opts).await.unwrap(); // never read
    listeners(&p, 2).await;
    // a lot of audio: far more than the network window, so the slow side's queue overflows
    let reader = tokio::spawn(async move {
        let mut n = 0u64;
        let mut missed = 0u64;
        while let Some(e) = sf.next().await {
            match e {
                StreamEvent::Frame(_) => n += 1,
                StreamEvent::Gap { missed: m } => missed += m,
                StreamEvent::Ended => break,
                _ => {}
            }
        }
        (n, missed)
    });
    for s in 0..2000 {
        p.send(frame(s)).unwrap();
        if s % 50 == 0 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }
    p.finish();
    let (n, missed) = tokio::time::timeout(Duration::from_secs(30), reader).await.expect("the fast reader finished").unwrap();
    assert_eq!(n + missed, 2000, "every frame is accounted for");
    assert!(n > 1000, "the fast subscriber got most frames ({n})");
    let slow_side = p.listeners().into_iter().find(|l| l.label == slow.peer_id().to_string()).expect("the slow subscriber is still listed");
    assert!(slow_side.dropped > 0, "the slow subscriber's queue dropped frames instead of blocking");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_recorded_stream_plays_from_a_position() {
    let (host, a) = (node(), node());
    let hub = Arc::new(Hub::new());
    let mut r = Recording::new(StreamInfo::pcm_f32("take-1", "Take 1", 48_000, 2));
    for s in 0..20 {
        r.push(Frame { key: s % 5 == 0, ..frame(s) });
    }
    hub.add_recorded(r.finish());
    let _server = serve(&host, hub.clone(), Arc::new(AllowAll)).unwrap();
    assert_eq!(hub.streams().len(), 1);
    let id = StreamId::new("take-1");
    let opts = SubscribeOptions { start: Start::At(12 * 480), ..Default::default() };
    let mut s = Subscriber::connect(&a, host.peer_id(), &addr(&host), &id, opts).await.unwrap();
    assert_eq!(s.info().kind, StreamKind::Recorded { duration_ticks: 20 * 480 });
    let (got, ended) = frames_until_end(&mut s).await;
    assert_eq!(got, (10..20).collect::<Vec<_>>(), "from the key frame at or before the position");
    assert!(ended);
    let mut whole =
        Subscriber::connect(&a, host.peer_id(), &addr(&host), &id, SubscribeOptions { start: Start::FromStart, ..Default::default() }).await.unwrap();
    assert_eq!(frames_until_end(&mut whole).await.0.len(), 20);
}
