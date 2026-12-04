//! The shared peer table answers the remote executor's "where is that node".
use weirdnet_audio_route::NodeId;
use weirdnet_net::{Keypair, PeerId};
use weirdnet_streaming::remote::{PeerTable, Peers};

#[test]
fn a_peer_table_learns_and_forgets_where_nodes_are() {
    let table = PeerTable::default();
    let node = NodeId::new("synth");
    assert!(table.locate(&node).is_none());
    let peer = PeerId::from(Keypair::generate_ed25519().public());
    table.set(node.clone(), peer, vec!["/ip4/127.0.0.1/tcp/4001".parse().unwrap()]);
    let (p, addrs) = table.locate(&node).unwrap();
    assert_eq!(p, peer);
    assert_eq!(addrs.len(), 1);
    table.remove(&node);
    assert!(table.locate(&node).is_none());
}
