use crate::cluster::ClusterBuilder;
use near_async::time::{Duration, Instant};
use std::io::Write;
use std::net::TcpStream;

#[test]
fn ultra_slow_test_large_messages() {
    // Setup: two validators.
    let cluster = ClusterBuilder::new().validators(2).shards(4).start();
    let node = &cluster.nodes[0];

    // Apply and check: 16 connections at once send 16 MB frames to the node's network port, first
    // for 20 seconds and then for 120 seconds. The node keeps producing blocks during each round.
    let mut last_height = node.head_height();
    for seconds in [20, 120] {
        std::thread::scope(|scope| {
            for _ in 0..16 {
                scope.spawn(|| flood(node.network_socket_addr(), Duration::seconds(seconds)));
            }
        });
        let height = node.head_height();
        assert!(height > last_height + 5, "height {height}, before the round {last_height}");
        last_height = height;
    }
}

/// Sends 16 MB frames to `addr` for `duration`. The first frame on a connection decides its
/// encoding and is limited in size, so a small frame that is not a valid borsh header comes
/// first: the node then treats the connection as protobuf and reads the large frames instead of
/// rejecting them up front.
fn flood(addr: &str, duration: Duration) {
    const FRAME_LEN: u32 = 16 * 1024 * 1024;
    let frame = vec![0u8; FRAME_LEN as usize];
    let started = Instant::now();
    let mut stream = TcpStream::connect(addr).unwrap();
    let first_frame = [0xffu8; 16];
    stream.write_all(&(first_frame.len() as u32).to_le_bytes()).unwrap();
    stream.write_all(&first_frame).unwrap();
    while started.elapsed() < duration {
        // The node may close the connection; the test only checks that it keeps working.
        if stream.write_all(&FRAME_LEN.to_le_bytes()).is_err() || stream.write_all(&frame).is_err()
        {
            return;
        }
    }
}
