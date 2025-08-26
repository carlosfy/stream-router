use std::collections::VecDeque;

use tokio::sync::mpsc;
use tokio::sync::mpsc::Receiver;
use tokio::sync::mpsc::Sender;

struct StreamChunk;

fn main() {
    let output_duration = 480;
    let processing_time = 200;

    let concurrent_connections = output_duration / processing_time;

    let mut senders: Vec<Sender<StreamChunk>> = Vec::with_capacity(concurrent_connections);
    let mut receivers_by_priority: VecDeque<Receiver<StreamChunk>> =
        VecDeque::with_capacity(concurrent_connections);

    for _ in 0..concurrent_connections {
        let (tx, rx) = mpsc::channel::<StreamChunk>(100);

        receivers_by_priority.push_back(rx);
        senders.push(tx);
    }

    tokio::select! {
        biased;

         else => {}
    }
}
