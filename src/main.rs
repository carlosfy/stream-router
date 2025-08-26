use std::collections::VecDeque;

use tokio::sync::mpsc;
use tokio::sync::mpsc::Receiver;
use tokio::sync::mpsc::Sender;

struct StreamChunk(i32);

#[tokio::main]
async fn main() {
    let output_duration = 480;
    let processing_time = 200;

    let concurrent_connections = output_duration / processing_time;

    let mut senders: Vec<Sender<StreamChunk>> = Vec::with_capacity(concurrent_connections);
    let mut receivers_by_priority: VecDeque<Receiver<StreamChunk>> =
        VecDeque::with_capacity(concurrent_connections);

    let (output_sender, output_receiver) = mpsc::channel::<StreamChunk>(1);

    for _ in 0..concurrent_connections {
        let (tx, rx) = mpsc::channel::<StreamChunk>(100);

        receivers_by_priority.push_back(rx);
        senders.push(tx);
    }

    tokio::select! {
        biased;


        stream_chunk = receivers_by_priority.get_mut(0).unwrap().recv() => {
            let stream_chunk = stream_chunk.unwrap(); // Always exists because the number of receivers doesn't change.

            // Set the priority of the receiver to the lowest.
            // Remove receiver by index

            // Add receiver to the back of the VecDequels

            // Forward chunk.
            if let Err(e) = output_sender.send(stream_chunk).await {}

        }

         else => {}
    }

    // TODO: Send 10 StreamChunks to each receiver.

    // TODO: Check that the output stream is 1, 1, .., 1, 2, 2, .., 2, .., n, n, .., n.
}
