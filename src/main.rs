use std::collections::VecDeque;

use tokio::sync::mpsc;
use tokio::sync::mpsc::Receiver;
use tokio::sync::mpsc::Sender;

struct StreamChunk {
    value: i32,
}

#[derive(Debug)]
struct IdentifiedStreamChunk {
    id: i32,
    value: i32,
}

#[tokio::main]
async fn main() {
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

    // TODO: Join and wait
    // Send 10 StreamChunks to each receiver.
    for sender in senders.into_iter() {
        let _ = tokio::spawn(async move {
            for i in 0..10 {
                let value = i;
                let chunk = StreamChunk { value };

                if let Err(e) = sender.send(chunk).await {
                    break;
                }
            }
        });
    }

    let (output_sender, mut output_receiver) = mpsc::channel::<IdentifiedStreamChunk>(1);

    // Check that the output stream is 1, 1, .., 1, 2, 2, .., 2, .., n, n, .., n.
    tokio::spawn(async move {
        while let Some(chunk) = output_receiver.recv().await {
            println!("{:?}", chunk);
        }
    });

    loop {
        tokio::select! {
            biased;


            stream_chunk = receivers_by_priority.get_mut(0).unwrap().recv() => {

                // Set the priority of the receiver to the lowest.
                // Remove receiver by index
                let processed_receiver = receivers_by_priority.remove(0).unwrap();

                // Add receiver to the back of the VecDequels
                receivers_by_priority.push_back(processed_receiver);


                // Forward chunk.
                if let Some(StreamChunk{value}) = stream_chunk {
                    let identified_chunk = IdentifiedStreamChunk { id: 0, value };

                    if let Err(e) = output_sender.send(identified_chunk).await {}
                };


            }

             else => {}
        }
    }
}
