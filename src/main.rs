use std::collections::VecDeque;

use tokio::sync::mpsc;
use tokio::sync::mpsc::Receiver;
use tokio::sync::mpsc::Sender;

macro_rules! process_n_receivers {
    ($receivers:expr, $output_sender:expr, $closed_channels:expr, [$($id:literal), +]) => {
        if $receivers.is_empty() {
            return;
        }

        tokio::select! {
            biased;

            $(
                stream_chunk = async { $receivers.get_mut($id)?.recv().await }, if $id <$receivers.len() => {
                    if let Some(StreamChunk{value}) = stream_chunk {

                        let processed_receiver = $receivers.remove($id).unwrap();
                        $receivers.push_back(processed_receiver);

                        let identified_chunk = IdentifiedStreamChunk {
                            stream_id: $id,
                            value
                        };

                        if let Err(e) = $output_sender.send(identified_chunk).await {

                            println!{"Error sending stream {:?}", e};
                            return;
                        }




                    } else {
                        println!("Stream {} closed. Removing its receiver.", $id);
                        $closed_channels += 1;
                        // let _ = $receivers.remove($id).unwrap();

                    }
                }
            ),+
            ,

            else => {}
        }
    };
}

struct StreamChunk {
    value: i32,
}

#[derive(Debug)]
struct IdentifiedStreamChunk {
    stream_id: i32,
    value: i32,
}

// TODO: Add procedural macro to update this.
// Change process_n_receivers macro call if change.
const MAX_CONCURRENT_CONNECTIONS: usize = 3;

#[tokio::main]
async fn main() {
    let output_duration = 480;
    let processing_time = 200;

    // let concurrent_connections = output_duration / processing_time;

    let mut senders: Vec<Sender<StreamChunk>> = Vec::with_capacity(MAX_CONCURRENT_CONNECTIONS);
    let mut receivers_by_priority: VecDeque<Receiver<StreamChunk>> =
        VecDeque::with_capacity(MAX_CONCURRENT_CONNECTIONS);

    for _ in 0..MAX_CONCURRENT_CONNECTIONS {
        let (sender, receiver) = mpsc::channel::<StreamChunk>(100);

        receivers_by_priority.push_back(receiver);
        senders.push(sender);
    }

    // TODO: Join and wait
    // Send 10 StreamChunks to each receiver.
    for sender in senders.into_iter() {
        let _ = tokio::spawn(async move {
            for i in 0..10 {
                let value = i;
                let chunk = StreamChunk { value };

                if let Err(e) = sender.send(chunk).await {
                    println!("Error sending: {:?}", e);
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
    let mut closed_channels = 0;

    loop {
        if closed_channels >= MAX_CONCURRENT_CONNECTIONS {
            println!("All receivers have been closed. Exiting main loop.");
            break;
        }

        // process_n_receivers!(
        //     receivers_by_priority,
        //     output_sender,
        //     closed_channels,
        //     [0, 1, 2]
        // );
    }
}
