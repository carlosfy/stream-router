use paste::paste;
use std::collections::VecDeque;
use tokio::sync::mpsc;
use tokio::sync::mpsc::Receiver;
use tokio::sync::mpsc::Sender;

macro_rules! process_n_receivers {
    ($receivers_by_priority:expr, $output_sender:expr, $closed_channels:expr, [$($id:literal), +]) => {
        if $receivers_by_priority.is_empty() {
            return;
        }

        let receivers_slice = $receivers_by_priority.make_contiguous();

        // We split the slice so we can borrow mut separate objects
        paste! {
        $(
            let (first_part, receivers_slice) = receivers_slice.split_at_mut(1);

            let [<receiver_ $id>] = &mut first_part[0];
        ) +

        tokio::select! {
            biased;

            $(
                stream_chunk = [<receiver_ $id>].recv() => {

                    // Forward chunk.
                    if let Some( identified_chunk ) = stream_chunk {
                        // Set the priority of the receiver to the lowest.
                        // Remove receiver by index
                        let processed_receiver = $receivers_by_priority.remove($id).unwrap();

                        // Add receiver to the back of the VecDequels
                        $receivers_by_priority.push_back(processed_receiver);


                        if let Err(e) = $output_sender.send(identified_chunk).await {
                            println!{"Error sending stream {:?}", e};
                            return;
                        }
                    } else {
                        $closed_channels += 1
                    }
                }
            ),+

            else => {}
        }
    }
    };
}

#[derive(Debug)]
struct IdentifiedStreamChunk {
    stream_id: i32,
    value: i32,
}

// TODO: Improve so changing this alone changes the program.
// Change process_n_receivers macro call if change.
const MAX_CONCURRENT_CONNECTIONS: usize = 4;

#[tokio::main]
async fn main() {
    let mut senders: Vec<Sender<IdentifiedStreamChunk>> =
        Vec::with_capacity(MAX_CONCURRENT_CONNECTIONS);
    let mut receivers_by_priority: VecDeque<Receiver<IdentifiedStreamChunk>> =
        VecDeque::with_capacity(MAX_CONCURRENT_CONNECTIONS);

    for _ in 0..MAX_CONCURRENT_CONNECTIONS {
        let (sender, receiver) = mpsc::channel::<IdentifiedStreamChunk>(100);

        receivers_by_priority.push_back(receiver);
        senders.push(sender.clone());
    }

    // Send 10 StreamChunks to each receiver.
    for (stream_id, sender) in senders.into_iter().enumerate() {
        let sender = sender.clone(); // Clone the sender.
        let _ = tokio::spawn(async move {
            // The clone is moved into the task.
            for i in 0..10 {
                let value = i;
                let chunk = IdentifiedStreamChunk {
                    stream_id: stream_id as i32,
                    value,
                };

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

        process_n_receivers!(
            receivers_by_priority,
            output_sender,
            closed_channels,
            [0, 1, 2, 3]
        );
    }
}
