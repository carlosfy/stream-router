# Stream Router

The purpose of this repo is to demostrate how to implement a extremely fair stream merger.
Which means, ensure that stream that has just be polled, has the lowest priority in the poll.

The requirements are:
1. No busy waiting
2. No stream waits more than a full round before being polled.


To run the program simply do: 
```sh
cargo run 
```

Expected output:
```
Received chunk: IdentifiedStreamChunk { stream_id: 0, value: 0 }
Received chunk: IdentifiedStreamChunk { stream_id: 1, value: 0 }
Received chunk: IdentifiedStreamChunk { stream_id: 2, value: 0 }
Received chunk: IdentifiedStreamChunk { stream_id: 3, value: 0 }
Received chunk: IdentifiedStreamChunk { stream_id: 0, value: 1 }
Received chunk: IdentifiedStreamChunk { stream_id: 1, value: 1 }
Received chunk: IdentifiedStreamChunk { stream_id: 2, value: 1 }
Received chunk: IdentifiedStreamChunk { stream_id: 3, value: 1 }
Received chunk: IdentifiedStreamChunk { stream_id: 0, value: 2 }
Received chunk: IdentifiedStreamChunk { stream_id: 1, value: 2 }
Received chunk: IdentifiedStreamChunk { stream_id: 2, value: 2 }
Received chunk: IdentifiedStreamChunk { stream_id: 3, value: 2 }
Received chunk: IdentifiedStreamChunk { stream_id: 0, value: 3 }
Received chunk: IdentifiedStreamChunk { stream_id: 1, value: 3 }
Received chunk: IdentifiedStreamChunk { stream_id: 2, value: 3 }
Received chunk: IdentifiedStreamChunk { stream_id: 3, value: 3 }
Received chunk: IdentifiedStreamChunk { stream_id: 0, value: 4 }
Received chunk: IdentifiedStreamChunk { stream_id: 1, value: 4 }
Received chunk: IdentifiedStreamChunk { stream_id: 2, value: 4 }
Received chunk: IdentifiedStreamChunk { stream_id: 3, value: 4 }
Received chunk: IdentifiedStreamChunk { stream_id: 0, value: 5 }
Received chunk: IdentifiedStreamChunk { stream_id: 1, value: 5 }
Received chunk: IdentifiedStreamChunk { stream_id: 2, value: 5 }
Received chunk: IdentifiedStreamChunk { stream_id: 3, value: 5 }
Received chunk: IdentifiedStreamChunk { stream_id: 0, value: 6 }
Received chunk: IdentifiedStreamChunk { stream_id: 1, value: 6 }
Received chunk: IdentifiedStreamChunk { stream_id: 2, value: 6 }
Received chunk: IdentifiedStreamChunk { stream_id: 3, value: 6 }
Received chunk: IdentifiedStreamChunk { stream_id: 0, value: 7 }
Received chunk: IdentifiedStreamChunk { stream_id: 1, value: 7 }
Received chunk: IdentifiedStreamChunk { stream_id: 2, value: 7 }
Received chunk: IdentifiedStreamChunk { stream_id: 3, value: 7 }
Received chunk: IdentifiedStreamChunk { stream_id: 0, value: 8 }
Received chunk: IdentifiedStreamChunk { stream_id: 1, value: 8 }
Received chunk: IdentifiedStreamChunk { stream_id: 2, value: 8 }
Received chunk: IdentifiedStreamChunk { stream_id: 3, value: 8 }
Received chunk: IdentifiedStreamChunk { stream_id: 0, value: 9 }
Received chunk: IdentifiedStreamChunk { stream_id: 1, value: 9 }
Received chunk: IdentifiedStreamChunk { stream_id: 2, value: 9 }
Received chunk: IdentifiedStreamChunk { stream_id: 3, value: 9 }
All receivers have been closed. Exiting main loop.
```
