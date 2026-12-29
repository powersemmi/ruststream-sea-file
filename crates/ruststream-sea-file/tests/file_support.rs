//! What the suites of a real stream file share.

use futures::StreamExt;
use ruststream::{
    Broker, ConnectedBroker, IncomingMessage, OutgoingMessage, Positioned, Publisher, Seeker,
};
use ruststream_sea_file::{
    ConnectedFileBroker, FileBroker, FileMessage, FilePosition, FileSeeker, FileStream,
    FileSubscriber, SeaFileError,
};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub(crate) const RECV_TIMEOUT: Duration = Duration::from_secs(10);

/// Appends `payloads` to one stream key of the file, through a broker of its own, and closes it.
///
/// This is the producer that ran before the service: a separate connection, finished and flushed,
/// so what the tests below read is what survived on disk rather than what a live handle holds.
pub(crate) async fn record(path: &str, stream: &str, payloads: impl IntoIterator<Item = u8>) {
    let connected = FileBroker::new(path).connect().await.expect("file opens");
    let publisher = connected.publisher();
    for payload in payloads {
        publisher
            .publish(OutgoingMessage::new(stream, [payload].as_slice()), None)
            .await
            .expect("publish succeeds");
    }
    connected.shutdown().await.expect("shutdown succeeds");
}

/// The next delivery, or a failure naming what was being waited for.
pub(crate) async fn next_payload<S>(stream: &mut S, what: &str) -> (u8, FilePosition)
where
    S: futures::Stream<Item = Result<FileMessage, SeaFileError>> + Unpin,
{
    let message = tokio::time::timeout(RECV_TIMEOUT, stream.next())
        .await
        .unwrap_or_else(|_| panic!("{what}: a delivery must arrive"))
        .unwrap_or_else(|| panic!("{what}: the stream must stay open"))
        .unwrap_or_else(|e| panic!("{what}: the delivery must be ok, got {e}"));
    (message.payload()[0], message.position())
}

/// Milliseconds since the Unix epoch, the unit [`FilePosition::timestamp`] takes.
pub(crate) fn now_millis() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("the clock is after the epoch")
            .as_millis(),
    )
    .expect("milliseconds fit in a u64")
}

/// Opens a replay of `path`'s `orders` key over a fresh connection.
pub(crate) async fn replay(path: &str) -> (ConnectedFileBroker, FileSubscriber) {
    let connected = FileBroker::new(path)
        .existing_only()
        .connect()
        .await
        .expect("file reopens");
    let subscriber = connected
        .subscribe_stream(FileStream::new("orders").replay())
        .await
        .expect("replay opens");
    (connected, subscriber)
}

/// The end of a replay, or a failure naming what was being waited for.
pub(crate) async fn replay_end<S>(stream: &mut S, what: &str)
where
    S: futures::Stream<Item = Result<FileMessage, SeaFileError>> + Unpin,
{
    let end = tokio::time::timeout(RECV_TIMEOUT, stream.next())
        .await
        .unwrap_or_else(|_| panic!("{what}: the replay must end"));
    assert!(end.is_none(), "{what}: the replay ends, got {end:?}");
}

/// How many messages each stream key holds where a neighbour must have a backlog: more than the
/// reader two live subscriptions share fetches ahead of them.
pub(crate) const BACKLOG: u32 = 3000;

/// Publishes `numbers` to each of `streams`, alternating, so every key is written the same way.
pub(crate) async fn publish_numbers(
    connected: &ConnectedFileBroker,
    streams: &[&str],
    numbers: std::ops::Range<u32>,
) {
    let publisher = connected.publisher();
    for number in numbers {
        for stream in streams {
            publisher
                .publish(OutgoingMessage::new(stream, &number.to_be_bytes()), None)
                .await
                .expect("publish succeeds");
        }
    }
}

/// The numbers of the next `count` deliveries.
pub(crate) async fn next_numbers<S>(stream: &mut S, count: usize, what: &str) -> Vec<u32>
where
    S: futures::Stream<Item = Result<FileMessage, SeaFileError>> + Unpin,
{
    let mut numbers = Vec::with_capacity(count);
    while numbers.len() < count {
        let message = tokio::time::timeout(RECV_TIMEOUT, stream.next())
            .await
            .unwrap_or_else(|_| panic!("{what}: delivery {} must arrive", numbers.len()))
            .unwrap_or_else(|| panic!("{what}: the stream must stay open"))
            .unwrap_or_else(|e| panic!("{what}: the delivery must be ok, got {e}"));
        let payload = <[u8; 4]>::try_from(message.payload())
            .unwrap_or_else(|_| panic!("{what}: not ours: {:?}", message.payload()));
        numbers.push(u32::from_be_bytes(payload));
    }
    numbers
}

pub(crate) async fn seek_returns(seeker: &FileSeeker, to: FilePosition) {
    tokio::time::timeout(RECV_TIMEOUT, seeker.seek(to))
        .await
        .expect("the seek must return")
        .expect("the seek is accepted");
}
