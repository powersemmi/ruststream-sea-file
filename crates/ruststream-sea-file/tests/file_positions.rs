//! Every position a stream file accepts, applied to a real stream file.
//!
//! The conformance seeking suite covers the position a delivery reports: it captures one and
//! seeks back to it, which is the portable half of the contract. The other three forms are this
//! transport's own vocabulary - the start of the retained file, its tip, and an instant - and
//! nothing proved they reach the client's rewind correctly, nor what the numbers in a captured
//! position mean. That is what this file is for, so each test drives a real file and reads the
//! deliveries the file gives back.
//!
//! One shared runtime, for the reason `common` gives: the file client's producer dispatcher is
//! process-wide and outlives no per-test runtime.

use crate::common;

use std::pin::pin;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::StreamExt;
use ruststream::{
    Broker, ConnectedBroker, IncomingMessage, OutgoingMessage, Positioned, Publisher, Seekable,
    Seeker, Subscriber,
};
use ruststream_sea_file::{
    ConnectedFileBroker, FileBroker, FileMessage, FilePosition, FileSeeker, FileStream,
    FileSubscriber, SeaFileError,
};

const RECV_TIMEOUT: Duration = Duration::from_secs(10);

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
fn now_millis() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("the clock is after the epoch")
            .as_millis(),
    )
    .expect("milliseconds fit in a u64")
}

/// What a captured position actually holds, and what a literal
/// [`FilePosition::sequence`] therefore means: the file numbers each stream key from one and
/// keeps counting when a later connection appends to it.
///
/// The number reaches services - it is the delivery's position and the `stream-sequence` header -
/// so a service that logs it, or resumes from one it stored, depends on this.
#[test]
fn the_file_numbers_a_stream_key_from_one_and_keeps_counting_across_a_reopen() {
    common::on_a_file(async {
        let path = common::tmp_path("numbering");
        record(&path, "orders", 1..=3).await;
        // A second connection over the same file: the numbering continues rather than restarting.
        record(&path, "orders", 4..=5).await;

        let connected = FileBroker::new(&path)
            .existing_only()
            .connect()
            .await
            .expect("file reopens");
        let mut subscriber = connected
            .subscribe_stream(FileStream::new("orders"))
            .await
            .expect("subscription opens");
        let seeker = subscriber.seeker();
        let mut stream = pin!(subscriber.stream());
        seeker
            .seek(FilePosition::beginning())
            .await
            .expect("seeking to the start of the file succeeds");

        let mut seen = Vec::new();
        for _ in 0..5 {
            seen.push(next_payload(&mut stream, "numbering").await);
        }
        assert_eq!(
            seen,
            vec![
                (1, FilePosition::sequence(1)),
                (2, FilePosition::sequence(2)),
                (3, FilePosition::sequence(3)),
                (4, FilePosition::sequence(4)),
                (5, FilePosition::sequence(5)),
            ],
        );

        connected.shutdown().await.expect("shutdown succeeds");
        let _ = std::fs::remove_file(&path);
    });
}

/// The start of the retained file, and with it the durability the transport is for: a connection
/// that ended left the messages on disk, and a later one reads them all back.
#[test]
fn the_beginning_position_replays_what_an_earlier_connection_left_on_disk() {
    common::on_a_file(async {
        let path = common::tmp_path("beginning");
        record(&path, "orders", 1..=3).await;

        let connected = FileBroker::new(&path)
            .existing_only()
            .connect()
            .await
            .expect("file reopens");
        let mut subscriber = connected
            .subscribe_stream(FileStream::new("orders"))
            .await
            .expect("subscription opens");
        let seeker = subscriber.seeker();
        let mut stream = pin!(subscriber.stream());

        seeker
            .seek(FilePosition::beginning())
            .await
            .expect("seeking to the start of the file succeeds");
        for expected in 1..=3u8 {
            let (payload, _) = next_payload(&mut stream, "beginning").await;
            assert_eq!(payload, expected, "the retained file replays in order");
        }

        connected.shutdown().await.expect("shutdown succeeds");
        let _ = std::fs::remove_file(&path);
    });
}

/// A literal sequence, the form a service writes when it resumes from a position it stored: the
/// message with that number comes back, and the rest of the file follows it in order.
#[test]
fn a_literal_sequence_position_resumes_at_that_message() {
    common::on_a_file(async {
        let path = common::tmp_path("sequence");
        record(&path, "orders", 1..=4).await;

        let connected = FileBroker::new(&path)
            .existing_only()
            .connect()
            .await
            .expect("file reopens");
        let mut subscriber = connected
            .subscribe_stream(FileStream::new("orders"))
            .await
            .expect("subscription opens");
        let seeker = subscriber.seeker();
        let mut stream = pin!(subscriber.stream());

        seeker
            .seek(FilePosition::sequence(3))
            .await
            .expect("seeking to a sequence succeeds");
        // Inclusive: the message numbered 3 is redelivered, not skipped.
        assert_eq!(next_payload(&mut stream, "sequence").await.0, 3);
        assert_eq!(next_payload(&mut stream, "sequence").await.0, 4);

        connected.shutdown().await.expect("shutdown succeeds");
        let _ = std::fs::remove_file(&path);
    });
}

/// The tip of the stream: what the file already held is behind the subscription, and what a
/// producer writes next is not.
#[test]
fn the_end_position_leaves_the_retained_file_behind() {
    common::on_a_file(async {
        let path = common::tmp_path("end");
        record(&path, "orders", 1..=3).await;

        let connected = FileBroker::new(&path)
            .existing_only()
            .connect()
            .await
            .expect("file reopens");
        let mut subscriber = connected
            .subscribe_stream(FileStream::new("orders"))
            .await
            .expect("subscription opens");
        let seeker = subscriber.seeker();
        let publisher = connected.publisher();
        let mut stream = pin!(subscriber.stream());

        // Back to the start first, so the jump to the tip has something to skip over.
        seeker
            .seek(FilePosition::beginning())
            .await
            .expect("seeking to the start of the file succeeds");
        assert_eq!(next_payload(&mut stream, "end: replay").await.0, 1);

        seeker
            .seek(FilePosition::end())
            .await
            .expect("seeking to the tip succeeds");
        publisher
            .publish(OutgoingMessage::new("orders", [9u8].as_slice()), None)
            .await
            .expect("publish succeeds");

        // The retained messages 2 and 3 are behind the subscription now; the live one is not.
        assert_eq!(next_payload(&mut stream, "end: live").await.0, 9);

        connected.shutdown().await.expect("shutdown succeeds");
        let _ = std::fs::remove_file(&path);
    });
}

/// An instant the file has messages after: the epoch is before every message the file holds, so
/// the whole file follows it.
#[test]
fn a_timestamp_position_resumes_strictly_after_the_instant() {
    common::on_a_file(async {
        let path = common::tmp_path("timestamp");
        record(&path, "orders", 1..=3).await;

        let connected = FileBroker::new(&path)
            .existing_only()
            .connect()
            .await
            .expect("file reopens");
        let mut subscriber = connected
            .subscribe_stream(FileStream::new("orders"))
            .await
            .expect("subscription opens");
        let seeker = subscriber.seeker();
        let mut stream = pin!(subscriber.stream());

        seeker
            .seek(FilePosition::timestamp(0))
            .await
            .expect("seeking to the epoch succeeds");
        for expected in 1..=3u8 {
            let (payload, _) = next_payload(&mut stream, "timestamp: from the epoch").await;
            assert_eq!(payload, expected);
        }

        connected.shutdown().await.expect("shutdown succeeds");
        let _ = std::fs::remove_file(&path);
    });
}

/// A position past the end of the stream - an instant later than every message, a sequence the
/// file never wrote - is refused, and the subscription ends with it.
///
/// A position past the end is refused and the live subscription stays where it was, however many
/// times it is asked: what the file is given next still arrives.
#[test]
fn a_position_past_the_end_of_the_stream_is_refused_and_the_subscription_reads_on() {
    common::on_a_file(async {
        for refusals in [1, 2] {
            for (label, past_the_end) in [
                // A minute ahead of the clock: nothing the file holds is later than that.
                ("timestamp", FilePosition::timestamp(now_millis() + 60_000)),
                ("sequence", FilePosition::sequence(99)),
            ] {
                let path = common::tmp_path("past-the-end");
                record(&path, "orders", 1..=3).await;

                let connected = FileBroker::new(&path)
                    .existing_only()
                    .connect()
                    .await
                    .expect("file reopens");
                let mut subscriber = connected
                    .subscribe_stream(FileStream::new("orders"))
                    .await
                    .expect("subscription opens");
                let seeker = subscriber.seeker();
                let mut stream = pin!(subscriber.stream());

                for _ in 0..refusals {
                    let refused = tokio::time::timeout(RECV_TIMEOUT, seeker.seek(past_the_end))
                        .await
                        .unwrap_or_else(|_| panic!("{label}: the seek must return"))
                        .expect_err(&format!("{label}: a position past the end must be refused"));
                    assert!(
                        matches!(refused, SeaFileError::Seek { ref stream, .. } if stream == "orders"),
                        "{label}: a refused seek must name the subscription, got {refused:?}",
                    );
                }

                connected
                    .publisher()
                    .publish(OutgoingMessage::new("orders", [4u8].as_slice()), None)
                    .await
                    .expect("publish succeeds");
                assert_eq!(next_payload(&mut stream, label).await.0, 4);

                connected.shutdown().await.expect("shutdown succeeds");
                let _ = std::fs::remove_file(&path);
            }
        }
    });
}

/// A millisecond count no instant answers to is refused, and the subscription is left where it
/// was rather than somewhere unpredictable.
#[test]
fn a_timestamp_outside_the_representable_range_is_refused() {
    common::on_a_file(async {
        let path = common::tmp_path("timestamp-invalid");
        record(&path, "orders", 1..=2).await;

        let connected = FileBroker::new(&path)
            .existing_only()
            .connect()
            .await
            .expect("file reopens");
        let mut subscriber = connected
            .subscribe_stream(FileStream::new("orders"))
            .await
            .expect("subscription opens");
        let seeker = subscriber.seeker();
        let publisher = connected.publisher();
        let mut stream = pin!(subscriber.stream());

        let refused = seeker
            .seek(FilePosition::timestamp(u64::MAX))
            .await
            .expect_err("a millisecond count no instant answers to must be refused");
        assert!(
            matches!(refused, SeaFileError::Invalid(ref why) if why.contains("valid timestamp")),
            "a refused instant must name itself, got {refused:?}",
        );

        // The subscription is still the live one it was, so a publish still reaches it.
        publisher
            .publish(OutgoingMessage::new("orders", [9u8].as_slice()), None)
            .await
            .expect("publish succeeds");
        assert_eq!(next_payload(&mut stream, "after a refused seek").await.0, 9);

        connected.shutdown().await.expect("shutdown succeeds");
        let _ = std::fs::remove_file(&path);
    });
}

/// Opens a replay of `path`'s `orders` key over a fresh connection.
async fn replay(path: &str) -> (ConnectedFileBroker, FileSubscriber) {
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
async fn replay_end<S>(stream: &mut S, what: &str)
where
    S: futures::Stream<Item = Result<FileMessage, SeaFileError>> + Unpin,
{
    let end = tokio::time::timeout(RECV_TIMEOUT, stream.next())
        .await
        .unwrap_or_else(|_| panic!("{what}: the replay must end"));
    assert!(end.is_none(), "{what}: the replay ends, got {end:?}");
}

/// A replay that has read the whole file is still a subscription: a seek moves it back, and the
/// file is delivered again from there.
#[test]
fn a_seek_after_a_replay_ended_replays_from_the_new_position() {
    common::on_a_file(async {
        let path = common::tmp_path("replay-ended");
        record(&path, "orders", 1..=3).await;

        let (connected, mut subscriber) = replay(&path).await;
        let seeker = subscriber.seeker();
        let mut stream = pin!(subscriber.stream());
        for expected in 1..=3u8 {
            assert_eq!(next_payload(&mut stream, "first pass").await.0, expected);
        }
        replay_end(&mut stream, "first pass").await;

        seeker
            .seek(FilePosition::sequence(2))
            .await
            .expect("seeking a replay that reached the end succeeds");
        for expected in 2..=3u8 {
            assert_eq!(next_payload(&mut stream, "second pass").await.0, expected);
        }
        replay_end(&mut stream, "second pass").await;

        connected.shutdown().await.expect("shutdown succeeds");
        let _ = std::fs::remove_file(&path);
    });
}

/// A refused seek leaves a replay where it was: what it had already read is still delivered, and
/// the rest of the file after it.
#[test]
fn a_refused_seek_leaves_a_replay_where_it_was() {
    common::on_a_file(async {
        let path = common::tmp_path("replay-refused");
        record(&path, "orders", 1..=3).await;

        let (connected, mut subscriber) = replay(&path).await;
        let seeker = subscriber.seeker();
        let mut stream = pin!(subscriber.stream());
        assert_eq!(next_payload(&mut stream, "before the seek").await.0, 1);

        seeker
            .seek(FilePosition::sequence(99))
            .await
            .expect_err("no message carries that sequence");
        for expected in 2..=3u8 {
            assert_eq!(
                next_payload(&mut stream, "after the seek").await.0,
                expected
            );
        }
        replay_end(&mut stream, "after the seek").await;

        connected.shutdown().await.expect("shutdown succeeds");
        let _ = std::fs::remove_file(&path);
    });
}

/// More messages than the subscription buffers: a handler that seeks while the rest of the file
/// waits for room still moves the subscription.
#[test]
fn a_seek_moves_a_subscription_with_a_backlog_larger_than_its_buffer() {
    const BACKLOG: u8 = 200;
    common::on_a_file(async {
        let path = common::tmp_path("backlog");
        record(&path, "orders", 1..=BACKLOG).await;

        let (connected, mut subscriber) = replay(&path).await;
        let seeker = subscriber.seeker();
        let mut stream = pin!(subscriber.stream());
        assert_eq!(next_payload(&mut stream, "before the seek").await.0, 1);

        tokio::time::timeout(RECV_TIMEOUT, seeker.seek(FilePosition::sequence(150)))
            .await
            .expect("a seek under a backlog completes")
            .expect("the seek succeeds");
        for expected in 150..=BACKLOG {
            assert_eq!(
                next_payload(&mut stream, "after the seek").await.0,
                expected
            );
        }
        replay_end(&mut stream, "after the seek").await;

        connected.shutdown().await.expect("shutdown succeeds");
        let _ = std::fs::remove_file(&path);
    });
}

/// How many messages each stream key holds where a neighbour must have a backlog: more than the
/// reader two live subscriptions share fetches ahead of them.
const BACKLOG: u32 = 3000;

/// Publishes `numbers` to each of `streams`, alternating, so every key is written the same way.
async fn publish_numbers(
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
async fn next_numbers<S>(stream: &mut S, count: usize, what: &str) -> Vec<u32>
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

async fn seek_returns(seeker: &FileSeeker, to: FilePosition) {
    tokio::time::timeout(RECV_TIMEOUT, seeker.seek(to))
        .await
        .expect("the seek must return")
        .expect("the seek is accepted");
}

/// Two live subscriptions on one file: `a` seeks, and `b`, which has read `read_before` of the
/// backlog by then, is owed every message once.
async fn a_neighbour_of_a_seek(to: FilePosition, read_before: u32) {
    let path = common::tmp_path("seek-neighbour");
    let connected = FileBroker::new(&path).connect().await.expect("file opens");
    let mut b = connected
        .subscribe_stream(FileStream::new("b"))
        .await
        .expect("subscribe b");
    let mut a = connected
        .subscribe_stream(FileStream::new("a"))
        .await
        .expect("subscribe a");
    publish_numbers(&connected, &["a", "b"], 0..BACKLOG).await;

    let seeker = a.seeker();
    let mut a_stream = pin!(a.stream());
    let mut b_stream = pin!(b.stream());
    // The shared reader is past these, so both subscriptions have it behind them.
    let mut got_b = next_numbers(&mut b_stream, read_before as usize, "b before").await;
    assert_eq!(
        next_numbers(&mut a_stream, 5, "a before").await,
        [0, 1, 2, 3, 4]
    );

    seek_returns(&seeker, to).await;

    // What the file is given after the seek reaches both.
    publish_numbers(&connected, &["a", "b"], BACKLOG..BACKLOG + 3).await;
    got_b.extend(
        next_numbers(
            &mut b_stream,
            (BACKLOG + 3 - read_before) as usize,
            "b after",
        )
        .await,
    );
    assert_eq!(got_b, (0..BACKLOG + 3).collect::<Vec<_>>());

    let first = if to == FilePosition::end() {
        BACKLOG
    } else {
        0
    };
    assert_eq!(
        next_numbers(&mut a_stream, (BACKLOG + 3 - first) as usize, "a after").await,
        (first..BACKLOG + 3).collect::<Vec<_>>()
    );

    connected.shutdown().await.expect("shutdown succeeds");
    let _ = std::fs::remove_file(&path);
}

#[test]
fn a_seek_leaves_a_neighbour_that_read_nothing_where_it_was() {
    common::on_a_file(a_neighbour_of_a_seek(FilePosition::beginning(), 0));
    common::on_a_file(a_neighbour_of_a_seek(FilePosition::end(), 0));
}

#[test]
fn a_seek_leaves_a_neighbour_that_is_behind_where_it_was() {
    common::on_a_file(a_neighbour_of_a_seek(
        FilePosition::beginning(),
        BACKLOG / 2,
    ));
    common::on_a_file(a_neighbour_of_a_seek(FilePosition::end(), BACKLOG / 2));
}

#[test]
fn a_seek_beside_a_neighbour_that_read_everything_returns() {
    common::on_a_file(a_neighbour_of_a_seek(FilePosition::beginning(), BACKLOG));
    common::on_a_file(a_neighbour_of_a_seek(FilePosition::end(), BACKLOG));
}

/// The neighbour reads while the file grows and the other subscription seeks twice in a row.
#[test]
fn quick_seeks_on_a_growing_file_leave_a_reading_neighbour_whole() {
    common::on_a_file(async {
        let path = common::tmp_path("seek-growing");
        let connected = FileBroker::new(&path).connect().await.expect("file opens");
        let mut b = connected
            .subscribe_stream(FileStream::new("b"))
            .await
            .expect("subscribe b");
        let mut a = connected
            .subscribe_stream(FileStream::new("a"))
            .await
            .expect("subscribe a");
        publish_numbers(&connected, &["a", "b"], 0..BACKLOG).await;
        let seeker = a.seeker();
        let mut a_stream = pin!(a.stream());
        let mut b_stream = pin!(b.stream());

        let ((), got_b, ()) = tokio::join!(
            publish_numbers(&connected, &["a", "b"], BACKLOG..2 * BACKLOG),
            next_numbers(&mut b_stream, 2 * BACKLOG as usize, "b"),
            async {
                seek_returns(&seeker, FilePosition::end()).await;
                seek_returns(&seeker, FilePosition::beginning()).await;
            },
        );
        assert_eq!(got_b, (0..2 * BACKLOG).collect::<Vec<_>>());
        // From the beginning through what was appended during the seeks: no gap and no double.
        assert_eq!(
            next_numbers(&mut a_stream, 2 * BACKLOG as usize, "a").await,
            (0..2 * BACKLOG).collect::<Vec<_>>()
        );

        connected.shutdown().await.expect("shutdown succeeds");
        let _ = std::fs::remove_file(&path);
    });
}

/// `start_at` seeks each subscription as it opens: the second one of a file seeks too.
#[test]
fn every_subscription_of_a_file_can_seek_as_it_opens() {
    common::on_a_file(async {
        let path = common::tmp_path("seek-each");
        record(&path, "orders", 1..=3).await;
        let connected = FileBroker::new(&path).connect().await.expect("file opens");
        let mut opened = Vec::new();
        for _ in 0..3 {
            opened.push(
                connected
                    .subscribe_stream(FileStream::new("orders"))
                    .await
                    .expect("subscription opens"),
            );
        }
        // A service opens its subscriptions before it applies their positions.
        for subscriber in opened.iter().rev() {
            seek_returns(&subscriber.seeker(), FilePosition::beginning()).await;
        }
        for subscriber in &mut opened {
            let mut stream = pin!(subscriber.stream());
            for expected in 1..=3u8 {
                assert_eq!(next_payload(&mut stream, "each").await.0, expected);
            }
        }
        connected.shutdown().await.expect("shutdown succeeds");
        let _ = std::fs::remove_file(&path);
    });
}

/// A dropped subscription lets the file go on a task of the client's own, so the next one opens
/// while the file is still held.
#[test]
fn a_seek_returns_right_after_a_subscription_of_the_file_was_dropped() {
    common::on_a_file(async {
        let path = common::tmp_path("seek-after-drop");
        record(&path, "orders", 1..=3).await;
        let connected = FileBroker::new(&path).connect().await.expect("file opens");
        for _ in 0..100 {
            let earlier = connected
                .subscribe_stream(FileStream::new("orders"))
                .await
                .expect("subscription opens");
            drop(earlier);
            let mut subscriber = connected
                .subscribe_stream(FileStream::new("orders"))
                .await
                .expect("subscription opens again");
            seek_returns(&subscriber.seeker(), FilePosition::beginning()).await;
            let mut stream = pin!(subscriber.stream());
            assert_eq!(next_payload(&mut stream, "after the drop").await.0, 1);
        }
        connected.shutdown().await.expect("shutdown succeeds");
        let _ = std::fs::remove_file(&path);
    });
}

/// The sequence the next append carries is where a service that handled everything resumes: the
/// sought subscription waits there, repeating nothing.
#[test]
fn a_live_seek_to_the_next_sequence_waits_for_the_append() {
    common::on_a_file(async {
        let path = common::tmp_path("next-sequence");
        record(&path, "orders", 1..=3).await;
        let connected = FileBroker::new(&path).connect().await.expect("file opens");
        let mut subscriber = connected
            .subscribe_stream(FileStream::new("orders"))
            .await
            .expect("subscription opens");
        let seeker = subscriber.seeker();
        let mut stream = pin!(subscriber.stream());
        seek_returns(&seeker, FilePosition::sequence(4)).await;
        connected
            .publisher()
            .publish(OutgoingMessage::new("orders", [4u8].as_slice()), None)
            .await
            .expect("publish succeeds");
        assert_eq!(next_payload(&mut stream, "the append").await.0, 4);
        connected.shutdown().await.expect("shutdown succeeds");
        let _ = std::fs::remove_file(&path);
    });
}
