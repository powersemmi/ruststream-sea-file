//! Positions applied to a stream file another writer is appending to.
//!
//! A reader of such a file meets messages and beacons written in part. The torn files here are cut
//! by hand out of a recorded one: a prefix of it, to which the rest is appended later.

use crate::common;
use crate::file_support::{next_payload, now_millis};

use std::io::Write as _;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use ruststream::{
    Broker, ConnectedBroker, OutgoingMessage, Publisher, Seekable, Seeker, Subscriber,
};
use ruststream_sea_file::{FileBroker, FilePosition, FileStream};

const STREAM: &str = "orders";
const BEACON: u64 = 1024;

/// A recorded file and where each of its messages ends.
struct Recording {
    bytes: Vec<u8>,
    ends: Vec<u64>,
    /// An instant between the first message's stamp and the second's.
    after_first: u64,
}

/// Records one message of each size under [`STREAM`], marked with its number from one.
async fn recording(sizes: &[usize]) -> Recording {
    let bodies = (1_u8..).zip(sizes).map(|(mark, &size)| vec![mark; size]);
    record_bodies(bodies.collect()).await
}

/// Records the bodies under [`STREAM`], one message each.
async fn record_bodies(bodies: Vec<Vec<u8>>) -> Recording {
    record_messages(bodies.into_iter().map(|body| (STREAM, body)).collect()).await
}

/// Records each body under the stream key beside it.
async fn record_messages(messages: Vec<(&str, Vec<u8>)>) -> Recording {
    let path = common::tmp_path("growing-recording");
    let connected = FileBroker::new(&path)
        .beacon_interval(1024)
        .connect()
        .await
        .expect("file opens");
    let publisher = connected.publisher();
    let mut ends = Vec::new();
    let mut after_first = 0;
    for (stream, body) in messages {
        publisher
            .publish(OutgoingMessage::new(stream, body.as_slice()), None)
            .await
            .expect("publish succeeds");
        ends.push(std::fs::metadata(&path).expect("the file exists").len());
        if ends.len() == 1 {
            // Stamps are kept to the millisecond, so the instant needs one of its own.
            tokio::time::sleep(Duration::from_millis(5)).await;
            after_first = now_millis();
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    connected.shutdown().await.expect("shutdown succeeds");
    let bytes = std::fs::read(&path).expect("the file is readable");
    let _ = std::fs::remove_file(&path);
    Recording {
        bytes,
        ends,
        after_first,
    }
}

fn append(path: &str, bytes: &[u8]) {
    std::fs::OpenOptions::new()
        .append(true)
        .open(path)
        .expect("the file opens for appending")
        .write_all(bytes)
        .expect("the append succeeds");
}

/// A live subscription seeks to the end while the third message is in the file up to `cut`, which
/// is given the recording and returns that length. The third message is completed afterwards and a
/// fourth follows: both were still to be appended at the seek.
fn a_seek_to_the_end_of_a_torn_file(sizes: [usize; 4], cut: impl FnOnce(&Recording) -> u64) {
    common::on_a_file(async {
        let recording = recording(&sizes).await;
        let cut = cut(&recording);
        let whole = usize::try_from(recording.ends[1]).expect("fits");
        let cut = usize::try_from(cut).expect("fits");
        assert!(
            whole < cut && (cut as u64) < recording.ends[2],
            "the cut tears the third message"
        );
        let path = common::tmp_path("torn");
        std::fs::write(&path, &recording.bytes[..whole]).expect("the prefix is written");

        let connected = FileBroker::new(&path)
            .existing_only()
            .connect()
            .await
            .expect("file opens");
        let mut subscriber = connected
            .subscribe_stream(FileStream::new(STREAM))
            .await
            .expect("subscription opens");
        let seeker = subscriber.seeker();
        let mut stream = pin!(subscriber.stream());
        append(&path, &recording.bytes[whole..cut]);

        seeker
            .seek(FilePosition::end())
            .await
            .expect("a seek to the end of a file written in part succeeds");
        append(&path, &recording.bytes[cut..]);

        assert_eq!(
            next_payload(&mut stream, "torn: the half written").await.0,
            3
        );
        assert_eq!(next_payload(&mut stream, "torn: the next").await.0, 4);

        connected.shutdown().await.expect("shutdown succeeds");
        let _ = std::fs::remove_file(&path);
    });
}

/// The first beacon at or after `offset`.
fn beacon_after(offset: u64) -> u64 {
    offset.next_multiple_of(BEACON)
}

#[test]
fn a_seek_to_the_end_stops_before_a_message_written_in_part() {
    a_seek_to_the_end_of_a_torn_file([100, 100, 100, 100], |recording| recording.ends[1] + 60);
}

#[test]
fn a_seek_to_the_end_stops_before_a_beacon_written_in_part() {
    a_seek_to_the_end_of_a_torn_file([100, 100, 1500, 100], |recording| {
        beacon_after(recording.ends[1]) + 4
    });
}

#[test]
fn a_seek_to_the_end_stops_before_a_message_torn_past_a_beacon() {
    a_seek_to_the_end_of_a_torn_file([100, 100, 1500, 100], |recording| {
        beacon_after(recording.ends[1]) + 200
    });
}

#[test]
fn a_seek_to_the_end_steps_back_over_every_beacon_of_a_message_written_in_part() {
    a_seek_to_the_end_of_a_torn_file([100, 100, 9000, 100], |recording| {
        beacon_after(recording.ends[1]) + 6 * BEACON + 200
    });
}

/// A search of the client's reads the file's last beacon, so one written in part must not end it.
#[test]
fn a_sequence_or_timestamp_seek_beside_a_beacon_written_in_part_lands() {
    common::on_a_file(async {
        let recording = recording(&[100, 100, 1500]).await;
        let whole = usize::try_from(recording.ends[1]).expect("fits");
        let cut = usize::try_from(beacon_after(recording.ends[1]) + 4).expect("fits");
        for (what, to, first) in [
            ("a retained sequence", FilePosition::sequence(2), 2),
            ("the next sequence", FilePosition::sequence(3), 3),
            (
                "an instant",
                FilePosition::timestamp(recording.after_first),
                2,
            ),
        ] {
            let path = common::tmp_path("torn-search");
            std::fs::write(&path, &recording.bytes[..whole]).expect("the prefix is written");
            let connected = FileBroker::new(&path)
                .existing_only()
                .connect()
                .await
                .expect("file opens");
            let mut subscriber = connected
                .subscribe_stream(FileStream::new(STREAM))
                .await
                .expect("subscription opens");
            let seeker = subscriber.seeker();
            let mut stream = pin!(subscriber.stream());
            append(&path, &recording.bytes[whole..cut]);

            seeker.seek(to).await.expect(what);
            append(&path, &recording.bytes[cut..]);

            for mark in first..=3 {
                assert_eq!(next_payload(&mut stream, what).await.0, mark, "{what}");
            }
            connected.shutdown().await.expect("shutdown succeeds");
            let _ = std::fs::remove_file(&path);
        }
    });
}

/// The same for an instant after which only another key was written: it is accepted, and the next
/// append of the subscription's own key arrives. One later than every message is refused.
#[test]
fn an_instant_only_another_key_is_past_is_accepted_beside_a_beacon_written_in_part() {
    common::on_a_file(async {
        let recording = record_messages(vec![
            ("quiet", vec![1; 100]),
            (STREAM, vec![2; 100]),
            (STREAM, vec![3; 1500]),
            ("quiet", vec![4; 100]),
        ])
        .await;
        let whole = usize::try_from(recording.ends[1]).expect("fits");
        let cut = usize::try_from(beacon_after(recording.ends[1]) + 4).expect("fits");
        let path = common::tmp_path("torn-other-key");
        std::fs::write(&path, &recording.bytes[..whole]).expect("the prefix is written");
        let connected = FileBroker::new(&path)
            .existing_only()
            .connect()
            .await
            .expect("file opens");
        let mut subscriber = connected
            .subscribe_stream(FileStream::new("quiet"))
            .await
            .expect("subscription opens");
        let seeker = subscriber.seeker();
        let mut stream = pin!(subscriber.stream());
        append(&path, &recording.bytes[whole..cut]);

        seeker
            .seek(FilePosition::timestamp(now_millis() + 60_000))
            .await
            .expect_err("no message is later than that");
        seeker
            .seek(FilePosition::timestamp(recording.after_first))
            .await
            .expect("another key has a later message");
        append(&path, &recording.bytes[cut..]);

        assert_eq!(next_payload(&mut stream, "the quiet key").await.0, 4);
        connected.shutdown().await.expect("shutdown succeeds");
        let _ = std::fs::remove_file(&path);
    });
}

/// How many seeks the test below makes. The client's own seek to the end fails it within 50, on
/// every run.
const SEEKS: usize = 100;

#[test]
fn a_seek_to_the_end_lands_on_a_message_while_the_file_grows() {
    common::on_a_file(async {
        let path = common::tmp_path("growing");
        let connected = FileBroker::new(&path)
            .beacon_interval(1024)
            .connect()
            .await
            .expect("file opens");
        let mut subscriber = connected
            .subscribe_stream(FileStream::new(STREAM))
            .await
            .expect("subscription opens");
        let seeker = subscriber.seeker();
        let publisher = connected.publisher();
        let done = Arc::new(AtomicBool::new(false));
        let neighbour = tokio::spawn({
            let publisher = publisher.clone();
            let done = Arc::clone(&done);
            async move {
                while !done.load(Ordering::Relaxed) {
                    publisher
                        .publish(OutgoingMessage::new("other", [0; 200].as_slice()), None)
                        .await
                        .expect("publish succeeds");
                }
            }
        });

        let mut stream = pin!(subscriber.stream());
        // Every seek is asked for a delivery: a reader left inside a message reports nothing
        // until it reads.
        for attempt in 0..SEEKS {
            let what = format!("growing, seek {attempt}");
            seeker.seek(FilePosition::end()).await.expect(&what);
            publisher
                .publish(OutgoingMessage::new(STREAM, [7].as_slice()), None)
                .await
                .expect("publish succeeds");
            assert_eq!(next_payload(&mut stream, &what).await.0, 7);
        }
        done.store(true, Ordering::Relaxed);
        neighbour.await.expect("the neighbour stops");

        connected.shutdown().await.expect("shutdown succeeds");
        let _ = std::fs::remove_file(&path);
    });
}

/// The same through a service. It replays: a live subscription opens through the client's own
/// seek to the end first, which waits on a file torn by hand until the rest is appended.
#[cfg(feature = "testing")]
mod service {
    use super::{STREAM, beacon_after, record_bodies};
    use crate::common;

    use ruststream::testing::TestApp;
    use ruststream_sea_file::file::prelude::*;
    use serde::{Deserialize, Serialize};

    #[derive(Debug, PartialEq, Eq, Outgoing, Serialize, Deserialize)]
    #[outgoing(name = "orders")]
    struct Order {
        id: u64,
    }

    /// Invoices what the file is given after the service starts.
    #[subscriber(FileStream::new(STREAM).replay(), start_at(FilePosition::end()))]
    async fn invoice(order: &Order) -> HandlerOutcome {
        tracing::info!(order.id, "invoiced");
        HandlerOutcome::ack()
    }

    /// The service starts while the third order is in the file up to a beacon written in part.
    #[test]
    fn a_service_starting_at_the_end_of_a_file_written_in_part_starts() {
        common::on_a_file(async {
            let body = |id: u64, pad: usize| {
                format!(r#"{{"id":{id},"pad":"{}"}}"#, "x".repeat(pad)).into_bytes()
            };
            let bodies = vec![body(1, 100), body(2, 100), body(3, 1500)];
            let recording = record_bodies(bodies).await;
            let cut = usize::try_from(beacon_after(recording.ends[1]) + 4).expect("fits");
            let path = common::tmp_path("torn-start");
            std::fs::write(&path, &recording.bytes[..cut]).expect("the prefix is written");

            let service = RustStream::new(AppInfo::new("invoicing", "0.1.0"))
                .with_broker(FileBroker::new(&path).existing_only(), |b| {
                    b.include(invoice)
                });
            let tb = TestApp::start_live(service)
                .await
                .expect("the service starts");
            tb.settle().await.expect("the service settles");

            tb.broker::<FileBroker>()
                .subscriber(STREAM)
                .assert_not_called();
            tb.shutdown().await.expect("shutdown");
            let _ = std::fs::remove_file(&path);
        });
    }
}
