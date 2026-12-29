//! What a seek of one subscription does to the others on its file, and to itself among them.

use crate::common;
use crate::file_support::{
    BACKLOG, next_numbers, next_payload, publish_numbers, record, seek_returns,
};

use ruststream::{Broker, ConnectedBroker, Seekable, Subscriber};
use ruststream_sea_file::{FileBroker, FilePosition, FileStream};
use std::pin::pin;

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
