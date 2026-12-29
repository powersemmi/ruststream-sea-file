//! Sequence positions in a file that holds several stream keys.

use crate::common;
use crate::file_support::{BACKLOG, RECV_TIMEOUT, next_numbers, publish_numbers, seek_returns};

use futures::StreamExt;
#[cfg(feature = "testing")]
use ruststream::testing::InProcess;
use ruststream::{Broker, ConnectedBroker, Seekable, Seeker, Subscriber};
use ruststream_sea_file::{
    ConnectedFileBroker, FileBroker, FilePosition, FileStream, FileSubscriber,
};
use std::pin::pin;

/// Writes the runs of one file in order: each run is a stream key and the numbers it gets, which
/// for a key written from one are also the sequences the file gives them.
async fn write_runs(connected: &ConnectedFileBroker, runs: &[(&str, std::ops::Range<u32>)]) {
    for (stream, numbers) in runs {
        publish_numbers(connected, &[stream], numbers.clone()).await;
    }
}

/// Opens a subscription of `stream`, live or as a replay.
async fn open(connected: &ConnectedFileBroker, stream: &str, replaying: bool) -> FileSubscriber {
    let descriptor = FileStream::new(stream);
    let descriptor = if replaying {
        descriptor.replay()
    } else {
        descriptor
    };
    connected
        .subscribe_stream(descriptor)
        .await
        .expect("subscription opens")
}

/// A sequence this key never wrote is refused, though another key of the file carries it, and the
/// subscription reads on.
#[test]
fn a_sequence_only_another_key_carries_is_refused() {
    common::on_a_file(async {
        let short = ("b", 1..4);
        let long = ("a", 1..BACKLOG + 1);
        for runs in [[short.clone(), long.clone()], [long, short]] {
            for replaying in [false, true] {
                let what = format!("{} first, replay {replaying}", runs[0].0);
                let path = common::tmp_path("other-key-refused");
                let connected = FileBroker::new(&path).connect().await.expect("file opens");
                write_runs(&connected, &runs).await;
                let mut b = open(&connected, "b", replaying).await;
                let seeker = b.seeker();
                let mut stream = pin!(b.stream());

                tokio::time::timeout(RECV_TIMEOUT, seeker.seek(FilePosition::sequence(99)))
                    .await
                    .unwrap_or_else(|_| panic!("{what}: the seek must return"))
                    .expect_err(&format!("{what}: b never wrote that sequence"));

                if replaying {
                    assert_eq!(next_numbers(&mut stream, 3, &what).await, [1, 2, 3]);
                    let end = tokio::time::timeout(RECV_TIMEOUT, stream.next())
                        .await
                        .unwrap_or_else(|_| panic!("{what}: the replay must end"));
                    assert!(end.is_none(), "{what}: the replay ends, got {end:?}");
                } else {
                    publish_numbers(&connected, &["b"], 4..5).await;
                    assert_eq!(next_numbers(&mut stream, 1, &what).await, [4], "{what}");
                }

                connected.shutdown().await.expect("shutdown succeeds");
                let _ = std::fs::remove_file(&path);
            }
        }
    });
}

/// A sequence is looked for among this key's messages, though another key written earlier got
/// there first.
#[test]
fn a_sequence_seek_passes_over_an_earlier_key_that_holds_the_same_numbers() {
    common::on_a_file(async {
        for replaying in [false, true] {
            let what = format!("replay {replaying}");
            let path = common::tmp_path("earlier-key");
            let connected = FileBroker::new(&path).connect().await.expect("file opens");
            write_runs(&connected, &[("b", 1..11), ("a", 1..11)]).await;
            let mut a = open(&connected, "a", replaying).await;
            let seeker = a.seeker();
            let mut stream = pin!(a.stream());

            seek_returns(&seeker, FilePosition::sequence(5)).await;
            assert_eq!(
                next_numbers(&mut stream, 6, &what).await,
                [5, 6, 7, 8, 9, 10],
                "{what}"
            );

            connected.shutdown().await.expect("shutdown succeeds");
            let _ = std::fs::remove_file(&path);
        }
    });
}

/// The sequence the next append of a key carries, while another key is far past it: a live
/// subscription waits for the append and a replay ends.
#[test]
fn a_seek_to_the_next_sequence_is_not_answered_by_a_key_far_ahead() {
    common::on_a_file(async {
        for replaying in [false, true] {
            let what = format!("replay {replaying}");
            let path = common::tmp_path("key-far-ahead");
            let connected = FileBroker::new(&path).connect().await.expect("file opens");
            write_runs(&connected, &[("a", 1..BACKLOG + 1), ("b", 1..4)]).await;
            let mut b = open(&connected, "b", replaying).await;
            let seeker = b.seeker();
            let mut stream = pin!(b.stream());

            seek_returns(&seeker, FilePosition::sequence(4)).await;
            if replaying {
                let end = tokio::time::timeout(RECV_TIMEOUT, stream.next())
                    .await
                    .unwrap_or_else(|_| panic!("{what}: the replay must end"));
                assert!(end.is_none(), "{what}: the replay ends, got {end:?}");
            } else {
                publish_numbers(&connected, &["b"], 4..5).await;
                assert_eq!(next_numbers(&mut stream, 1, &what).await, [4], "{what}");
            }

            connected.shutdown().await.expect("shutdown succeeds");
            let _ = std::fs::remove_file(&path);
        }
    });
}

/// Forward and backward seeks among keys written unevenly: five messages of `a` follow each
/// message of `b`, so `a` reaches any sequence long before `b` does.
#[test]
fn sequence_seeks_both_ways_among_unevenly_written_keys() {
    common::on_a_file(async {
        for replaying in [false, true] {
            let what = format!("replay {replaying}");
            let path = common::tmp_path("uneven");
            let connected = FileBroker::new(&path).connect().await.expect("file opens");
            for round in 0..20 {
                let b = round + 1..round + 2;
                let a = round * 5 + 1..round * 5 + 6;
                write_runs(&connected, &[("b", b), ("a", a)]).await;
            }
            let mut b = open(&connected, "b", replaying).await;
            let seeker = b.seeker();
            let mut stream = pin!(b.stream());

            seek_returns(&seeker, FilePosition::sequence(15)).await;
            assert_eq!(
                next_numbers(&mut stream, 6, &what).await,
                [15, 16, 17, 18, 19, 20],
                "{what}"
            );
            seek_returns(&seeker, FilePosition::sequence(3)).await;
            assert_eq!(
                next_numbers(&mut stream, 3, &what).await,
                [3, 4, 5],
                "{what}"
            );

            connected.shutdown().await.expect("shutdown succeeds");
            let _ = std::fs::remove_file(&path);
        }
    });
}

/// A live subscription of a key nothing was written to yet, on an empty file and on one that holds
/// another key: every position such a key has is accepted, and each append arrives once.
#[test]
fn a_live_seek_of_a_key_nothing_was_written_to_waits_for_the_first_append() {
    common::on_a_file(async {
        for other_key in [0, 3] {
            for (label, to) in [
                ("beginning", FilePosition::beginning()),
                ("end", FilePosition::end()),
                ("sequence 1", FilePosition::sequence(1)),
            ] {
                let what = format!("{label}, {other_key} of another key");
                let path = common::tmp_path("nothing-written");
                let connected = FileBroker::new(&path).connect().await.expect("file opens");
                write_runs(&connected, &[("other", 0..other_key)]).await;
                let mut subscriber = open(&connected, "orders", false).await;
                let seeker = subscriber.seeker();
                let mut stream = pin!(subscriber.stream());

                seek_returns(&seeker, to).await;
                publish_numbers(&connected, &["orders"], 1..2).await;
                assert_eq!(next_numbers(&mut stream, 1, &what).await, [1], "{what}");
                publish_numbers(&connected, &["orders"], 2..3).await;
                assert_eq!(next_numbers(&mut stream, 1, &what).await, [2], "{what}");

                connected.shutdown().await.expect("shutdown succeeds");
                let _ = std::fs::remove_file(&path);
            }
        }
    });
}

/// What the live subscriptions of a two-key file answer to sequence seeks: whether each was
/// accepted, and what arrived after it and one more append.
#[cfg(feature = "testing")]
async fn answers_to_sequence_seeks(connected: ConnectedFileBroker) -> Vec<(bool, Vec<u32>)> {
    let mut answers = Vec::new();
    write_runs(&connected, &[("b", 1..4), ("a", 1..11)]).await;
    for (stream, to, arrives, next) in [
        // `b` never wrote this; `a` did.
        ("b", 9, 1, 4),
        // Both wrote this, `b` first.
        ("a", 3, 9, 11),
        // The next append of `b`, which `a` is far past.
        ("b", 5, 1, 5),
    ] {
        let mut subscriber = open(&connected, stream, false).await;
        let seeker = subscriber.seeker();
        let mut deliveries = pin!(subscriber.stream());
        let accepted = tokio::time::timeout(RECV_TIMEOUT, seeker.seek(FilePosition::sequence(to)))
            .await
            .expect("the seek must return")
            .is_ok();
        publish_numbers(&connected, &[stream], next..next + 1).await;
        answers.push((
            accepted,
            next_numbers(&mut deliveries, arrives, stream).await,
        ));
    }
    connected.shutdown().await.expect("shutdown succeeds");
    answers
}

/// The in-process mode answers sequence seeks among several keys as a stream file does.
#[cfg(feature = "testing")]
#[test]
fn sequence_seeks_among_keys_answer_the_same_in_process() {
    common::on_a_file(async {
        let path = common::tmp_path("both-modes-seek");
        let on_a_file =
            answers_to_sequence_seeks(FileBroker::new(&path).connect().await.expect("file opens"))
                .await;
        let in_process = answers_to_sequence_seeks(
            FileBroker::new(&path)
                .connect_in_process()
                .await
                .expect("connects"),
        )
        .await;
        assert_eq!(
            on_a_file,
            [
                (false, vec![4]),
                (true, vec![3, 4, 5, 6, 7, 8, 9, 10, 11]),
                (true, vec![5]),
            ]
        );
        assert_eq!(in_process, on_a_file);
        let _ = std::fs::remove_file(&path);
    });
}
