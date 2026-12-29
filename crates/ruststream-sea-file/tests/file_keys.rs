//! Sequence and timestamp positions in a file that holds several stream keys.

use crate::common;
use crate::file_support::{
    BACKLOG, RECV_TIMEOUT, next_numbers, now_millis, publish_numbers, seek_returns,
};

use futures::StreamExt;
#[cfg(feature = "testing")]
use ruststream::testing::InProcess;
use ruststream::{
    Broker, ConnectedBroker, OutgoingMessage, Publisher, Seekable, Seeker, Subscriber,
};
use ruststream_sea_file::{
    ConnectedFileBroker, FileBroker, FilePosition, FileStream, FileSubscriber,
};
use std::pin::pin;
use std::time::Duration;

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

/// A run that ended with an end-of-stream mark leaves it between its messages and those of the next
/// run. A sequence written behind it is found there, whether or not another key got to that number
/// before the mark, and one past the next append is still refused.
#[test]
fn a_sequence_behind_an_end_of_stream_mark_is_found_among_several_keys() {
    common::on_a_file(async {
        for ahead in [0, 5] {
            for replaying in [false, true] {
                let what = format!("{ahead} of another key, replay {replaying}");
                let path = common::tmp_path("behind-the-mark");
                let broker = FileBroker::new(&path).end_with_eos();
                let connected = broker.connect().await.expect("file opens");
                write_runs(&connected, &[("a", 1..ahead + 1), ("b", 1..4)]).await;
                connected.shutdown().await.expect("shutdown succeeds");

                let connected = FileBroker::new(&path).connect().await.expect("reopens");
                write_runs(&connected, &[("b", 4..6)]).await;
                let mut b = open(&connected, "b", replaying).await;
                let seeker = b.seeker();
                let mut stream = pin!(b.stream());

                seeker
                    .seek(FilePosition::sequence(7))
                    .await
                    .expect_err(&what);
                seeker.seek(FilePosition::sequence(5)).await.expect(&what);
                assert_eq!(next_numbers(&mut stream, 1, &what).await, [5], "{what}");

                connected.shutdown().await.expect("shutdown succeeds");
                let _ = std::fs::remove_file(&path);
            }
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

/// An instant after which only another key was written is accepted: a subscription passes over the
/// older messages of its own key and waits for the next one.
#[test]
fn an_instant_only_another_key_is_past_waits_for_the_next_append() {
    common::on_a_file(async {
        let path = common::tmp_path("other-key-instant");
        let connected = FileBroker::new(&path).connect().await.expect("file opens");
        // Both are there from before the first message, so what the seek passes over is unread.
        let mut a = open(&connected, "a", false).await;
        let mut b = open(&connected, "b", false).await;
        write_runs(&connected, &[("a", 1..3), ("b", 1..3)]).await;
        // Stamps are kept to the millisecond, so the instant needs one of its own.
        tokio::time::sleep(Duration::from_millis(5)).await;
        let instant = FilePosition::timestamp(now_millis());
        tokio::time::sleep(Duration::from_millis(5)).await;
        write_runs(&connected, &[("a", 3..5)]).await;

        seek_returns(&a.seeker(), instant).await;
        seek_returns(&b.seeker(), instant).await;
        write_runs(&connected, &[("a", 5..6), ("b", 3..4)]).await;

        assert_eq!(next_numbers(&mut pin!(a.stream()), 3, "a").await, [3, 4, 5]);
        assert_eq!(next_numbers(&mut pin!(b.stream()), 1, "b").await, [3]);

        connected.shutdown().await.expect("shutdown succeeds");
        let _ = std::fs::remove_file(&path);
    });
}

/// The same where the other key's later message is long and lies across the file's last beacon: how
/// the file's bytes fall does not change the answer. An instant later than every message is
/// refused there too, and the subscription reads on.
#[test]
fn an_instant_only_another_key_is_past_is_accepted_wherever_its_message_lies() {
    common::on_a_file(async {
        // The lengths of what the other key gets after the instant.
        for later in [vec![100], vec![1500], vec![9000], vec![1500, 1500]] {
            let what = format!("{later:?}");
            let path = common::tmp_path("other-key-long");
            let connected = FileBroker::new(&path)
                .beacon_interval(1024)
                .connect()
                .await
                .expect("file opens");
            let mut b = open(&connected, "b", false).await;
            write_runs(&connected, &[("b", 1..3)]).await;
            // Stamps are kept to the millisecond, so the instant needs one of its own.
            tokio::time::sleep(Duration::from_millis(5)).await;
            let instant = FilePosition::timestamp(now_millis());
            tokio::time::sleep(Duration::from_millis(5)).await;
            for length in later {
                connected
                    .publisher()
                    .publish(OutgoingMessage::new("a", &vec![7; length]), None)
                    .await
                    .expect("publish succeeds");
            }

            let seeker = b.seeker();
            seeker.seek(instant).await.expect(&what);
            let ahead = FilePosition::timestamp(now_millis() + 60_000);
            seeker.seek(ahead).await.expect_err(&what);
            write_runs(&connected, &[("b", 3..4)]).await;
            assert_eq!(next_numbers(&mut pin!(b.stream()), 1, &what).await, [3]);

            connected.shutdown().await.expect("shutdown succeeds");
            let _ = std::fs::remove_file(&path);
        }
    });
}
