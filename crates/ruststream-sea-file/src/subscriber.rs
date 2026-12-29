//! [`FileSubscriber`]: a stream of deliveries backed by a driver task that also serves
//! repositioning.
//!
//! A driver task owns the reader: seeks arrive as commands, and `next()` feeds the delivery
//! channel. A seek never moves the reader in use. Live subscriptions of a file share one reader
//! inside the client, which the client can only reposition for all of them, and a refused seek
//! leaves a reader unusable. So a seek opens a reader of its own at the target, which takes the
//! old one's place once it got there. Opening one is not cancel-safe, so it runs to completion
//! outside any `select!`.
//!
//! Batches sit on top of that channel rather than in the client, which reads one message at a
//! time; see [`crate::batching`] for why, and for the deadline that closes a partial one.
//!
//! A replay, and a subscription that was sought, read the file themselves rather than through the
//! client's consumer; see [`Reader`] for why.

use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures::Stream;
#[cfg(feature = "testing")]
use futures::future::Either;
use ruststream::{
    AckError, BatchStream, BatchSubscriber, BufferedSubscriber, HeaderMap, IncomingMessage,
    Positioned, Seekable, Seeker, Settle, Subscriber,
};
use sea_streamer_file::{
    FileConsumer, FileErr, FileId, FileSourceType, MessageSource, SeekErr, SeekTarget, StreamMode,
    is_end_of_stream,
};
use sea_streamer_types::{
    Consumer as _, SeqNo, SeqPos, ShardId, SharedMessage, StreamErr, StreamKey, Timestamp,
};
use tokio::runtime::Handle;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, oneshot};

use crate::batching::BATCH_MAX_WAIT;
use crate::envelope::{Envelope, Rs};
use crate::error::{BoxError, SeaFileError, box_err};
#[cfg(feature = "testing")]
use crate::in_process::{FileQueue, LogSeeker};
use crate::message::{FilePosition, SeaMessage};

/// How many undelivered messages may sit between the driver and the consumer.
const CHANNEL_CAPACITY: usize = 64;

pub(crate) struct SeekCmd {
    position: FilePosition,
    done: oneshot::Sender<Result<(), SeaFileError>>,
}

pub(crate) struct Stamped<Env: Envelope> {
    epoch: u64,
    item: Option<Result<SeaMessage<Env>, SeaFileError>>,
}

/// A subscription to one stream key in the file; yields [`FileMessage`]s.
///
/// Dropping the subscriber stops the driver task. The stream also ends on its own when the file
/// does: a replay reaches the end of what was retained, and a live subscription reaches the
/// end-of-stream mark a writer left with
/// [`end_with_eos`](crate::FileBroker::end_with_eos). A replay that ended can still be moved by
/// its seeker until the subscriber is dropped, and its stream then delivers again.
///
/// A handler taking `&[T]` consumes batches of this subscription, and `batch(n)` at the mount
/// site says how large one may be. The client reads one entry at a time, so the batch is
/// assembled here: it holds at most the size the mount site named, and fewer when that is all the
/// file had. A partial batch goes out 10 ms after its first delivery. The
/// [Batches](https://powersemmi.github.io/ruststream-sea-file/latest/components/subscriptions/batches/)
/// page shows it in a service.
///
/// # Examples
///
/// ```
/// use ruststream_sea_file::file::prelude::*;
/// use serde::Deserialize;
///
/// #[derive(Debug, Deserialize)]
/// struct Reading {
///     millivolts: u32,
/// }
///
/// #[subscriber(FileStream::new("readings"))]
/// async fn aggregate(batch: &[Reading]) -> Vec<HandlerOutcome> {
///     let total: u32 = batch.iter().map(|reading| reading.millivolts).sum();
///     tracing::info!(readings = batch.len(), total, "aggregated");
///     batch.iter().map(|_| HandlerOutcome::ack()).collect()
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("readings", "0.1.0"))
///         .with_broker(FileBroker::new("/tmp/readings.ss"), |b| {
///             b.include(aggregate.batch(nonzero!(4)))
///                 .max_attempts(nonzero!(3u32))
///                 .dead_letter("readings.dead")
///         })
/// }
/// ```
pub struct FileSubscriber<Env: Envelope = Rs> {
    // Kept alongside the buffer so the stream key stays readable without reaching through it.
    stream: Arc<str>,
    // The driver task's deliveries plus client-side batching: the file client reads one message
    // at a time, so batches are assembled here - see the `batching` module.
    inner: BufferedSubscriber<Deliveries<Env>>,
}

impl<Env: Envelope> std::fmt::Debug for FileSubscriber<Env> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileSubscriber")
            .field("stream", &self.stream)
            .finish_non_exhaustive()
    }
}

impl<Env: Envelope> FileSubscriber<Env> {
    /// The stream key this subscription consumes.
    #[must_use]
    pub fn stream_key(&self) -> &str {
        &self.stream
    }

    /// Starts the driver on `runtime`, the one the broker connected on, whichever runtime opens
    /// the subscription. `closed` answers whether that connection has shut down, which refuses
    /// every seek from then on. `envelope` opens every record the driver reads.
    pub(crate) fn spawn<Read: Source>(
        runtime: &Handle,
        stream: String,
        reader: Read,
        opener: impl Open<Reader = Read>,
        closed: impl Fn() -> bool + Send + Sync + 'static,
        envelope: Env,
    ) -> Self {
        let (out_tx, out_rx) = mpsc::channel(CHANNEL_CAPACITY);
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let epoch = Arc::new(AtomicU64::new(0));
        runtime.spawn(drive(
            (reader, opener),
            out_tx,
            cmd_rx,
            Arc::clone(&epoch),
            stream.clone(),
            closed,
            envelope,
        ));
        let stream: Arc<str> = Arc::from(stream);
        Self {
            stream: Arc::clone(&stream),
            inner: BufferedSubscriber::new(Deliveries::Driver(Driven {
                stream,
                rx: out_rx,
                cmd: cmd_tx,
                epoch,
            }))
            .max_wait(BATCH_MAX_WAIT),
        }
    }

    /// A subscription on the in-process transport, which needs no driver task: a seek is applied
    /// inside the subscription's own poll.
    #[cfg(feature = "testing")]
    pub(crate) fn in_process(queue: FileQueue, envelope: Env) -> Self {
        Self {
            stream: Arc::clone(queue.stream()),
            inner: BufferedSubscriber::new(Deliveries::InProcess(queue, envelope))
                .max_wait(BATCH_MAX_WAIT),
        }
    }
}

impl<Env: Envelope> Subscriber for FileSubscriber<Env> {
    type Message = FileMessage<Env>;
    type Error = SeaFileError;

    fn stream(&mut self) -> impl Stream<Item = Result<FileMessage<Env>, SeaFileError>> + Send + '_ {
        self.inner.stream()
    }
}

impl<Env: Envelope> BatchSubscriber for FileSubscriber<Env> {
    type Batch = Vec<FileMessage<Env>>;

    fn batches(
        &mut self,
        size: NonZeroUsize,
    ) -> impl BatchStream<Self::Batch, Error = SeaFileError> + Send + '_ {
        self.inner.batches(size)
    }
}

impl<Env: Envelope> Seekable for FileSubscriber<Env> {
    type Seeker = FileSeeker;

    fn seeker(&self) -> FileSeeker {
        // Batching does not move the subscription: this is the driver's own handle, reached
        // through the buffer.
        self.inner.seeker()
    }
}

/// A subscription's deliveries, before batching: one message per poll, in the file's order.
///
/// Without the `testing` feature there is one variant, so the type is the driver's channel itself
/// and every `match` on it is irrefutable: a production build carries no second transport and no
/// branch to it.
enum Deliveries<Env: Envelope> {
    /// The driver task's channel, fed from the stream file.
    Driver(Driven<Env>),
    /// The in-process transport's queue, and the envelope its records are opened with.
    #[cfg(feature = "testing")]
    InProcess(FileQueue, Env),
}

// The zero-cost promise of the in-process mode, held by the compiler: a build without it gives the
// deliveries exactly the size of the driver's channel they wrap.
#[cfg(not(feature = "testing"))]
const _: () = assert!(size_of::<Deliveries<Rs>>() == size_of::<Driven<Rs>>());

impl<Env: Envelope> Subscriber for Deliveries<Env> {
    type Message = FileMessage<Env>;
    type Error = SeaFileError;

    #[cfg(not(feature = "testing"))]
    fn stream(&mut self) -> impl Stream<Item = Result<FileMessage<Env>, SeaFileError>> + Send + '_ {
        let Self::Driver(driven) = self;
        driven.stream()
    }

    #[cfg(feature = "testing")]
    fn stream(&mut self) -> impl Stream<Item = Result<FileMessage<Env>, SeaFileError>> + Send + '_ {
        match self {
            Self::Driver(driven) => Either::Left(driven.stream()),
            Self::InProcess(queue, envelope) => Either::Right(in_process_stream(queue, envelope)),
        }
    }
}

impl<Env: Envelope> Seekable for Deliveries<Env> {
    type Seeker = FileSeeker;

    fn seeker(&self) -> FileSeeker {
        match self {
            Self::Driver(driven) => driven.seeker(),
            #[cfg(feature = "testing")]
            Self::InProcess(queue, _) => {
                FileSeeker::in_process(Arc::clone(queue.stream()), queue.seeker())
            }
        }
    }
}

/// The in-process queue's deliveries, each carrying the subscription's seeker the way a file's do.
#[cfg(feature = "testing")]
fn in_process_stream<'q, Env: Envelope>(
    queue: &'q mut FileQueue,
    envelope: &'q Env,
) -> impl Stream<Item = Result<FileMessage<Env>, SeaFileError>> + Send + 'q {
    let seeker = Arc::new(FileSeeker::in_process(
        Arc::clone(queue.stream()),
        queue.seeker(),
    ));
    futures::stream::poll_fn(move |cx| {
        queue.poll_next(cx, envelope).map(|next| {
            next.map(|message| {
                Ok(FileMessage {
                    message,
                    seeker: Arc::clone(&seeker),
                })
            })
        })
    })
}

/// The driver task's deliveries: one message per poll, in publish order.
struct Driven<Env: Envelope> {
    stream: Arc<str>,
    rx: mpsc::Receiver<Stamped<Env>>,
    cmd: mpsc::UnboundedSender<SeekCmd>,
    epoch: Arc<AtomicU64>,
}

impl<Env: Envelope> Driven<Env> {
    fn stream(&mut self) -> impl Stream<Item = Result<FileMessage<Env>, SeaFileError>> + Send + '_ {
        // Minted once per opened stream, before the closure takes the receiver: every delivery
        // then carries a reference-counted clone, so the per-delivery context that reads the
        // seek handle by key allocates nothing.
        let seeker = Arc::new(self.seeker());
        // Poll the channel in place rather than wrapping it in an owning stream, so `stream`
        // can be called again after the returned stream is dropped (the runtime and the
        // conformance helpers re-enter it per call). Items queued under an older generation
        // (before a seek) are discarded here; `item: None` marks the clean end of the stream.
        futures::stream::poll_fn(move |cx| {
            loop {
                match self.rx.poll_recv(cx) {
                    std::task::Poll::Ready(Some(stamped)) => {
                        if stamped.epoch == self.epoch.load(Ordering::Acquire) {
                            return std::task::Poll::Ready(stamped.item.map(|item| {
                                item.map(|message| FileMessage {
                                    message,
                                    seeker: Arc::clone(&seeker),
                                })
                            }));
                        }
                    }
                    std::task::Poll::Ready(None) => return std::task::Poll::Ready(None),
                    std::task::Poll::Pending => return std::task::Poll::Pending,
                }
            }
        })
    }

    fn seeker(&self) -> FileSeeker {
        FileSeeker {
            stream: Arc::clone(&self.stream),
            backend: SeekBackend::Driver {
                cmd: self.cmd.clone(),
            },
        }
    }
}

/// A delivery from a stream file: the transport's [`SeaMessage`] plus the subscription's
/// reposition handle.
///
/// The handle is what makes the file transport's per-delivery context
/// ([`FileContext`](crate::FileContext)) buildable, and carrying it in the message type is what
/// keeps that context off the transports that cannot seek: standard input yields a plain
/// [`SeaMessage`], so a handler declaring the seeking context does not compile against it.
pub struct FileMessage<Env: Envelope = Rs> {
    message: SeaMessage<Env>,
    seeker: Arc<FileSeeker>,
}

impl<Env: Envelope> std::fmt::Debug for FileMessage<Env> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileMessage")
            .field("message", &self.message)
            .finish_non_exhaustive()
    }
}

impl<Env: Envelope> FileMessage<Env> {
    /// The stream key this message was published to.
    #[must_use]
    pub fn stream(&self) -> &str {
        self.message.stream()
    }

    /// The reposition handle of the subscription that delivered this message.
    pub(crate) fn seeker(&self) -> &FileSeeker {
        &self.seeker
    }
}

impl<Env: Envelope> Positioned for FileMessage<Env> {
    type Position = FilePosition;

    fn position(&self) -> FilePosition {
        self.message.position()
    }
}

impl<Env: Envelope> IncomingMessage for FileMessage<Env> {
    fn payload(&self) -> &[u8] {
        self.message.payload()
    }

    fn headers(&self) -> &HeaderMap {
        self.message.headers()
    }
}

impl<Env: Envelope> Settle for FileMessage<Env> {
    fn ack(self) -> impl Future<Output = Result<(), AckError>> {
        self.message.ack()
    }

    fn nack(self, requeue: bool) -> impl Future<Output = Result<(), AckError>> {
        self.message.nack(requeue)
    }
}

/// What a [`FileSeeker`] repositions: the subscription it was minted from.
///
/// One variant per transport that delivers under the file form's contexts, each carrying only
/// its own machinery, so a handle can never hold the wrong half. The seeker itself is one type
/// on purpose: it is the value the [`SeekHandle`](crate::SeekHandle) key yields, so a handler
/// that seeks reads the same way against a stream file and against the in-process transport its
/// tests run on.
#[derive(Clone)]
enum SeekBackend {
    /// The stream file's driver task, which owns the client consumer.
    Driver { cmd: mpsc::UnboundedSender<SeekCmd> },
    /// The in-process transport's log, repositioned inside the subscription's own poll.
    #[cfg(feature = "testing")]
    Log(LogSeeker),
}

/// Repositions a [`FileSubscriber`] while its stream runs; minted by
/// [`Seekable::seeker`](ruststream::Seekable::seeker), and carried to handlers by the
/// [`SeekHandle`](crate::SeekHandle) context key.
///
/// A seek moves this subscription and no other one on the file. From then on it reads the file by
/// itself, while the live subscriptions never sought share one reader. A refused seek, such as a
/// sequence past the next one the file writes, returns an error and leaves the subscription where
/// it was.
///
/// A seek through a handle that outlived the broker's shutdown returns an error.
#[derive(Clone)]
pub struct FileSeeker {
    // Arc rather than String: the per-delivery context clones the handle, and the clone must
    // stay allocation-free on the dispatch path.
    stream: Arc<str>,
    backend: SeekBackend,
}

impl FileSeeker {
    /// The seeker of an in-process subscription.
    #[cfg(feature = "testing")]
    pub(crate) fn in_process(stream: Arc<str>, log: LogSeeker) -> Self {
        Self {
            stream,
            backend: SeekBackend::Log(log),
        }
    }

    /// The stream key of the subscription this handle repositions.
    #[must_use]
    pub fn stream_key(&self) -> &str {
        &self.stream
    }

    fn dead(&self, why: &'static str) -> SeaFileError {
        SeaFileError::Seek {
            stream: self.stream.to_string(),
            source: Box::from(why),
        }
    }
}

impl std::fmt::Debug for FileSeeker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileSeeker")
            .field("stream", &self.stream)
            .finish_non_exhaustive()
    }
}

impl Seeker for FileSeeker {
    type Position = FilePosition;
    type Error = SeaFileError;

    async fn seek(&self, to: FilePosition) -> Result<(), SeaFileError> {
        match &self.backend {
            SeekBackend::Driver { cmd } => {
                let (done, wait) = oneshot::channel();
                cmd.send(SeekCmd { position: to, done })
                    .map_err(|_| self.dead("the subscription's driver task has shut down"))?;
                wait.await
                    .map_err(|_| self.dead("the subscription's driver task has shut down"))?
            }
            // The in-process transport needs no task: the target is handed to the subscriber,
            // which applies it at the top of its next poll, inside the reaction the test
            // harness drives to quiescence.
            #[cfg(feature = "testing")]
            SeekBackend::Log(log) => log.request(to),
        }
    }
}

/// The shard every message of a stream file is written to: the file transport has one per key.
const SHARD: ShardId = ShardId::new(0);

/// What a subscription's driver task reads the file through.
pub(crate) enum Reader {
    /// The client's consumer, which follows the live tail through a reader it shares between the
    /// file's live subscriptions.
    Tail(FileConsumer),
    /// The file read directly, one message at a time, by this subscription alone: a replay, and a
    /// subscription that was sought.
    ///
    /// The client's own replay reads ahead of its consumer and, at the end of a file with no
    /// end-of-stream mark, reports the end while that read-ahead is still undelivered, so the
    /// tail of the file never reaches the handler. Read here, nothing sits between the file and
    /// the delivery channel, and the end is reported after the last message was sent on.
    Own {
        source: Box<MessageSource>,
        key: StreamKey,
        /// Whether it waits at the end of the file for what is appended next.
        follows: bool,
    },
}

/// What the driver task reads a subscription through: the stream file's [`Reader`] in a service,
/// a scripted log in this module's tests.
pub(crate) trait Source: Send + 'static {
    /// The next message of the subscription's stream key. Not cancel-safe.
    fn next(&mut self) -> impl Future<Output = Result<SharedMessage, StreamErr<FileErr>>> + Send;

    /// Whether a seek can still move the subscription once this reader reported the end of the
    /// stream.
    fn repositions_after_end(&self) -> bool;
}

/// Where the reader a seek opens starts.
pub(crate) enum Start {
    /// The start of the file.
    Beginning,
    /// Behind the last message the file holds whole.
    End,
    /// Behind the subscription's own message with this sequence.
    Behind(SeqNo),
    /// Before the file's first message stamped after this instant, whatever its stream key.
    After(Timestamp),
}

/// Opens the reader a seek moves a subscription to.
pub(crate) trait Open: Send + Sync + 'static {
    type Reader: Source;

    /// A reader whose next message is the first one from `start`. Not cancel-safe.
    fn open(&self, start: Start) -> impl Future<Output = Result<Self::Reader, BoxError>> + Send;
}

/// The stream key of a file a subscription reads, as its seeks open it again.
pub(crate) struct Origin {
    pub(crate) file: FileId,
    pub(crate) key: StreamKey,
    /// Whether the subscription is live rather than a replay.
    pub(crate) follows: bool,
}

impl Origin {
    /// Reads `source` past this key's message with `sequence`, and refuses the sequence when the
    /// file ends first.
    ///
    /// The client's seek looks for a sequence among the messages of every stream key, so where it
    /// stops may be another key's message, ahead of the one of this key. `source` must not follow
    /// the file yet: a following reader waits at its end instead of reporting it. An end-of-stream
    /// mark on the way is read over: a file opened again after it goes on behind it.
    async fn pass(&self, source: &mut MessageSource, sequence: SeqNo) -> Result<(), BoxError> {
        // What the client answers for a sequence no key of the file reaches.
        let out_of_bound = || box_err(FileErr::SeekErr(SeekErr::OutOfBound));
        loop {
            let message = match source.next().await {
                Ok(next) => next.message,
                Err(FileErr::NotEnoughBytes) => return Err(out_of_bound()),
                Err(err) => return Err(box_err(err)),
            };
            let header = message.header();
            if header.stream_key() == &self.key && *header.sequence() >= sequence {
                return Ok(());
            }
        }
    }
}

/// How often the client's search is run before the file is read from its start instead.
const SEARCHES: u32 = 10;

/// How long a writer is given to complete a beacon before the next search.
const SEARCH_PAUSE: Duration = Duration::from_millis(1);

/// Puts `source` behind the last message the file held whole when it was `size` bytes long.
///
/// The client's own seek to the end does not do for a file that is being written: it refuses one
/// whose last beacon stands before a message written in part, and it loses its place in one that
/// grows while it reads. `source` must have been opened after `size` was taken, so that it can read
/// that far, and must not follow the file yet, so that it reports the end instead of waiting there.
async fn to_end(source: &mut MessageSource, size: u64) -> Result<(), FileErr> {
    let top = size / u64::from(source.file_header().beacon_interval);
    let mut back = 0;
    // The last beacon may be written in part, or stand inside a message that is: one further back
    // is tried, twice as far each time, so that a long message is not read over beacon by beacon.
    let beacon = loop {
        let beacon = top.saturating_sub(back);
        match source.rewind(SeqPos::At(beacon)).await {
            Ok(_) if source.offset() <= size => break beacon,
            Ok(_) | Err(FileErr::NotEnoughBytes) if beacon > 0 => back = back * 2 + 1,
            Ok(_) => break beacon,
            Err(err) => return Err(err),
        }
    };
    let mut whole = 0_u64;
    while source.offset() < size {
        match source.next().await {
            Ok(_) if source.offset() <= size => whole += 1,
            // The message that was not whole yet has been read into: the way here is read again,
            // and it stays ahead.
            Ok(_) | Err(FileErr::NotEnoughBytes) => {
                source.rewind(SeqPos::At(beacon)).await?;
                for _ in 0..whole {
                    source.next().await?;
                }
                break;
            }
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

/// Whether the file holds a message stamped after `instant`, whatever its stream key, asked of the
/// last messages it holds whole: a file is written in the order of its stamps. `size` is the file's
/// length, and `source` must not follow the file yet.
async fn holds_later(
    source: &mut MessageSource,
    size: u64,
    instant: Timestamp,
) -> Result<bool, FileErr> {
    let top = size / u64::from(source.file_header().beacon_interval);
    let mut back = 0;
    loop {
        let beacon = top.saturating_sub(back);
        let mut read = false;
        match source.rewind(SeqPos::At(beacon)).await {
            Ok(_) => loop {
                match source.next().await {
                    Ok(next) if *next.message.header().timestamp() > instant => return Ok(true),
                    Ok(_) => read = true,
                    Err(FileErr::NotEnoughBytes) => break,
                    Err(err) => return Err(err),
                }
            },
            Err(FileErr::NotEnoughBytes) => {}
            Err(err) => return Err(err),
        }
        if read || beacon == 0 {
            return Ok(false);
        }
        // No message begins behind this beacon: the last one lies across it.
        back = back * 2 + 1;
    }
}

impl Origin {
    /// The client's seek, on a file that may be written meanwhile. Returns whether it got to an
    /// answer.
    ///
    /// Its search gives up at a beacon that is written in part. A live writer completes it at
    /// once, so the search is run again; a file left that way has to be read from its start.
    async fn search(
        &self,
        source: &mut MessageSource,
        target: impl Fn() -> SeekTarget + Send,
    ) -> Result<bool, FileErr> {
        for _ in 0..SEARCHES {
            match source.seek(&self.key, &SHARD, target()).await {
                Err(FileErr::NotEnoughBytes) => tokio::time::sleep(SEARCH_PAUSE).await,
                sought => return sought.map(|()| true),
            }
        }
        Ok(false)
    }

    /// Puts `source` behind this key's message with `sequence`.
    async fn behind(&self, source: &mut MessageSource, sequence: SeqNo) -> Result<(), BoxError> {
        let found = self
            .search(source, || SeekTarget::SeqNo(sequence))
            .await
            .map_err(box_err)?;
        if !found {
            source.rewind(SeqPos::Beginning).await.map_err(box_err)?;
        }
        self.pass(source, sequence).await
    }

    /// Puts `source` before the first message of any stream key stamped after `instant`, and
    /// refuses an instant later than every message of the file.
    ///
    /// Where only another key has such a message, the subscription waits for its own next one: what
    /// its key holds is older than the instant.
    async fn after(
        &self,
        source: &mut MessageSource,
        instant: Timestamp,
        size: u64,
    ) -> Result<(), FileErr> {
        match self.search(source, || SeekTarget::Timestamp(instant)).await {
            Ok(true) => return Ok(()),
            Ok(false) => {}
            // The client reads from the last beacon at which this key is not past the instant, so
            // another key's later message that lies before or across that beacon is not seen. This
            // key has no later one then, and waits at the end.
            Err(FileErr::SeekErr(SeekErr::OutOfBound))
                if holds_later(source, size, instant).await? =>
            {
                return to_end(source, size).await;
            }
            Err(err) => return Err(err),
        }
        // The same without the file's beacons. A message once read is not given again, so the
        // ones before it are counted and read over.
        source.rewind(SeqPos::Beginning).await?;
        let mut before = 0_u64;
        loop {
            match source.next().await {
                Ok(next) if *next.message.header().timestamp() > instant => break,
                Ok(_) => before += 1,
                Err(FileErr::NotEnoughBytes) => {
                    return Err(FileErr::SeekErr(SeekErr::OutOfBound));
                }
                Err(err) => return Err(err),
            }
        }
        source.rewind(SeqPos::Beginning).await?;
        for _ in 0..before {
            source.next().await?;
        }
        Ok(())
    }
}

impl Open for Origin {
    type Reader = Reader;

    async fn open(&self, start: Start) -> Result<Reader, BoxError> {
        // The end is the one of this moment, so the file's size is taken before it is opened.
        let size = tokio::fs::metadata(self.file.path())
            .await
            .map_err(box_err)?
            .len();
        // Positioned as a plain reader of the file, and set to follow it only once it is there.
        let mut source = MessageSource::new(self.file.clone(), StreamMode::Replay)
            .await
            .map_err(box_err)?;
        match start {
            // Where a reader of the file opens.
            Start::Beginning => {}
            Start::End => to_end(&mut source, size).await.map_err(box_err)?,
            Start::Behind(sequence) => self.behind(&mut source, sequence).await?,
            Start::After(instant) => self
                .after(&mut source, instant, size)
                .await
                .map_err(box_err)?,
        }
        if self.follows {
            source
                .switch_to(FileSourceType::FileSource)
                .await
                .map_err(box_err)?;
        }
        Ok(Reader::Own {
            source: Box::new(source),
            key: self.key.clone(),
            follows: self.follows,
        })
    }
}

impl Source for Reader {
    async fn next(&mut self) -> Result<SharedMessage, StreamErr<FileErr>> {
        match self {
            Self::Tail(consumer) => consumer.next().await,
            Self::Own { source, key, .. } => loop {
                let message = source.next().await.map_err(StreamErr::Backend)?.message;
                if is_end_of_stream(&message) {
                    return Err(StreamErr::Backend(FileErr::StreamEnded));
                }
                // One file holds every stream key, the client's internal ones included.
                if message.header().stream_key() == key {
                    return Ok(message.to_shared());
                }
            },
        }
    }

    fn repositions_after_end(&self) -> bool {
        // A live subscription ends with the stream it tails; a replay stays open to seeks.
        matches!(self, Self::Own { follows: false, .. })
    }
}

/// A receive failure that means the stream ended cleanly: the writer's end-of-stream mark,
/// or the end of the file in replay mode.
fn is_clean_end(err: &StreamErr<FileErr>) -> bool {
    matches!(
        err,
        StreamErr::Backend(FileErr::StreamEnded | FileErr::NotEnoughBytes)
    )
}

/// What the driver does once a read's outcome is delivered.
enum After {
    /// Reads on.
    Read,
    /// The stream ended cleanly: nothing is read until a seek moves the reader again.
    Idle,
    /// The stream ended or the read failed, and the reader cannot move again: the driver stops.
    Stop,
}

/// The delivery one outcome of the reader's `next` produces, and what the driver does after it.
fn delivery<Env: Envelope>(
    next: Result<SharedMessage, StreamErr<FileErr>>,
    reader: &impl Source,
    stream: &str,
    envelope: &Env,
) -> (Option<Result<SeaMessage<Env>, SeaFileError>>, After) {
    match next {
        Ok(message) => (Some(Ok(SeaMessage::open(message, envelope))), After::Read),
        // A stream that ended is not a failure. Both endings arrive here: the writer's
        // end-of-stream mark, which is the only thing that ends a live subscription, and the end
        // of the retained file, which ends a replay.
        Err(err) if is_clean_end(&err) => {
            let after = if reader.repositions_after_end() {
                After::Idle
            } else {
                After::Stop
            };
            (None, after)
        }
        Err(err) => (
            Some(Err(SeaFileError::Receive {
                stream: stream.to_owned(),
                source: box_err(err),
            })),
            After::Stop,
        ),
    }
}

async fn drive<Env: Envelope, Opener: Open>(
    // The reader in use, and what opens the ones seeks replace it with.
    (mut reader, opener): (Opener::Reader, Opener),
    out: mpsc::Sender<Stamped<Env>>,
    mut cmd_rx: mpsc::UnboundedReceiver<SeekCmd>,
    epoch: Arc<AtomicU64>,
    stream: String,
    closed: impl Fn() -> bool + Send + Sync,
    envelope: Env,
) {
    // The generation the reader is positioned in, published through `epoch` to the subscription's
    // filter. Only this task advances it, and only once a new reader is in place.
    let mut generation = 0;
    // Set once the stream ended. The driver then serves seeks only, and the subscription stays
    // repositionable until it is dropped.
    let mut idle = false;
    'read: loop {
        let step = {
            // Kept across the commands: a seek that is refused leaves this read to finish, since a
            // reader of its own loses its place in the file when a read is dropped halfway.
            let mut read = pin!(reader.next());
            loop {
                tokio::select! {
                    biased;
                    cmd = cmd_rx.recv() => {
                        let Some(cmd) = cmd else { break 'read };
                        let moved =
                            serve(&opener, cmd, &mut generation, &epoch, &stream, &closed).await;
                        if let Some(moved) = moved {
                            break Err(moved);
                        }
                    }
                    () = out.closed() => break 'read,
                    next = &mut read, if !idle => break Ok(next),
                }
            }
        };
        let next = match step {
            Ok(next) => next,
            Err(moved) => {
                reader = moved;
                idle = false;
                continue;
            }
        };
        let (item, after) = delivery(next, &reader, &stream, &envelope);
        let permit = match out.try_reserve() {
            Ok(permit) => permit,
            Err(TrySendError::Closed(())) => break,
            // The subscription is behind. The handler that stopped draining the channel may be
            // the one waiting on a seek, so seeks are served while the driver waits for room.
            Err(TrySendError::Full(())) => loop {
                tokio::select! {
                    biased;
                    cmd = cmd_rx.recv() => {
                        let Some(cmd) = cmd else { break 'read };
                        let moved =
                            serve(&opener, cmd, &mut generation, &epoch, &stream, &closed).await;
                        if let Some(moved) = moved {
                            // What was read belongs to the old position and goes with it.
                            reader = moved;
                            idle = false;
                            continue 'read;
                        }
                    }
                    permit = out.reserve() => match permit {
                        Ok(permit) => break permit,
                        Err(_) => break 'read,
                    },
                }
            },
        };
        permit.send(Stamped {
            epoch: generation,
            item,
        });
        match after {
            After::Read => {}
            After::Idle => idle = true,
            After::Stop => break,
        }
    }
}

/// Runs one seek and answers it, returning the reader that takes the old one's place.
///
/// A new reader opens a new generation: everything read before it, queued for the handler or still
/// held by the driver, is discarded on the way out. A refused seek opens none, and leaves the
/// reader in use and every queued delivery where they were. Once the connection has shut down every
/// seek is refused: a seeker that outlived the broker must not report a reposition.
async fn serve<Opener: Open>(
    opener: &Opener,
    SeekCmd { position, done }: SeekCmd,
    generation: &mut u64,
    epoch: &AtomicU64,
    stream: &str,
    closed: impl Fn() -> bool + Send + Sync,
) -> Option<Opener::Reader> {
    if closed() {
        let _ = done.send(Err(SeaFileError::Seek {
            stream: stream.to_owned(),
            source: Box::from("the broker has shut down"),
        }));
        return None;
    }
    let start = match position {
        // A stream key is numbered from one, so its first message is where the file begins.
        FilePosition::Beginning | FilePosition::Sequence(0 | 1) => Start::Beginning,
        FilePosition::End => Start::End,
        // The file finds a sequence by reading forward to it, so it refuses the one its next
        // append carries, which is where a service that handled everything resumes. The message
        // before it is there to find, and reading it leaves the reader where `sequence` is or
        // will be: the file numbers a stream key without gaps.
        FilePosition::Sequence(sequence) => Start::Behind(sequence - 1),
        FilePosition::Timestamp(millis) => {
            let nanos = i128::from(millis) * 1_000_000;
            match Timestamp::from_unix_timestamp_nanos(nanos) {
                Ok(timestamp) => Start::After(timestamp),
                Err(err) => {
                    let _ = done.send(Err(SeaFileError::Invalid(format!(
                        "'{millis}' is not a valid timestamp: {err}"
                    ))));
                    return None;
                }
            }
        }
    };
    // Opening is not cancel-safe: it runs here to completion, never inside a racing select arm.
    let (reader, result) = match opener.open(start).await {
        Ok(reader) => (Some(reader), Ok(())),
        Err(source) => (
            None,
            Err(SeaFileError::Seek {
                stream: stream.to_owned(),
                source,
            }),
        ),
    };
    if reader.is_some() {
        // Published before the answer (Release, paired with the filter's Acquire load), so once
        // the seek returns, nothing read at the old position reaches the handler.
        *generation += 1;
        epoch.store(*generation, Ordering::Release);
    }
    let _ = done.send(result);
    reader
}

#[cfg(test)]
mod tests {
    use std::future::ready;
    use std::time::Duration;

    use futures::StreamExt;
    use sea_streamer_types::MessageHeader;

    use super::*;

    /// Longer than anything the driver waits for on its own: on the paused clock it elapses only
    /// once the runtime has nothing left to run, so reaching it means the seek can never finish.
    const STUCK: Duration = Duration::from_mins(1);

    /// A stream key's log held in memory, read the way a replay reads a file: every message in
    /// order, then the end of the file. A read is always ready, so the driver fills the delivery
    /// channel without yielding and parks only where it waits for room.
    struct Log {
        messages: Vec<SharedMessage>,
        next: usize,
        /// Holds the first read halfway: it has taken its message out of the log and hands it over
        /// once released. Dropped there, the message is gone, as with a read of the file.
        held: Option<oneshot::Receiver<()>>,
    }

    impl Log {
        fn of(count: u8) -> Self {
            let key = StreamKey::new("orders").expect("the key is valid");
            let messages = (1..=count)
                .map(|body| {
                    let bytes = vec![body];
                    let length = bytes.len();
                    SharedMessage::new(
                        MessageHeader::new(
                            key.clone(),
                            SHARD,
                            SeqNo::from(body),
                            Timestamp::now_utc(),
                        ),
                        bytes,
                        0,
                        length,
                    )
                })
                .collect();
            Self {
                messages,
                next: 0,
                held: None,
            }
        }
    }

    impl Source for Log {
        async fn next(&mut self) -> Result<SharedMessage, StreamErr<FileErr>> {
            let message = self.messages.get(self.next).cloned();
            if message.is_some() {
                self.next += 1;
            }
            if let Some(held) = self.held.take() {
                let _ = held.await;
            }
            message.ok_or(StreamErr::Backend(FileErr::NotEnoughBytes))
        }

        fn repositions_after_end(&self) -> bool {
            true
        }
    }

    /// Opens the log of that many messages again, at the position a seek asks for.
    struct Logs(u8);

    impl Open for Logs {
        type Reader = Log;

        fn open(&self, start: Start) -> impl Future<Output = Result<Log, BoxError>> {
            let mut log = Log::of(self.0);
            let refused = || ready(Err(box_err(FileErr::SeekErr(SeekErr::OutOfBound))));
            log.next = match start {
                Start::Beginning => 0,
                Start::End => log.messages.len(),
                Start::After(_) => unreachable!("these tests seek by sequence"),
                // Past the last message, as the file refuses it.
                Start::Behind(sequence) if sequence > log.messages.len() as u64 => {
                    return refused();
                }
                Start::Behind(sequence) => usize::try_from(sequence).expect("the sequence fits"),
            };
            ready(Ok(log))
        }
    }

    /// What the subscription delivers next: the body of a message, or `None` at its end.
    async fn next_body<S>(stream: &mut S) -> Option<u8>
    where
        S: Stream<Item = Result<FileMessage, SeaFileError>> + Unpin,
    {
        tokio::time::timeout(STUCK, stream.next())
            .await
            .expect("the subscription moves on")
            .map(|next| next.expect("the delivery is ok").payload()[0])
    }

    /// A handler seeking while more messages are queued than the delivery channel holds: the
    /// driver is parked on the full channel, and the seek must still reach it.
    #[tokio::test(start_paused = true)]
    async fn a_seek_completes_while_the_delivery_channel_is_full() {
        let backlog = u8::try_from(CHANNEL_CAPACITY * 2).expect("the backlog fits");
        let mut subscriber = FileSubscriber::spawn(
            &Handle::current(),
            "orders".to_owned(),
            Log::of(backlog),
            Logs(backlog),
            || false,
            Rs,
        );
        let seeker = subscriber.seeker();
        let mut stream = std::pin::pin!(subscriber.stream());
        assert_eq!(next_body(&mut stream).await, Some(1));
        // Lets the driver run until it parks: the channel is full and a read waits for room.
        tokio::task::yield_now().await;

        tokio::time::timeout(STUCK, seeker.seek(FilePosition::sequence(100)))
            .await
            .expect("a seek completes while the delivery channel is full")
            .expect("the seek succeeds");

        for expected in 100..=backlog {
            assert_eq!(next_body(&mut stream).await, Some(expected));
        }
        assert_eq!(next_body(&mut stream).await, None, "the replay ends");
    }

    /// A handler seeking once the replay has read to the end of the file, while the end it
    /// reported is still queued behind the last message: the end belongs to the old position,
    /// and the replay goes on from the new one.
    #[tokio::test(start_paused = true)]
    async fn a_seek_after_the_replay_reached_the_end_replays_again() {
        let mut subscriber = FileSubscriber::spawn(
            &Handle::current(),
            "orders".to_owned(),
            Log::of(3),
            Logs(3),
            || false,
            Rs,
        );
        let seeker = subscriber.seeker();
        let mut stream = std::pin::pin!(subscriber.stream());
        for expected in 1..=3 {
            assert_eq!(next_body(&mut stream).await, Some(expected));
        }
        // Lets the driver read past the last message and report the end.
        tokio::task::yield_now().await;

        tokio::time::timeout(STUCK, seeker.seek(FilePosition::beginning()))
            .await
            .expect("the seek completes")
            .expect("a seek after the end of the file succeeds");

        for expected in 1..=3 {
            assert_eq!(next_body(&mut stream).await, Some(expected));
        }
        assert_eq!(next_body(&mut stream).await, None, "the replay ends again");
    }

    /// A seek after the subscription already yielded its end: the subscription is still open, so
    /// the seek moves it and its stream delivers again.
    #[tokio::test(start_paused = true)]
    async fn a_seek_after_the_stream_ended_reopens_it() {
        let mut subscriber = FileSubscriber::spawn(
            &Handle::current(),
            "orders".to_owned(),
            Log::of(2),
            Logs(2),
            || false,
            Rs,
        );
        let seeker = subscriber.seeker();
        let mut stream = std::pin::pin!(subscriber.stream());
        assert_eq!(next_body(&mut stream).await, Some(1));
        assert_eq!(next_body(&mut stream).await, Some(2));
        assert_eq!(next_body(&mut stream).await, None);

        tokio::time::timeout(STUCK, seeker.seek(FilePosition::sequence(2)))
            .await
            .expect("the seek completes")
            .expect("a seek after the stream ended succeeds");

        assert_eq!(next_body(&mut stream).await, Some(2));
        assert_eq!(next_body(&mut stream).await, None);
    }

    /// The sequence after the last message is where the next append arrives: the seek succeeds
    /// and the subscription delivers nothing the file already holds.
    #[tokio::test(start_paused = true)]
    async fn a_seek_to_the_sequence_after_the_last_lands_at_the_tip() {
        let mut subscriber = FileSubscriber::spawn(
            &Handle::current(),
            "orders".to_owned(),
            Log::of(3),
            Logs(3),
            || false,
            Rs,
        );
        let seeker = subscriber.seeker();
        let mut stream = std::pin::pin!(subscriber.stream());
        assert_eq!(next_body(&mut stream).await, Some(1));

        tokio::time::timeout(STUCK, seeker.seek(FilePosition::sequence(4)))
            .await
            .expect("the seek completes")
            .expect("the sequence the file writes next is a position");

        assert_eq!(next_body(&mut stream).await, None);
    }

    /// The first sequence of a stream key is the start of the file, and a seek there replays
    /// everything from it.
    #[tokio::test(start_paused = true)]
    async fn a_seek_to_the_first_sequence_replays_from_the_start() {
        let mut subscriber = FileSubscriber::spawn(
            &Handle::current(),
            "orders".to_owned(),
            Log::of(3),
            Logs(3),
            || false,
            Rs,
        );
        let seeker = subscriber.seeker();
        let mut stream = std::pin::pin!(subscriber.stream());
        assert_eq!(next_body(&mut stream).await, Some(1));
        assert_eq!(next_body(&mut stream).await, Some(2));

        tokio::time::timeout(STUCK, seeker.seek(FilePosition::sequence(1)))
            .await
            .expect("the seek completes")
            .expect("the first sequence is a position");

        for expected in 1..=3 {
            assert_eq!(next_body(&mut stream).await, Some(expected));
        }
        assert_eq!(next_body(&mut stream).await, None);
    }

    /// A refused seek leaves the subscription where it was: what was already read and queued
    /// for the handler is still delivered, then the rest of the file.
    #[tokio::test(start_paused = true)]
    async fn a_refused_seek_keeps_what_was_queued() {
        let mut subscriber = FileSubscriber::spawn(
            &Handle::current(),
            "orders".to_owned(),
            Log::of(5),
            Logs(5),
            || false,
            Rs,
        );
        let seeker = subscriber.seeker();
        let mut stream = std::pin::pin!(subscriber.stream());
        assert_eq!(next_body(&mut stream).await, Some(1));
        // Lets the driver queue the rest of the file and its end.
        tokio::task::yield_now().await;

        tokio::time::timeout(STUCK, seeker.seek(FilePosition::sequence(9)))
            .await
            .expect("the seek completes")
            .expect_err("no message carries that sequence");

        for expected in 2..=5 {
            assert_eq!(next_body(&mut stream).await, Some(expected));
        }
        assert_eq!(next_body(&mut stream).await, None);
    }

    /// A seek refused while a read is halfway: the read finishes, so its message is not lost.
    #[tokio::test(start_paused = true)]
    async fn a_refused_seek_leaves_the_read_in_progress_to_finish() {
        let (release, held) = oneshot::channel();
        let mut log = Log::of(3);
        log.held = Some(held);
        let mut subscriber = FileSubscriber::spawn(
            &Handle::current(),
            "orders".to_owned(),
            log,
            Logs(3),
            || false,
            Rs,
        );
        let seeker = subscriber.seeker();
        let mut stream = std::pin::pin!(subscriber.stream());
        // Lets the driver start the first read.
        tokio::task::yield_now().await;

        tokio::time::timeout(STUCK, seeker.seek(FilePosition::sequence(9)))
            .await
            .expect("the seek completes")
            .expect_err("no message carries that sequence");
        // A driver that dropped the read has dropped what it waited on.
        let _ = release.send(());

        for expected in 1..=3 {
            assert_eq!(next_body(&mut stream).await, Some(expected));
        }
        assert_eq!(next_body(&mut stream).await, None);
    }
}
