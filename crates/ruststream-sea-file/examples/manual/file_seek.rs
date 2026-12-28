//! The service of `examples/file_seek.rs` written without the macros: a body typed over
//! `FileContext` reads the seek handle with `ctx.context(SeekHandle)`.
//!
//! ```text
//! cargo test --example manual_file_seek --features testing
//! cargo run --example manual_file_seek --features testing -- run
//! ```

use std::process::ExitCode;

use ruststream::runtime::cli::run_main;
use ruststream::schemars::JsonSchema;
use ruststream_sea_file::file::prelude::*;
use serde::{Deserialize, Serialize};

/// A job; the producer sets `resume_at` when it knows the jobs up to that sequence cannot be
/// processed.
#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
#[outgoing(name = "jobs")]
struct Job {
    id: u64,
    resume_at: Option<u64>,
}

// --8<-- [start:handler]
/// Skips a run of jobs known to fail: the subscription jumps to `resume_at`.
struct Work;

impl Handle<Job, (), (), FileContext> for Work {
    async fn handle(
        &self,
        job: &Job,
        _outs: &(),
        ctx: &mut Context<'_, FileContext>,
    ) -> Result<(), HandlerOutcome> {
        tracing::info!(job.id, "worked");
        let Some(resume_at) = job.resume_at else {
            return Ok(());
        };
        let seeker = ctx.context(SeekHandle);
        if let Err(error) = seeker.seek(FilePosition::sequence(resume_at)).await {
            tracing::warn!(job.id, resume_at, %error, "seek refused");
        }
        Ok(())
    }
}

/// The worker on the job file `main` hands it.
fn app(file: FileBroker) -> impl App<State = ()> {
    RustStream::new(AppInfo::new("worker", "0.1.0")).with_broker(file, |b| {
        b.include(
            subscriber(FileStream::new("jobs"), Work)
                .start_at(FilePosition::beginning())
                .build(),
        )
    })
}
// --8<-- [end:handler]

fn main() -> ExitCode {
    run_main(|| app(FileBroker::new("/var/lib/jobs/jobs.ss")))
}

#[cfg(test)]
#[path = "../support/recorded_stream.rs"]
mod recorded_stream;

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::testing::TestApp;
    use ruststream_sea_file::file::prelude::*;

    use super::recorded_stream::record;
    use super::{Job, app};

    fn worked(tb: &TestApp<()>) -> Vec<u64> {
        tb.broker::<FileBroker>()
            .subscriber("jobs")
            .received::<Job>()
            .into_iter()
            .map(|job| job.id)
            .collect()
    }

    /// Five jobs at sequences 1 to 5; job 2 says the jobs up to sequence 4 cannot be processed.
    fn run(resume_at: u64) -> Vec<Job> {
        (1..=5)
            .map(|id| Job {
                id,
                resume_at: (id == 2).then_some(resume_at),
            })
            .collect()
    }

    #[tokio::test]
    async fn the_jobs_before_resume_at_are_skipped() -> Result<(), Box<dyn Error>> {
        let file = FileBroker::new("/var/lib/jobs/jobs.ss");
        record(&file, run(4)).await?;
        let tb = TestApp::start(app(file)).await?;
        tb.settle().await?;

        assert_eq!(worked(&tb), [1, 2, 4, 5]);
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn a_sequence_the_file_has_not_written_leaves_the_subscription_where_it_was()
    -> Result<(), Box<dyn Error>> {
        let file = FileBroker::new("/var/lib/jobs/jobs.ss");
        record(&file, run(9)).await?;
        let tb = TestApp::start(app(file)).await?;
        tb.settle().await?;

        // The seek is refused, and the live subscription reads on from where it was.
        tb.broker::<FileBroker>()
            .message(&Job {
                id: 6,
                resume_at: None,
            })
            .publish()
            .await?;
        assert_eq!(worked(&tb), [1, 2, 3, 4, 5, 6]);
        tb.shutdown().await?;
        Ok(())
    }
}
