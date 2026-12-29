//! The integration suite, one test binary: each file under `tests/` is a module of it, but for
//! the two suites that own the process's standard input and output.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

mod common;

mod asyncapi;
mod both_modes;
mod conformance_sea;
mod connect_runtime;
mod envelopes;
mod file_growing;
mod file_keys;
mod file_neighbours;
mod file_positions;
mod file_retry;
mod file_support;
mod in_process;
mod integration_sea;
mod preludes;
mod publish_policies;
mod redelivery;
mod resume;
mod seek_context;
mod size_limit;
mod stdio_line_format;
mod stdio_processes;
mod subscription_sources;
