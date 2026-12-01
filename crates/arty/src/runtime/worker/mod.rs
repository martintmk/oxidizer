// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Async and blocking worker execution.
//!
//! `Runtime` owns `WorkerJoiner`, which joins the asynchronous worker threads.
//! Each asynchronous worker owns its executor, I/O drivers, and blocking
//! worker. Each blocking worker owns its thread pools. `ThreadContext` identifies
//! both worker types and stores their thread-local state.

pub(crate) mod asynchronous;
pub(crate) mod blocking;

mod joiner;
mod thread_context;

pub(crate) use joiner::WorkerJoiner;
pub(crate) use thread_context::{AttachedWorker, SubmissionOrigin, ThreadContext, WorkerExecutor};
