#![warn(missing_docs)]

//! Experimental support for Temporal Stream Stores.
//!
//! A **Stream** is an append-only log. Each **Record** has a body, a Producer and an offset.
//! A **Store** assigns opaque offsets that sort bytewise in Stream order. [`StreamStore`]
//! defines its contract. [`StreamRuntime`] validates requests and individual responses.
//!
//! A **Producer** is one Workflow Task of a Workflow run, an Activity, a Local Activity or a
//! client.
//! [`attempt::producer_key`] encodes its kind and ids. [`attempt::attempt_key`] orders attempts
//! of the same Producer. Attempt numbers can restart. Workflow Task attempts also use their
//! started event id and time. Activity attempts use the time the server scheduled the attempt.
//!
//! A **batch** contains the Records of one append call. A Store writes each Record one time. If the
//! Store sends a request again, the request id identifies the batch. If Core sends Records again
//! after a replay, their positions identify them. The positions start at the `sequence` of the
//! append. **Retention** starts at create and restarts when an append writes a Record.
//!
//! Core calls [`StreamStore::append_records`] for the appends of Workflow code. It makes one call
//! at a time for the appends of a run to a Stream, and a call can have several appends of one
//! Workflow Task attempt. The Store writes the calls for one Stream in call order, and it can send
//! several waiting calls in one request.
//!
//! A **watch** says that a Workflow run waits for the next Record of a Stream. Core leaves it in
//! the Store with a read. When the Record comes, the Store sends the watch to a **notifier**, which
//! wakes the run. See [`StreamStore::due_watches`].

pub mod attempt;
mod error;
pub mod ids;
pub mod record;
mod runtime;
mod store;
#[cfg(test)]
mod test_store;

pub use error::{
    AnyError, AnyReason, AppendError, AppendReason, CreateError, CreateReason, DescribeError,
    DescribeReason, ReadError, ReadReason, StreamError, WatchError, WireReason,
};
pub use runtime::{ReadPage, StreamRuntime};
pub use store::StreamStore;

/// Re-exports the Stream protos from `temporalio-common`, so a Store can use them as they are.
pub mod proto {
    pub use temporalio_common::protos::temporal::api::{
        enums::v1::{StreamErrorReason, StreamIdConflictPolicy},
        stream::v1::*,
        streamservice::v1::*,
    };

    /// The requests of an SDK, which have the ref of a Stream in place of its id, and the create
    /// response with the ref. An SDK picks the [`StreamRuntime`](crate::StreamRuntime) by the
    /// Store name of the ref and passes it the Stream id.
    pub mod sdk {
        pub use temporalio_common::protos::temporal::api::sdk::v1::{
            AppendRecordsRequest, CreateStreamRequest, CreateStreamResponse, DescribeStreamRequest,
            ReadRecordsRequest, StreamRef,
        };
    }
}
