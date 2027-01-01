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
//! A **batch** contains the Records of one [`StreamStore::append_records`] call. A Store writes
//! each Record once. It recognizes a request that it retries itself by the request id, and Records
//! that Core sends again after a replay by their positions. The positions start at the `sequence`
//! of the batch.
//! **Retention** starts at create and restarts when an append writes a Record.
//!
//! For the appends of Workflow code, Core makes one [`StreamStore::append_records`] call at a time
//! for each run and Stream. A call can have several appends of one Workflow Task attempt. The Store
//! writes the calls for one Stream in call order, and it can send several waiting calls in one
//! request.
//!
//! A **watch** tells the Store that a Workflow run is waiting for the next Record of a Stream. Core
//! sends it with a read, and the Store keeps it if there is no Record yet. When the next Record
//! arrives, the Store sends the watch to a **notifier**, which wakes the run. See
//! [`StreamStore::due_watches`].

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
