//! Contains various constants that are used by core when storing/serializing data

/// Used as `marker_name` field when recording patch markers
pub const PATCH_MARKER_NAME: &str = "core_patch";

/// Used as `marker_name` field when recording local activity markers
pub const LOCAL_ACTIVITY_MARKER_NAME: &str = "core_local_activity";

/// Used as `marker_name` field when recording the result of a Stream flush
pub const STREAM_FLUSH_MARKER_NAME: &str = "core_stream_flush";

/// Used as `marker_name` field when a Workflow Task completion records how far the appends to each
/// Stream are settled
pub const STREAM_APPEND_MARKER_NAME: &str = "core_stream_append";
