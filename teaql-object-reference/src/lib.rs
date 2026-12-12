//! Optional object identity protection for model-owned JSON boundaries.
mod codec;
mod json;

pub use codec::{
    EnvironmentAesGcmObjectReferenceCodec, ObjectReferenceRuntime, ObjectReferenceRuntimeBuilder,
};
pub use json::{ProtectedEntityJsonExt, ReferenceInputMode};
pub use teaql_runtime::object_reference::{
    ObjectReferenceCodec, ObjectReferenceError, ObjectReferenceIdentity,
};
