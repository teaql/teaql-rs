//! Contracts for optional, object-level identity protection at a transport boundary.
use std::{any::Any, fmt, sync::Arc};

use crate::UserContext;

pub trait ObjectReferenceIdentity {
    fn id(&self) -> i64;
    fn version(&self) -> i64;
    fn as_any(&self) -> &dyn Any;
}

pub trait ObjectReferenceCodec: Send + Sync {
    fn protect(
        &self,
        ctx: &UserContext,
        object_type: &str,
        identity: &dyn ObjectReferenceIdentity,
    ) -> Result<String, ObjectReferenceError>;

    fn restore(
        &self,
        ctx: &UserContext,
        secure_doc_ref: &str,
        expected_object_type: &str,
    ) -> Result<Box<dyn ObjectReferenceIdentity>, ObjectReferenceError>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ObjectReferenceError {
    Configuration,
    Unavailable,
    ProtectFailed,
    Invalid,
    RestoreFailed,
}

impl ObjectReferenceError {
    pub const fn code(self) -> &'static str {
        match self {
            Self::Configuration => "REFERENCE_CONFIGURATION",
            Self::Unavailable => "REFERENCE_UNAVAILABLE",
            Self::ProtectFailed => "REFERENCE_PROTECT_FAILED",
            Self::Invalid => "REFERENCE_INVALID",
            Self::RestoreFailed => "REFERENCE_RESTORE_FAILED",
        }
    }
}

impl fmt::Display for ObjectReferenceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code())
    }
}

impl std::error::Error for ObjectReferenceError {}

/// Host-selected binding. Context clones retain the shared codec.
#[derive(Clone, Default)]
pub struct ObjectReferenceBinding(pub Option<Arc<dyn ObjectReferenceCodec>>);

impl UserContext {
    pub fn object_reference_codec(&self) -> Option<&dyn ObjectReferenceCodec> {
        self.get_resource::<ObjectReferenceBinding>()?.0.as_deref()
    }

    pub fn protect_object_reference(
        &self,
        object_type: &str,
        identity: &dyn ObjectReferenceIdentity,
    ) -> Result<String, ObjectReferenceError> {
        let codec = self
            .object_reference_codec()
            .ok_or(ObjectReferenceError::Unavailable)?;
        let reference = codec.protect(self, object_type, identity)?;
        if reference.is_empty() {
            return Err(ObjectReferenceError::ProtectFailed);
        }
        Ok(reference)
    }

    pub fn restore_object_reference(
        &self,
        secure_doc_ref: &str,
        expected_object_type: &str,
    ) -> Result<Box<dyn ObjectReferenceIdentity>, ObjectReferenceError> {
        let codec = self
            .object_reference_codec()
            .ok_or(ObjectReferenceError::Unavailable)?;
        codec.restore(self, secure_doc_ref, expected_object_type)
    }
}
