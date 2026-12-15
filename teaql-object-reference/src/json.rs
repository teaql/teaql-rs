use crate::{ObjectReferenceError, ObjectReferenceIdentity};
use std::any::Any;
use teaql_core::{Entity, Value};
use teaql_runtime::{
    JsonFieldNamingProfile, ObjectLocation, UserContext,
    entity_json::{self, EntityIdentityMapping, Error, IdentityMembers, Model},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReferenceInputMode {
    ExistingOnly,
    CreateOnly,
    CreateOrExisting,
}

struct Identity(i64, i64);
impl ObjectReferenceIdentity for Identity {
    fn id(&self) -> i64 {
        self.0
    }
    fn version(&self) -> i64 {
        self.1
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct Adapter<'a> {
    context: &'a UserContext,
    mode: &'a dyn Fn(&ObjectLocation) -> ReferenceInputMode,
}
impl EntityIdentityMapping for Adapter<'_> {
    fn wire_member(&self) -> &'static str {
        "_secureDocRef"
    }
    fn reserved_field_error(&self) -> &'static str {
        "REFERENCE_FIELD_COLLISION"
    }
    fn scalar_relation_error(&self) -> &'static str {
        "REFERENCE_RAW_IDENTITY"
    }
    fn encode(
        &self,
        entity: &str,
        id: Option<&Value>,
        version: Option<&Value>,
        is_new: bool,
        location: &ObjectLocation,
    ) -> Result<Option<String>, &'static str> {
        if is_new {
            return Ok(None);
        }
        let available = |value: &&Value| !matches!(value, Value::Null | Value::TypedNull(_));
        let (id, version) = match (id.filter(available), version.filter(available)) {
            (Some(id), Some(version)) => (id, version),
            _ => {
                self.context.warn_missing_entity_identity(entity, location);
                return Ok(None);
            }
        };
        let signed = |value: &Value| match value {
            Value::U64(n) => i64::try_from(*n).ok(),
            Value::I64(n) => Some(*n),
            _ => None,
        };
        let error = ObjectReferenceError::ProtectFailed.code();
        let identity = Identity(signed(id).ok_or(error)?, signed(version).ok_or(error)?);
        self.context
            .protect_object_reference(entity, &identity)
            .map(Some)
            .map_err(|e| e.code())
    }
    fn decode(
        &self,
        entity: &str,
        members: IdentityMembers<'_>,
        location: &ObjectLocation,
    ) -> Result<Option<(u64, i64)>, &'static str> {
        if members.id_count > 1 || members.version_count > 1 || members.reference_count > 1 {
            return Err("REFERENCE_DUPLICATE_MEMBER");
        }
        if members.id_count != 0 || members.version_count != 0 {
            return Err("REFERENCE_RAW_IDENTITY");
        }
        let mode = (self.mode)(location);
        if members.reference_count == 0 {
            return match mode {
                ReferenceInputMode::ExistingOnly => Err("REFERENCE_REQUIRED"),
                _ => Ok(None),
            };
        }
        let reference = members
            .reference
            .filter(|s| !s.is_empty())
            .ok_or(ObjectReferenceError::Invalid.code())?;
        if mode == ReferenceInputMode::CreateOnly {
            return Err("REFERENCE_INPUT_MODE");
        }
        let identity = self
            .context
            .restore_object_reference(reference, entity)
            .map_err(|e| e.code())?;
        let id = u64::try_from(identity.id()).map_err(|_| ObjectReferenceError::Invalid.code())?;
        Ok(Some((id, identity.version())))
    }
}

pub trait ProtectedEntityJsonExt {
    fn encode_protected_entity_json<T: Entity>(
        &self,
        value: &T,
        profile: JsonFieldNamingProfile,
    ) -> Result<String, Error>;
    fn encode_protected_entities_json<T: Entity>(
        &self,
        values: &[T],
        profile: JsonFieldNamingProfile,
    ) -> Result<String, Error>;
    fn decode_protected_entity_json<T: Entity>(
        &self,
        json: &str,
        profile: JsonFieldNamingProfile,
        input_mode: &dyn Fn(&ObjectLocation) -> ReferenceInputMode,
    ) -> Result<T, Error>;
    fn decode_protected_entities_json<T: Entity>(
        &self,
        json: &str,
        profile: JsonFieldNamingProfile,
        input_mode: &dyn Fn(&ObjectLocation) -> ReferenceInputMode,
    ) -> Result<Vec<T>, Error>;
    /// Host DTO adapters pass the typed member's absolute location.
    fn encode_protected_entity_at<T: Entity>(
        &self,
        value: &T,
        profile: JsonFieldNamingProfile,
        location: &ObjectLocation,
    ) -> Result<String, Error>;
    /// The caller provides original JSON for this member, retaining duplicate keys.
    fn decode_protected_entity_at<T: Entity>(
        &self,
        json: &str,
        profile: JsonFieldNamingProfile,
        location: &ObjectLocation,
        input_mode: &dyn Fn(&ObjectLocation) -> ReferenceInputMode,
    ) -> Result<T, Error>;
}

fn model<'a>(
    context: &'a UserContext,
    location: &ObjectLocation,
    profile: JsonFieldNamingProfile,
) -> Result<&'a Model, entity_json::Error> {
    let missing = || Error {
        code: ObjectReferenceError::Unavailable.code(),
        location: location.clone(),
        instance_path: location.instance_path_with(profile),
        expected_kind: None,
    };
    context.object_reference_codec().ok_or_else(missing)?;
    context.get_resource::<Model>().ok_or_else(missing)
}
fn write_mode(_: &ObjectLocation) -> ReferenceInputMode {
    ReferenceInputMode::ExistingOnly
}
impl ProtectedEntityJsonExt for UserContext {
    fn encode_protected_entity_json<T: Entity>(
        &self,
        value: &T,
        profile: JsonFieldNamingProfile,
    ) -> Result<String, Error> {
        self.encode_protected_entity_at(value, profile, &ObjectLocation::root())
    }
    fn encode_protected_entities_json<T: Entity>(
        &self,
        values: &[T],
        profile: JsonFieldNamingProfile,
    ) -> Result<String, Error> {
        let adapter = Adapter {
            context: self,
            mode: &write_mode,
        };
        model(self, &ObjectLocation::root(), profile)?
            .with_identity_mapping(&adapter)?
            .serialize_many(values, profile)
    }
    fn decode_protected_entity_json<T: Entity>(
        &self,
        json: &str,
        profile: JsonFieldNamingProfile,
        input_mode: &dyn Fn(&ObjectLocation) -> ReferenceInputMode,
    ) -> Result<T, Error> {
        self.decode_protected_entity_at(json, profile, &ObjectLocation::root(), input_mode)
    }
    fn decode_protected_entities_json<T: Entity>(
        &self,
        json: &str,
        profile: JsonFieldNamingProfile,
        input_mode: &dyn Fn(&ObjectLocation) -> ReferenceInputMode,
    ) -> Result<Vec<T>, Error> {
        let adapter = Adapter {
            context: self,
            mode: input_mode,
        };
        model(self, &ObjectLocation::root(), profile)?
            .with_identity_mapping(&adapter)?
            .deserialize_many(self, json, profile)
    }
    fn encode_protected_entity_at<T: Entity>(
        &self,
        value: &T,
        profile: JsonFieldNamingProfile,
        location: &ObjectLocation,
    ) -> Result<String, Error> {
        let adapter = Adapter {
            context: self,
            mode: &write_mode,
        };
        model(self, location, profile)?
            .with_identity_mapping(&adapter)?
            .serialize_at(value, profile, location)
    }
    fn decode_protected_entity_at<T: Entity>(
        &self,
        json: &str,
        profile: JsonFieldNamingProfile,
        location: &ObjectLocation,
        input_mode: &dyn Fn(&ObjectLocation) -> ReferenceInputMode,
    ) -> Result<T, Error> {
        let adapter = Adapter {
            context: self,
            mode: input_mode,
        };
        model(self, location, profile)?
            .with_identity_mapping(&adapter)?
            .deserialize_at(self, json, profile, location)
    }
}
