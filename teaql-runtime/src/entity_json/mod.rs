//! Model-owned entity JSON. Never infer logical types from a JSON value or a
//! field's spelling, and never fall back to the lossy presentation serializer.
mod input;
mod mapping;
pub use mapping::{EntityIdentityMapping, EntityJsonMapping, IdentityMembers};
mod output;
mod scalar;

use crate::{JsonFieldNamingProfile, ObjectLocation, UserContext};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use teaql_core::Entity;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Kind {
    Id,
    Version,
    Integer,
    Long,
    Float,
    Double,
    Decimal,
    Text,
    Boolean,
    Date,
    Time,
    DateTime,
    Json,
    Reference {
        target: String,
        detail_key: String,
    },
    /// An inverse to-one relation has no foreign-key cell on its owner.
    One {
        target: String,
    },
    Many {
        target: String,
    },
}
impl Kind {
    fn description(&self) -> &'static str {
        match self {
            Self::Id => "unsigned 64-bit ID string",
            Self::Version | Self::Long => "signed 64-bit integer string",
            Self::Integer => "signed 32-bit Integer",
            Self::Float => "finite Float",
            Self::Double => "finite Double",
            Self::Decimal => "exact Decimal string",
            Self::Text => "string",
            Self::Boolean => "boolean",
            Self::Date => "calendar date",
            Self::Time => "wall-clock time",
            Self::DateTime => "millisecond RFC3339 instant",
            Self::Json => "JSON value",
            Self::Reference { .. } => "entity ID or entity object",
            Self::One { .. } => "entity object or null",
            Self::Many { .. } => "entity array",
        }
    }
}
#[derive(Debug, Clone)]
pub struct Field {
    canonical: String,
    record: String,
    kind: Kind,
    nullable: bool,
}
impl Field {
    pub fn new(canonical: impl Into<String>, record: impl Into<String>, kind: Kind) -> Self {
        Self {
            canonical: canonical.into(),
            record: record.into(),
            kind,
            nullable: false,
        }
    }
    pub fn nullable(mut self, nullable: bool) -> Self {
        self.nullable = nullable;
        self
    }
}
#[derive(Debug, Clone)]
pub struct Definition {
    name: String,
    ksml_type: String,
    fields: Vec<Field>,
}
impl Definition {
    pub fn new(name: impl Into<String>, fields: Vec<Field>) -> Self {
        let name = name.into();
        let ksml_type = model_element_name(&name);
        Self {
            name,
            ksml_type,
            fields,
        }
    }

    /// Preserve the original model element spelling if the native type name
    /// cannot reconstruct it, e.g. an acronym or a nonstandard identifier.
    pub fn with_ksml_type(mut self, name: impl Into<String>) -> Self {
        self.ksml_type = name.into();
        self
    }
}

// Match the default Java EntityDescriptor/NamingCase conversion. Consecutive
// capitals form individual words, e.g. URLItem -> u_r_l_item. Java iterates
// UTF-16 chars, hence supplementary characters remain exactly as provided.
fn model_element_name(native_type: &str) -> String {
    let mut result = String::with_capacity(native_type.len());
    let mut previous = None;
    for ch in native_type.chars() {
        match ch.len_utf16() == 1 && ch.is_uppercase() {
            true => {
                if previous.is_some_and(|prev| prev != '_') {
                    result.push('_');
                }
                result.push(ch.to_lowercase().next().unwrap_or(ch));
            }
            false => {
                result.push(ch);
            }
        }
        previous = Some(ch);
    }
    result
}
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub max_bytes: usize,
    pub max_depth: usize,
    pub max_nodes: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_bytes: 16 * 1024 * 1024,
            max_depth: 64,
            max_nodes: 100_000,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error {
    pub code: &'static str,
    pub location: ObjectLocation,
    pub instance_path: String,
    pub expected_kind: Option<&'static str>,
}
impl Error {
    pub fn to_wire(&self) -> serde_json::Value {
        let mut value = serde_json::json!({"code":self.code,"location":self.location.wire_segments(),"instancePath":self.instance_path});
        if let Some(expected) = self.expected_kind {
            value["expectedKind"] = expected.into()
        }
        value
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} at {}", self.code, self.instance_path)?;
        if let Some(expected) = self.expected_kind {
            write!(f, " (expected {expected})")?
        }
        Ok(())
    }
}
impl std::error::Error for Error {}
impl serde::Serialize for Error {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serde::Serialize::serialize(&self.to_wire(), serializer)
    }
}
#[derive(Debug)]
struct Schema {
    ksml_type: String,
    fields: Vec<Field>,
    names: [BTreeMap<String, usize>; 3],
    keys: BTreeSet<String>,
}
#[derive(Debug, Clone)]
pub struct Model {
    schemas: Arc<BTreeMap<String, Schema>>,
    reserved_names: Arc<BTreeSet<String>>,
    unique_model_types: bool,
    limits: Limits,
}
pub(super) fn failure(code: &'static str, location: &ObjectLocation, path: &str) -> Error {
    Error {
        code,
        location: location.clone(),
        instance_path: path.to_owned(),
        expected_kind: None,
    }
}
pub(super) fn pointer(path: &str, key: &str) -> String {
    format!("{}/{}", path, key.replace('~', "~0").replace('/', "~1"))
}
pub(super) fn reserved(key: &str) -> bool {
    matches!(
        key,
        "_comment"
            | "_dirty_fields"
            | "_original_values"
            | "_is_new"
            | "_is_deleted"
            | "__load_state"
            | "__teaql_runtime_state"
    )
}
pub(super) fn profile_index(profile: JsonFieldNamingProfile) -> usize {
    match profile {
        JsonFieldNamingProfile::CamelCase => 0,
        JsonFieldNamingProfile::SnakeCase => 1,
        JsonFieldNamingProfile::PascalCase => 2,
    }
}
pub(super) const PROFILES: [JsonFieldNamingProfile; 3] = [
    JsonFieldNamingProfile::CamelCase,
    JsonFieldNamingProfile::SnakeCase,
    JsonFieldNamingProfile::PascalCase,
];
impl Model {
    pub fn new(definitions: Vec<Definition>) -> Result<Self, Error> {
        let invalid = || failure("WIRE_MODEL", &ObjectLocation::root(), "");
        let mut schemas = BTreeMap::new();
        for definition in definitions {
            if definition.name.trim().is_empty() || schemas.contains_key(&definition.name) {
                return Err(invalid());
            }
            if definition
                .fields
                .iter()
                .filter(|field| matches!(field.kind, Kind::Id))
                .count()
                != 1
                || definition
                    .fields
                    .iter()
                    .filter(|field| matches!(field.kind, Kind::Version))
                    .count()
                    != 1
            {
                return Err(invalid());
            }
            let mut names: [BTreeMap<String, usize>; 3] = std::array::from_fn(|_| BTreeMap::new());
            let mut keys = BTreeSet::new();
            for (index, field) in definition.fields.iter().enumerate() {
                if field.canonical.is_empty()
                    || field.canonical.starts_with(['_', '#'])
                    || field.record.is_empty()
                    || !keys.insert(field.record.clone())
                {
                    return Err(invalid());
                }
                if let Kind::Reference { target, detail_key } = &field.kind
                    && (target.is_empty()
                        || detail_key.is_empty()
                        || !keys.insert(detail_key.clone()))
                {
                    return Err(invalid());
                }
                if matches!(field.kind, Kind::Id | Kind::Version | Kind::Many { .. })
                    && field.nullable
                {
                    return Err(invalid());
                }
                for profile in PROFILES {
                    for spelling in [profile.render(&field.canonical), field.canonical.clone()] {
                        if names[profile_index(profile)]
                            .insert(spelling, index)
                            .is_some_and(|old| old != index)
                        {
                            return Err(invalid());
                        }
                    }
                }
            }
            schemas.insert(
                definition.name,
                Schema {
                    ksml_type: definition.ksml_type,
                    fields: definition.fields,
                    names,
                    keys,
                },
            );
        }
        for schema in schemas.values() {
            for field in &schema.fields {
                if let Kind::Reference { target, .. } | Kind::One { target } | Kind::Many { target } =
                    &field.kind
                    && !schemas.contains_key(target)
                {
                    return Err(invalid());
                }
            }
        }
        // Native types must resolve to distinct authenticated model names. A
        // conflicting optional binding does not disable ordinary JSON.
        let mut seen_types = BTreeSet::new();
        let unique_model_types = schemas.values().all(|schema| {
            !schema.ksml_type.is_empty() && seen_types.insert(schema.ksml_type.as_str())
        });
        // Adapter configuration is per call; never rescan the business model to
        // find a collision in its reserved, underscore-prefixed transport namespace.
        let reserved_names = schemas
            .values()
            .flat_map(|schema| {
                schema
                    .keys
                    .iter()
                    .chain(schema.names.iter().flat_map(|names| names.keys()))
            })
            .filter(|name| name.starts_with('_'))
            .cloned()
            .collect();
        Ok(Self {
            schemas: Arc::new(schemas),
            reserved_names: Arc::new(reserved_names),
            unique_model_types,
            limits: Limits::default(),
        })
    }
    pub fn with_limits(mut self, limits: Limits) -> Result<Self, Error> {
        if limits.max_bytes == 0
            || limits.max_depth == 0
            || limits.max_depth > 64
            || limits.max_nodes == 0
        {
            return Err(failure("WIRE_MODEL", &ObjectLocation::root(), ""));
        }
        self.limits = limits;
        Ok(self)
    }
    fn schema(&self, name: &str, location: &ObjectLocation, path: &str) -> Result<&Schema, Error> {
        self.schemas
            .get(name)
            .ok_or_else(|| failure("WIRE_UNKNOWN_ENTITY", location, path))
    }
    pub fn serialize<T: Entity>(
        &self,
        entity: &T,
        profile: JsonFieldNamingProfile,
    ) -> Result<String, Error> {
        self.ordinary_mapping()
            .serialize_at(entity, profile, &ObjectLocation::root())
    }
    /// Presentation hydration, not proof that caller-supplied values are a
    /// verified editing snapshot. Save authorization remains a server concern.
    pub fn deserialize<T: Entity>(
        &self,
        context: &UserContext,
        payload: &str,
        profile: JsonFieldNamingProfile,
    ) -> Result<T, Error> {
        self.ordinary_mapping()
            .deserialize_at(context, payload, profile, &ObjectLocation::root())
    }
    pub fn deserialize_many<T: Entity>(
        &self,
        context: &UserContext,
        payload: &str,
        profile: JsonFieldNamingProfile,
    ) -> Result<Vec<T>, Error> {
        self.ordinary_mapping()
            .deserialize_many(context, payload, profile)
    }
}

impl UserContext {
    /// Report incomplete model identity without logging IDs, versions or tokens.
    pub fn warn_missing_entity_identity(&self, entity: &str, location: &ObjectLocation) {
        self.runtime_logger.write(
            "WARN",
            "entity.identity_incomplete",
            "Entity identity is incomplete",
            serde_json::json!({"entity": entity, "location":location.instance_path()}),
        );
    }
    pub fn encode_entity_json<T: Entity>(
        &self,
        entity: &T,
        profile: JsonFieldNamingProfile,
    ) -> Result<String, Error> {
        self.get_resource::<Model>()
            .ok_or_else(|| failure("WIRE_MODEL_NOT_INSTALLED", &ObjectLocation::root(), ""))?
            .serialize(entity, profile)
    }
    pub fn decode_entity_json<T: Entity>(
        &self,
        payload: &str,
        profile: JsonFieldNamingProfile,
    ) -> Result<T, Error> {
        self.get_resource::<Model>()
            .ok_or_else(|| failure("WIRE_MODEL_NOT_INSTALLED", &ObjectLocation::root(), ""))?
            .deserialize(self, payload, profile)
    }
}

#[cfg(test)]
mod tests;
