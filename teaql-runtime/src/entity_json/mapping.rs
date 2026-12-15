//! Call-scoped hooks for typed identity members. The model still owns graph
//! traversal, field naming, limits, scalar conversion and hydration.
use super::{Error, JsonFieldNamingProfile, Model, ObjectLocation, failure, input, output};
use crate::UserContext;
use teaql_core::{Entity, EntityJsonTraversal, EntityJsonTraversalError, Value};

#[derive(Default)]
pub struct IdentityMembers<'a> {
    pub id_count: usize,
    pub version_count: usize,
    pub reference_count: usize,
    /// None for a missing or non-string reference. The count disambiguates.
    pub reference: Option<&'a str>,
}

/// Operates only on an installed model's typed entity objects.
pub trait EntityIdentityMapping {
    fn wire_member(&self) -> &'static str;
    fn encode(
        &self,
        entity: &str,
        id: Option<&Value>,
        version: Option<&Value>,
        is_new: bool,
        location: &ObjectLocation,
    ) -> Result<Option<String>, &'static str>;
    fn decode(
        &self,
        entity: &str,
        members: IdentityMembers<'_>,
        location: &ObjectLocation,
    ) -> Result<Option<(u64, i64)>, &'static str>;
    fn reserved_field_error(&self) -> &'static str;
    fn scalar_relation_error(&self) -> &'static str;
}

/// One model, boundary policy and request. Raw client input cannot select a policy.
pub struct EntityJsonMapping<'a> {
    pub(super) model: &'a Model,
    pub(super) identity: Option<&'a dyn EntityIdentityMapping>,
}
impl Model {
    pub fn with_identity_mapping<'a>(
        &'a self,
        identity: &'a dyn EntityIdentityMapping,
    ) -> Result<EntityJsonMapping<'a>, Error> {
        // A declared field colliding with the transport member is invalid even if unloaded.
        if !self.unique_model_types {
            return Err(failure("WIRE_MODEL", &ObjectLocation::root(), ""));
        }
        let name = identity.wire_member();
        if !name.starts_with('_') || self.reserved_names.contains(name) {
            return Err(failure(
                identity.reserved_field_error(),
                &ObjectLocation::root(),
                "",
            ));
        }
        Ok(EntityJsonMapping {
            model: self,
            identity: Some(identity),
        })
    }

    pub(super) fn ordinary_mapping(&self) -> EntityJsonMapping<'_> {
        EntityJsonMapping {
            model: self,
            identity: None,
        }
    }
}

impl EntityJsonMapping<'_> {
    fn write_value<T: Entity>(
        &self,
        value: &T,
        profile: JsonFieldNamingProfile,
        location: &ObjectLocation,
        budget: &mut usize,
        depth: usize,
    ) -> Result<serde_json::Value, Error> {
        let path = location.instance_path_with(profile);
        let mut traversal =
            EntityJsonTraversal::for_strict_wire(self.model.limits.max_depth, *budget);
        if self.identity.is_some() {
            traversal.track_lifecycle(location.clone(), value.is_new());
        }
        let record = value.borrowed_json_values(&mut traversal);
        if let Some(error) = traversal.failure() {
            let code = match error {
                EntityJsonTraversalError::Cycle => "WIRE_ENTITY_CYCLE",
                EntityJsonTraversalError::Limit => "WIRE_JSON_LIMIT",
                EntityJsonTraversalError::DynamicPropertyCollision => "WIRE_FIELD_COLLISION",
            };
            return Err(failure(code, location, &path));
        }
        let record =
            record.ok_or_else(|| failure("WIRE_ENTITY_CARRIER_REQUIRED", location, &path))?;
        output::Writer {
            model: self.model,
            identity: self.identity,
            new_objects: traversal.new_objects(),
        }
        .write_entity(
            T::ENTITY_NAME,
            &record,
            profile,
            location,
            &path,
            depth,
            budget,
        )
    }

    fn json(&self, value: &serde_json::Value) -> Result<String, Error> {
        let output = serde_json::to_string(value)
            .map_err(|_| failure("WIRE_INVALID_JSON", &ObjectLocation::root(), ""))?;
        if output.len() > self.model.limits.max_bytes {
            return Err(failure("WIRE_JSON_LIMIT", &ObjectLocation::root(), ""));
        }
        Ok(output)
    }

    pub fn serialize_at<T: Entity>(
        &self,
        value: &T,
        profile: JsonFieldNamingProfile,
        location: &ObjectLocation,
    ) -> Result<String, Error> {
        let mut budget = self.model.limits.max_nodes;
        self.json(&self.write_value(value, profile, location, &mut budget, 0)?)
    }

    pub fn serialize_many<T: Entity>(
        &self,
        values: &[T],
        profile: JsonFieldNamingProfile,
    ) -> Result<String, Error> {
        let mut budget = self.model.limits.max_nodes - 1;
        let items = values
            .iter()
            .enumerate()
            .map(|(index, value)| {
                self.write_value(
                    value,
                    profile,
                    &ObjectLocation::array_root(index),
                    &mut budget,
                    1,
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        self.json(&serde_json::Value::Array(items))
    }

    pub fn deserialize_at<T: Entity>(
        &self,
        context: &UserContext,
        payload: &str,
        profile: JsonFieldNamingProfile,
        location: &ObjectLocation,
    ) -> Result<T, Error> {
        let path = location.instance_path_with(profile);
        let node = input::parse(payload, self.model.limits)?;
        let value = self.read_entity(T::ENTITY_NAME, node, profile, location, &path)?;
        context
            .decode_mapped_json_entity::<T>(&value, self.identity.is_some())
            .map_err(|_| failure("WIRE_ENTITY_HYDRATION", location, &path))
    }

    pub fn deserialize_many<T: Entity>(
        &self,
        context: &UserContext,
        payload: &str,
        profile: JsonFieldNamingProfile,
    ) -> Result<Vec<T>, Error> {
        let nodes = match input::parse(payload, self.model.limits)? {
            input::Node::Array(nodes) => nodes,
            _ => {
                return Err(failure(
                    "WIRE_ENTITY_ARRAY_REQUIRED",
                    &ObjectLocation::root(),
                    "",
                ));
            }
        };
        let values = nodes
            .into_iter()
            .enumerate()
            .map(|(index, node)| {
                let location = ObjectLocation::array_root(index);
                self.read_entity(
                    T::ENTITY_NAME,
                    node,
                    profile,
                    &location,
                    &location.instance_path_with(profile),
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        context
            .decode_mapped_json_entities::<T>(
                &serde_json::Value::Array(values),
                self.identity.is_some(),
            )
            .map_err(|_| failure("WIRE_ENTITY_HYDRATION", &ObjectLocation::root(), ""))
    }
}
