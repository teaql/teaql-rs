use std::{
    any::Any,
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use serde_json::json;
use teaql_core::{Entity, Value, eval::LoadState};
use teaql_object_reference::{
    ObjectReferenceCodec, ObjectReferenceError, ObjectReferenceIdentity,
    ObjectReferenceRuntimeBuilder, ProtectedEntityJsonExt, ReferenceInputMode,
};
use teaql_runtime::{
    JsonFieldNamingProfile, ObjectLocation, RuntimeModule, UserContext,
    entity_json::{Definition, Field, Kind, Model},
};

#[teaql_macros::teaql_entity]
#[derive(Clone, Debug, teaql_macros::TeaqlEntity)]
#[teaql(entity = "OrderItem", indexed_layout)]
#[teaql(reverse_relation(
    name = "child_items",
    target = "OrderItem",
    local_key = "id",
    foreign_key = "parent_id",
    many,
    json_type = "Item"
))]
struct Item {
    #[teaql(id)]
    id: u64,
    #[teaql(version)]
    version: i64,
    label: Option<String>,
    metadata: serde_json::Value,
    #[teaql(column = "parent")]
    parent_id: Option<u64>,
    #[teaql(relation(target = "OrderItem", local_key = "parent_id", foreign_key = "id"))]
    parent: Option<Box<Item>>,
    #[teaql(dynamic)]
    properties: BTreeMap<String, Value>,
    #[teaql(skip)]
    __load_state: LoadState,
}
impl Item {
    const __TEAQL_FIELD_LAYOUT_REVISION: &'static str = "protected-items-v1";
    const __TEAQL_FIXED_FIELD_INDEXES: &'static [(&'static str, usize)] = &[
        ("id", 0),
        ("version", 1),
        ("label", 2),
        ("metadata", 3),
        ("parent", 4),
    ];
    const __TEAQL_FIXED_FIELD_MAPPINGS: &'static [(&'static str, &'static str, &'static str)] = &[
        ("id", "id", "id"),
        ("version", "version", "version"),
        ("label", "label", "label"),
        ("metadata", "metadata", "metadata"),
        ("parent", "parent_id", "parent"),
    ];
}

const PROFILE: JsonFieldNamingProfile = JsonFieldNamingProfile::CamelCase;

fn schema_module() -> RuntimeModule {
    let schema = Model::new(vec![Definition::new(
        "OrderItem",
        vec![
            Field::new("id", "id", Kind::Id),
            Field::new("version", "version", Kind::Version),
            Field::new("label", "label", Kind::Text).nullable(true),
            Field::new("metadata", "metadata", Kind::Json),
            Field::new(
                "parent",
                "parent_id",
                Kind::Reference {
                    target: "OrderItem".into(),
                    detail_key: "parent".into(),
                },
            )
            .nullable(true),
            Field::new(
                "child_items",
                "child_items",
                Kind::Many {
                    target: "OrderItem".into(),
                },
            ),
        ],
    )])
    .unwrap();
    RuntimeModule::new()
        .entity::<Item>()
        .entity_json_model(schema)
}

fn plain_context() -> UserContext {
    schema_module().into_context()
}

struct TestIdentity(i64, i64);
impl ObjectReferenceIdentity for TestIdentity {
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

#[derive(Default)]
struct TestCodec(Mutex<Vec<(String, i64, i64)>>);
impl ObjectReferenceCodec for TestCodec {
    fn protect(
        &self,
        ctx: &UserContext,
        object_type: &str,
        identity: &dyn ObjectReferenceIdentity,
    ) -> Result<String, ObjectReferenceError> {
        assert!(ctx.object_reference_codec().is_some());
        let mut entries = self.0.lock().unwrap();
        entries.push((object_type.to_owned(), identity.id(), identity.version()));
        Ok(format!("test-ref-{}", entries.len()))
    }
    fn restore(
        &self,
        _: &UserContext,
        reference: &str,
        object_type: &str,
    ) -> Result<Box<dyn ObjectReferenceIdentity>, ObjectReferenceError> {
        let index = reference
            .strip_prefix("test-ref-")
            .and_then(|s| s.parse::<usize>().ok())
            .and_then(|n| n.checked_sub(1));
        let entries = self.0.lock().unwrap();
        let (_, id, version) = index
            .and_then(|i| entries.get(i))
            .filter(|(name, _, _)| name == object_type)
            .ok_or(ObjectReferenceError::Invalid)?;
        Ok(Box::new(TestIdentity(*id, *version)))
    }
}
fn setup() -> (UserContext, Arc<TestCodec>) {
    let codec = Arc::new(TestCodec::default());
    let runtime = ObjectReferenceRuntimeBuilder::default()
        .object_reference_codec(codec.clone())
        .build()
        .unwrap();
    (runtime.bind_context(plain_context()), codec)
}
fn parse(ctx: &UserContext, json: &str) -> Item {
    ctx.decode_entity_json(json, PROFILE).unwrap()
}
fn protected(ctx: &UserContext, value: &Item) -> serde_json::Value {
    serde_json::from_str(&ctx.encode_protected_entity_json(value, PROFILE).unwrap()).unwrap()
}
fn existing(_: &ObjectLocation) -> ReferenceInputMode {
    ReferenceInputMode::ExistingOnly
}
fn create(_: &ObjectLocation) -> ReferenceInputMode {
    ReferenceInputMode::CreateOnly
}

#[test]
fn round_trip_loaded_graph_and_untyped_json() {
    let (ctx, codec) = setup();
    let ordinary = r#"{"id":"12","version":"0","metadata":{"_secureDocRef":"business","id":23},"childItems":[{"id":"34","version":"-6","parent":{"id":"12","version":"0"}}]}"#;
    let item = parse(&ctx, ordinary);
    let output = protected(&ctx, &item);
    assert!(output.get("id").is_none());
    assert!(output["childItems"][0].get("version").is_none());
    assert!(output["childItems"][0]["parent"]["_secureDocRef"].is_string());
    assert_eq!(
        output["metadata"],
        json!({"_secureDocRef":"business","id":23})
    );
    let recovered: Item = ctx
        .decode_protected_entity_json(&output.to_string(), PROFILE, &existing)
        .unwrap();
    assert_eq!(recovered.id, 12);
    assert_eq!(recovered.version, 0);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(
            &ctx.encode_entity_json(&recovered, PROFILE).unwrap()
        )
        .unwrap(),
        serde_json::from_str::<serde_json::Value>(ordinary).unwrap()
    );
    assert_eq!(codec.0.lock().unwrap().len(), 3);
}

#[test]
fn missing_identity_new_objects_and_scalar_foreign_keys_never_leak() {
    let (ctx, codec) = setup();
    let mut new_item = parse(&ctx, r#"{"id":"123","version":"1","label":"new"}"#);
    new_item.mark_as_new();
    let partial = parse(&ctx, r#"{"id":"998","label":"partial"}"#);
    let foreign_key = parse(&ctx, r#"{"parent":"234"}"#);
    let complete = parse(&ctx, r#"{"id":"1","version":"9"}"#);
    let batch = ctx
        .encode_protected_entities_json(&[new_item, partial, foreign_key, complete], PROFILE)
        .unwrap();
    let values: serde_json::Value = serde_json::from_str(&batch).unwrap();
    assert_eq!(
        values,
        json!([{"label":"new"},{"label":"partial"},{"parent":{}},{"_secureDocRef":"test-ref-1"}])
    );
    assert_eq!(codec.0.lock().unwrap().len(), 1);
    let overflow = parse(&ctx, r#"{"id":"18446744073709551615","version":"1"}"#);
    assert_eq!(
        ctx.encode_protected_entity_json(&overflow, PROFILE)
            .unwrap_err()
            .code,
        "REFERENCE_PROTECT_FAILED"
    );
    let mut embedded = parse(&ctx, r#"{"id":"8","version":"12"}"#);
    embedded.mark_as_new();
    let mut owner = parse(&ctx, r#"{"id":"41","version":"1"}"#);
    owner.parent = Some(Box::new(embedded));
    assert_eq!(protected(&ctx, &owner)["parent"], json!({}));
}

#[test]
fn input_rejects_raw_duplicates_and_invalid_credential_at_typed_locations() {
    let (ctx, _) = setup();
    let item = parse(&ctx, r#"{"id":"7","version":"-2"}"#);
    let token = protected(&ctx, &item)["_secureDocRef"]
        .as_str()
        .unwrap()
        .to_owned();
    for (payload, code) in [
        (r#"{"id":0}"#, "REFERENCE_RAW_IDENTITY"),
        (r#"{"version":null}"#, "REFERENCE_RAW_IDENTITY"),
        (
            r#"{"version":"4","_secureDocRef":"bad"}"#,
            "REFERENCE_RAW_IDENTITY",
        ),
        (r#"{"id":1,"id":1}"#, "REFERENCE_DUPLICATE_MEMBER"),
        (
            r#"{"_secureDocRef":"one","_secureDocRef":"two"}"#,
            "REFERENCE_DUPLICATE_MEMBER",
        ),
        (r#"{"_secureDocRef":null}"#, "REFERENCE_INVALID"),
        (r#"{"_secureDocRef":false}"#, "REFERENCE_INVALID"),
        (r#"{"_secureDocRef":""}"#, "REFERENCE_INVALID"),
        (r#"{"_secureDocRef":"tqd1.old"}"#, "REFERENCE_INVALID"),
        (r#"{"label":"missing"}"#, "REFERENCE_REQUIRED"),
    ] {
        let error = ctx
            .decode_protected_entity_json::<Item>(payload, PROFILE, &existing)
            .unwrap_err();
        assert_eq!(error.code, code);
        assert_eq!(error.instance_path, "");
    }
    for (parent, code) in [
        (json!(22), "REFERENCE_RAW_IDENTITY"),
        (json!({"id":"9"}), "REFERENCE_RAW_IDENTITY"),
        (json!({}), "REFERENCE_REQUIRED"),
    ] {
        let payload = json!({"_secureDocRef":token,"parent":parent});
        let error = ctx
            .decode_protected_entity_json::<Item>(&payload.to_string(), PROFILE, &existing)
            .unwrap_err();
        assert_eq!(error.code, code);
        assert_eq!(error.instance_path, "/parent");
    }
    let duplicate = r#"[{"Id":"1","id":"2"}]"#;
    let err = ctx
        .decode_protected_entities_json::<Item>(
            duplicate,
            JsonFieldNamingProfile::PascalCase,
            &existing,
        )
        .unwrap_err();
    assert_eq!(
        (err.code, err.instance_path.as_str()),
        ("REFERENCE_DUPLICATE_MEMBER", "/0")
    );
    let mode_error = ctx
        .decode_protected_entity_json::<Item>(
            &json!({"_secureDocRef":token}).to_string(),
            PROFILE,
            &create,
        )
        .unwrap_err();
    assert_eq!(mode_error.code, "REFERENCE_INPUT_MODE");
    let prefix = ObjectLocation::hash_root("payload").element(2);
    let err = ctx
        .decode_protected_entity_at::<Item>(
            r#"{"_secureDocRef":"bad"}"#,
            PROFILE,
            &prefix,
            &existing,
        )
        .unwrap_err();
    assert_eq!(err.instance_path, "/payload/2");
}

#[test]
fn create_permission_is_position_specific_including_identityless_graphs() {
    let (ctx, _) = setup();
    let item = parse(&ctx, r#"{"id":"1","version":"9"}"#);
    let reference = protected(&ctx, &item);
    let input = json!([{"label":"new root","childItems":[{"label":"new child","parent":{"label":"new grandparent"}},reference]}]);
    let modes = |loc: &ObjectLocation| {
        if loc.instance_path() == "/0/childItems/1" {
            ReferenceInputMode::ExistingOnly
        } else {
            ReferenceInputMode::CreateOnly
        }
    };
    let items = ctx
        .decode_protected_entities_json::<Item>(&input.to_string(), PROFILE, &modes)
        .unwrap();
    assert!(items[0].is_new());
    assert!(!items[0].is_field_loaded("id"));
    let out = protected(&ctx, &items[0]);
    assert_eq!(out["label"], "new root");
    assert_eq!(
        out["childItems"][0],
        json!({"label":"new child","parent":{"label":"new grandparent"}})
    );
    assert!(out["childItems"][1]["_secureDocRef"].is_string());
    assert!(out.get("_secureDocRef").is_none());
}

#[test]
fn ordinary_bindings_nullable_empty_and_dynamic_collisions_remain_distinct() {
    let ordinary = plain_context();
    let root = parse(&ordinary, r#"{"id":"7","version":"3"}"#);
    assert_eq!(
        ordinary
            .encode_protected_entity_json(&root, PROFILE)
            .unwrap_err()
            .code,
        "REFERENCE_UNAVAILABLE"
    );
    let (ctx, _) = setup();
    let absent = protected(&ctx, &root);
    assert!(absent.get("childItems").is_none() && absent.get("parent").is_none());
    let loaded = parse(
        &ctx,
        r#"{"id":"7","version":"3","parent":null,"childItems":[]}"#,
    );
    let output = protected(&ctx, &loaded);
    assert_eq!(output.get("parent"), Some(&json!(null)));
    assert_eq!(output.get("childItems"), Some(&json!([])));
    let collision = parse(
        &ctx,
        r#"{"id":"7","version":"3","_secureDocRef":"private"}"#,
    );
    assert_eq!(
        ctx.encode_protected_entity_json(&collision, PROFILE)
            .unwrap_err()
            .code,
        "REFERENCE_FIELD_COLLISION"
    );
    let wire = ctx.encode_entity_json(&collision, PROFILE).unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&wire).unwrap()["id"],
        "7"
    );
}

#[test]
fn declared_collision_fails_before_traversing_an_unloaded_property() {
    let (mut ctx, codec) = setup();
    let item = parse(&ctx, r#"{"id":"4","version":"3"}"#);
    let conflicting = Model::new(vec![Definition::new(
        "OrderItem",
        vec![
            Field::new("id", "id", Kind::Id),
            Field::new("version", "version", Kind::Version),
            Field::new("other_name", "_secureDocRef", Kind::Text),
        ],
    )])
    .unwrap();
    ctx.insert_resource(conflicting);
    let error = ctx
        .encode_protected_entity_json(&item, PROFILE)
        .unwrap_err();
    assert_eq!(error.code, "REFERENCE_FIELD_COLLISION");
    assert!(codec.0.lock().unwrap().is_empty());
}

#[test]
fn incomplete_identity_warns_without_logging_business_values() {
    use teaql_runtime::{RuntimeLogger, RuntimeLoggingOptions};
    let dir = tempfile::tempdir().unwrap();
    let output = dir.path().join("events.jsonl");
    let logger = RuntimeLogger::new(RuntimeLoggingOptions {
        working_directory: Some(dir.path().to_owned()),
        environment: Some(BTreeMap::from([(
            "TEAQL_LOG_ENDPOINT".into(),
            "events.jsonl".into(),
        )])),
        ..Default::default()
    })
    .unwrap();
    let mut ctx = UserContext::new_with_logger(Arc::new(logger));
    schema_module().apply_to(&mut ctx);
    let runtime = ObjectReferenceRuntimeBuilder::default()
        .object_reference_codec(Arc::new(TestCodec::default()))
        .build()
        .unwrap();
    let ctx = runtime.bind_context(ctx);
    let root = parse(
        &ctx,
        r#"{"id":"738291","version":"1","parent":"3458791","label":"private-data"}"#,
    );
    let new_item = ctx
        .decode_protected_entity_json::<Item>(r#"{"label":"new"}"#, PROFILE, &create)
        .unwrap();
    let batch = ctx
        .encode_protected_entities_json(&[new_item, root], PROFILE)
        .unwrap();
    assert!(batch.contains("test-ref-1"));
    let text = std::fs::read_to_string(output).unwrap();
    let records = text
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .filter(|row| row["event"] == "entity.identity_incomplete")
        .collect::<Vec<_>>();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["level"], "WARN");
    assert_eq!(records[0]["location"], "/1/parent");
    for secret in ["738291", "3458791", "private-data", "test-ref-1"] {
        assert!(!text.contains(secret));
    }
}

#[test]
fn authenticated_type_comes_from_trusted_model_and_supports_exact_ksml_names() {
    let (mut ctx, codec) = setup();
    let item = parse(&ctx, r#"{"id":"3","version":"-7"}"#);
    let conventional = protected(&ctx, &item);
    assert_eq!(codec.0.lock().unwrap()[0].0, "order_item");
    let schema_fields = || {
        vec![
            Field::new("id", "id", Kind::Id),
            Field::new("version", "version", Kind::Version),
        ]
    };
    let model = Model::new(vec![
        Definition::new("OrderItem", schema_fields()).with_ksml_type("Order_ENTRY"),
    ])
    .unwrap();
    ctx.insert_resource(model);
    assert_eq!(
        ctx.decode_protected_entity_json::<Item>(&conventional.to_string(), PROFILE, &existing)
            .unwrap_err()
            .code,
        "REFERENCE_INVALID"
    );
    let custom = protected(&ctx, &item);
    assert_eq!(codec.0.lock().unwrap()[1].0, "Order_ENTRY");
    let restored: Item = ctx
        .decode_protected_entity_json(&custom.to_string(), PROFILE, &existing)
        .unwrap();
    assert_eq!((restored.id, restored.version), (3, -7));
    let ambiguous = Model::new(vec![
        Definition::new("OrderItem", schema_fields()).with_ksml_type("same"),
        Definition::new("OtherItem", schema_fields()).with_ksml_type("same"),
    ])
    .unwrap();
    ctx.insert_resource(ambiguous);
    assert_eq!(
        ctx.encode_protected_entity_json(&item, PROFILE)
            .unwrap_err()
            .code,
        "WIRE_MODEL"
    );
    assert!(ctx.encode_entity_json(&item, PROFILE).is_ok());
}
