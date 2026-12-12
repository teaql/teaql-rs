use std::{collections::HashMap, env, error::Error};

use serde_json::Value;
use teaql_core::eval::LoadState;
use teaql_object_reference::{
    ObjectReferenceRuntimeBuilder, ProtectedEntityJsonExt, ReferenceInputMode,
};
use teaql_runtime::{
    JsonFieldNamingProfile, RuntimeModule,
    entity_json::{Definition, Field, Kind, Model},
};

#[teaql_macros::teaql_entity]
#[derive(Clone, Debug, teaql_macros::TeaqlEntity)]
#[teaql(entity = "OrderItem", indexed_layout)]
struct OrderItem {
    #[teaql(id)]
    id: u64,
    #[teaql(version)]
    version: i64,
    quantity: i32,
    #[teaql(skip)]
    __load_state: LoadState,
}

impl OrderItem {
    const __TEAQL_FIELD_LAYOUT_REVISION: &'static str = "order-line-v1";
    const __TEAQL_FIXED_FIELD_INDEXES: &'static [(&'static str, usize)] =
        &[("id", 0), ("version", 1), ("quantity", 2)];
    const __TEAQL_FIXED_FIELD_MAPPINGS: &'static [(&'static str, &'static str, &'static str)] = &[
        ("id", "id", "id"),
        ("version", "version", "version"),
        ("quantity", "quantity", "quantity"),
    ];
}

fn main() -> Result<(), Box<dyn Error>> {
    let mut args = env::args().skip(1);
    let quantity = args.next().unwrap_or_else(|| "5".into()).parse::<i32>()?;
    if quantity < 1 || args.next().is_some() {
        return Err("Usage: order-line-editor [positive quantity]".into());
    }

    let model = Model::new(vec![Definition::new(
        "OrderItem",
        vec![
            Field::new("id", "id", Kind::Id),
            Field::new("version", "version", Kind::Version),
            Field::new("quantity", "quantity", Kind::Integer),
        ],
    )])?;
    let runtime = ObjectReferenceRuntimeBuilder::default()
        .enable_object_references()
        .build()?;
    let ctx = runtime.bind_context(
        RuntimeModule::new()
            .entity::<OrderItem>()
            .entity_json_model(model)
            .into_context(),
    );
    let profile = JsonFieldNamingProfile::CamelCase;
    let line: OrderItem =
        ctx.decode_entity_json(r#"{"id":"8172","version":"3","quantity":2}"#, profile)?;
    let mut orders = HashMap::from([(line.id, line)]);

    let loaded = ctx.encode_protected_entity_json(&orders[&8172], profile)?;
    println!("Loaded: {loaded}");

    // The editor only sees the protected response.
    let mut edit: Value = serde_json::from_str(&loaded)?;
    edit["quantity"] = quantity.into();
    let submitted = serde_json::to_string(&edit)?;
    println!("Submitted: {submitted}");

    let update: OrderItem = ctx
        .decode_protected_entity_json(&submitted, profile, &|_| ReferenceInputMode::ExistingOnly)?;
    let stored = orders
        .get_mut(&update.id)
        .ok_or("Order line no longer exists")?;
    if stored.version != update.version {
        return Err("Order line has changed; reload before editing".into());
    }
    if update.quantity < 1 {
        return Err("Quantity must be positive".into());
    }
    stored.quantity = update.quantity;
    stored.version += 1;

    let saved = ctx.encode_protected_entity_json(&orders[&update.id], profile)?;
    println!("Saved: {saved}");
    Ok(())
}
