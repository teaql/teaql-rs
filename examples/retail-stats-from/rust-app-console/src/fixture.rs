//! Fixed expectations for the four October CNY orders. Amounts use minor units.
use super::Result;
use chrono::NaiveDate;
use retail_insight_service_core::{AuditedSave, TeaqlRuntime, Q};
use teaql_core::{Entity as _, Value};

pub async fn seed(context: &impl TeaqlRuntime) -> Result<[u64; 2]> {
    let roots = Q::retail_groups_minimal()
        .limit(2)
        .comment("Read the retail group installed by schema bootstrap")
        .purpose("Create the sample stores and member accounts under one chain")
        .execute_for_list(context)
        .await?;
    assert_eq!(roots.len(), 1);
    let group = roots.data[0].id();
    let mut region = Q::sales_regions()
        .comment("Set up the eastern region")
        .purpose("Give the three sample stores a common region")
        .new_entity(context)?;
    region
        .update_retail_group_id(group)
        .update_region_code("EAST")
        .update_name("East");
    let east = region
        .audit_as("Create the East sales region")
        .save(context)
        .await?;

    let mut stores = Vec::new();
    for (code, name) in [("E1", "Riverside"), ("E2", "City Center"), ("E3", "Harbor")] {
        let mut store = Q::retail_stores()
            .comment("Prepare a retail location")
            .purpose("Include two stores with CNY orders and one with only USD sales")
            .new_entity(context)?;
        store
            .update_sales_region_id(east.id())
            .update_store_code(code)
            .update_name(name)
            .update_floor_sqm(800);
        stores.push(
            store
                .audit_as("Open one sample store")
                .save(context)
                .await?
                .id(),
        );
    }
    let mut buyers = [0; 2];
    for (slot, name) in buyers.iter_mut().zip(["A", "B"]) {
        let mut member = Q::member_accounts()
            .comment("Prepare a member account")
            .purpose("Show the same member shopping in two stores")
            .new_entity(context)?;
        member
            .update_retail_group_id(group)
            .update_member_code(name);
        *slot = member
            .audit_as("Register a synthetic buyer")
            .save(context)
            .await?
            .id();
    }
    let [a, b] = buyers;
    for (number, store, buyer, month, day, counter, paid, currency, amount) in [
        ("SO-001", stores[0], a, 10, 2, false, true, "CNY", 20_000),
        ("SO-002", stores[0], a, 10, 2, false, false, "CNY", 10_000),
        ("SO-003", stores[1], b, 10, 3, false, true, "CNY", 30_000),
        ("SO-004", stores[1], a, 10, 4, true, true, "CNY", 90_000),
        ("SO-005", stores[0], b, 11, 1, false, true, "CNY", 50_000),
        ("SO-006", stores[2], b, 10, 2, false, true, "USD", 888),
    ] {
        let mut order = Q::sales_orders()
            .comment("Prepare one dated sales order")
            .purpose("Separate the order queue from paid monthly revenue")
            .new_entity(context)?;
        order
            .update_retail_store_id(store)
            .update_member_account_id(buyer)
            .update_order_number(number)
            .update_business_date(NaiveDate::from_ymd_opt(2026, month, day).unwrap())
            .update_currency_code(currency)
            .update_total_minor(amount)
            .update_cost_minor(0);
        if counter {
            order.update_sales_channel_to_counter();
        } else {
            order.update_sales_channel_to_online();
        }
        if paid {
            order.update_order_status_to_paid();
        } else {
            order.update_order_status_to_draft();
        }
        order
            .audit_as("Record one fixture order")
            .save(context)
            .await?;
    }
    Ok(buyers)
}

pub fn check(store: &str, alias: &str, groups: &[Value], [a, b]: [u64; 2]) {
    let a = a.to_string();
    let b = b.to_string();
    let (key, expected): (&str, &[(&str, i64, i64)]) = match (store, alias) {
        ("E1", "byStatus") => ("status", &[("1001", 1, 10_000), ("1003", 1, 20_000)]),
        ("E1", "byChannel") => ("channel", &[("1001", 1, 20_000)]),
        ("E1", "byMember") => ("member", &[(&a, 1, 20_000)]),
        ("E1", "byDay") => ("day", &[("2026-10-02", 1, 20_000)]),
        ("E2", "byStatus") => ("status", &[("1003", 2, 120_000)]),
        ("E2", "byChannel") => ("channel", &[("1001", 1, 30_000), ("1002", 1, 90_000)]),
        ("E2", "byMember") => ("member", &[(&a, 1, 90_000), (&b, 1, 30_000)]),
        ("E2", "byDay") => (
            "day",
            &[("2026-10-03", 1, 30_000), ("2026-10-04", 1, 90_000)],
        ),
        ("E3", _) => ("", &[]),
        _ => panic!("Unexpected group {store}.{alias}"),
    };
    assert_eq!(groups.len(), expected.len(), "{store}.{alias}");
    for &(id, orders, amount) in expected {
        assert!(
            groups.iter().any(|group| {
                let Value::Object(row) = group else {
                    return false;
                };
                let actual = match row.get(key) {
                    Some(Value::Date(date)) => date.to_string(),
                    Some(Value::Text(text)) => text.clone(),
                    Some(value) => value.try_u64().unwrap().to_string(),
                    None => return false,
                };
                actual == id
                    && row.get("orders").and_then(Value::try_i64) == Some(orders)
                    && row.get("amount").and_then(Value::try_i64) == Some(amount)
            }),
            "{store}.{alias} did not return {id}, {orders}, {amount}"
        );
    }
}
