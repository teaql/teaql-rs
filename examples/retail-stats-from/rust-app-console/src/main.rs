//! Case 008. One list request, four independent SQL groupings for every store.
mod fixture;

use chrono::NaiveDate;
use retail_insight_service_core::{
    service_runtime, RetailStore, ServiceRuntimeConfig, TeaqlRuntime, Q,
};
use teaql_core::{Entity as _, SmartList, Value};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

async fn october(context: &impl TeaqlRuntime) -> Result<SmartList<RetailStore>> {
    let orders = || {
        Q::sales_orders_minimal()
            .with_business_date_greater_than_or_equal_to(
                NaiveDate::from_ymd_opt(2026, 10, 1).unwrap(),
            )
            .with_business_date_less_than(NaiveDate::from_ymd_opt(2026, 11, 1).unwrap())
            .with_currency_code_is("CNY")
            .count_as("orders")
            .sum_total_minor_as("amount")
            .limit(100)
    };
    let paid = || orders().with_order_status_is_paid();

    let page = Q::retail_stores_minimal()
        .select_store_code()
        .stats_from_sales_orders_as("byStatus", orders().group_by_order_status_as("status"))
        .stats_from_sales_orders_as("byChannel", paid().group_by_sales_channel_as("channel"))
        .stats_from_sales_orders_as("byMember", paid().group_by_member_account_as("member"))
        .stats_from_sales_orders_as("byDay", paid().group_by_business_date_as("day"))
        .order_by_store_code_asc()
        .limit(10)
        .comment("Load October order status and three paid breakdowns per store")
        .purpose("Reconcile the order queue with paid sales across channels, buyers and dates")
        .execute_for_list(context)
        .await?;
    Ok(page)
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut context = service_runtime(ServiceRuntimeConfig {
        database_url: ":memory:".into(),
    })
    .await?;
    context.ensure_schema().await?;
    let members = fixture::seed(&context).await?;

    context.enable_all_sql_log();
    context.clear_sql_logs();
    let page = october(&context).await?;
    let statements = context.sql_logs();
    assert_eq!(statements.len(), 5);
    for statement in &statements[1..] {
        let sql = statement.sql.to_ascii_uppercase();
        assert!(sql.contains("COUNT(") && sql.contains("SUM("));
        let (_, filtered) = sql
            .split_once("WHERE")
            .expect("each breakdown needs filters");
        let (filters, _) = filtered
            .split_once("GROUP BY")
            .expect("expected SQL grouping");
        assert!(filters.contains("CURRENCY_CODE"));
        assert_eq!(filters.matches("BUSINESS_DATE").count(), 2);
    }

    assert_eq!(page.len(), 3);
    for (store, code) in page.data.into_iter().zip(["E1", "E2", "E3"]) {
        let values = store.into_values();
        assert_eq!(
            values.get("store_code").and_then(Value::try_text),
            Some(code)
        );
        println!("{code}");
        for alias in ["byStatus", "byChannel", "byMember", "byDay"] {
            let Some(Value::List(groups)) = values.get(alias) else {
                return Err(format!("{code} is missing the {alias} result").into());
            };
            println!("  {alias} = {}", values[alias].to_json_value());
            fixture::check(code, alias, groups, members);
        }
    }
    println!("PASS Case 008: three stores, four breakdowns, five SQL statements");
    Ok(())
}
