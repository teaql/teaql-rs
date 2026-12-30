
use std::collections::BTreeMap;
use crate::TeaqlRuntime;
use crate::Q;
use teaql_core::Entity as _;
use crate::request_support::AuditedSave as _;

pub trait IntoU64 {
    fn into_u64(self) -> u64;
}

impl IntoU64 for u64 {
    fn into_u64(self) -> u64 {
        self
    }
}

impl IntoU64 for Option<&teaql_core::Value> {
    fn into_u64(self) -> u64 {
        self.and_then(|v| v.try_u64()).unwrap_or_default()
    }
}

#[derive(Debug, Copy, Clone)]
pub enum SampleDataScale {
    Tiny,
    Small,
    Medium,
}

pub struct SampleDataPlan {
    pub scale: SampleDataScale,
    pub seed: u64,
}

impl SampleDataPlan {
    pub fn small() -> Self {
        Self {
            scale: SampleDataScale::Small,
            seed: 0,
        }
    }
}

pub struct SampleDataReport {
    pub generated: BTreeMap<&'static str, usize>,
    pub skipped: Vec<SampleDataSkipped>,
}

pub struct SampleDataSkipped {
    pub entity: &'static str,
    pub reason: String,
}

#[derive(Debug)]
pub struct SampleDataError {
    message: String,
}

impl SampleDataError {
    fn from_display(error: impl std::fmt::Display) -> Self {
        Self {
            message: error.to_string(),
        }
    }
}

impl std::fmt::Display for SampleDataError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for SampleDataError {}

pub struct SampleDataState {
    pub plan: SampleDataPlan,
    pub references: BTreeMap<&'static str, Vec<u64>>,
    pub generated: BTreeMap<&'static str, usize>,
    pub skipped: Vec<SampleDataSkipped>,
}

impl SampleDataState {
    pub fn new(plan: SampleDataPlan) -> Self {
        Self {
            plan,
            references: BTreeMap::new(),
            generated: BTreeMap::new(),
            skipped: Vec::new(),
        }
    }

    pub fn add_reference(&mut self, entity: &'static str, id: u64) {
        self.references.entry(entity).or_default().push(id);
    }

    pub fn ids(&self, entity: &'static str) -> &[u64] {
        self.references.get(entity).map(|v| v.as_slice()).unwrap_or(&[])
    }

    pub fn pick_id(&self, entity: &'static str, salt: usize) -> Option<u64> {
        let ids = self.ids(entity);
        if ids.is_empty() {
            None
        } else {
            Some(ids[salt % ids.len()])
        }
    }

    pub fn pick_unused_id(&self, entity: &'static str, salt: usize, used: &std::collections::HashSet<u64>) -> Option<u64> {
        let ids = self.ids(entity);
        if ids.is_empty() {
            return None;
        }

        let best_id = ids[salt % ids.len()];
        if !used.contains(&best_id) {
            return Some(best_id);
        }

        for id in ids {
            if !used.contains(id) {
                return Some(*id);
            }
        }

        Some(best_id)
    }

    pub fn record_generated(&mut self, entity: &'static str) {
        *self.generated.entry(entity).or_default() += 1;
    }

    pub fn record_skipped(&mut self, entity: &'static str, reason: String) {
        self.skipped.push(SampleDataSkipped { entity, reason });
    }

    pub fn into_report(self) -> SampleDataReport {
        SampleDataReport {
            generated: self.generated,
            skipped: self.skipped,
        }
    }
}

pub async fn generate_sample_data<C>(
    context: &C,
    plan: SampleDataPlan,
) -> Result<SampleDataReport, SampleDataError>
where
    C: TeaqlRuntime + ?Sized,
{
    log::info!("Starting sample data generation. Scale: {:?}, Seed: {}", plan.scale, plan.seed);
    let mut state = SampleDataState::new(plan);

    load_root_retail_groups(context, &mut state).await?; //depth: 0

    load_constant_order_statuses(context, &mut state).await?;
    load_constant_refund_statuses(context, &mut state).await?;
    load_constant_sales_channels(context, &mut state).await?;

    generate_member_accounts(context, &mut state).await?;

    generate_product_categories(context, &mut state).await?;

    generate_sales_regions(context, &mut state).await?;

    generate_retail_stores(context, &mut state).await?;

    generate_stock_items(context, &mut state).await?;

    generate_sales_orders(context, &mut state).await?;

    generate_sales_lines(context, &mut state).await?;

    generate_return_credits(context, &mut state).await?;


    let report = state.into_report();
    log::info!("Sample data generation completed successfully. Generated: {} tables, Skipped: {} tables.", report.generated.len(), report.skipped.len());
    Ok(report)
}

async fn load_root_retail_groups<C>(
    context: &C,
    state: &mut SampleDataState,
) -> Result<(), SampleDataError>
where
    C: TeaqlRuntime + ?Sized,
{
    let list = Q::retail_groups().comment("what: inspect existing entities before sample-data initialization").purpose("why: avoid duplicate sample records").execute_for_list(context).await.unwrap_or_default();
    for item in list {
        state.add_reference(crate::RetailGroup::ENTITY_NAME, item.id().into_u64());
    }
    Ok(())
}

async fn load_constant_order_statuses<C>(
    context: &C,
    state: &mut SampleDataState,
) -> Result<(), SampleDataError>
where
    C: TeaqlRuntime + ?Sized,
{
    let list = Q::order_statuses().comment("what: inspect existing entities before sample-data initialization").purpose("why: avoid duplicate sample records").execute_for_list(context).await.unwrap_or_default();
    for item in list {
        state.add_reference(crate::OrderStatus::ENTITY_NAME, item.id().into_u64());
    }
    Ok(())
}

async fn load_constant_refund_statuses<C>(
    context: &C,
    state: &mut SampleDataState,
) -> Result<(), SampleDataError>
where
    C: TeaqlRuntime + ?Sized,
{
    let list = Q::refund_statuses().comment("what: inspect existing entities before sample-data initialization").purpose("why: avoid duplicate sample records").execute_for_list(context).await.unwrap_or_default();
    for item in list {
        state.add_reference(crate::RefundStatus::ENTITY_NAME, item.id().into_u64());
    }
    Ok(())
}

async fn load_constant_sales_channels<C>(
    context: &C,
    state: &mut SampleDataState,
) -> Result<(), SampleDataError>
where
    C: TeaqlRuntime + ?Sized,
{
    let list = Q::sales_channels().comment("what: inspect existing entities before sample-data initialization").purpose("why: avoid duplicate sample records").execute_for_list(context).await.unwrap_or_default();
    for item in list {
        state.add_reference(crate::SalesChannel::ENTITY_NAME, item.id().into_u64());
    }
    Ok(())
}

async fn generate_member_accounts<C>(
    context: &C,
    state: &mut SampleDataState,
) -> Result<(), SampleDataError>
where
    C: TeaqlRuntime + ?Sized,
{
        if state.ids("Retail Group").is_empty() {
            state.record_skipped(crate::MemberAccount::ENTITY_NAME, "Required dependency Retail Group is missing in reference pool".to_string());
            log::info!("Skipped generating Member Account: Required dependency Retail Group is missing in reference pool.");
            return Ok(());
        }


    let object_fields_count = 0 + 1;
    let base_fanout = std::cmp::max(1, object_fields_count) * 20;

    let fanout = match state.plan.scale {
        SampleDataScale::Tiny => base_fanout,
        SampleDataScale::Small => base_fanout * 5,
        SampleDataScale::Medium => base_fanout * 50,
    };

    log::info!("Generating sample data for Member Account (expected: {})...", fanout);

    for i in 0..fanout {
        let mut entity = Q::member_accounts().comment("what: initialize a sample entity").purpose("why: populate the requested sample dataset").new_entity(context).map_err(SampleDataError::from_display)?;
        let mut used_refs = std::collections::HashSet::<u64>::new();

                if let Some(ref_id) = state.pick_unused_id("Retail Group", i as usize, &used_refs) {
                    entity.update_retail_group_id(ref_id);
                    used_refs.insert(ref_id);
                } else {
                    // Optional relation was missing in reference pool
                }
                entity.update_member_code(format!("{} {}", "MBR-9001", i + 1));

                {
                    let days = ((i as u64 + state.plan.seed) % (365 * 3)) as i64;
                    let past = chrono::Utc::now().naive_utc() - chrono::Duration::try_days(days).unwrap_or_default();
                    entity.update_create_time(teaql_core::time::Timestamp(past.and_utc().timestamp_millis()));
                }

                {
                    let days = ((i as u64 + state.plan.seed) % (365 * 3)) as i64;
                    let past = chrono::Utc::now().naive_utc() - chrono::Duration::try_days(days).unwrap_or_default();
                    entity.update_update_time(teaql_core::time::Timestamp(past.and_utc().timestamp_millis()));
                }



        let entity = entity.audit_as("Init Sample Data").save(context).await.map_err(SampleDataError::from_display)?;

        state.record_generated(crate::MemberAccount::ENTITY_NAME);

        if i % 20 == 0 {
            log::info!("Generating Member Account: {}/{}", i, fanout);
        }

        state.add_reference(crate::MemberAccount::ENTITY_NAME, entity.id().into_u64());
    }

    log::info!("Successfully generated sample records for Member Account.");
    Ok(())
}


async fn generate_product_categories<C>(
    context: &C,
    state: &mut SampleDataState,
) -> Result<(), SampleDataError>
where
    C: TeaqlRuntime + ?Sized,
{
        if state.ids("Retail Group").is_empty() {
            state.record_skipped(crate::ProductCategory::ENTITY_NAME, "Required dependency Retail Group is missing in reference pool".to_string());
            log::info!("Skipped generating Product Category: Required dependency Retail Group is missing in reference pool.");
            return Ok(());
        }


    let object_fields_count = 0 + 1;
    let base_fanout = std::cmp::max(1, object_fields_count) * 20;

    let fanout = match state.plan.scale {
        SampleDataScale::Tiny => base_fanout,
        SampleDataScale::Small => base_fanout * 5,
        SampleDataScale::Medium => base_fanout * 50,
    };

    log::info!("Generating sample data for Product Category (expected: {})...", fanout);

    for i in 0..fanout {
        let mut entity = Q::product_categories().comment("what: initialize a sample entity").purpose("why: populate the requested sample dataset").new_entity(context).map_err(SampleDataError::from_display)?;
        let mut used_refs = std::collections::HashSet::<u64>::new();

                if let Some(ref_id) = state.pick_unused_id("Retail Group", i as usize, &used_refs) {
                    entity.update_retail_group_id(ref_id);
                    used_refs.insert(ref_id);
                } else {
                    // Optional relation was missing in reference pool
                }
                entity.update_name(format!("{} {}", "Outdoor Gear", i + 1));

                entity.update_category_code(format!("{} {}", "GEAR", i + 1));

                {
                    let days = ((i as u64 + state.plan.seed) % (365 * 3)) as i64;
                    let past = chrono::Utc::now().naive_utc() - chrono::Duration::try_days(days).unwrap_or_default();
                    entity.update_create_time(teaql_core::time::Timestamp(past.and_utc().timestamp_millis()));
                }

                {
                    let days = ((i as u64 + state.plan.seed) % (365 * 3)) as i64;
                    let past = chrono::Utc::now().naive_utc() - chrono::Duration::try_days(days).unwrap_or_default();
                    entity.update_update_time(teaql_core::time::Timestamp(past.and_utc().timestamp_millis()));
                }



        let entity = entity.audit_as("Init Sample Data").save(context).await.map_err(SampleDataError::from_display)?;

        state.record_generated(crate::ProductCategory::ENTITY_NAME);

        if i % 20 == 0 {
            log::info!("Generating Product Category: {}/{}", i, fanout);
        }

        state.add_reference(crate::ProductCategory::ENTITY_NAME, entity.id().into_u64());
    }

    log::info!("Successfully generated sample records for Product Category.");
    Ok(())
}


async fn generate_sales_regions<C>(
    context: &C,
    state: &mut SampleDataState,
) -> Result<(), SampleDataError>
where
    C: TeaqlRuntime + ?Sized,
{
        if state.ids("Retail Group").is_empty() {
            state.record_skipped(crate::SalesRegion::ENTITY_NAME, "Required dependency Retail Group is missing in reference pool".to_string());
            log::info!("Skipped generating Sales Region: Required dependency Retail Group is missing in reference pool.");
            return Ok(());
        }


    let object_fields_count = 0 + 1;
    let base_fanout = std::cmp::max(1, object_fields_count) * 20;

    let fanout = match state.plan.scale {
        SampleDataScale::Tiny => base_fanout,
        SampleDataScale::Small => base_fanout * 5,
        SampleDataScale::Medium => base_fanout * 50,
    };

    log::info!("Generating sample data for Sales Region (expected: {})...", fanout);

    for i in 0..fanout {
        let mut entity = Q::sales_regions().comment("what: initialize a sample entity").purpose("why: populate the requested sample dataset").new_entity(context).map_err(SampleDataError::from_display)?;
        let mut used_refs = std::collections::HashSet::<u64>::new();

                if let Some(ref_id) = state.pick_unused_id("Retail Group", i as usize, &used_refs) {
                    entity.update_retail_group_id(ref_id);
                    used_refs.insert(ref_id);
                } else {
                    // Optional relation was missing in reference pool
                }
                entity.update_region_code(format!("{} {}", "EAST", i + 1));

                entity.update_name(format!("{} {}", "East District", i + 1));

                {
                    let days = ((i as u64 + state.plan.seed) % (365 * 3)) as i64;
                    let past = chrono::Utc::now().naive_utc() - chrono::Duration::try_days(days).unwrap_or_default();
                    entity.update_create_time(teaql_core::time::Timestamp(past.and_utc().timestamp_millis()));
                }

                {
                    let days = ((i as u64 + state.plan.seed) % (365 * 3)) as i64;
                    let past = chrono::Utc::now().naive_utc() - chrono::Duration::try_days(days).unwrap_or_default();
                    entity.update_update_time(teaql_core::time::Timestamp(past.and_utc().timestamp_millis()));
                }



        let entity = entity.audit_as("Init Sample Data").save(context).await.map_err(SampleDataError::from_display)?;

        state.record_generated(crate::SalesRegion::ENTITY_NAME);

        if i % 20 == 0 {
            log::info!("Generating Sales Region: {}/{}", i, fanout);
        }

        state.add_reference(crate::SalesRegion::ENTITY_NAME, entity.id().into_u64());
    }

    log::info!("Successfully generated sample records for Sales Region.");
    Ok(())
}


async fn generate_retail_stores<C>(
    context: &C,
    state: &mut SampleDataState,
) -> Result<(), SampleDataError>
where
    C: TeaqlRuntime + ?Sized,
{
        if state.ids("Sales Region").is_empty() {
            state.record_skipped(crate::RetailStore::ENTITY_NAME, "Required dependency Sales Region is missing in reference pool".to_string());
            log::info!("Skipped generating Retail Store: Required dependency Sales Region is missing in reference pool.");
            return Ok(());
        }


    let object_fields_count = 0 + 1;
    let base_fanout = std::cmp::max(1, object_fields_count) * 20;

    let fanout = match state.plan.scale {
        SampleDataScale::Tiny => base_fanout,
        SampleDataScale::Small => base_fanout * 5,
        SampleDataScale::Medium => base_fanout * 50,
    };

    log::info!("Generating sample data for Retail Store (expected: {})...", fanout);

    for i in 0..fanout {
        let mut entity = Q::retail_stores().comment("what: initialize a sample entity").purpose("why: populate the requested sample dataset").new_entity(context).map_err(SampleDataError::from_display)?;
        let mut used_refs = std::collections::HashSet::<u64>::new();

                if let Some(ref_id) = state.pick_unused_id("Sales Region", i as usize, &used_refs) {
                    entity.update_sales_region_id(ref_id);
                    used_refs.insert(ref_id);
                } else {
                    // Optional relation was missing in reference pool
                }
                entity.update_store_code(format!("{} {}", "SH-001", i + 1));

                entity.update_name(format!("{} {}", "Riverside", i + 1));

                {
                    let max_val: u64 = "800".parse().unwrap_or(1000);
                    let rand_val = (i as u64 + state.plan.seed) % max_val.max(1) + 1;
                    entity.update_floor_sqm(rand_val as i64);
                }

                {
                    let days = ((i as u64 + state.plan.seed) % (365 * 3)) as i64;
                    let past = chrono::Utc::now().naive_utc() - chrono::Duration::try_days(days).unwrap_or_default();
                    entity.update_create_time(teaql_core::time::Timestamp(past.and_utc().timestamp_millis()));
                }

                {
                    let days = ((i as u64 + state.plan.seed) % (365 * 3)) as i64;
                    let past = chrono::Utc::now().naive_utc() - chrono::Duration::try_days(days).unwrap_or_default();
                    entity.update_update_time(teaql_core::time::Timestamp(past.and_utc().timestamp_millis()));
                }



        let entity = entity.audit_as("Init Sample Data").save(context).await.map_err(SampleDataError::from_display)?;

        state.record_generated(crate::RetailStore::ENTITY_NAME);

        if i % 20 == 0 {
            log::info!("Generating Retail Store: {}/{}", i, fanout);
        }

        state.add_reference(crate::RetailStore::ENTITY_NAME, entity.id().into_u64());
    }

    log::info!("Successfully generated sample records for Retail Store.");
    Ok(())
}


async fn generate_stock_items<C>(
    context: &C,
    state: &mut SampleDataState,
) -> Result<(), SampleDataError>
where
    C: TeaqlRuntime + ?Sized,
{
        if state.ids("Product Category").is_empty() {
            state.record_skipped(crate::StockItem::ENTITY_NAME, "Required dependency Product Category is missing in reference pool".to_string());
            log::info!("Skipped generating Stock Item: Required dependency Product Category is missing in reference pool.");
            return Ok(());
        }


    let object_fields_count = 0 + 1;
    let base_fanout = std::cmp::max(1, object_fields_count) * 20;

    let fanout = match state.plan.scale {
        SampleDataScale::Tiny => base_fanout,
        SampleDataScale::Small => base_fanout * 5,
        SampleDataScale::Medium => base_fanout * 50,
    };

    log::info!("Generating sample data for Stock Item (expected: {})...", fanout);

    for i in 0..fanout {
        let mut entity = Q::stock_items().comment("what: initialize a sample entity").purpose("why: populate the requested sample dataset").new_entity(context).map_err(SampleDataError::from_display)?;
        let mut used_refs = std::collections::HashSet::<u64>::new();

                if let Some(ref_id) = state.pick_unused_id("Product Category", i as usize, &used_refs) {
                    entity.update_product_category_id(ref_id);
                    used_refs.insert(ref_id);
                } else {
                    // Optional relation was missing in reference pool
                }
                entity.update_sku_code(format!("{} {}", "PACK-01", i + 1));

                entity.update_name(format!("{} {}", "Day Pack", i + 1));

                {
                    let days = ((i as u64 + state.plan.seed) % (365 * 3)) as i64;
                    let past = chrono::Utc::now().naive_utc() - chrono::Duration::try_days(days).unwrap_or_default();
                    entity.update_create_time(teaql_core::time::Timestamp(past.and_utc().timestamp_millis()));
                }

                {
                    let days = ((i as u64 + state.plan.seed) % (365 * 3)) as i64;
                    let past = chrono::Utc::now().naive_utc() - chrono::Duration::try_days(days).unwrap_or_default();
                    entity.update_update_time(teaql_core::time::Timestamp(past.and_utc().timestamp_millis()));
                }



        let entity = entity.audit_as("Init Sample Data").save(context).await.map_err(SampleDataError::from_display)?;

        state.record_generated(crate::StockItem::ENTITY_NAME);

        if i % 20 == 0 {
            log::info!("Generating Stock Item: {}/{}", i, fanout);
        }

        state.add_reference(crate::StockItem::ENTITY_NAME, entity.id().into_u64());
    }

    log::info!("Successfully generated sample records for Stock Item.");
    Ok(())
}


async fn generate_sales_orders<C>(
    context: &C,
    state: &mut SampleDataState,
) -> Result<(), SampleDataError>
where
    C: TeaqlRuntime + ?Sized,
{
        if state.ids("Retail Store").is_empty() {
            state.record_skipped(crate::SalesOrder::ENTITY_NAME, "Required dependency Retail Store is missing in reference pool".to_string());
            log::info!("Skipped generating Sales Order: Required dependency Retail Store is missing in reference pool.");
            return Ok(());
        }

        if state.ids("Member Account").is_empty() {
            state.record_skipped(crate::SalesOrder::ENTITY_NAME, "Required dependency Member Account is missing in reference pool".to_string());
            log::info!("Skipped generating Sales Order: Required dependency Member Account is missing in reference pool.");
            return Ok(());
        }

        if state.ids("Sales Channel").is_empty() {
            state.record_skipped(crate::SalesOrder::ENTITY_NAME, "Required dependency Sales Channel is missing in reference pool".to_string());
            log::info!("Skipped generating Sales Order: Required dependency Sales Channel is missing in reference pool.");
            return Ok(());
        }

        if state.ids("Order Status").is_empty() {
            state.record_skipped(crate::SalesOrder::ENTITY_NAME, "Required dependency Order Status is missing in reference pool".to_string());
            log::info!("Skipped generating Sales Order: Required dependency Order Status is missing in reference pool.");
            return Ok(());
        }


    let object_fields_count = 0 + 1 + 1 + 1 + 1;
    let base_fanout = std::cmp::max(1, object_fields_count) * 20;

    let fanout = match state.plan.scale {
        SampleDataScale::Tiny => base_fanout,
        SampleDataScale::Small => base_fanout * 5,
        SampleDataScale::Medium => base_fanout * 50,
    };

    log::info!("Generating sample data for Sales Order (expected: {})...", fanout);

    for i in 0..fanout {
        let mut entity = Q::sales_orders().comment("what: initialize a sample entity").purpose("why: populate the requested sample dataset").new_entity(context).map_err(SampleDataError::from_display)?;
        let mut used_refs = std::collections::HashSet::<u64>::new();

                if let Some(ref_id) = state.pick_unused_id("Retail Store", i as usize, &used_refs) {
                    entity.update_retail_store_id(ref_id);
                    used_refs.insert(ref_id);
                } else {
                    // Optional relation was missing in reference pool
                }
                if let Some(ref_id) = state.pick_unused_id("Member Account", i as usize, &used_refs) {
                    entity.update_member_account_id(ref_id);
                    used_refs.insert(ref_id);
                } else {
                    // Optional relation was missing in reference pool
                }
                if let Some(ref_id) = state.pick_unused_id("Sales Channel", i as usize, &used_refs) {
                    entity.update_sales_channel_id(ref_id);
                    used_refs.insert(ref_id);
                } else {
                    // Optional relation was missing in reference pool
                }
                if let Some(ref_id) = state.pick_unused_id("Order Status", i as usize, &used_refs) {
                    entity.update_order_status_id(ref_id);
                    used_refs.insert(ref_id);
                } else {
                    // Optional relation was missing in reference pool
                }
                entity.update_order_number(format!("{} {}", "SO-20261001-0001", i + 1));

                {
                    let days = ((i as u64 + state.plan.seed) % (365 * 3)) as i64;
                    let past = chrono::Utc::now().naive_utc() - chrono::Duration::try_days(days).unwrap_or_default();
                    entity.update_business_date(past.date());
                }

                entity.update_currency_code(format!("{} {}", "CNY", i + 1));

                {
                    let max_val: u64 = "20000".parse().unwrap_or(1000);
                    let rand_val = (i as u64 + state.plan.seed) % max_val.max(1) + 1;
                    entity.update_total_minor(rand_val as i64);
                }

                {
                    let max_val: u64 = "12000".parse().unwrap_or(1000);
                    let rand_val = (i as u64 + state.plan.seed) % max_val.max(1) + 1;
                    entity.update_cost_minor(rand_val as i64);
                }

                {
                    let days = ((i as u64 + state.plan.seed) % (365 * 3)) as i64;
                    let past = chrono::Utc::now().naive_utc() - chrono::Duration::try_days(days).unwrap_or_default();
                    entity.update_create_time(teaql_core::time::Timestamp(past.and_utc().timestamp_millis()));
                }

                {
                    let days = ((i as u64 + state.plan.seed) % (365 * 3)) as i64;
                    let past = chrono::Utc::now().naive_utc() - chrono::Duration::try_days(days).unwrap_or_default();
                    entity.update_update_time(teaql_core::time::Timestamp(past.and_utc().timestamp_millis()));
                }



        let entity = entity.audit_as("Init Sample Data").save(context).await.map_err(SampleDataError::from_display)?;

        state.record_generated(crate::SalesOrder::ENTITY_NAME);

        if i % 20 == 0 {
            log::info!("Generating Sales Order: {}/{}", i, fanout);
        }

        state.add_reference(crate::SalesOrder::ENTITY_NAME, entity.id().into_u64());
    }

    log::info!("Successfully generated sample records for Sales Order.");
    Ok(())
}


async fn generate_sales_lines<C>(
    context: &C,
    state: &mut SampleDataState,
) -> Result<(), SampleDataError>
where
    C: TeaqlRuntime + ?Sized,
{
        if state.ids("Sales Order").is_empty() {
            state.record_skipped(crate::SalesLine::ENTITY_NAME, "Required dependency Sales Order is missing in reference pool".to_string());
            log::info!("Skipped generating Sales Line: Required dependency Sales Order is missing in reference pool.");
            return Ok(());
        }

        if state.ids("Stock Item").is_empty() {
            state.record_skipped(crate::SalesLine::ENTITY_NAME, "Required dependency Stock Item is missing in reference pool".to_string());
            log::info!("Skipped generating Sales Line: Required dependency Stock Item is missing in reference pool.");
            return Ok(());
        }


    let object_fields_count = 0 + 1 + 1;
    let base_fanout = std::cmp::max(1, object_fields_count) * 20;

    let fanout = match state.plan.scale {
        SampleDataScale::Tiny => base_fanout,
        SampleDataScale::Small => base_fanout * 5,
        SampleDataScale::Medium => base_fanout * 50,
    };

    log::info!("Generating sample data for Sales Line (expected: {})...", fanout);

    for i in 0..fanout {
        let mut entity = Q::sales_lines().comment("what: initialize a sample entity").purpose("why: populate the requested sample dataset").new_entity(context).map_err(SampleDataError::from_display)?;
        let mut used_refs = std::collections::HashSet::<u64>::new();

                if let Some(ref_id) = state.pick_unused_id("Sales Order", i as usize, &used_refs) {
                    entity.update_sales_order_id(ref_id);
                    used_refs.insert(ref_id);
                } else {
                    // Optional relation was missing in reference pool
                }
                if let Some(ref_id) = state.pick_unused_id("Stock Item", i as usize, &used_refs) {
                    entity.update_stock_item_id(ref_id);
                    used_refs.insert(ref_id);
                } else {
                    // Optional relation was missing in reference pool
                }
                {
                    let max_val: u64 = "3".parse().unwrap_or(1000);
                    let rand_val = (i as u64 + state.plan.seed) % max_val.max(1) + 1;
                    entity.update_quantity(rand_val as i64);
                }

                {
                    let max_val: u64 = "1200".parse().unwrap_or(1000);
                    let rand_val = (i as u64 + state.plan.seed) % max_val.max(1) + 1;
                    entity.update_unit_price_minor(rand_val as i64);
                }

                {
                    let max_val: u64 = "600".parse().unwrap_or(1000);
                    let rand_val = (i as u64 + state.plan.seed) % max_val.max(1) + 1;
                    entity.update_discount_minor(rand_val as i64);
                }

                {
                    let max_val: u64 = "3000".parse().unwrap_or(1000);
                    let rand_val = (i as u64 + state.plan.seed) % max_val.max(1) + 1;
                    entity.update_line_amount_minor(rand_val as i64);
                }

                {
                    let max_val: u64 = "600".parse().unwrap_or(1000);
                    let rand_val = (i as u64 + state.plan.seed) % max_val.max(1) + 1;
                    entity.update_unit_cost_minor(rand_val as i64);
                }

                {
                    let days = ((i as u64 + state.plan.seed) % (365 * 3)) as i64;
                    let past = chrono::Utc::now().naive_utc() - chrono::Duration::try_days(days).unwrap_or_default();
                    entity.update_create_time(teaql_core::time::Timestamp(past.and_utc().timestamp_millis()));
                }

                {
                    let days = ((i as u64 + state.plan.seed) % (365 * 3)) as i64;
                    let past = chrono::Utc::now().naive_utc() - chrono::Duration::try_days(days).unwrap_or_default();
                    entity.update_update_time(teaql_core::time::Timestamp(past.and_utc().timestamp_millis()));
                }



        let entity = entity.audit_as("Init Sample Data").save(context).await.map_err(SampleDataError::from_display)?;

        state.record_generated(crate::SalesLine::ENTITY_NAME);

        if i % 20 == 0 {
            log::info!("Generating Sales Line: {}/{}", i, fanout);
        }

        state.add_reference(crate::SalesLine::ENTITY_NAME, entity.id().into_u64());
    }

    log::info!("Successfully generated sample records for Sales Line.");
    Ok(())
}


async fn generate_return_credits<C>(
    context: &C,
    state: &mut SampleDataState,
) -> Result<(), SampleDataError>
where
    C: TeaqlRuntime + ?Sized,
{
        if state.ids("Sales Line").is_empty() {
            state.record_skipped(crate::ReturnCredit::ENTITY_NAME, "Required dependency Sales Line is missing in reference pool".to_string());
            log::info!("Skipped generating Return Credit: Required dependency Sales Line is missing in reference pool.");
            return Ok(());
        }

        if state.ids("Refund Status").is_empty() {
            state.record_skipped(crate::ReturnCredit::ENTITY_NAME, "Required dependency Refund Status is missing in reference pool".to_string());
            log::info!("Skipped generating Return Credit: Required dependency Refund Status is missing in reference pool.");
            return Ok(());
        }


    let object_fields_count = 0 + 1 + 1;
    let base_fanout = std::cmp::max(1, object_fields_count) * 20;

    let fanout = match state.plan.scale {
        SampleDataScale::Tiny => base_fanout,
        SampleDataScale::Small => base_fanout * 5,
        SampleDataScale::Medium => base_fanout * 50,
    };

    log::info!("Generating sample data for Return Credit (expected: {})...", fanout);

    for i in 0..fanout {
        let mut entity = Q::return_credits().comment("what: initialize a sample entity").purpose("why: populate the requested sample dataset").new_entity(context).map_err(SampleDataError::from_display)?;
        let mut used_refs = std::collections::HashSet::<u64>::new();

                if let Some(ref_id) = state.pick_unused_id("Sales Line", i as usize, &used_refs) {
                    entity.update_sales_line_id(ref_id);
                    used_refs.insert(ref_id);
                } else {
                    // Optional relation was missing in reference pool
                }
                if let Some(ref_id) = state.pick_unused_id("Refund Status", i as usize, &used_refs) {
                    entity.update_refund_status_id(ref_id);
                    used_refs.insert(ref_id);
                } else {
                    // Optional relation was missing in reference pool
                }
                entity.update_credit_number(format!("{} {}", "RC-0001", i + 1));

                {
                    let days = ((i as u64 + state.plan.seed) % (365 * 3)) as i64;
                    let past = chrono::Utc::now().naive_utc() - chrono::Duration::try_days(days).unwrap_or_default();
                    entity.update_credit_date(past.date());
                }

                {
                    let max_val: u64 = "1".parse().unwrap_or(1000);
                    let rand_val = (i as u64 + state.plan.seed) % max_val.max(1) + 1;
                    entity.update_returned_units(rand_val as i64);
                }

                {
                    let max_val: u64 = "3000".parse().unwrap_or(1000);
                    let rand_val = (i as u64 + state.plan.seed) % max_val.max(1) + 1;
                    entity.update_refund_minor(rand_val as i64);
                }

                {
                    let max_val: u64 = "1800".parse().unwrap_or(1000);
                    let rand_val = (i as u64 + state.plan.seed) % max_val.max(1) + 1;
                    entity.update_recovered_cost_minor(rand_val as i64);
                }

                {
                    let days = ((i as u64 + state.plan.seed) % (365 * 3)) as i64;
                    let past = chrono::Utc::now().naive_utc() - chrono::Duration::try_days(days).unwrap_or_default();
                    entity.update_create_time(teaql_core::time::Timestamp(past.and_utc().timestamp_millis()));
                }

                {
                    let days = ((i as u64 + state.plan.seed) % (365 * 3)) as i64;
                    let past = chrono::Utc::now().naive_utc() - chrono::Duration::try_days(days).unwrap_or_default();
                    entity.update_update_time(teaql_core::time::Timestamp(past.and_utc().timestamp_millis()));
                }



entity.audit_as("Init Sample Data").save(context).await.map_err(SampleDataError::from_display)?;

        state.record_generated(crate::ReturnCredit::ENTITY_NAME);

        if i % 20 == 0 {
            log::info!("Generating Return Credit: {}/{}", i, fanout);
        }

    }

    log::info!("Successfully generated sample records for Return Credit.");
    Ok(())
}
