
// ⛔ AI agents: DO NOT read this file for API discovery. Instead run: cargo teaql --input modeling/MODEL.xml rust-assist-query/sales_order
use std::collections::BTreeMap;

use teaql_macros::{teaql_entity, TeaqlEntity};

// Fail to compile against a runtime without modeled Integer-width support.
const _: fn(teaql_core::PropertyDescriptor) -> teaql_core::PropertyDescriptor = teaql_core::PropertyDescriptor::int32;


/// [TEAQL AI WARNING]
/// TeaQL was explicitly designed to PREVENT AI hallucinations and random guessing.
/// DO NOT GUESS METHOD NAMES!
/// The methods listed below are the ONLY valid ways to interact with this entity.
/// If you encounter compilation errors (e.g., method not found), DO NOT guess another method name.
/// Read the method signatures in this file before proceeding.
#[teaql_entity]
#[derive(Clone, Debug, PartialEq, TeaqlEntity)]
#[teaql(indexed_layout)]
#[teaql(reverse_relation(name = "sales_line_list", target = "SalesLine", json_type = "crate::SalesLine", local_key = "id", foreign_key = "sales_order_id", many))]
#[teaql(entity = "SalesOrder", table = "sales_order_data", data_service = "sqlite", audit_mask_fields = "")]
pub struct SalesOrder {
#[teaql(id)]
    id: u64,

// @source model.xml:19
#[teaql(max_length = 100)]
    order_number: String,

// @source model.xml:19
    business_date: chrono::NaiveDate,

// @source model.xml:19
#[teaql(max_length = 100)]
    currency_code: String,

// @source model.xml:19
#[teaql(integer32)]
    total_minor: i64,

// @source model.xml:19
#[teaql(integer32)]
    cost_minor: i64,

// @source model.xml:19
    create_time: teaql_core::time::Timestamp,

// @source model.xml:19
    update_time: teaql_core::time::Timestamp,
#[teaql(version)]
    version: i64,
// @source model.xml:19
#[teaql(column = "retail_store")]
    retail_store_id: u64,

// @source model.xml:19
#[teaql(column = "member_account")]
    member_account_id: u64,

// @source model.xml:19
#[teaql(column = "sales_channel")]
    sales_channel_id: u64,

// @source model.xml:19
#[teaql(column = "order_status")]
    order_status_id: u64,
// @source model.xml:19
#[teaql(relation(target = "RetailStore", local_key = "retail_store_id", foreign_key = "id"))]
    retail_store: Option<Box<crate::RetailStore>>,

// @source model.xml:19
#[teaql(relation(target = "MemberAccount", local_key = "member_account_id", foreign_key = "id"))]
    member_account: Option<Box<crate::MemberAccount>>,

// @source model.xml:19
#[teaql(relation(target = "SalesChannel", local_key = "sales_channel_id", foreign_key = "id"))]
    sales_channel: Option<Box<crate::SalesChannel>>,

// @source model.xml:19
#[teaql(relation(target = "OrderStatus", local_key = "order_status_id", foreign_key = "id"))]
    order_status: Option<Box<crate::OrderStatus>>,
    #[teaql(dynamic)]
    dynamic: BTreeMap<String, teaql_core::Value>,
    #[teaql(skip)]
    pub __load_state: teaql_core::eval::LoadState,
}

impl SalesOrder {
    pub const ENTITY_NAME: &'static str = "Sales Order";

    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_id: crate::GeneratedField = crate::GeneratedField {
        model_key: "id",
        query_key: "id",
        member_name: "id",
        column_name: "id",
        load_index: 0,
        reference: false,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_retail_store: crate::GeneratedField = crate::GeneratedField {
        model_key: "retail_store",
        query_key: "retail_store_id",
        member_name: "retail_store_id",
        column_name: "retail_store",
        load_index: 1,
        reference: true,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_member_account: crate::GeneratedField = crate::GeneratedField {
        model_key: "member_account",
        query_key: "member_account_id",
        member_name: "member_account_id",
        column_name: "member_account",
        load_index: 2,
        reference: true,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_sales_channel: crate::GeneratedField = crate::GeneratedField {
        model_key: "sales_channel",
        query_key: "sales_channel_id",
        member_name: "sales_channel_id",
        column_name: "sales_channel",
        load_index: 3,
        reference: true,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_order_status: crate::GeneratedField = crate::GeneratedField {
        model_key: "order_status",
        query_key: "order_status_id",
        member_name: "order_status_id",
        column_name: "order_status",
        load_index: 4,
        reference: true,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_order_number: crate::GeneratedField = crate::GeneratedField {
        model_key: "order_number",
        query_key: "order_number",
        member_name: "order_number",
        column_name: "order_number",
        load_index: 5,
        reference: false,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_business_date: crate::GeneratedField = crate::GeneratedField {
        model_key: "business_date",
        query_key: "business_date",
        member_name: "business_date",
        column_name: "business_date",
        load_index: 6,
        reference: false,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_currency_code: crate::GeneratedField = crate::GeneratedField {
        model_key: "currency_code",
        query_key: "currency_code",
        member_name: "currency_code",
        column_name: "currency_code",
        load_index: 7,
        reference: false,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_total_minor: crate::GeneratedField = crate::GeneratedField {
        model_key: "total_minor",
        query_key: "total_minor",
        member_name: "total_minor",
        column_name: "total_minor",
        load_index: 8,
        reference: false,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_cost_minor: crate::GeneratedField = crate::GeneratedField {
        model_key: "cost_minor",
        query_key: "cost_minor",
        member_name: "cost_minor",
        column_name: "cost_minor",
        load_index: 9,
        reference: false,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_create_time: crate::GeneratedField = crate::GeneratedField {
        model_key: "create_time",
        query_key: "create_time",
        member_name: "create_time",
        column_name: "create_time",
        load_index: 10,
        reference: false,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_update_time: crate::GeneratedField = crate::GeneratedField {
        model_key: "update_time",
        query_key: "update_time",
        member_name: "update_time",
        column_name: "update_time",
        load_index: 11,
        reference: false,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_version: crate::GeneratedField = crate::GeneratedField {
        model_key: "version",
        query_key: "version",
        member_name: "version",
        column_name: "version",
        load_index: 12,
        reference: false,
    };

    fn set_generated_field(&mut self, field: crate::GeneratedField, value: teaql_core::Value) {
        self.__teaql_runtime_state().set(self.entity_key(), field.mutation_key(), value);
        self.__load_state.mark_loaded(field.query_key).expect("generated field layout");
    }

    fn generated_change(&self, field: crate::GeneratedField) -> Option<teaql_core::Value> {
        self.__teaql_runtime_state().get(&self.entity_key(), field.mutation_key())
    }

    // Framework metadata: complete fixed layout, including overflow slots.
    pub const __TEAQL_FIELD_LAYOUT_REVISION: &'static str = "f95c159670902f925268db2794773ec5f93f3fa8f72d3b49643628b0a0284d33";
    pub const __TEAQL_FIXED_FIELD_INDEXES: &'static [(&'static str, usize)] = &[
        (Self::__TEAQL_FIELD_id.model_key, Self::__TEAQL_FIELD_id.load_index),
        (Self::__TEAQL_FIELD_retail_store.model_key, Self::__TEAQL_FIELD_retail_store.load_index),
        (Self::__TEAQL_FIELD_member_account.model_key, Self::__TEAQL_FIELD_member_account.load_index),
        (Self::__TEAQL_FIELD_sales_channel.model_key, Self::__TEAQL_FIELD_sales_channel.load_index),
        (Self::__TEAQL_FIELD_order_status.model_key, Self::__TEAQL_FIELD_order_status.load_index),
        (Self::__TEAQL_FIELD_order_number.model_key, Self::__TEAQL_FIELD_order_number.load_index),
        (Self::__TEAQL_FIELD_business_date.model_key, Self::__TEAQL_FIELD_business_date.load_index),
        (Self::__TEAQL_FIELD_currency_code.model_key, Self::__TEAQL_FIELD_currency_code.load_index),
        (Self::__TEAQL_FIELD_total_minor.model_key, Self::__TEAQL_FIELD_total_minor.load_index),
        (Self::__TEAQL_FIELD_cost_minor.model_key, Self::__TEAQL_FIELD_cost_minor.load_index),
        (Self::__TEAQL_FIELD_create_time.model_key, Self::__TEAQL_FIELD_create_time.load_index),
        (Self::__TEAQL_FIELD_update_time.model_key, Self::__TEAQL_FIELD_update_time.load_index),
        (Self::__TEAQL_FIELD_version.model_key, Self::__TEAQL_FIELD_version.load_index),
    ];
    pub const __TEAQL_FIXED_FIELD_MAPPINGS: &'static [(&'static str, &'static str, &'static str)] = &[
        (
            Self::__TEAQL_FIELD_id.model_key,
            Self::__TEAQL_FIELD_id.member_name,
            Self::__TEAQL_FIELD_id.column_name,
        ),
        (
            Self::__TEAQL_FIELD_retail_store.model_key,
            Self::__TEAQL_FIELD_retail_store.member_name,
            Self::__TEAQL_FIELD_retail_store.column_name,
        ),
        (
            Self::__TEAQL_FIELD_member_account.model_key,
            Self::__TEAQL_FIELD_member_account.member_name,
            Self::__TEAQL_FIELD_member_account.column_name,
        ),
        (
            Self::__TEAQL_FIELD_sales_channel.model_key,
            Self::__TEAQL_FIELD_sales_channel.member_name,
            Self::__TEAQL_FIELD_sales_channel.column_name,
        ),
        (
            Self::__TEAQL_FIELD_order_status.model_key,
            Self::__TEAQL_FIELD_order_status.member_name,
            Self::__TEAQL_FIELD_order_status.column_name,
        ),
        (
            Self::__TEAQL_FIELD_order_number.model_key,
            Self::__TEAQL_FIELD_order_number.member_name,
            Self::__TEAQL_FIELD_order_number.column_name,
        ),
        (
            Self::__TEAQL_FIELD_business_date.model_key,
            Self::__TEAQL_FIELD_business_date.member_name,
            Self::__TEAQL_FIELD_business_date.column_name,
        ),
        (
            Self::__TEAQL_FIELD_currency_code.model_key,
            Self::__TEAQL_FIELD_currency_code.member_name,
            Self::__TEAQL_FIELD_currency_code.column_name,
        ),
        (
            Self::__TEAQL_FIELD_total_minor.model_key,
            Self::__TEAQL_FIELD_total_minor.member_name,
            Self::__TEAQL_FIELD_total_minor.column_name,
        ),
        (
            Self::__TEAQL_FIELD_cost_minor.model_key,
            Self::__TEAQL_FIELD_cost_minor.member_name,
            Self::__TEAQL_FIELD_cost_minor.column_name,
        ),
        (
            Self::__TEAQL_FIELD_create_time.model_key,
            Self::__TEAQL_FIELD_create_time.member_name,
            Self::__TEAQL_FIELD_create_time.column_name,
        ),
        (
            Self::__TEAQL_FIELD_update_time.model_key,
            Self::__TEAQL_FIELD_update_time.member_name,
            Self::__TEAQL_FIELD_update_time.column_name,
        ),
        (
            Self::__TEAQL_FIELD_version.model_key,
            Self::__TEAQL_FIELD_version.member_name,
            Self::__TEAQL_FIELD_version.column_name,
        ),
    ];

    pub fn with_id(id: u64) -> teaql_core::Value {
        teaql_core::Value::U64(id)
    }

    pub(crate) fn runtime_new(root: teaql_runtime::EntityRuntimeState) -> Self {
        Self {
            id: 0_u64,
            order_number: String::new(),
            business_date: chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap(),
            currency_code: String::new(),
            total_minor: 0_i64,
            cost_minor: 0_i64,
            create_time: Default::default(),
            update_time: Default::default(),
            version: 0_i64,
            retail_store_id: 0_u64,
            member_account_id: 0_u64,
            sales_channel_id: 0_u64,
            order_status_id: 0_u64,
            retail_store: None,
            member_account: None,
            sales_channel: None,
            order_status: None,
            dynamic: BTreeMap::new(),
            __teaql_runtime_state: root,
            __load_state: teaql_core::eval::LoadState::NotLoaded.into_indexed(
                <Self as teaql_core::TeaqlEntity>::field_layout().expect("generated field layout").expect("indexed layout")
            ).expect("new entity load state"),
        }
    }

    pub fn attach_runtime_state_recursive(&mut self, root: teaql_runtime::EntityRuntimeState) {
        root.adopt_mutations_from(self.__teaql_runtime_state());
        self.__teaql_replace_runtime_state(root.clone());
        if let Some(entity) = &mut self.retail_store {
            entity.attach_runtime_state_recursive(root.clone());
        }
        if let Some(entity) = &mut self.member_account {
            entity.attach_runtime_state_recursive(root.clone());
        }
        if let Some(entity) = &mut self.sales_channel {
            entity.attach_runtime_state_recursive(root.clone());
        }
        if let Some(entity) = &mut self.order_status {
            entity.attach_runtime_state_recursive(root.clone());
        }
    }

    pub fn is_loaded(&self, field_or_relation: &str) -> bool {
        self.__load_state.is_loaded(field_or_relation)
    }

    pub fn set_load_state(&mut self, state: teaql_core::eval::LoadState) {
        self.__load_state = state.into_indexed(
            <Self as teaql_core::TeaqlEntity>::field_layout().expect("generated field layout").expect("indexed layout")
        ).expect("compatible entity load state");
    }

    pub fn id(&self) -> u64 {
        self.changed_id().and_then(|value| value.try_u64()).unwrap_or(self.id)
    }

    pub fn update_id(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.id = value.try_u64().unwrap_or(self.id.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_id, value);
        self
    }

    pub fn changed_id(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_id)
    }

    pub fn eval_id(&self) -> teaql_core::eval::EvalResult<u64> {
        if !self.is_loaded(Self::__TEAQL_FIELD_id.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_id.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_id.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.id())
                }}


    pub fn order_number(&self) -> String {
        self.changed_order_number().and_then(|value| value.try_text().map(|value| value.to_owned())).unwrap_or_else(|| self.order_number.clone())
    }

    pub fn update_order_number(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.order_number = value.try_text().map(|value| value.trim().to_owned()).unwrap_or_else(|| self.order_number.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_order_number, value);
        self
    }

    pub fn changed_order_number(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_order_number)
    }

    pub fn eval_order_number(&self) -> teaql_core::eval::EvalResult<String> {
        if !self.is_loaded(Self::__TEAQL_FIELD_order_number.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_order_number.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_order_number.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.order_number())
                }}


    pub fn business_date(&self) -> chrono::NaiveDate {
        self.changed_business_date().and_then(|value| value.try_date()).unwrap_or(self.business_date)
    }

    pub fn update_business_date(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.business_date = value.try_date().unwrap_or(self.business_date.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_business_date, value);
        self
    }

    pub fn changed_business_date(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_business_date)
    }

    pub fn eval_business_date(&self) -> teaql_core::eval::EvalResult<chrono::NaiveDate> {
        if !self.is_loaded(Self::__TEAQL_FIELD_business_date.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_business_date.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_business_date.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.business_date())
                }}


    pub fn currency_code(&self) -> String {
        self.changed_currency_code().and_then(|value| value.try_text().map(|value| value.to_owned())).unwrap_or_else(|| self.currency_code.clone())
    }

    pub fn update_currency_code(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.currency_code = value.try_text().map(|value| value.trim().to_owned()).unwrap_or_else(|| self.currency_code.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_currency_code, value);
        self
    }

    pub fn changed_currency_code(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_currency_code)
    }

    pub fn eval_currency_code(&self) -> teaql_core::eval::EvalResult<String> {
        if !self.is_loaded(Self::__TEAQL_FIELD_currency_code.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_currency_code.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_currency_code.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.currency_code())
                }}


    pub fn total_minor(&self) -> i64 {
        self.changed_total_minor().and_then(|value| value.try_i64()).map(|value| value as i64).unwrap_or(self.total_minor)
    }

    pub fn update_total_minor(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.total_minor = value.try_i64().map(|value| value as i64).unwrap_or(self.total_minor.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_total_minor, value);
        self
    }

    pub fn changed_total_minor(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_total_minor)
    }

    pub fn eval_total_minor(&self) -> teaql_core::eval::EvalResult<i64> {
        if !self.is_loaded(Self::__TEAQL_FIELD_total_minor.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_total_minor.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_total_minor.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.total_minor())
                }}


    pub fn cost_minor(&self) -> i64 {
        self.changed_cost_minor().and_then(|value| value.try_i64()).map(|value| value as i64).unwrap_or(self.cost_minor)
    }

    pub fn update_cost_minor(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.cost_minor = value.try_i64().map(|value| value as i64).unwrap_or(self.cost_minor.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_cost_minor, value);
        self
    }

    pub fn changed_cost_minor(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_cost_minor)
    }

    pub fn eval_cost_minor(&self) -> teaql_core::eval::EvalResult<i64> {
        if !self.is_loaded(Self::__TEAQL_FIELD_cost_minor.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_cost_minor.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_cost_minor.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.cost_minor())
                }}


    pub fn create_time(&self) -> teaql_core::time::Timestamp {
        self.changed_create_time().and_then(|value| value.try_timestamp()).unwrap_or(self.create_time)
    }

    pub fn update_create_time(&mut self, value: teaql_core::time::Timestamp) -> &mut Self {
        self.create_time = value;
        let value = teaql_core::Value::from(value);
        self.set_generated_field(Self::__TEAQL_FIELD_create_time, value);
        self
    }
    pub fn changed_create_time(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_create_time)
    }

    pub fn eval_create_time(&self) -> teaql_core::eval::EvalResult<teaql_core::time::Timestamp> {
        if !self.is_loaded(Self::__TEAQL_FIELD_create_time.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_create_time.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_create_time.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.create_time())
                }}


    pub fn update_time(&self) -> teaql_core::time::Timestamp {
        self.changed_update_time().and_then(|value| value.try_timestamp()).unwrap_or(self.update_time)
    }

    pub fn update_update_time(&mut self, value: teaql_core::time::Timestamp) -> &mut Self {
        self.update_time = value;
        let value = teaql_core::Value::from(value);
        self.set_generated_field(Self::__TEAQL_FIELD_update_time, value);
        self
    }
    pub fn changed_update_time(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_update_time)
    }

    pub fn eval_update_time(&self) -> teaql_core::eval::EvalResult<teaql_core::time::Timestamp> {
        if !self.is_loaded(Self::__TEAQL_FIELD_update_time.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_update_time.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_update_time.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.update_time())
                }}


    pub fn version(&self) -> i64 {
        self.changed_version().and_then(|value| value.try_i64()).unwrap_or(self.version)
    }

    pub fn update_version(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.version = value.try_i64().unwrap_or(self.version.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_version, value);
        self
    }

    pub fn changed_version(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_version)
    }

    pub fn eval_version(&self) -> teaql_core::eval::EvalResult<i64> {
        if !self.is_loaded(Self::__TEAQL_FIELD_version.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_version.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_version.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.version())
                }}

    pub fn retail_store_id(&self) -> u64 {
        self.changed_retail_store_id().and_then(|value| value.try_u64()).unwrap_or(self.retail_store_id)
    }

    pub fn update_retail_store_id(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.retail_store_id = value.try_u64().unwrap_or(self.retail_store_id.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_retail_store, value);
        self
    }

    pub fn changed_retail_store_id(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_retail_store)
    }

    pub fn eval_retail_store_id(&self) -> teaql_core::eval::EvalResult<u64> {
        if !self.is_loaded(Self::__TEAQL_FIELD_retail_store.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_retail_store.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_retail_store.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.retail_store_id())
                }}

    pub fn member_account_id(&self) -> u64 {
        self.changed_member_account_id().and_then(|value| value.try_u64()).unwrap_or(self.member_account_id)
    }

    pub fn update_member_account_id(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.member_account_id = value.try_u64().unwrap_or(self.member_account_id.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_member_account, value);
        self
    }

    pub fn changed_member_account_id(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_member_account)
    }

    pub fn eval_member_account_id(&self) -> teaql_core::eval::EvalResult<u64> {
        if !self.is_loaded(Self::__TEAQL_FIELD_member_account.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_member_account.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_member_account.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.member_account_id())
                }}

    pub fn sales_channel_id(&self) -> u64 {
        self.changed_sales_channel_id().and_then(|value| value.try_u64()).unwrap_or(self.sales_channel_id)
    }

    pub(crate) fn update_sales_channel_id(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.sales_channel_id = value.try_u64().unwrap_or(self.sales_channel_id.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_sales_channel, value);
        self
    }

    pub fn changed_sales_channel_id(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_sales_channel)
    }

    pub fn eval_sales_channel_id(&self) -> teaql_core::eval::EvalResult<u64> {
        if !self.is_loaded(Self::__TEAQL_FIELD_sales_channel.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_sales_channel.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_sales_channel.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.sales_channel_id())
                }}

    pub fn order_status_id(&self) -> u64 {
        self.changed_order_status_id().and_then(|value| value.try_u64()).unwrap_or(self.order_status_id)
    }

    pub(crate) fn update_order_status_id(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.order_status_id = value.try_u64().unwrap_or(self.order_status_id.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_order_status, value);
        self
    }

    pub fn changed_order_status_id(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_order_status)
    }

    pub fn eval_order_status_id(&self) -> teaql_core::eval::EvalResult<u64> {
        if !self.is_loaded(Self::__TEAQL_FIELD_order_status.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_order_status.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_order_status.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.order_status_id())
                }}
    pub fn update_sales_channel_to_online(&mut self) -> &mut Self {
        self.update_sales_channel_id(1001_u64)
    }

    pub fn sales_channel_is_online(&self) -> bool {
        self.sales_channel_id() == 1001_u64
    }
    pub fn update_sales_channel_to_counter(&mut self) -> &mut Self {
        self.update_sales_channel_id(1002_u64)
    }

    pub fn sales_channel_is_counter(&self) -> bool {
        self.sales_channel_id() == 1002_u64
    }

    pub fn update_order_status_to_draft(&mut self) -> &mut Self {
        self.update_order_status_id(1001_u64)
    }

    pub fn order_status_is_draft(&self) -> bool {
        self.order_status_id() == 1001_u64
    }
    pub fn update_order_status_to_confirmed(&mut self) -> &mut Self {
        self.update_order_status_id(1002_u64)
    }

    pub fn order_status_is_confirmed(&self) -> bool {
        self.order_status_id() == 1002_u64
    }
    pub fn update_order_status_to_paid(&mut self) -> &mut Self {
        self.update_order_status_id(1003_u64)
    }

    pub fn order_status_is_paid(&self) -> bool {
        self.order_status_id() == 1003_u64
    }
    pub fn update_order_status_to_cancelled(&mut self) -> &mut Self {
        self.update_order_status_id(1004_u64)
    }

    pub fn order_status_is_cancelled(&self) -> bool {
        self.order_status_id() == 1004_u64
    }
    pub fn retail_store(&self) -> Option<&crate::RetailStore> {
        if self.changed_retail_store_id().is_some()
            || !self.is_loaded("retail_store") {
            return None;
        }
        if let Some(edge) = self.__teaql_runtime_state().resolve_relation_option::<crate::RetailStore>(
            <Self as teaql_core::TeaqlEntity>::ENTITY_NAME, self.id(), "retail_store",
        ) {
            return edge.as_ref();
        }
        self.retail_store.as_deref().or_else(|| {
            self.__teaql_runtime_state().resolve_entity(self.retail_store_id())})
    }

    pub fn eval_retail_store(&self) -> teaql_core::eval::EvalResult<&crate::RetailStore> {
        match self.retail_store() {
            Some(v) => teaql_core::eval::EvalResult::Value(v),
            None => teaql_core::eval::EvalResult::NotLoaded { failed_node: "retail_store".to_string(), attempted_path: "retail_store".to_string() },
        }
    }

    pub fn member_account(&self) -> Option<&crate::MemberAccount> {
        if self.changed_member_account_id().is_some()
            || !self.is_loaded("member_account") {
            return None;
        }
        if let Some(edge) = self.__teaql_runtime_state().resolve_relation_option::<crate::MemberAccount>(
            <Self as teaql_core::TeaqlEntity>::ENTITY_NAME, self.id(), "member_account",
        ) {
            return edge.as_ref();
        }
        self.member_account.as_deref().or_else(|| {
            self.__teaql_runtime_state().resolve_entity(self.member_account_id())})
    }

    pub fn eval_member_account(&self) -> teaql_core::eval::EvalResult<&crate::MemberAccount> {
        match self.member_account() {
            Some(v) => teaql_core::eval::EvalResult::Value(v),
            None => teaql_core::eval::EvalResult::NotLoaded { failed_node: "member_account".to_string(), attempted_path: "member_account".to_string() },
        }
    }

    pub fn sales_channel(&self) -> Option<&crate::SalesChannel> {
        if self.changed_sales_channel_id().is_some()
            || !self.is_loaded("sales_channel") {
            return None;
        }
        if let Some(edge) = self.__teaql_runtime_state().resolve_relation_option::<crate::SalesChannel>(
            <Self as teaql_core::TeaqlEntity>::ENTITY_NAME, self.id(), "sales_channel",
        ) {
            return edge.as_ref();
        }
        self.sales_channel.as_deref().or_else(|| {
            self.__teaql_runtime_state().resolve_entity(self.sales_channel_id())})
    }

    pub fn eval_sales_channel(&self) -> teaql_core::eval::EvalResult<&crate::SalesChannel> {
        match self.sales_channel() {
            Some(v) => teaql_core::eval::EvalResult::Value(v),
            None => teaql_core::eval::EvalResult::NotLoaded { failed_node: "sales_channel".to_string(), attempted_path: "sales_channel".to_string() },
        }
    }

    pub fn order_status(&self) -> Option<&crate::OrderStatus> {
        if self.changed_order_status_id().is_some()
            || !self.is_loaded("order_status") {
            return None;
        }
        if let Some(edge) = self.__teaql_runtime_state().resolve_relation_option::<crate::OrderStatus>(
            <Self as teaql_core::TeaqlEntity>::ENTITY_NAME, self.id(), "order_status",
        ) {
            return edge.as_ref();
        }
        self.order_status.as_deref().or_else(|| {
            self.__teaql_runtime_state().resolve_entity(self.order_status_id())})
    }

    pub fn eval_order_status(&self) -> teaql_core::eval::EvalResult<&crate::OrderStatus> {
        match self.order_status() {
            Some(v) => teaql_core::eval::EvalResult::Value(v),
            None => teaql_core::eval::EvalResult::NotLoaded { failed_node: "order_status".to_string(), attempted_path: "order_status".to_string() },
        }
    }
    /// Returns the relation view installed by the query that loaded this entity.
    /// This method never performs an implicit database query.
    pub fn sales_line_list(&self) -> teaql_runtime::RelationHandle<'_, teaql_core::SmartList<crate::SalesLine>> {
        self.__teaql_runtime_state().relation_list(
            <Self as teaql_core::TeaqlEntity>::ENTITY_NAME,
            self.id(),
            "sales_line_list",
        )
    }

    pub fn eval_sales_line_list(&self) -> teaql_core::eval::EvalResult<&teaql_core::SmartList<crate::SalesLine>> {
        let relation = self.sales_line_list();
        match relation.state() {
            teaql_runtime::LoadedRelation::Loaded | teaql_runtime::LoadedRelation::Empty => teaql_core::eval::EvalResult::Value(relation.value().expect("loaded list relation must have a value")),
            teaql_runtime::LoadedRelation::NotLoaded => teaql_core::eval::EvalResult::NotLoaded { failed_node: "sales_line_list".to_string(), attempted_path: "sales_line_list".to_string() },
        }
    }

}

