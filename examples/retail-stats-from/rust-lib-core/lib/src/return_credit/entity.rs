
// ⛔ AI agents: DO NOT read this file for API discovery. Instead run: cargo teaql --input modeling/MODEL.xml rust-assist-query/return_credit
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
#[teaql(entity = "ReturnCredit", table = "return_credit_data", data_service = "sqlite", audit_mask_fields = "")]
pub struct ReturnCredit {
#[teaql(id)]
    id: u64,

// @source model.xml:26
#[teaql(max_length = 100)]
    credit_number: String,

// @source model.xml:26
    credit_date: chrono::NaiveDate,

// @source model.xml:26
#[teaql(integer32)]
    returned_units: i64,

// @source model.xml:26
#[teaql(integer32)]
    refund_minor: i64,

// @source model.xml:26
#[teaql(integer32)]
    recovered_cost_minor: i64,

// @source model.xml:26
    create_time: teaql_core::time::Timestamp,

// @source model.xml:26
    update_time: teaql_core::time::Timestamp,
#[teaql(version)]
    version: i64,
// @source model.xml:26
#[teaql(column = "sales_line")]
    sales_line_id: u64,

// @source model.xml:26
#[teaql(column = "refund_status")]
    refund_status_id: u64,
// @source model.xml:26
#[teaql(relation(target = "SalesLine", local_key = "sales_line_id", foreign_key = "id"))]
    sales_line: Option<Box<crate::SalesLine>>,

// @source model.xml:26
#[teaql(relation(target = "RefundStatus", local_key = "refund_status_id", foreign_key = "id"))]
    refund_status: Option<Box<crate::RefundStatus>>,
    #[teaql(dynamic)]
    dynamic: BTreeMap<String, teaql_core::Value>,
    #[teaql(skip)]
    pub __load_state: teaql_core::eval::LoadState,
}

impl ReturnCredit {
    pub const ENTITY_NAME: &'static str = "Return Credit";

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
    pub(crate) const __TEAQL_FIELD_sales_line: crate::GeneratedField = crate::GeneratedField {
        model_key: "sales_line",
        query_key: "sales_line_id",
        member_name: "sales_line_id",
        column_name: "sales_line",
        load_index: 1,
        reference: true,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_refund_status: crate::GeneratedField = crate::GeneratedField {
        model_key: "refund_status",
        query_key: "refund_status_id",
        member_name: "refund_status_id",
        column_name: "refund_status",
        load_index: 2,
        reference: true,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_credit_number: crate::GeneratedField = crate::GeneratedField {
        model_key: "credit_number",
        query_key: "credit_number",
        member_name: "credit_number",
        column_name: "credit_number",
        load_index: 3,
        reference: false,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_credit_date: crate::GeneratedField = crate::GeneratedField {
        model_key: "credit_date",
        query_key: "credit_date",
        member_name: "credit_date",
        column_name: "credit_date",
        load_index: 4,
        reference: false,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_returned_units: crate::GeneratedField = crate::GeneratedField {
        model_key: "returned_units",
        query_key: "returned_units",
        member_name: "returned_units",
        column_name: "returned_units",
        load_index: 5,
        reference: false,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_refund_minor: crate::GeneratedField = crate::GeneratedField {
        model_key: "refund_minor",
        query_key: "refund_minor",
        member_name: "refund_minor",
        column_name: "refund_minor",
        load_index: 6,
        reference: false,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_recovered_cost_minor: crate::GeneratedField = crate::GeneratedField {
        model_key: "recovered_cost_minor",
        query_key: "recovered_cost_minor",
        member_name: "recovered_cost_minor",
        column_name: "recovered_cost_minor",
        load_index: 7,
        reference: false,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_create_time: crate::GeneratedField = crate::GeneratedField {
        model_key: "create_time",
        query_key: "create_time",
        member_name: "create_time",
        column_name: "create_time",
        load_index: 8,
        reference: false,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_update_time: crate::GeneratedField = crate::GeneratedField {
        model_key: "update_time",
        query_key: "update_time",
        member_name: "update_time",
        column_name: "update_time",
        load_index: 9,
        reference: false,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_version: crate::GeneratedField = crate::GeneratedField {
        model_key: "version",
        query_key: "version",
        member_name: "version",
        column_name: "version",
        load_index: 10,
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
    pub const __TEAQL_FIELD_LAYOUT_REVISION: &'static str = "4e0c2c60ba71cf0203ed71d29f0c5af740ef68c2397e8f98ce562eff003cc6c2";
    pub const __TEAQL_FIXED_FIELD_INDEXES: &'static [(&'static str, usize)] = &[
        (Self::__TEAQL_FIELD_id.model_key, Self::__TEAQL_FIELD_id.load_index),
        (Self::__TEAQL_FIELD_sales_line.model_key, Self::__TEAQL_FIELD_sales_line.load_index),
        (Self::__TEAQL_FIELD_refund_status.model_key, Self::__TEAQL_FIELD_refund_status.load_index),
        (Self::__TEAQL_FIELD_credit_number.model_key, Self::__TEAQL_FIELD_credit_number.load_index),
        (Self::__TEAQL_FIELD_credit_date.model_key, Self::__TEAQL_FIELD_credit_date.load_index),
        (Self::__TEAQL_FIELD_returned_units.model_key, Self::__TEAQL_FIELD_returned_units.load_index),
        (Self::__TEAQL_FIELD_refund_minor.model_key, Self::__TEAQL_FIELD_refund_minor.load_index),
        (Self::__TEAQL_FIELD_recovered_cost_minor.model_key, Self::__TEAQL_FIELD_recovered_cost_minor.load_index),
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
            Self::__TEAQL_FIELD_sales_line.model_key,
            Self::__TEAQL_FIELD_sales_line.member_name,
            Self::__TEAQL_FIELD_sales_line.column_name,
        ),
        (
            Self::__TEAQL_FIELD_refund_status.model_key,
            Self::__TEAQL_FIELD_refund_status.member_name,
            Self::__TEAQL_FIELD_refund_status.column_name,
        ),
        (
            Self::__TEAQL_FIELD_credit_number.model_key,
            Self::__TEAQL_FIELD_credit_number.member_name,
            Self::__TEAQL_FIELD_credit_number.column_name,
        ),
        (
            Self::__TEAQL_FIELD_credit_date.model_key,
            Self::__TEAQL_FIELD_credit_date.member_name,
            Self::__TEAQL_FIELD_credit_date.column_name,
        ),
        (
            Self::__TEAQL_FIELD_returned_units.model_key,
            Self::__TEAQL_FIELD_returned_units.member_name,
            Self::__TEAQL_FIELD_returned_units.column_name,
        ),
        (
            Self::__TEAQL_FIELD_refund_minor.model_key,
            Self::__TEAQL_FIELD_refund_minor.member_name,
            Self::__TEAQL_FIELD_refund_minor.column_name,
        ),
        (
            Self::__TEAQL_FIELD_recovered_cost_minor.model_key,
            Self::__TEAQL_FIELD_recovered_cost_minor.member_name,
            Self::__TEAQL_FIELD_recovered_cost_minor.column_name,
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
            credit_number: String::new(),
            credit_date: chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap(),
            returned_units: 0_i64,
            refund_minor: 0_i64,
            recovered_cost_minor: 0_i64,
            create_time: Default::default(),
            update_time: Default::default(),
            version: 0_i64,
            sales_line_id: 0_u64,
            refund_status_id: 0_u64,
            sales_line: None,
            refund_status: None,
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
        if let Some(entity) = &mut self.sales_line {
            entity.attach_runtime_state_recursive(root.clone());
        }
        if let Some(entity) = &mut self.refund_status {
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


    pub fn credit_number(&self) -> String {
        self.changed_credit_number().and_then(|value| value.try_text().map(|value| value.to_owned())).unwrap_or_else(|| self.credit_number.clone())
    }

    pub fn update_credit_number(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.credit_number = value.try_text().map(|value| value.trim().to_owned()).unwrap_or_else(|| self.credit_number.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_credit_number, value);
        self
    }

    pub fn changed_credit_number(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_credit_number)
    }

    pub fn eval_credit_number(&self) -> teaql_core::eval::EvalResult<String> {
        if !self.is_loaded(Self::__TEAQL_FIELD_credit_number.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_credit_number.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_credit_number.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.credit_number())
                }}


    pub fn credit_date(&self) -> chrono::NaiveDate {
        self.changed_credit_date().and_then(|value| value.try_date()).unwrap_or(self.credit_date)
    }

    pub fn update_credit_date(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.credit_date = value.try_date().unwrap_or(self.credit_date.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_credit_date, value);
        self
    }

    pub fn changed_credit_date(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_credit_date)
    }

    pub fn eval_credit_date(&self) -> teaql_core::eval::EvalResult<chrono::NaiveDate> {
        if !self.is_loaded(Self::__TEAQL_FIELD_credit_date.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_credit_date.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_credit_date.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.credit_date())
                }}


    pub fn returned_units(&self) -> i64 {
        self.changed_returned_units().and_then(|value| value.try_i64()).map(|value| value as i64).unwrap_or(self.returned_units)
    }

    pub fn update_returned_units(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.returned_units = value.try_i64().map(|value| value as i64).unwrap_or(self.returned_units.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_returned_units, value);
        self
    }

    pub fn changed_returned_units(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_returned_units)
    }

    pub fn eval_returned_units(&self) -> teaql_core::eval::EvalResult<i64> {
        if !self.is_loaded(Self::__TEAQL_FIELD_returned_units.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_returned_units.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_returned_units.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.returned_units())
                }}


    pub fn refund_minor(&self) -> i64 {
        self.changed_refund_minor().and_then(|value| value.try_i64()).map(|value| value as i64).unwrap_or(self.refund_minor)
    }

    pub fn update_refund_minor(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.refund_minor = value.try_i64().map(|value| value as i64).unwrap_or(self.refund_minor.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_refund_minor, value);
        self
    }

    pub fn changed_refund_minor(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_refund_minor)
    }

    pub fn eval_refund_minor(&self) -> teaql_core::eval::EvalResult<i64> {
        if !self.is_loaded(Self::__TEAQL_FIELD_refund_minor.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_refund_minor.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_refund_minor.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.refund_minor())
                }}


    pub fn recovered_cost_minor(&self) -> i64 {
        self.changed_recovered_cost_minor().and_then(|value| value.try_i64()).map(|value| value as i64).unwrap_or(self.recovered_cost_minor)
    }

    pub fn update_recovered_cost_minor(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.recovered_cost_minor = value.try_i64().map(|value| value as i64).unwrap_or(self.recovered_cost_minor.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_recovered_cost_minor, value);
        self
    }

    pub fn changed_recovered_cost_minor(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_recovered_cost_minor)
    }

    pub fn eval_recovered_cost_minor(&self) -> teaql_core::eval::EvalResult<i64> {
        if !self.is_loaded(Self::__TEAQL_FIELD_recovered_cost_minor.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_recovered_cost_minor.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_recovered_cost_minor.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.recovered_cost_minor())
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

    pub fn sales_line_id(&self) -> u64 {
        self.changed_sales_line_id().and_then(|value| value.try_u64()).unwrap_or(self.sales_line_id)
    }

    pub fn update_sales_line_id(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.sales_line_id = value.try_u64().unwrap_or(self.sales_line_id.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_sales_line, value);
        self
    }

    pub fn changed_sales_line_id(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_sales_line)
    }

    pub fn eval_sales_line_id(&self) -> teaql_core::eval::EvalResult<u64> {
        if !self.is_loaded(Self::__TEAQL_FIELD_sales_line.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_sales_line.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_sales_line.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.sales_line_id())
                }}

    pub fn refund_status_id(&self) -> u64 {
        self.changed_refund_status_id().and_then(|value| value.try_u64()).unwrap_or(self.refund_status_id)
    }

    pub(crate) fn update_refund_status_id(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.refund_status_id = value.try_u64().unwrap_or(self.refund_status_id.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_refund_status, value);
        self
    }

    pub fn changed_refund_status_id(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_refund_status)
    }

    pub fn eval_refund_status_id(&self) -> teaql_core::eval::EvalResult<u64> {
        if !self.is_loaded(Self::__TEAQL_FIELD_refund_status.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_refund_status.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_refund_status.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.refund_status_id())
                }}
    pub fn update_refund_status_to_requested(&mut self) -> &mut Self {
        self.update_refund_status_id(1001_u64)
    }

    pub fn refund_status_is_requested(&self) -> bool {
        self.refund_status_id() == 1001_u64
    }
    pub fn update_refund_status_to_settled(&mut self) -> &mut Self {
        self.update_refund_status_id(1002_u64)
    }

    pub fn refund_status_is_settled(&self) -> bool {
        self.refund_status_id() == 1002_u64
    }
    pub fn update_refund_status_to_rejected(&mut self) -> &mut Self {
        self.update_refund_status_id(1003_u64)
    }

    pub fn refund_status_is_rejected(&self) -> bool {
        self.refund_status_id() == 1003_u64
    }
    pub fn sales_line(&self) -> Option<&crate::SalesLine> {
        if self.changed_sales_line_id().is_some()
            || !self.is_loaded("sales_line") {
            return None;
        }
        if let Some(edge) = self.__teaql_runtime_state().resolve_relation_option::<crate::SalesLine>(
            <Self as teaql_core::TeaqlEntity>::ENTITY_NAME, self.id(), "sales_line",
        ) {
            return edge.as_ref();
        }
        self.sales_line.as_deref().or_else(|| {
            self.__teaql_runtime_state().resolve_entity(self.sales_line_id())})
    }

    pub fn eval_sales_line(&self) -> teaql_core::eval::EvalResult<&crate::SalesLine> {
        match self.sales_line() {
            Some(v) => teaql_core::eval::EvalResult::Value(v),
            None => teaql_core::eval::EvalResult::NotLoaded { failed_node: "sales_line".to_string(), attempted_path: "sales_line".to_string() },
        }
    }

    pub fn refund_status(&self) -> Option<&crate::RefundStatus> {
        if self.changed_refund_status_id().is_some()
            || !self.is_loaded("refund_status") {
            return None;
        }
        if let Some(edge) = self.__teaql_runtime_state().resolve_relation_option::<crate::RefundStatus>(
            <Self as teaql_core::TeaqlEntity>::ENTITY_NAME, self.id(), "refund_status",
        ) {
            return edge.as_ref();
        }
        self.refund_status.as_deref().or_else(|| {
            self.__teaql_runtime_state().resolve_entity(self.refund_status_id())})
    }

    pub fn eval_refund_status(&self) -> teaql_core::eval::EvalResult<&crate::RefundStatus> {
        match self.refund_status() {
            Some(v) => teaql_core::eval::EvalResult::Value(v),
            None => teaql_core::eval::EvalResult::NotLoaded { failed_node: "refund_status".to_string(), attempted_path: "refund_status".to_string() },
        }
    }

}

