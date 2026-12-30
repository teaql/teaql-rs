
// ⛔ AI agents: DO NOT read this file for API discovery. Instead run: cargo teaql --input modeling/MODEL.xml rust-assist-query/sales_line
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
#[teaql(reverse_relation(name = "return_credit_list", target = "ReturnCredit", json_type = "crate::ReturnCredit", local_key = "id", foreign_key = "sales_line_id", many))]
#[teaql(entity = "SalesLine", table = "sales_line_data", data_service = "sqlite", audit_mask_fields = "")]
pub struct SalesLine {
#[teaql(id)]
    id: u64,

// @source model.xml:20
#[teaql(integer32)]
    quantity: i64,

// @source model.xml:20
#[teaql(integer32)]
    unit_price_minor: i64,

// @source model.xml:20
#[teaql(integer32)]
    discount_minor: i64,

// @source model.xml:20
#[teaql(integer32)]
    line_amount_minor: i64,

// @source model.xml:20
#[teaql(integer32)]
    unit_cost_minor: i64,

// @source model.xml:20
    create_time: teaql_core::time::Timestamp,

// @source model.xml:20
    update_time: teaql_core::time::Timestamp,
#[teaql(version)]
    version: i64,
// @source model.xml:20
#[teaql(column = "sales_order")]
    sales_order_id: u64,

// @source model.xml:20
#[teaql(column = "stock_item")]
    stock_item_id: u64,
// @source model.xml:20
#[teaql(relation(target = "SalesOrder", local_key = "sales_order_id", foreign_key = "id"))]
    sales_order: Option<Box<crate::SalesOrder>>,

// @source model.xml:20
#[teaql(relation(target = "StockItem", local_key = "stock_item_id", foreign_key = "id"))]
    stock_item: Option<Box<crate::StockItem>>,
    #[teaql(dynamic)]
    dynamic: BTreeMap<String, teaql_core::Value>,
    #[teaql(skip)]
    pub __load_state: teaql_core::eval::LoadState,
}

impl SalesLine {
    pub const ENTITY_NAME: &'static str = "Sales Line";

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
    pub(crate) const __TEAQL_FIELD_sales_order: crate::GeneratedField = crate::GeneratedField {
        model_key: "sales_order",
        query_key: "sales_order_id",
        member_name: "sales_order_id",
        column_name: "sales_order",
        load_index: 1,
        reference: true,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_stock_item: crate::GeneratedField = crate::GeneratedField {
        model_key: "stock_item",
        query_key: "stock_item_id",
        member_name: "stock_item_id",
        column_name: "stock_item",
        load_index: 2,
        reference: true,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_quantity: crate::GeneratedField = crate::GeneratedField {
        model_key: "quantity",
        query_key: "quantity",
        member_name: "quantity",
        column_name: "quantity",
        load_index: 3,
        reference: false,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_unit_price_minor: crate::GeneratedField = crate::GeneratedField {
        model_key: "unit_price_minor",
        query_key: "unit_price_minor",
        member_name: "unit_price_minor",
        column_name: "unit_price_minor",
        load_index: 4,
        reference: false,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_discount_minor: crate::GeneratedField = crate::GeneratedField {
        model_key: "discount_minor",
        query_key: "discount_minor",
        member_name: "discount_minor",
        column_name: "discount_minor",
        load_index: 5,
        reference: false,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_line_amount_minor: crate::GeneratedField = crate::GeneratedField {
        model_key: "line_amount_minor",
        query_key: "line_amount_minor",
        member_name: "line_amount_minor",
        column_name: "line_amount_minor",
        load_index: 6,
        reference: false,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_unit_cost_minor: crate::GeneratedField = crate::GeneratedField {
        model_key: "unit_cost_minor",
        query_key: "unit_cost_minor",
        member_name: "unit_cost_minor",
        column_name: "unit_cost_minor",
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
    pub const __TEAQL_FIELD_LAYOUT_REVISION: &'static str = "2cf7b87f485c4430094ed11972f08080bcf94cda0f58c1ac806a92493f24582e";
    pub const __TEAQL_FIXED_FIELD_INDEXES: &'static [(&'static str, usize)] = &[
        (Self::__TEAQL_FIELD_id.model_key, Self::__TEAQL_FIELD_id.load_index),
        (Self::__TEAQL_FIELD_sales_order.model_key, Self::__TEAQL_FIELD_sales_order.load_index),
        (Self::__TEAQL_FIELD_stock_item.model_key, Self::__TEAQL_FIELD_stock_item.load_index),
        (Self::__TEAQL_FIELD_quantity.model_key, Self::__TEAQL_FIELD_quantity.load_index),
        (Self::__TEAQL_FIELD_unit_price_minor.model_key, Self::__TEAQL_FIELD_unit_price_minor.load_index),
        (Self::__TEAQL_FIELD_discount_minor.model_key, Self::__TEAQL_FIELD_discount_minor.load_index),
        (Self::__TEAQL_FIELD_line_amount_minor.model_key, Self::__TEAQL_FIELD_line_amount_minor.load_index),
        (Self::__TEAQL_FIELD_unit_cost_minor.model_key, Self::__TEAQL_FIELD_unit_cost_minor.load_index),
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
            Self::__TEAQL_FIELD_sales_order.model_key,
            Self::__TEAQL_FIELD_sales_order.member_name,
            Self::__TEAQL_FIELD_sales_order.column_name,
        ),
        (
            Self::__TEAQL_FIELD_stock_item.model_key,
            Self::__TEAQL_FIELD_stock_item.member_name,
            Self::__TEAQL_FIELD_stock_item.column_name,
        ),
        (
            Self::__TEAQL_FIELD_quantity.model_key,
            Self::__TEAQL_FIELD_quantity.member_name,
            Self::__TEAQL_FIELD_quantity.column_name,
        ),
        (
            Self::__TEAQL_FIELD_unit_price_minor.model_key,
            Self::__TEAQL_FIELD_unit_price_minor.member_name,
            Self::__TEAQL_FIELD_unit_price_minor.column_name,
        ),
        (
            Self::__TEAQL_FIELD_discount_minor.model_key,
            Self::__TEAQL_FIELD_discount_minor.member_name,
            Self::__TEAQL_FIELD_discount_minor.column_name,
        ),
        (
            Self::__TEAQL_FIELD_line_amount_minor.model_key,
            Self::__TEAQL_FIELD_line_amount_minor.member_name,
            Self::__TEAQL_FIELD_line_amount_minor.column_name,
        ),
        (
            Self::__TEAQL_FIELD_unit_cost_minor.model_key,
            Self::__TEAQL_FIELD_unit_cost_minor.member_name,
            Self::__TEAQL_FIELD_unit_cost_minor.column_name,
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
            quantity: 0_i64,
            unit_price_minor: 0_i64,
            discount_minor: 0_i64,
            line_amount_minor: 0_i64,
            unit_cost_minor: 0_i64,
            create_time: Default::default(),
            update_time: Default::default(),
            version: 0_i64,
            sales_order_id: 0_u64,
            stock_item_id: 0_u64,
            sales_order: None,
            stock_item: None,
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
        if let Some(entity) = &mut self.sales_order {
            entity.attach_runtime_state_recursive(root.clone());
        }
        if let Some(entity) = &mut self.stock_item {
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


    pub fn quantity(&self) -> i64 {
        self.changed_quantity().and_then(|value| value.try_i64()).map(|value| value as i64).unwrap_or(self.quantity)
    }

    pub fn update_quantity(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.quantity = value.try_i64().map(|value| value as i64).unwrap_or(self.quantity.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_quantity, value);
        self
    }

    pub fn changed_quantity(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_quantity)
    }

    pub fn eval_quantity(&self) -> teaql_core::eval::EvalResult<i64> {
        if !self.is_loaded(Self::__TEAQL_FIELD_quantity.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_quantity.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_quantity.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.quantity())
                }}


    pub fn unit_price_minor(&self) -> i64 {
        self.changed_unit_price_minor().and_then(|value| value.try_i64()).map(|value| value as i64).unwrap_or(self.unit_price_minor)
    }

    pub fn update_unit_price_minor(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.unit_price_minor = value.try_i64().map(|value| value as i64).unwrap_or(self.unit_price_minor.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_unit_price_minor, value);
        self
    }

    pub fn changed_unit_price_minor(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_unit_price_minor)
    }

    pub fn eval_unit_price_minor(&self) -> teaql_core::eval::EvalResult<i64> {
        if !self.is_loaded(Self::__TEAQL_FIELD_unit_price_minor.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_unit_price_minor.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_unit_price_minor.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.unit_price_minor())
                }}


    pub fn discount_minor(&self) -> i64 {
        self.changed_discount_minor().and_then(|value| value.try_i64()).map(|value| value as i64).unwrap_or(self.discount_minor)
    }

    pub fn update_discount_minor(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.discount_minor = value.try_i64().map(|value| value as i64).unwrap_or(self.discount_minor.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_discount_minor, value);
        self
    }

    pub fn changed_discount_minor(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_discount_minor)
    }

    pub fn eval_discount_minor(&self) -> teaql_core::eval::EvalResult<i64> {
        if !self.is_loaded(Self::__TEAQL_FIELD_discount_minor.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_discount_minor.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_discount_minor.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.discount_minor())
                }}


    pub fn line_amount_minor(&self) -> i64 {
        self.changed_line_amount_minor().and_then(|value| value.try_i64()).map(|value| value as i64).unwrap_or(self.line_amount_minor)
    }

    pub fn update_line_amount_minor(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.line_amount_minor = value.try_i64().map(|value| value as i64).unwrap_or(self.line_amount_minor.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_line_amount_minor, value);
        self
    }

    pub fn changed_line_amount_minor(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_line_amount_minor)
    }

    pub fn eval_line_amount_minor(&self) -> teaql_core::eval::EvalResult<i64> {
        if !self.is_loaded(Self::__TEAQL_FIELD_line_amount_minor.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_line_amount_minor.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_line_amount_minor.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.line_amount_minor())
                }}


    pub fn unit_cost_minor(&self) -> i64 {
        self.changed_unit_cost_minor().and_then(|value| value.try_i64()).map(|value| value as i64).unwrap_or(self.unit_cost_minor)
    }

    pub fn update_unit_cost_minor(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.unit_cost_minor = value.try_i64().map(|value| value as i64).unwrap_or(self.unit_cost_minor.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_unit_cost_minor, value);
        self
    }

    pub fn changed_unit_cost_minor(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_unit_cost_minor)
    }

    pub fn eval_unit_cost_minor(&self) -> teaql_core::eval::EvalResult<i64> {
        if !self.is_loaded(Self::__TEAQL_FIELD_unit_cost_minor.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_unit_cost_minor.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_unit_cost_minor.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.unit_cost_minor())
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

    pub fn sales_order_id(&self) -> u64 {
        self.changed_sales_order_id().and_then(|value| value.try_u64()).unwrap_or(self.sales_order_id)
    }

    pub fn update_sales_order_id(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.sales_order_id = value.try_u64().unwrap_or(self.sales_order_id.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_sales_order, value);
        self
    }

    pub fn changed_sales_order_id(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_sales_order)
    }

    pub fn eval_sales_order_id(&self) -> teaql_core::eval::EvalResult<u64> {
        if !self.is_loaded(Self::__TEAQL_FIELD_sales_order.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_sales_order.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_sales_order.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.sales_order_id())
                }}

    pub fn stock_item_id(&self) -> u64 {
        self.changed_stock_item_id().and_then(|value| value.try_u64()).unwrap_or(self.stock_item_id)
    }

    pub fn update_stock_item_id(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.stock_item_id = value.try_u64().unwrap_or(self.stock_item_id.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_stock_item, value);
        self
    }

    pub fn changed_stock_item_id(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_stock_item)
    }

    pub fn eval_stock_item_id(&self) -> teaql_core::eval::EvalResult<u64> {
        if !self.is_loaded(Self::__TEAQL_FIELD_stock_item.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_stock_item.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_stock_item.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.stock_item_id())
                }}
    pub fn sales_order(&self) -> Option<&crate::SalesOrder> {
        if self.changed_sales_order_id().is_some()
            || !self.is_loaded("sales_order") {
            return None;
        }
        if let Some(edge) = self.__teaql_runtime_state().resolve_relation_option::<crate::SalesOrder>(
            <Self as teaql_core::TeaqlEntity>::ENTITY_NAME, self.id(), "sales_order",
        ) {
            return edge.as_ref();
        }
        self.sales_order.as_deref().or_else(|| {
            self.__teaql_runtime_state().resolve_entity(self.sales_order_id())})
    }

    pub fn eval_sales_order(&self) -> teaql_core::eval::EvalResult<&crate::SalesOrder> {
        match self.sales_order() {
            Some(v) => teaql_core::eval::EvalResult::Value(v),
            None => teaql_core::eval::EvalResult::NotLoaded { failed_node: "sales_order".to_string(), attempted_path: "sales_order".to_string() },
        }
    }

    pub fn stock_item(&self) -> Option<&crate::StockItem> {
        if self.changed_stock_item_id().is_some()
            || !self.is_loaded("stock_item") {
            return None;
        }
        if let Some(edge) = self.__teaql_runtime_state().resolve_relation_option::<crate::StockItem>(
            <Self as teaql_core::TeaqlEntity>::ENTITY_NAME, self.id(), "stock_item",
        ) {
            return edge.as_ref();
        }
        self.stock_item.as_deref().or_else(|| {
            self.__teaql_runtime_state().resolve_entity(self.stock_item_id())})
    }

    pub fn eval_stock_item(&self) -> teaql_core::eval::EvalResult<&crate::StockItem> {
        match self.stock_item() {
            Some(v) => teaql_core::eval::EvalResult::Value(v),
            None => teaql_core::eval::EvalResult::NotLoaded { failed_node: "stock_item".to_string(), attempted_path: "stock_item".to_string() },
        }
    }
    /// Returns the relation view installed by the query that loaded this entity.
    /// This method never performs an implicit database query.
    pub fn return_credit_list(&self) -> teaql_runtime::RelationHandle<'_, teaql_core::SmartList<crate::ReturnCredit>> {
        self.__teaql_runtime_state().relation_list(
            <Self as teaql_core::TeaqlEntity>::ENTITY_NAME,
            self.id(),
            "return_credit_list",
        )
    }

    pub fn eval_return_credit_list(&self) -> teaql_core::eval::EvalResult<&teaql_core::SmartList<crate::ReturnCredit>> {
        let relation = self.return_credit_list();
        match relation.state() {
            teaql_runtime::LoadedRelation::Loaded | teaql_runtime::LoadedRelation::Empty => teaql_core::eval::EvalResult::Value(relation.value().expect("loaded list relation must have a value")),
            teaql_runtime::LoadedRelation::NotLoaded => teaql_core::eval::EvalResult::NotLoaded { failed_node: "return_credit_list".to_string(), attempted_path: "return_credit_list".to_string() },
        }
    }

}

