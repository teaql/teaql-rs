
// ⛔ AI agents: DO NOT read this file for API discovery. Instead run: cargo teaql --input modeling/MODEL.xml rust-assist-query/stock_item
use std::collections::BTreeMap;

use teaql_macros::{teaql_entity, TeaqlEntity};


/// [TEAQL AI WARNING]
/// TeaQL was explicitly designed to PREVENT AI hallucinations and random guessing.
/// DO NOT GUESS METHOD NAMES!
/// The methods listed below are the ONLY valid ways to interact with this entity.
/// If you encounter compilation errors (e.g., method not found), DO NOT guess another method name.
/// Read the method signatures in this file before proceeding.
#[teaql_entity]
#[derive(Clone, Debug, PartialEq, TeaqlEntity)]
#[teaql(indexed_layout)]
#[teaql(reverse_relation(name = "sales_line_list", target = "SalesLine", json_type = "crate::SalesLine", local_key = "id", foreign_key = "stock_item_id", many))]
#[teaql(entity = "StockItem", table = "stock_item_data", data_service = "sqlite", audit_mask_fields = "")]
pub struct StockItem {
#[teaql(id)]
    id: u64,

// @source model.xml:8
#[teaql(max_length = 100)]
    sku_code: String,

// @source model.xml:8
#[teaql(max_length = 100)]
    name: String,

// @source model.xml:8
    create_time: teaql_core::time::Timestamp,

// @source model.xml:8
    update_time: teaql_core::time::Timestamp,
#[teaql(version)]
    version: i64,
// @source model.xml:8
#[teaql(column = "product_category")]
    product_category_id: u64,
// @source model.xml:8
#[teaql(relation(target = "ProductCategory", local_key = "product_category_id", foreign_key = "id"))]
    product_category: Option<Box<crate::ProductCategory>>,
    #[teaql(dynamic)]
    dynamic: BTreeMap<String, teaql_core::Value>,
    #[teaql(skip)]
    pub __load_state: teaql_core::eval::LoadState,
}

impl StockItem {
    pub const ENTITY_NAME: &'static str = "Stock Item";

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
    pub(crate) const __TEAQL_FIELD_product_category: crate::GeneratedField = crate::GeneratedField {
        model_key: "product_category",
        query_key: "product_category_id",
        member_name: "product_category_id",
        column_name: "product_category",
        load_index: 1,
        reference: true,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_sku_code: crate::GeneratedField = crate::GeneratedField {
        model_key: "sku_code",
        query_key: "sku_code",
        member_name: "sku_code",
        column_name: "sku_code",
        load_index: 2,
        reference: false,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_name: crate::GeneratedField = crate::GeneratedField {
        model_key: "name",
        query_key: "name",
        member_name: "name",
        column_name: "name",
        load_index: 3,
        reference: false,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_create_time: crate::GeneratedField = crate::GeneratedField {
        model_key: "create_time",
        query_key: "create_time",
        member_name: "create_time",
        column_name: "create_time",
        load_index: 4,
        reference: false,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_update_time: crate::GeneratedField = crate::GeneratedField {
        model_key: "update_time",
        query_key: "update_time",
        member_name: "update_time",
        column_name: "update_time",
        load_index: 5,
        reference: false,
    };
    #[allow(non_upper_case_globals)]
    pub(crate) const __TEAQL_FIELD_version: crate::GeneratedField = crate::GeneratedField {
        model_key: "version",
        query_key: "version",
        member_name: "version",
        column_name: "version",
        load_index: 6,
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
    pub const __TEAQL_FIELD_LAYOUT_REVISION: &'static str = "d0ed64744d2d13524c6166abfa9b1dc0c5f9d9599201a44110953078e917f88a";
    pub const __TEAQL_FIXED_FIELD_INDEXES: &'static [(&'static str, usize)] = &[
        (Self::__TEAQL_FIELD_id.model_key, Self::__TEAQL_FIELD_id.load_index),
        (Self::__TEAQL_FIELD_product_category.model_key, Self::__TEAQL_FIELD_product_category.load_index),
        (Self::__TEAQL_FIELD_sku_code.model_key, Self::__TEAQL_FIELD_sku_code.load_index),
        (Self::__TEAQL_FIELD_name.model_key, Self::__TEAQL_FIELD_name.load_index),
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
            Self::__TEAQL_FIELD_product_category.model_key,
            Self::__TEAQL_FIELD_product_category.member_name,
            Self::__TEAQL_FIELD_product_category.column_name,
        ),
        (
            Self::__TEAQL_FIELD_sku_code.model_key,
            Self::__TEAQL_FIELD_sku_code.member_name,
            Self::__TEAQL_FIELD_sku_code.column_name,
        ),
        (
            Self::__TEAQL_FIELD_name.model_key,
            Self::__TEAQL_FIELD_name.member_name,
            Self::__TEAQL_FIELD_name.column_name,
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
            sku_code: String::new(),
            name: String::new(),
            create_time: Default::default(),
            update_time: Default::default(),
            version: 0_i64,
            product_category_id: 0_u64,
            product_category: None,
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
        if let Some(entity) = &mut self.product_category {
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


    pub fn sku_code(&self) -> String {
        self.changed_sku_code().and_then(|value| value.try_text().map(|value| value.to_owned())).unwrap_or_else(|| self.sku_code.clone())
    }

    pub fn update_sku_code(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.sku_code = value.try_text().map(|value| value.trim().to_owned()).unwrap_or_else(|| self.sku_code.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_sku_code, value);
        self
    }

    pub fn changed_sku_code(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_sku_code)
    }

    pub fn eval_sku_code(&self) -> teaql_core::eval::EvalResult<String> {
        if !self.is_loaded(Self::__TEAQL_FIELD_sku_code.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_sku_code.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_sku_code.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.sku_code())
                }}


    pub fn name(&self) -> String {
        self.changed_name().and_then(|value| value.try_text().map(|value| value.to_owned())).unwrap_or_else(|| self.name.clone())
    }

    pub fn update_name(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.name = value.try_text().map(|value| value.trim().to_owned()).unwrap_or_else(|| self.name.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_name, value);
        self
    }

    pub fn changed_name(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_name)
    }

    pub fn eval_name(&self) -> teaql_core::eval::EvalResult<String> {
        if !self.is_loaded(Self::__TEAQL_FIELD_name.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_name.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_name.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.name())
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

    pub fn product_category_id(&self) -> u64 {
        self.changed_product_category_id().and_then(|value| value.try_u64()).unwrap_or(self.product_category_id)
    }

    pub fn update_product_category_id(&mut self, value: impl Into<teaql_core::Value>) -> &mut Self {
        let value = value.into();
        self.product_category_id = value.try_u64().unwrap_or(self.product_category_id.clone());
        self.set_generated_field(Self::__TEAQL_FIELD_product_category, value);
        self
    }

    pub fn changed_product_category_id(&self) -> Option<teaql_core::Value> {
        self.generated_change(Self::__TEAQL_FIELD_product_category)
    }

    pub fn eval_product_category_id(&self) -> teaql_core::eval::EvalResult<u64> {
        if !self.is_loaded(Self::__TEAQL_FIELD_product_category.query_key) {
                    teaql_core::eval::EvalResult::NotLoaded { failed_node: Self::__TEAQL_FIELD_product_category.query_key.to_string(), attempted_path: Self::__TEAQL_FIELD_product_category.query_key.to_string() }
                } else {
                    teaql_core::eval::EvalResult::Value(self.product_category_id())
                }}
    pub fn product_category(&self) -> Option<&crate::ProductCategory> {
        if self.changed_product_category_id().is_some()
            || !self.is_loaded("product_category") {
            return None;
        }
        if let Some(edge) = self.__teaql_runtime_state().resolve_relation_option::<crate::ProductCategory>(
            <Self as teaql_core::TeaqlEntity>::ENTITY_NAME, self.id(), "product_category",
        ) {
            return edge.as_ref();
        }
        self.product_category.as_deref().or_else(|| {
            self.__teaql_runtime_state().resolve_entity(self.product_category_id())})
    }

    pub fn eval_product_category(&self) -> teaql_core::eval::EvalResult<&crate::ProductCategory> {
        match self.product_category() {
            Some(v) => teaql_core::eval::EvalResult::Value(v),
            None => teaql_core::eval::EvalResult::NotLoaded { failed_node: "product_category".to_string(), attempted_path: "product_category".to_string() },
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

