#[derive(Clone)]
pub struct SalesOrderExpression<'a> {
    result: teaql_core::eval::EvalResult<&'a crate::SalesOrder>,
    root_desc: std::sync::Arc<String>,
    path: teaql_core::eval_location::ExpressionPath,
}

impl<'a> SalesOrderExpression<'a> {
    pub fn new(result: teaql_core::eval::EvalResult<&'a crate::SalesOrder>, root_desc: std::sync::Arc<String>) -> Self {
        Self { result, root_desc, path: Default::default() }
    }

    pub(crate) fn with_path(mut self, mut path: teaql_core::eval_location::ExpressionPath) -> Self { if matches!(&self.result, teaql_core::eval::EvalResult::NotLoaded { .. }) { path.mark_missing(); } self.path = path; self }

    fn resolve(&self, terminal: &'static str) -> Option<&'a crate::SalesOrder> {
        match &self.result {
            teaql_core::eval::EvalResult::Value(v) => Some(*v),
            teaql_core::eval::EvalResult::Null => None,
            teaql_core::eval::EvalResult::NotLoaded { failed_node, attempted_path } => {
                crate::trigger_logic_bug_panic(&self.root_desc, &failed_node, &attempted_path, &self.path, terminal)
            }
        }
    }

    pub fn try_eval(&self) -> Result<Option<&'a crate::SalesOrder>, teaql_core::eval_location::NotLoadedDiagnostic> {
        match &self.result {
            teaql_core::eval::EvalResult::Value(value) => Ok(Some(*value)),
            teaql_core::eval::EvalResult::Null => Ok(None),
            teaql_core::eval::EvalResult::NotLoaded { failed_node, .. } => Err(teaql_core::eval_location::NotLoadedDiagnostic::from_path(&self.path, failed_node, "try_eval()").with_profile(teaql_core::object_location::JsonFieldNamingProfile::from_model_value("camelCase").expect("validated model JSON naming"))),
        }
    }

    pub fn eval(&self) -> Option<&'a crate::SalesOrder> {
        self.resolve("eval()")
    }

    pub fn unwrap(&self) -> &'a crate::SalesOrder {
        self.resolve("unwrap()").expect("Relation was legitimately null in database!")
    }

    pub fn get_id(self) -> crate::ValueExpression<'a, u64> {
        let next = self.result.and_then("id", |entity| entity.eval_id());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("id", "get_id"))
    }

    pub fn get_order_number(self) -> crate::ValueExpression<'a, String> {
        let next = self.result.and_then("order_number", |entity| entity.eval_order_number());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("order_number", "get_order_number"))
    }

    pub fn get_business_date(self) -> crate::ValueExpression<'a, chrono::NaiveDate> {
        let next = self.result.and_then("business_date", |entity| entity.eval_business_date());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("business_date", "get_business_date"))
    }

    pub fn get_currency_code(self) -> crate::ValueExpression<'a, String> {
        let next = self.result.and_then("currency_code", |entity| entity.eval_currency_code());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("currency_code", "get_currency_code"))
    }

    pub fn get_total_minor(self) -> crate::ValueExpression<'a, i64> {
        let next = self.result.and_then("total_minor", |entity| entity.eval_total_minor());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("total_minor", "get_total_minor"))
    }

    pub fn get_cost_minor(self) -> crate::ValueExpression<'a, i64> {
        let next = self.result.and_then("cost_minor", |entity| entity.eval_cost_minor());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("cost_minor", "get_cost_minor"))
    }

    pub fn get_create_time(self) -> crate::ValueExpression<'a, teaql_core::time::Timestamp> {
        let next = self.result.and_then("create_time", |entity| entity.eval_create_time());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("create_time", "get_create_time"))
    }

    pub fn get_update_time(self) -> crate::ValueExpression<'a, teaql_core::time::Timestamp> {
        let next = self.result.and_then("update_time", |entity| entity.eval_update_time());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("update_time", "get_update_time"))
    }

    pub fn get_version(self) -> crate::ValueExpression<'a, i64> {
        let next = self.result.and_then("version", |entity| entity.eval_version());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("version", "get_version"))
    }
    pub fn get_retail_store_id(self) -> crate::ValueExpression<'a, u64> {
        let next = self.result.and_then("retail_store_id", |entity| entity.eval_retail_store_id());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("retail_store", "get_retail_store_id"))
    }

    pub fn get_member_account_id(self) -> crate::ValueExpression<'a, u64> {
        let next = self.result.and_then("member_account_id", |entity| entity.eval_member_account_id());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("member_account", "get_member_account_id"))
    }

    pub fn get_sales_channel_id(self) -> crate::ValueExpression<'a, u64> {
        let next = self.result.and_then("sales_channel_id", |entity| entity.eval_sales_channel_id());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("sales_channel", "get_sales_channel_id"))
    }

    pub fn get_order_status_id(self) -> crate::ValueExpression<'a, u64> {
        let next = self.result.and_then("order_status_id", |entity| entity.eval_order_status_id());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("order_status", "get_order_status_id"))
    }
    pub fn get_retail_store(self) -> crate::RetailStoreExpression<'a> {
        let next = self.result.and_then("retail_store", |entity| entity.eval_retail_store());
        crate::RetailStoreExpression::new(next, self.root_desc.clone()).with_path(self.path.member("retail_store"))
    }

    pub fn get_member_account(self) -> crate::MemberAccountExpression<'a> {
        let next = self.result.and_then("member_account", |entity| entity.eval_member_account());
        crate::MemberAccountExpression::new(next, self.root_desc.clone()).with_path(self.path.member("member_account"))
    }

    pub fn get_sales_channel(self) -> crate::SalesChannelExpression<'a> {
        let next = self.result.and_then("sales_channel", |entity| entity.eval_sales_channel());
        crate::SalesChannelExpression::new(next, self.root_desc.clone()).with_path(self.path.member("sales_channel"))
    }

    pub fn get_order_status(self) -> crate::OrderStatusExpression<'a> {
        let next = self.result.and_then("order_status", |entity| entity.eval_order_status());
        crate::OrderStatusExpression::new(next, self.root_desc.clone()).with_path(self.path.member("order_status"))
    }
    pub fn sales_channel_is_online(self) -> crate::ValueExpression<'a, bool> {
        let next = self.result.and_then("sales_channel_id", |entity| {
            if !entity.is_loaded("sales_channel_id") {
                teaql_core::eval::EvalResult::NotLoaded { failed_node: "sales_channel_id".to_string(), attempted_path: "sales_channel_id".to_string() }
            } else {
                teaql_core::eval::EvalResult::Value(entity.sales_channel_is_online())
            }
        });
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("sales_channel", "sales_channel_is_online"))
    }

    pub fn sales_channel_is_counter(self) -> crate::ValueExpression<'a, bool> {
        let next = self.result.and_then("sales_channel_id", |entity| {
            if !entity.is_loaded("sales_channel_id") {
                teaql_core::eval::EvalResult::NotLoaded { failed_node: "sales_channel_id".to_string(), attempted_path: "sales_channel_id".to_string() }
            } else {
                teaql_core::eval::EvalResult::Value(entity.sales_channel_is_counter())
            }
        });
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("sales_channel", "sales_channel_is_counter"))
    }

    pub fn order_status_is_draft(self) -> crate::ValueExpression<'a, bool> {
        let next = self.result.and_then("order_status_id", |entity| {
            if !entity.is_loaded("order_status_id") {
                teaql_core::eval::EvalResult::NotLoaded { failed_node: "order_status_id".to_string(), attempted_path: "order_status_id".to_string() }
            } else {
                teaql_core::eval::EvalResult::Value(entity.order_status_is_draft())
            }
        });
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("order_status", "order_status_is_draft"))
    }

    pub fn order_status_is_confirmed(self) -> crate::ValueExpression<'a, bool> {
        let next = self.result.and_then("order_status_id", |entity| {
            if !entity.is_loaded("order_status_id") {
                teaql_core::eval::EvalResult::NotLoaded { failed_node: "order_status_id".to_string(), attempted_path: "order_status_id".to_string() }
            } else {
                teaql_core::eval::EvalResult::Value(entity.order_status_is_confirmed())
            }
        });
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("order_status", "order_status_is_confirmed"))
    }

    pub fn order_status_is_paid(self) -> crate::ValueExpression<'a, bool> {
        let next = self.result.and_then("order_status_id", |entity| {
            if !entity.is_loaded("order_status_id") {
                teaql_core::eval::EvalResult::NotLoaded { failed_node: "order_status_id".to_string(), attempted_path: "order_status_id".to_string() }
            } else {
                teaql_core::eval::EvalResult::Value(entity.order_status_is_paid())
            }
        });
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("order_status", "order_status_is_paid"))
    }

    pub fn order_status_is_cancelled(self) -> crate::ValueExpression<'a, bool> {
        let next = self.result.and_then("order_status_id", |entity| {
            if !entity.is_loaded("order_status_id") {
                teaql_core::eval::EvalResult::NotLoaded { failed_node: "order_status_id".to_string(), attempted_path: "order_status_id".to_string() }
            } else {
                teaql_core::eval::EvalResult::Value(entity.order_status_is_cancelled())
            }
        });
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("order_status", "order_status_is_cancelled"))
    }
    pub fn get_sales_line_list(self) -> crate::SalesLineListExpression<'a> {
        let next = self.result.and_then("sales_line_list", |entity| entity.eval_sales_line_list());
        crate::SalesLineListExpression::new(next, self.root_desc.clone()).with_path(self.path.member("sales_line_list"))
    }
}

#[derive(Clone)]
pub struct SalesOrderListExpression<'a> {
    result: teaql_core::eval::EvalResult<&'a teaql_core::SmartList<crate::SalesOrder>>,
    root_desc: std::sync::Arc<String>,
    path: teaql_core::eval_location::ExpressionPath,
}

impl<'a> SalesOrderListExpression<'a> {
    pub fn new(result: teaql_core::eval::EvalResult<&'a teaql_core::SmartList<crate::SalesOrder>>, root_desc: std::sync::Arc<String>) -> Self {
        Self { result, root_desc, path: Default::default() }
    }

    pub(crate) fn with_path(mut self, mut path: teaql_core::eval_location::ExpressionPath) -> Self { if matches!(&self.result, teaql_core::eval::EvalResult::NotLoaded { .. }) { path.mark_missing(); } self.path = path; self }

    fn resolve(&self, terminal: &'static str) -> Option<&'a teaql_core::SmartList<crate::SalesOrder>> {
        match &self.result {
            teaql_core::eval::EvalResult::Value(v) => Some(*v),
            teaql_core::eval::EvalResult::Null => None,
            teaql_core::eval::EvalResult::NotLoaded { failed_node, attempted_path } => {
                crate::trigger_logic_bug_panic(&self.root_desc, &failed_node, &attempted_path, &self.path, terminal)
            }
        }
    }

    pub fn try_eval(&self) -> Result<Option<&'a teaql_core::SmartList<crate::SalesOrder>>, teaql_core::eval_location::NotLoadedDiagnostic> {
        match &self.result {
            teaql_core::eval::EvalResult::Value(value) => Ok(Some(*value)),
            teaql_core::eval::EvalResult::Null => Ok(None),
            teaql_core::eval::EvalResult::NotLoaded { failed_node, .. } => Err(teaql_core::eval_location::NotLoadedDiagnostic::from_path(&self.path, failed_node, "try_eval()").with_profile(teaql_core::object_location::JsonFieldNamingProfile::from_model_value("camelCase").expect("validated model JSON naming"))),
        }
    }

    pub fn eval(&self) -> Option<&'a teaql_core::SmartList<crate::SalesOrder>> {
        self.resolve("eval()")
    }

    pub fn unwrap(&self) -> &'a teaql_core::SmartList<crate::SalesOrder> {
        self.resolve("unwrap()").expect("List relation was legitimately null in database!")
    }

    pub fn size(&self) -> crate::ValueExpression<'a, usize> {
        let next = self.result.clone().and_then("size", |list| teaql_core::eval::EvalResult::Value(list.len()));
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.operation("size()"))
    }

    pub fn first(&self) -> crate::SalesOrderExpression<'a> {
        let next = self.result.clone().and_then("first", |list| {
            if let Some(item) = list.first() {
                teaql_core::eval::EvalResult::Value(item)
            } else {
                teaql_core::eval::EvalResult::Null
            }
        });
        crate::SalesOrderExpression::new(next, self.root_desc.clone()).with_path(self.path.first())
    }

    pub fn get(&self, index: usize) -> crate::SalesOrderExpression<'a> {
        let next = self.result.clone().and_then("get", |list| {
            if let Some(item) = list.get(index) {
                teaql_core::eval::EvalResult::Value(item)
            } else {
                teaql_core::eval::EvalResult::Null
            }
        });
        crate::SalesOrderExpression::new(next, self.root_desc.clone()).with_path(self.path.element(index))
    }
}