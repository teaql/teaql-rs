#[derive(Clone)]
pub struct SalesLineExpression<'a> {
    result: teaql_core::eval::EvalResult<&'a crate::SalesLine>,
    root_desc: std::sync::Arc<String>,
    path: teaql_core::eval_location::ExpressionPath,
}

impl<'a> SalesLineExpression<'a> {
    pub fn new(result: teaql_core::eval::EvalResult<&'a crate::SalesLine>, root_desc: std::sync::Arc<String>) -> Self {
        Self { result, root_desc, path: Default::default() }
    }

    pub(crate) fn with_path(mut self, mut path: teaql_core::eval_location::ExpressionPath) -> Self { if matches!(&self.result, teaql_core::eval::EvalResult::NotLoaded { .. }) { path.mark_missing(); } self.path = path; self }

    fn resolve(&self, terminal: &'static str) -> Option<&'a crate::SalesLine> {
        match &self.result {
            teaql_core::eval::EvalResult::Value(v) => Some(*v),
            teaql_core::eval::EvalResult::Null => None,
            teaql_core::eval::EvalResult::NotLoaded { failed_node, attempted_path } => {
                crate::trigger_logic_bug_panic(&self.root_desc, &failed_node, &attempted_path, &self.path, terminal)
            }
        }
    }

    pub fn try_eval(&self) -> Result<Option<&'a crate::SalesLine>, teaql_core::eval_location::NotLoadedDiagnostic> {
        match &self.result {
            teaql_core::eval::EvalResult::Value(value) => Ok(Some(*value)),
            teaql_core::eval::EvalResult::Null => Ok(None),
            teaql_core::eval::EvalResult::NotLoaded { failed_node, .. } => Err(teaql_core::eval_location::NotLoadedDiagnostic::from_path(&self.path, failed_node, "try_eval()").with_profile(teaql_core::object_location::JsonFieldNamingProfile::from_model_value("camelCase").expect("validated model JSON naming"))),
        }
    }

    pub fn eval(&self) -> Option<&'a crate::SalesLine> {
        self.resolve("eval()")
    }

    pub fn unwrap(&self) -> &'a crate::SalesLine {
        self.resolve("unwrap()").expect("Relation was legitimately null in database!")
    }

    pub fn get_id(self) -> crate::ValueExpression<'a, u64> {
        let next = self.result.and_then("id", |entity| entity.eval_id());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("id", "get_id"))
    }

    pub fn get_quantity(self) -> crate::ValueExpression<'a, i64> {
        let next = self.result.and_then("quantity", |entity| entity.eval_quantity());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("quantity", "get_quantity"))
    }

    pub fn get_unit_price_minor(self) -> crate::ValueExpression<'a, i64> {
        let next = self.result.and_then("unit_price_minor", |entity| entity.eval_unit_price_minor());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("unit_price_minor", "get_unit_price_minor"))
    }

    pub fn get_discount_minor(self) -> crate::ValueExpression<'a, i64> {
        let next = self.result.and_then("discount_minor", |entity| entity.eval_discount_minor());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("discount_minor", "get_discount_minor"))
    }

    pub fn get_line_amount_minor(self) -> crate::ValueExpression<'a, i64> {
        let next = self.result.and_then("line_amount_minor", |entity| entity.eval_line_amount_minor());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("line_amount_minor", "get_line_amount_minor"))
    }

    pub fn get_unit_cost_minor(self) -> crate::ValueExpression<'a, i64> {
        let next = self.result.and_then("unit_cost_minor", |entity| entity.eval_unit_cost_minor());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("unit_cost_minor", "get_unit_cost_minor"))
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
    pub fn get_sales_order_id(self) -> crate::ValueExpression<'a, u64> {
        let next = self.result.and_then("sales_order_id", |entity| entity.eval_sales_order_id());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("sales_order", "get_sales_order_id"))
    }

    pub fn get_stock_item_id(self) -> crate::ValueExpression<'a, u64> {
        let next = self.result.and_then("stock_item_id", |entity| entity.eval_stock_item_id());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("stock_item", "get_stock_item_id"))
    }
    pub fn get_sales_order(self) -> crate::SalesOrderExpression<'a> {
        let next = self.result.and_then("sales_order", |entity| entity.eval_sales_order());
        crate::SalesOrderExpression::new(next, self.root_desc.clone()).with_path(self.path.member("sales_order"))
    }

    pub fn get_stock_item(self) -> crate::StockItemExpression<'a> {
        let next = self.result.and_then("stock_item", |entity| entity.eval_stock_item());
        crate::StockItemExpression::new(next, self.root_desc.clone()).with_path(self.path.member("stock_item"))
    }
    pub fn get_return_credit_list(self) -> crate::ReturnCreditListExpression<'a> {
        let next = self.result.and_then("return_credit_list", |entity| entity.eval_return_credit_list());
        crate::ReturnCreditListExpression::new(next, self.root_desc.clone()).with_path(self.path.member("return_credit_list"))
    }
}

#[derive(Clone)]
pub struct SalesLineListExpression<'a> {
    result: teaql_core::eval::EvalResult<&'a teaql_core::SmartList<crate::SalesLine>>,
    root_desc: std::sync::Arc<String>,
    path: teaql_core::eval_location::ExpressionPath,
}

impl<'a> SalesLineListExpression<'a> {
    pub fn new(result: teaql_core::eval::EvalResult<&'a teaql_core::SmartList<crate::SalesLine>>, root_desc: std::sync::Arc<String>) -> Self {
        Self { result, root_desc, path: Default::default() }
    }

    pub(crate) fn with_path(mut self, mut path: teaql_core::eval_location::ExpressionPath) -> Self { if matches!(&self.result, teaql_core::eval::EvalResult::NotLoaded { .. }) { path.mark_missing(); } self.path = path; self }

    fn resolve(&self, terminal: &'static str) -> Option<&'a teaql_core::SmartList<crate::SalesLine>> {
        match &self.result {
            teaql_core::eval::EvalResult::Value(v) => Some(*v),
            teaql_core::eval::EvalResult::Null => None,
            teaql_core::eval::EvalResult::NotLoaded { failed_node, attempted_path } => {
                crate::trigger_logic_bug_panic(&self.root_desc, &failed_node, &attempted_path, &self.path, terminal)
            }
        }
    }

    pub fn try_eval(&self) -> Result<Option<&'a teaql_core::SmartList<crate::SalesLine>>, teaql_core::eval_location::NotLoadedDiagnostic> {
        match &self.result {
            teaql_core::eval::EvalResult::Value(value) => Ok(Some(*value)),
            teaql_core::eval::EvalResult::Null => Ok(None),
            teaql_core::eval::EvalResult::NotLoaded { failed_node, .. } => Err(teaql_core::eval_location::NotLoadedDiagnostic::from_path(&self.path, failed_node, "try_eval()").with_profile(teaql_core::object_location::JsonFieldNamingProfile::from_model_value("camelCase").expect("validated model JSON naming"))),
        }
    }

    pub fn eval(&self) -> Option<&'a teaql_core::SmartList<crate::SalesLine>> {
        self.resolve("eval()")
    }

    pub fn unwrap(&self) -> &'a teaql_core::SmartList<crate::SalesLine> {
        self.resolve("unwrap()").expect("List relation was legitimately null in database!")
    }

    pub fn size(&self) -> crate::ValueExpression<'a, usize> {
        let next = self.result.clone().and_then("size", |list| teaql_core::eval::EvalResult::Value(list.len()));
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.operation("size()"))
    }

    pub fn first(&self) -> crate::SalesLineExpression<'a> {
        let next = self.result.clone().and_then("first", |list| {
            if let Some(item) = list.first() {
                teaql_core::eval::EvalResult::Value(item)
            } else {
                teaql_core::eval::EvalResult::Null
            }
        });
        crate::SalesLineExpression::new(next, self.root_desc.clone()).with_path(self.path.first())
    }

    pub fn get(&self, index: usize) -> crate::SalesLineExpression<'a> {
        let next = self.result.clone().and_then("get", |list| {
            if let Some(item) = list.get(index) {
                teaql_core::eval::EvalResult::Value(item)
            } else {
                teaql_core::eval::EvalResult::Null
            }
        });
        crate::SalesLineExpression::new(next, self.root_desc.clone()).with_path(self.path.element(index))
    }
}