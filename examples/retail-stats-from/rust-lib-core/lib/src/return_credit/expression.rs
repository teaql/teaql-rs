#[derive(Clone)]
pub struct ReturnCreditExpression<'a> {
    result: teaql_core::eval::EvalResult<&'a crate::ReturnCredit>,
    root_desc: std::sync::Arc<String>,
    path: teaql_core::eval_location::ExpressionPath,
}

impl<'a> ReturnCreditExpression<'a> {
    pub fn new(result: teaql_core::eval::EvalResult<&'a crate::ReturnCredit>, root_desc: std::sync::Arc<String>) -> Self {
        Self { result, root_desc, path: Default::default() }
    }

    pub(crate) fn with_path(mut self, mut path: teaql_core::eval_location::ExpressionPath) -> Self { if matches!(&self.result, teaql_core::eval::EvalResult::NotLoaded { .. }) { path.mark_missing(); } self.path = path; self }

    fn resolve(&self, terminal: &'static str) -> Option<&'a crate::ReturnCredit> {
        match &self.result {
            teaql_core::eval::EvalResult::Value(v) => Some(*v),
            teaql_core::eval::EvalResult::Null => None,
            teaql_core::eval::EvalResult::NotLoaded { failed_node, attempted_path } => {
                crate::trigger_logic_bug_panic(&self.root_desc, &failed_node, &attempted_path, &self.path, terminal)
            }
        }
    }

    pub fn try_eval(&self) -> Result<Option<&'a crate::ReturnCredit>, teaql_core::eval_location::NotLoadedDiagnostic> {
        match &self.result {
            teaql_core::eval::EvalResult::Value(value) => Ok(Some(*value)),
            teaql_core::eval::EvalResult::Null => Ok(None),
            teaql_core::eval::EvalResult::NotLoaded { failed_node, .. } => Err(teaql_core::eval_location::NotLoadedDiagnostic::from_path(&self.path, failed_node, "try_eval()").with_profile(teaql_core::object_location::JsonFieldNamingProfile::from_model_value("camelCase").expect("validated model JSON naming"))),
        }
    }

    pub fn eval(&self) -> Option<&'a crate::ReturnCredit> {
        self.resolve("eval()")
    }

    pub fn unwrap(&self) -> &'a crate::ReturnCredit {
        self.resolve("unwrap()").expect("Relation was legitimately null in database!")
    }

    pub fn get_id(self) -> crate::ValueExpression<'a, u64> {
        let next = self.result.and_then("id", |entity| entity.eval_id());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("id", "get_id"))
    }

    pub fn get_credit_number(self) -> crate::ValueExpression<'a, String> {
        let next = self.result.and_then("credit_number", |entity| entity.eval_credit_number());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("credit_number", "get_credit_number"))
    }

    pub fn get_credit_date(self) -> crate::ValueExpression<'a, chrono::NaiveDate> {
        let next = self.result.and_then("credit_date", |entity| entity.eval_credit_date());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("credit_date", "get_credit_date"))
    }

    pub fn get_returned_units(self) -> crate::ValueExpression<'a, i64> {
        let next = self.result.and_then("returned_units", |entity| entity.eval_returned_units());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("returned_units", "get_returned_units"))
    }

    pub fn get_refund_minor(self) -> crate::ValueExpression<'a, i64> {
        let next = self.result.and_then("refund_minor", |entity| entity.eval_refund_minor());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("refund_minor", "get_refund_minor"))
    }

    pub fn get_recovered_cost_minor(self) -> crate::ValueExpression<'a, i64> {
        let next = self.result.and_then("recovered_cost_minor", |entity| entity.eval_recovered_cost_minor());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("recovered_cost_minor", "get_recovered_cost_minor"))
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
    pub fn get_sales_line_id(self) -> crate::ValueExpression<'a, u64> {
        let next = self.result.and_then("sales_line_id", |entity| entity.eval_sales_line_id());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("sales_line", "get_sales_line_id"))
    }

    pub fn get_refund_status_id(self) -> crate::ValueExpression<'a, u64> {
        let next = self.result.and_then("refund_status_id", |entity| entity.eval_refund_status_id());
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("refund_status", "get_refund_status_id"))
    }
    pub fn get_sales_line(self) -> crate::SalesLineExpression<'a> {
        let next = self.result.and_then("sales_line", |entity| entity.eval_sales_line());
        crate::SalesLineExpression::new(next, self.root_desc.clone()).with_path(self.path.member("sales_line"))
    }

    pub fn get_refund_status(self) -> crate::RefundStatusExpression<'a> {
        let next = self.result.and_then("refund_status", |entity| entity.eval_refund_status());
        crate::RefundStatusExpression::new(next, self.root_desc.clone()).with_path(self.path.member("refund_status"))
    }
    pub fn refund_status_is_requested(self) -> crate::ValueExpression<'a, bool> {
        let next = self.result.and_then("refund_status_id", |entity| {
            if !entity.is_loaded("refund_status_id") {
                teaql_core::eval::EvalResult::NotLoaded { failed_node: "refund_status_id".to_string(), attempted_path: "refund_status_id".to_string() }
            } else {
                teaql_core::eval::EvalResult::Value(entity.refund_status_is_requested())
            }
        });
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("refund_status", "refund_status_is_requested"))
    }

    pub fn refund_status_is_settled(self) -> crate::ValueExpression<'a, bool> {
        let next = self.result.and_then("refund_status_id", |entity| {
            if !entity.is_loaded("refund_status_id") {
                teaql_core::eval::EvalResult::NotLoaded { failed_node: "refund_status_id".to_string(), attempted_path: "refund_status_id".to_string() }
            } else {
                teaql_core::eval::EvalResult::Value(entity.refund_status_is_settled())
            }
        });
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("refund_status", "refund_status_is_settled"))
    }

    pub fn refund_status_is_rejected(self) -> crate::ValueExpression<'a, bool> {
        let next = self.result.and_then("refund_status_id", |entity| {
            if !entity.is_loaded("refund_status_id") {
                teaql_core::eval::EvalResult::NotLoaded { failed_node: "refund_status_id".to_string(), attempted_path: "refund_status_id".to_string() }
            } else {
                teaql_core::eval::EvalResult::Value(entity.refund_status_is_rejected())
            }
        });
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.member_as("refund_status", "refund_status_is_rejected"))
    }
}

#[derive(Clone)]
pub struct ReturnCreditListExpression<'a> {
    result: teaql_core::eval::EvalResult<&'a teaql_core::SmartList<crate::ReturnCredit>>,
    root_desc: std::sync::Arc<String>,
    path: teaql_core::eval_location::ExpressionPath,
}

impl<'a> ReturnCreditListExpression<'a> {
    pub fn new(result: teaql_core::eval::EvalResult<&'a teaql_core::SmartList<crate::ReturnCredit>>, root_desc: std::sync::Arc<String>) -> Self {
        Self { result, root_desc, path: Default::default() }
    }

    pub(crate) fn with_path(mut self, mut path: teaql_core::eval_location::ExpressionPath) -> Self { if matches!(&self.result, teaql_core::eval::EvalResult::NotLoaded { .. }) { path.mark_missing(); } self.path = path; self }

    fn resolve(&self, terminal: &'static str) -> Option<&'a teaql_core::SmartList<crate::ReturnCredit>> {
        match &self.result {
            teaql_core::eval::EvalResult::Value(v) => Some(*v),
            teaql_core::eval::EvalResult::Null => None,
            teaql_core::eval::EvalResult::NotLoaded { failed_node, attempted_path } => {
                crate::trigger_logic_bug_panic(&self.root_desc, &failed_node, &attempted_path, &self.path, terminal)
            }
        }
    }

    pub fn try_eval(&self) -> Result<Option<&'a teaql_core::SmartList<crate::ReturnCredit>>, teaql_core::eval_location::NotLoadedDiagnostic> {
        match &self.result {
            teaql_core::eval::EvalResult::Value(value) => Ok(Some(*value)),
            teaql_core::eval::EvalResult::Null => Ok(None),
            teaql_core::eval::EvalResult::NotLoaded { failed_node, .. } => Err(teaql_core::eval_location::NotLoadedDiagnostic::from_path(&self.path, failed_node, "try_eval()").with_profile(teaql_core::object_location::JsonFieldNamingProfile::from_model_value("camelCase").expect("validated model JSON naming"))),
        }
    }

    pub fn eval(&self) -> Option<&'a teaql_core::SmartList<crate::ReturnCredit>> {
        self.resolve("eval()")
    }

    pub fn unwrap(&self) -> &'a teaql_core::SmartList<crate::ReturnCredit> {
        self.resolve("unwrap()").expect("List relation was legitimately null in database!")
    }

    pub fn size(&self) -> crate::ValueExpression<'a, usize> {
        let next = self.result.clone().and_then("size", |list| teaql_core::eval::EvalResult::Value(list.len()));
        crate::ValueExpression::new(next, self.root_desc.clone()).with_path(self.path.operation("size()"))
    }

    pub fn first(&self) -> crate::ReturnCreditExpression<'a> {
        let next = self.result.clone().and_then("first", |list| {
            if let Some(item) = list.first() {
                teaql_core::eval::EvalResult::Value(item)
            } else {
                teaql_core::eval::EvalResult::Null
            }
        });
        crate::ReturnCreditExpression::new(next, self.root_desc.clone()).with_path(self.path.first())
    }

    pub fn get(&self, index: usize) -> crate::ReturnCreditExpression<'a> {
        let next = self.result.clone().and_then("get", |list| {
            if let Some(item) = list.get(index) {
                teaql_core::eval::EvalResult::Value(item)
            } else {
                teaql_core::eval::EvalResult::Null
            }
        });
        crate::ReturnCreditExpression::new(next, self.root_desc.clone()).with_path(self.path.element(index))
    }
}