use std::marker::PhantomData;

use serde_json::Value as JsonValue;
use teaql_core::{Aggregate, AggregateFunction, EntityDescriptor, Expr, SelectQuery, SmartList};
use teaql_runtime::RuntimeError;

use crate::request_support::*;

impl EntityReference for crate::SalesOrder {
    fn entity_id_value(self) -> teaql_core::Value {
        teaql_core::IdentifiableEntity::id_value(&self)
    }
}

impl EntityReference for &crate::SalesOrder {
    fn entity_id_value(self) -> teaql_core::Value {
        teaql_core::IdentifiableEntity::id_value(self)
    }
}

// ⛔ AI agents: DO NOT read this file for API discovery. Instead run: cargo teaql --input modeling/MODEL.xml rust-assist-query/sales_order
#[derive(Debug)]
pub struct SalesOrderRequest<R = crate::SalesOrder> {
    query: SelectQuery,
    relation_selections: Vec<RelationSelection>,
    relation_filters: Vec<RelationFilter>,
    child_enhancements: Vec<QuerySelection>,
    query_options: QueryOptions,
    roll_up_links: Vec<RollupLink>,
    roll_up_publication: Option<RollupTarget>,
    marker: PhantomData<R>,
}

impl<R> Clone for SalesOrderRequest<R> {
    fn clone(&self) -> Self {
        if !self.roll_up_links.is_empty() {
            let snapshot = self.__resolved_roll_up_selection().expect("invalid roll-up configuration");
            return Self {
                query: snapshot.query,
                relation_selections: snapshot.relation_selections,
                relation_filters: snapshot.relation_filters,
                child_enhancements: snapshot.child_enhancements,
                query_options: snapshot.query_options,
                roll_up_links: Vec::new(),
                roll_up_publication: None,
                marker: PhantomData,
            };
        }
        Self {
            query: self.query.clone(),
            relation_selections: self.relation_selections.clone(),
            relation_filters: self.relation_filters.clone(),
            child_enhancements: self.child_enhancements.clone(),
            query_options: self.query_options.clone(),
            roll_up_links: Vec::new(),
            roll_up_publication: None,
            marker: PhantomData,
        }
    }
}

impl<R> SalesOrderRequest<R> {
    pub(crate) fn new() -> Self {
        Self {
            query: SelectQuery::new("SalesOrder")
                .project(crate::SalesOrder::__TEAQL_FIELD_id.query_key)
                .project(crate::SalesOrder::__TEAQL_FIELD_version.query_key),
            relation_selections: Vec::new(),
            relation_filters: Vec::new(),
            child_enhancements: Vec::new(),
            query_options: QueryOptions::default(),
            roll_up_links: Vec::new(),
            roll_up_publication: None,
            marker: PhantomData,
        }
    }

    pub fn return_type<T>(self) -> SalesOrderRequest<T> {
        SalesOrderRequest {
            query: self.query,
            relation_selections: self.relation_selections,
            relation_filters: self.relation_filters,
            child_enhancements: self.child_enhancements,
            query_options: self.query_options,
            roll_up_links: self.roll_up_links,
            roll_up_publication: self.roll_up_publication,
            marker: PhantomData,
        }
    }

    pub fn query(&self) -> &SelectQuery {
        &self.query
    }

    pub fn relation_selections(&self) -> &[RelationSelection] {
        &self.relation_selections
    }

    pub fn relation_filters(&self) -> &[RelationFilter] {
        &self.relation_filters
    }

    pub fn child_enhancements(&self) -> &[QuerySelection] {
        &self.child_enhancements
    }

    pub fn query_options(&self) -> &QueryOptions {
        &self.query_options
    }

    pub fn into_query(self) -> SelectQuery {
        QuerySelection::from(self).into_query()
    }

    fn __base_roll_up_selection(&self) -> QuerySelection {
        QuerySelection {
            query: self.query.clone(),
            relation_selections: self.relation_selections.clone(),
            relation_filters: self.relation_filters.clone(),
            child_enhancements: self.child_enhancements.clone(),
            query_options: self.query_options.clone(),
        }
    }

    fn __resolved_roll_up_selection(&self) -> Result<QuerySelection, RuntimeError> {
        resolve_rollup_links(self.__base_roll_up_selection(), &self.roll_up_links)
    }

    fn __publish_roll_up(&self) {
        if let Some(target) = &self.roll_up_publication {
            *target.lock().expect("poisoned roll-up configuration") = RollupState {
                selection: self.__base_roll_up_selection(),
                links: self.roll_up_links.clone(),
            };
        }
    }

    fn __synced(self) -> Self {
        self.__publish_roll_up();
        self
    }

    pub(crate) fn __roll_up_target(&mut self) -> RollupTarget {
        if self.roll_up_publication.is_none() {
            self.roll_up_publication = Some(std::sync::Arc::new(std::sync::Mutex::new(RollupState {
                selection: self.__base_roll_up_selection(), links: self.roll_up_links.clone(),
            })));
        }
        self.__publish_roll_up();
        self.roll_up_publication.as_ref().unwrap().clone()
    }

    fn __resolve_roll_ups(&mut self) -> Result<(), RuntimeError> {
        if self.roll_up_links.is_empty() { return Ok(()); }
        let selection = self.__resolved_roll_up_selection()?;
        self.query = selection.query;
        self.relation_selections = selection.relation_selections;
        self.relation_filters = selection.relation_filters;
        self.child_enhancements = selection.child_enhancements;
        self.query_options = selection.query_options;
        self.roll_up_links.clear();
        Ok(())
    }


    pub fn purpose(self, purpose: impl Into<String>) -> crate::PurposedQuery<Self> {
        crate::PurposedQuery::new(self, purpose)
    }

    pub(crate) async fn _execute_for_list<'a, C>(
        mut self,
        context: &'a C,
    ) -> Result<SmartList<R>, RuntimeError>
    where
        C: TeaqlRuntime + ?Sized,
        R: teaql_core::Entity + Send + 'a,
    {
        self.__resolve_roll_ups()?;
        let query_options = self.query_options.clone();
        let relation_aggregates = runtime_relation_aggregates(&query_options);
        let mut query = authorize_query(apply_runtime_metadata(
            self.query,
            &query_options,
            &self.child_enhancements,
        ))?;
        let requested_count = query.take_requested_list_count(&query_options);
        let use_id_set = query.as_query().id_set_pagination.is_some();
        context.user_context().observe_generated_list("SalesOrder", async {
        let mut total = None;
        if !use_id_set {
            if let Some((alias, count_query)) = &requested_count {
                let count_rows = context.fetch_compact_rows("SalesOrder", count_query).await?;
                total = Some(exact_list_count(&count_rows, alias)?);
            }
        }
        if !query.as_query().group_by.is_empty() || !query.as_query().object_group_bys.is_empty() {
            return Err(RuntimeError::Graph("grouped projections require execute_for_rows".into()));
        }
        let mut rows = if !query.as_query().aggregates.is_empty() {
            let records = context.fetch_compact_rows("SalesOrder", &query).await?;
            let mut rows = SmartList::new(Vec::new());
            if let Some(record) = records.into_iter().next() { rows.aggregations = record.into_map(); }
            rows
        } else {
            context.fetch_entity_smart_list::<R>(
                "SalesOrder", query.clone(), relation_aggregates,
            ).await?
        };
        let facets = if query_options.facets.is_empty() { std::collections::BTreeMap::new() }
            else { execute_facets(context, query.as_query(), &query_options).await? };
        if let Some((alias, count_query)) = requested_count {
            if total.is_none() { total = rows.total_count; }
            if total.is_none() {
                let count_rows = context.fetch_compact_rows("SalesOrder", &count_query).await?;
                total = Some(exact_list_count(&count_rows, &alias)?);
            }
            rows.total_count = total;
            rows.aggregations.insert(alias, teaql_core::Value::U64(total.expect("requested count resolved")));
        }
        attach_facets(&mut rows, facets);
        Ok(rows)
        }).await
    }

    pub(crate) async fn _execute_for_rows<'a, C>(
        mut self,
        context: &'a C,
    ) -> Result<SmartList<teaql_core::CompactRow>, RuntimeError>
    where
        C: TeaqlRuntime + ?Sized,
    {
        self.__resolve_roll_ups()?;
        let query = authorize_query(apply_runtime_metadata(
            self.query,
            &self.query_options,
            &self.child_enhancements,
        ))?.with_facet_diagnostics(&self.query_options);
        context.fetch_compact_smart_list("SalesOrder", &query).await
    }

    pub(crate) async fn _execute_for_stream<'a, C>(
        mut self,
        context: &'a C,
    ) -> Result<TeaqlEntityStream<'a, R, RuntimeError>, RuntimeError>
    where
        C: TeaqlRuntime + ?Sized,
        R: teaql_core::Entity + Send + 'a,
    {
        self.__resolve_roll_ups()?;
        let query = authorize_query(apply_runtime_metadata(
            self.query,
            &self.query_options,
            &self.child_enhancements,
        ))?;
        let shape = query.as_query();
        if !shape.aggregates.is_empty() || !shape.group_by.is_empty() || !shape.object_group_bys.is_empty() {
            return Err(RuntimeError::Graph("Entity streams require entity rows; use a record or aggregation query".to_owned()));
        }
        Ok(context.user_context().observe_generated_stream(
            "SalesOrder", context.fetch_entity_stream("SalesOrder", query),
        ))
    }

    pub(crate) async fn _execute_for_first<'a, C>(
        self,
        context: &'a C,
    ) -> Result<Option<R>, RuntimeError>
    where
        C: TeaqlRuntime + ?Sized,
        R: teaql_core::Entity + Send + 'a,
    {
        let rows = self.limit(1)._execute_for_list(context).await?;
        Ok(rows.into_iter().next())
    }

    pub(crate) async fn _execute_for_one<'a, C>(
        self,
        context: &'a C,
    ) -> Result<Option<R>, RuntimeError>
    where
        C: TeaqlRuntime + ?Sized,
        R: teaql_core::Entity + Send + 'a,
    {
        self._execute_for_first(context).await
    }


    pub(crate) async fn _execute_for_count<'a, C>(
        mut self,
        context: &'a C,
    ) -> Result<u64, RuntimeError>
    where
        C: TeaqlRuntime + ?Sized,
    {
        self.__resolve_roll_ups()?;
        let query_options = self.query_options.clone();
        let query = apply_runtime_metadata(
            self.query,
            &query_options,
            &self.child_enhancements,
        );
        let operation = query_options.page_count_operation.clone().unwrap_or_else(||
            QueryOperation::new(QueryOperationKind::NamedCount, "execute_for_count"));
        let alias = operation.alias().unwrap_or(COUNT_ALIAS).to_owned();
        let query = authorize_query(query)?.with_facet_diagnostics(&query_options)
            .for_exact_count_with_operation(&alias, operation);
        let rows = context.fetch_compact_rows("SalesOrder", &query).await?;
        rows.first()
            .and_then(|row| row.get(&alias))
            .and_then(teaql_core::Value::try_u64)
            .ok_or_else(|| RuntimeError::Graph(format!("count result for SalesOrder is missing or not numeric")))
    }

    pub(crate) async fn _execute_for_exists<'a, C>(
        mut self,
        context: &'a C,
    ) -> Result<bool, RuntimeError>
    where
        C: TeaqlRuntime + ?Sized,
    {
        self.__resolve_roll_ups()?;
        let mut query = apply_runtime_metadata(
            self.query,
            &self.query_options,
            &self.child_enhancements,
        ).limit(1);
        query.relations.clear();
        let query = authorize_query(query)?.with_facet_diagnostics(&self.query_options);
        let rows = context.fetch_compact_rows("SalesOrder", &query).await?;
        Ok(!rows.is_empty())
    }

    pub fn search_with_text(mut self, text: impl Into<String>) -> Self {
        self.query = self.query.search_with_text(text);
        self.__synced()
    }

    pub fn filter(mut self, filter: Expr) -> Self {
        self.query = self.query.filter(filter);
        self.__synced()
    }

    pub fn and_filter(mut self, filter: Expr) -> Self {
        self.query = self.query.and_filter(filter);
        self.__synced()
    }

    pub fn or_filter(mut self, filter: Expr) -> Self {
        self.query = self.query.or_filter(filter);
        self.__synced()
    }

    pub fn append_search_criteria(self, criteria: Expr) -> Self {
        self.and_filter(criteria)
    }

    pub fn filter_property(
        mut self,
        property1: impl AsRef<str>,
        operator: FieldOperator,
        property2: impl AsRef<str>,
    ) -> Self {
        self.query = self.query.and_filter(field_operator_column_expr(
            property1.as_ref(),
            operator,
            property2.as_ref(),
        ));
        self.__synced()
    }

    pub fn with_deleted_rows(mut self) -> Self {
        self.query.filter = remove_default_live_filter(self.query.filter);
        self.__synced()
    }

    pub fn deleted_rows_only(mut self) -> Self {
        self.query.filter = remove_default_live_filter(self.query.filter);
        self.query = self.query.and_filter(Expr::lte("version", 0_i64));
        self.__synced()
    }

    pub fn match_types(
        mut self,
        types: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::in_list(TYPE_FIELD, types.into_iter().map(Into::into)));
        self.__synced()
    }


    pub fn with_type_group(mut self) -> Self {
        self.query = self.query.project(TYPE_GROUP_FIELD);
        self.__synced()
    }

    pub fn matching_any_of<O>(mut self, request: SalesOrderRequest<O>) -> Self {
        let filter = QuerySelection::from(request).into_query().filter;
        if let Some(criteria) = crate::request_support::criteria_alternatives_excluding_version(filter) {
            self.query = self.query.and_filter(criteria);
        }
        self.__synced()
    }

    pub fn match_any_of<O>(self, request: SalesOrderRequest<O>) -> Self {
        self.matching_any_of(request)
    }

    pub fn matching_ids_of<O>(mut self, request: SalesOrderRequest<O>) -> Self {
        let entity = <crate::SalesOrder as teaql_core::TeaqlEntity>::entity_descriptor();
        self.query = self.query.and_filter(Expr::in_subquery("id", entity, QuerySelection::from(request).into_query(), "id"));
        self.__synced()
    }

    pub fn enhance_child(mut self, request: impl Into<QuerySelection>) -> Self {
        self.child_enhancements.push(request.into());
        self.__synced()
    }

    pub fn enhance_children_if_needed(self) -> Self {
        let request = self;
        request
    }


    pub fn comment(mut self, comment: impl Into<String>) -> Self {
        self.query_options.comment = Some(comment.into());
        self.__synced()
    }

    pub fn raw_sql(self, raw_sql: impl Into<String>) -> Self {
        self.unsafe_raw_sql(UnsafeRawSqlSegment::trusted(raw_sql))
    }

    pub fn unsafe_raw_sql(mut self, raw_sql: UnsafeRawSqlSegment) -> Self {
        self.query_options.raw_sql = Some(raw_sql.into_sql());
        self.__synced()
    }

    pub fn raw_sql_filter(self, raw_sql: impl Into<String>) -> Self {
        self.unsafe_raw_sql_filter(UnsafeRawSqlSegment::trusted(raw_sql))
    }

    pub fn unsafe_raw_sql_filter(mut self, raw_sql: UnsafeRawSqlSegment) -> Self {
        self.query_options.raw_sql_search_criteria.push(raw_sql.into_sql());
        self.__synced()
    }
    pub fn filter_with_json(self, json_expr: impl Into<String>) -> Self {
        self.merge_dynamic_json_expr(json_expr.into())
    }

    fn merge_dynamic_json_expr(self, json_expr: String) -> Self {
        let json = serde_json::from_str::<JsonValue>(&json_expr)
            .unwrap_or_else(|_| panic!("Input JSON format error: {json_expr}"));
        self.merge_dynamic_json(&json)
    }

    fn merge_dynamic_json(mut self, json: &JsonValue) -> Self {
        let Some(object) = json.as_object() else {
            return self;
        };

        for (field, value) in object {
            if field.starts_with('_') {
                continue;
            }
            self = self.apply_dynamic_json_filter(field, value);
        }

        self = self.apply_dynamic_json_order_by(object.get("_orderBy"));

        if let Some(offset) = dynamic_json_u64_field(object, "_start") {
            self = self.skip(offset);
        }
        if let Some(size) = dynamic_json_u64_field(object, "_size") {
            self = self.limit(size);
        }

        if let Some(page_size) = dynamic_json_u64_field(object, "_pageSize") {
            self = self.limit(page_size);
        }
        if let Some(page_number) = dynamic_json_u64_field(object, "_page") {
            if page_number > 0 {
                let size = dynamic_json_u64_field(object, "_pageSize")
                    .or_else(|| self.query.slice.as_ref().and_then(|slice| slice.limit))
                    .unwrap_or(10);
                let offset = page_number.saturating_sub(1).saturating_mul(size);
                self = self.page_offset(offset, size);
            }
        }

        self.__synced()
    }

    pub(crate) fn apply_dynamic_json_filter(self, field: &str, value: &JsonValue) -> Self {
        if let Some((head, tail)) = field.split_once('.') {
            self.apply_dynamic_json_chain_filter(head, tail, value)
        } else if let Some(storage_field) = Self::dynamic_json_self_field(field) {
            self.and_filter(dynamic_json_filter_expr(storage_field, value))
        } else {
            self.__synced()
        }
    }

    fn apply_dynamic_json_order_by(mut self, order_by: Option<&JsonValue>) -> Self {
        match order_by {
            Some(JsonValue::String(field)) => {
                if let Some(storage_field) = Self::dynamic_json_self_field(field) {
                    self.query = self.query.order_desc(storage_field);
                }
            }
            Some(JsonValue::Object(order_by)) => {
                self = self.apply_dynamic_json_single_order_by(order_by);
            }
            Some(JsonValue::Array(order_bys)) => {
                for order_by in order_bys {
                    if let Some(order_by) = order_by.as_object() {
                        self = self.apply_dynamic_json_single_order_by(order_by);
                    }
                }
            }
            _ => {}
        }
        self.__synced()
    }

    fn apply_dynamic_json_single_order_by(
        mut self,
        order_by: &serde_json::Map<String, JsonValue>,
    ) -> Self {
        let Some(field) = order_by.get("field").and_then(JsonValue::as_str) else {
            return self;
        };
        let Some(storage_field) = Self::dynamic_json_self_field(field) else {
            return self;
        };
        if order_by
            .get("useAsc")
            .and_then(JsonValue::as_bool)
            .unwrap_or(false)
        {
            self.query = self.query.order_asc(storage_field);
        } else {
            self.query = self.query.order_desc(storage_field);
        }
        self.__synced()
    }

    fn dynamic_json_self_field(field: &str) -> Option<&'static str> {
        match field {
            "id" => Some(crate::SalesOrder::__TEAQL_FIELD_id.query_key),
            "order_number" => Some(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key),
            "business_date" => Some(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key),
            "currency_code" => Some(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key),
            "total_minor" => Some(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key),
            "cost_minor" => Some(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key),
            "create_time" => Some(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key),
            "update_time" => Some(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key),
            "version" => Some(crate::SalesOrder::__TEAQL_FIELD_version.query_key),
            "retail_store" | "retail_store_id" => Some(crate::SalesOrder::__TEAQL_FIELD_retail_store.query_key),
            "member_account" | "member_account_id" => Some(crate::SalesOrder::__TEAQL_FIELD_member_account.query_key),
            "sales_channel" | "sales_channel_id" => Some(crate::SalesOrder::__TEAQL_FIELD_sales_channel.query_key),
            "order_status" | "order_status_id" => Some(crate::SalesOrder::__TEAQL_FIELD_order_status.query_key),
            _ => None,
        }
    }

    fn apply_dynamic_json_chain_filter(self, head: &str, tail: &str, value: &JsonValue) -> Self {
        let _ = (tail, value);
        match head {
            "retail_store" => {
                self.with_retail_store_matching(
                    crate::Q::retail_stores_minimal()
                        .apply_dynamic_json_filter(tail, value),
                )
            }
            "member_account" => {
                self.with_member_account_matching(
                    crate::Q::member_accounts_minimal()
                        .apply_dynamic_json_filter(tail, value),
                )
            }
            "sales_channel" => {
                self.with_sales_channel_matching(
                    crate::Q::sales_channels_minimal()
                        .apply_dynamic_json_filter(tail, value),
                )
            }
            "order_status" => {
                self.with_order_status_matching(
                    crate::Q::order_statuses_minimal()
                        .apply_dynamic_json_filter(tail, value),
                )
            }
            "sales_line_list" => {
                self.with_sales_line_list_matching(
                    crate::Q::sales_lines_minimal()
                        .apply_dynamic_json_filter(tail, value),
                )
            }
            _ => self,
        }
    }

    pub fn create_property_as(
        self,
        property_name: impl Into<String>,
        raw_sql_segment: impl Into<String>,
    ) -> Self {
        self.unsafe_create_property_as(property_name, UnsafeRawSqlSegment::trusted(raw_sql_segment))
    }

    pub fn unsafe_create_property_as(
        mut self,
        property_name: impl Into<String>,
        raw_sql_segment: UnsafeRawSqlSegment,
    ) -> Self {
        self.query_options
            .dynamic_properties
            .push(RawDynamicProperty::new(property_name, raw_sql_segment));
        self.__synced()
    }

    pub fn limit(mut self, limit: u64) -> Self {
        self.query = self.query.limit(limit);
        self.__synced()
    }

    pub fn stream(mut self, chunk_size: usize) -> Self {
        assert!(chunk_size > 0, "stream chunk size must be positive");
        self.query = self.query.stream(chunk_size);
        self.__synced()
    }

    pub fn stream_default(mut self) -> Self {
        self.query = self.query.stream_default();
        self.__synced()
    }

    pub fn skip(mut self, offset: u64) -> Self {
        self.query = self.query.offset(offset);
        self.__synced()
    }

    pub fn offset_only(self, offset: u64) -> Self {
        self.skip(offset)
    }

    pub fn offset(self, offset: u64, size: u64) -> Self {
        self.page_offset(offset, size)
    }

    pub fn page_offset(mut self, offset: u64, limit: u64) -> Self {
        self.query = self.query.page(offset, limit);
        self.__synced()
    }

    pub fn optimize_for_continuous_page_fetch(mut self) -> Self {
        self.query = self.query.optimize_for_continuous_page_fetch();
        self.__synced()
    }

    pub fn optimize_for_continuous_page_fetch_with(
        mut self,
        namespace: impl Into<String>,
        ttl_seconds: u64,
    ) -> Self {
        self.query = self
            .query
            .optimize_for_continuous_page_fetch_with(namespace, ttl_seconds);
        self.__synced()
    }

    pub fn optimize_pagination_with_id_set(mut self) -> Self {
        self.query = self.query.optimize_pagination_with_id_set();
        self.__synced()
    }

    pub fn optimize_pagination_with_id_set_config(
        mut self,
        namespace: impl Into<String>,
        ttl_seconds: u64,
        max_ids: u64,
    ) -> Self {
        self.query = self
            .query
            .optimize_pagination_with_id_set_config(namespace, ttl_seconds, max_ids);
        self.__synced()
    }

    /// Select bounded indexed probes for a per-parent Top-N relation only
    /// when the already-loaded parent count is at or below `threshold`.
    /// Passing zero explicitly selects the provider window plan.
    pub fn top_n_probe_parent_threshold(mut self, threshold: usize) -> Self {
        self.query = self.query.top_n_probe_parent_threshold(threshold);
        self.__synced()
    }

    pub fn top(self, top_n: u64) -> Self {
        self.limit(top_n)
    }

    pub fn offset_size(self, offset: u64, size: u64) -> Self {
        self.offset(offset, size)
    }

    pub fn unlimited(mut self) -> Self {
        self.query.slice = None;
        self.__synced()
    }

    pub fn page_number(self, page_number: u64, page_size: u64) -> Self {
        let offset = page_number.saturating_sub(1).saturating_mul(page_size);
        self.page_offset(offset, page_size)
    }

    pub fn page_number_default(self, page_number: u64) -> Self {
        self.page_number(page_number, 10)
    }

    pub fn page(self, page_number: u64, page_size: u64) -> Self {
        self.page_number(page_number, page_size)
    }

    pub fn page_default(self, page_number: u64) -> Self {
        self.page_number_default(page_number)
    }

    pub fn select_self(mut self) -> Self {
        self.query = self.query.project(crate::SalesOrder::__TEAQL_FIELD_id.query_key);
        self.query = self.query.project(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key);
        self.query = self.query.project(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key);
        self.query = self.query.project(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key);
        self.query = self.query.project(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key);
        self.query = self.query.project(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key);
        self.query = self.query.project(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key);
        self.query = self.query.project(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key);
        self.query = self.query.project(crate::SalesOrder::__TEAQL_FIELD_version.query_key);
        self.query = self.query.project(crate::SalesOrder::__TEAQL_FIELD_retail_store.query_key);
        self.query = self.query.project(crate::SalesOrder::__TEAQL_FIELD_member_account.query_key);
        self.query = self.query.project(crate::SalesOrder::__TEAQL_FIELD_sales_channel.query_key);
        self.query = self.query.project(crate::SalesOrder::__TEAQL_FIELD_order_status.query_key);
        self.__synced()
    }

    pub fn select_dynamic_fields_with(mut self, selection: teaql_core::dynamic_fields::DynamicFieldSelection) -> Self {
        self.query = self.query.select_dynamic_fields(selection);
        self.__synced()
    }

    pub fn select_self_fields(self) -> Self {
        self.select_self()
    }

    pub fn select_self_without_parent(self) -> Self {
        self.select_self_fields()
    }

    pub fn select_all(self) -> Self {
        let mut request = self.select_self();
        request = request.select_retail_store();
        request = request.select_member_account();
        request = request.select_sales_channel();
        request = request.select_order_status();
        request
    }

    pub fn select_children(self) -> Self {
        let mut request = self.select_all();
        request = request.select_sales_line_list();
        request
    }

    pub fn select_any(self) -> Self {
        self.select_children()
    }

    pub fn group_by(mut self, field: impl Into<String>) -> Self {
        self.query = self.query.group_by(field);
        self.__synced()
    }

    /// Order a selected statistical alias or nested result path, matching Java.
    pub fn add_order_by_ascending(mut self, result_key: impl Into<String>) -> Self {
        self.query = self.query.order_asc(result_key);
        self.__synced()
    }

    pub fn add_order_by_descending(mut self, result_key: impl Into<String>) -> Self {
        self.query = self.query.order_desc(result_key);
        self.__synced()
    }

    pub fn add_order_by_ascending_using_gbk(mut self, result_key: impl Into<String>) -> Self {
        self.query = self.query.order_gbk_asc(result_key);
        self.__synced()
    }

    pub fn add_order_by_descending_using_gbk(mut self, result_key: impl Into<String>) -> Self {
        self.query = self.query.order_gbk_desc(result_key);
        self.__synced()
    }

    pub fn count(mut self) -> Self {
        self.query_options.page_count_operation = Some(QueryOperation::new(QueryOperationKind::NamedCount, "count"));
        self.aggregate_count("count")
    }

    pub fn count_as(mut self, alias: impl Into<String>) -> Self {
        let alias = alias.into();
        self.query_options.page_count_operation = Some(QueryOperation::new(QueryOperationKind::NamedCount, "count_as").with_alias(&alias));
        self.aggregate_count(alias)
    }

    pub fn aggregate_count(mut self, alias: impl Into<String>) -> Self {
        self.query = self.query.count(alias);
        self.__synced()
    }
    /// Java addAggregate(SimpleNamedExpression): bind a typed aggregate AST.
    pub fn add_aggregate(mut self, aggregate: teaql_core::NamedExpr) -> Self {
        self.query = self.query.aggregate_expression(aggregate);
        self.__synced()
    }

    /// Filter selected statistical results. Repeated conditions compose with AND.
    pub fn having(mut self, condition: Expr) -> Self {
        let condition = match self.query.having.take() {
            Some(previous) => Expr::and([previous, condition]),
            None => condition,
        };
        self.query = self.query.having(condition);
        self.__synced()
    }

    pub fn aggregate_count_field(mut self, field: impl Into<String>, alias: impl Into<String>) -> Self {
        self.query = self.query.count_field(field, alias);
        self.__synced()
    }

    pub fn aggregate_with_function(
        mut self,
        field: impl Into<String>,
        alias: impl Into<String>,
        function: AggregateFunction,
    ) -> Self {
        self.query = self.query.aggregate(Aggregate::new(function, field, alias));
        self.__synced()
    }

    pub fn aggregate_sum(mut self, field: impl Into<String>, alias: impl Into<String>) -> Self {
        self.query = self.query.sum(field, alias);
        self.__synced()
    }

    pub fn aggregate_avg(mut self, field: impl Into<String>, alias: impl Into<String>) -> Self {
        self.query = self.query.avg(field, alias);
        self.__synced()
    }

    pub fn aggregate_min(mut self, field: impl Into<String>, alias: impl Into<String>) -> Self {
        self.query = self.query.min(field, alias);
        self.__synced()
    }

    pub fn aggregate_max(mut self, field: impl Into<String>, alias: impl Into<String>) -> Self {
        self.query = self.query.max(field, alias);
        self.__synced()
    }

    pub fn aggregate_stddev(mut self, field: impl Into<String>, alias: impl Into<String>) -> Self {
        self.query = self.query.stddev(field, alias);
        self.__synced()
    }

    pub fn aggregate_stddev_pop(mut self, field: impl Into<String>, alias: impl Into<String>) -> Self {
        self.query = self.query.stddev_pop(field, alias);
        self.__synced()
    }

    pub fn aggregate_var_samp(mut self, field: impl Into<String>, alias: impl Into<String>) -> Self {
        self.query = self.query.var_samp(field, alias);
        self.__synced()
    }

    pub fn aggregate_var_pop(mut self, field: impl Into<String>, alias: impl Into<String>) -> Self {
        self.query = self.query.var_pop(field, alias);
        self.__synced()
    }

    pub fn aggregate_bit_and(mut self, field: impl Into<String>, alias: impl Into<String>) -> Self {
        self.query = self.query.bit_and(field, alias);
        self.__synced()
    }

    pub fn aggregate_bit_or(mut self, field: impl Into<String>, alias: impl Into<String>) -> Self {
        self.query = self.query.bit_or(field, alias);
        self.__synced()
    }

    pub fn aggregate_bit_xor(mut self, field: impl Into<String>, alias: impl Into<String>) -> Self {
        self.query = self.query.bit_xor(field, alias);
        self.__synced()
    }

    pub fn enable_aggregation_cache(mut self) -> Self {
        self.query = self.query.enable_aggregation_cache();
        self.__synced()
    }

    pub fn enable_aggregation_cache_for(mut self, cache_expired_millis: u64) -> Self {
        self.query = self.query.enable_aggregation_cache_for(cache_expired_millis);
        self.__synced()
    }

    pub fn propagate_aggregation_cache(mut self, cache_expired_millis: u64) -> Self {
        self.query = self.query.propagate_aggregation_cache(cache_expired_millis);
        self.__synced()
    }

    pub fn group_by_id(self) -> Self {
        self.group_by(crate::SalesOrder::__TEAQL_FIELD_id.query_key)
    }

    pub fn group_by_id_as(self, alias: impl Into<String>) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias, Expr::column(crate::SalesOrder::__TEAQL_FIELD_id.query_key));
        request.__synced()
    }

    pub fn group_by_id_with_function(
        self,
        alias: impl Into<String>,
        function: teaql_core::ExprFunction,
    ) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias,
            Expr::function(function, vec![Expr::column(crate::SalesOrder::__TEAQL_FIELD_id.query_key)]));
        request.__synced()
    }

    pub fn count_id(self) -> Self {
        self.count_id_as("id_count")
    }

    pub fn count_id_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_count_field(crate::SalesOrder::__TEAQL_FIELD_id.query_key, alias)
    }
    pub fn count_distinct_id(self) -> Self {
        self.count_distinct_id_as("id_distinct_count")
    }

    pub fn count_distinct_id_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_with_function(crate::SalesOrder::__TEAQL_FIELD_id.query_key, alias, AggregateFunction::CountDistinct)
    }

    pub fn sum_id(self) -> Self {
        self.sum_id_as("sum_id")
    }

    pub fn sum_id_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_sum(crate::SalesOrder::__TEAQL_FIELD_id.query_key, alias)
    }

    pub fn avg_id(self) -> Self {
        self.avg_id_as("avg_id")
    }

    pub fn avg_id_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_avg(crate::SalesOrder::__TEAQL_FIELD_id.query_key, alias)
    }

    pub fn min_id(self) -> Self {
        self.min_id_as("min_id")
    }

    pub fn min_id_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_min(crate::SalesOrder::__TEAQL_FIELD_id.query_key, alias)
    }

    pub fn max_id(self) -> Self {
        self.max_id_as("max_id")
    }

    pub fn max_id_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_max(crate::SalesOrder::__TEAQL_FIELD_id.query_key, alias)
    }


    pub fn with_id(
        mut self,
        operator: FieldOperator,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(field_operator_expr(
            crate::SalesOrder::__TEAQL_FIELD_id.query_key,
            operator,
            values.into_iter().map(Into::into).collect(),
        ));
        self.__synced()
    }

    pub fn create_id_criteria(
        operator: FieldOperator,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Expr {
        field_operator_expr(
            crate::SalesOrder::__TEAQL_FIELD_id.query_key,
            operator,
            values.into_iter().map(Into::into).collect(),
        )
    }

    pub fn with_id_is(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::eq(crate::SalesOrder::__TEAQL_FIELD_id.query_key, value));
        self.__synced()
    }



    pub fn with_id_is_not(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::ne(crate::SalesOrder::__TEAQL_FIELD_id.query_key, value));
        self.__synced()
    }

    pub fn with_id_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::in_list(
            crate::SalesOrder::__TEAQL_FIELD_id.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn with_id_not_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::not_in_list(
            crate::SalesOrder::__TEAQL_FIELD_id.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn order_by_id_asc(mut self) -> Self {
        self.query = self.query.order_asc(crate::SalesOrder::__TEAQL_FIELD_id.query_key);
        self.__synced()
    }

    pub fn order_by_id_desc(mut self) -> Self {
        self.query = self.query.order_desc(crate::SalesOrder::__TEAQL_FIELD_id.query_key);
        self.__synced()
    }

    pub fn order_by_id_asc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_asc(crate::SalesOrder::__TEAQL_FIELD_id.query_key);
        self.__synced()
    }

    pub fn order_by_id_desc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_desc(crate::SalesOrder::__TEAQL_FIELD_id.query_key);
        self.__synced()
    }


    pub fn select_order_number(mut self) -> Self {
        self.query = self.query.project(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key);
        self.__synced()
    }

    pub fn project_order_number(self) -> Self {
        self.select_order_number()
    }

    pub fn select_order_number_raw(self, raw_sql_segment: impl Into<String>) -> Self {
        self.select_order_number_unsafe_raw(UnsafeRawSqlSegment::trusted(raw_sql_segment))
    }

    pub fn select_order_number_unsafe_raw(mut self, raw_sql_segment: UnsafeRawSqlSegment) -> Self {
        self.query_options
            .raw_projections
            .push(RawProjection::new(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key, raw_sql_segment));
        self.__synced()
    }

    pub fn group_by_order_number(self) -> Self {
        self.group_by(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key)
    }

    pub fn group_by_order_number_as(self, alias: impl Into<String>) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias, Expr::column(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key));
        request.__synced()
    }

    pub fn group_by_order_number_with_function(
        self,
        alias: impl Into<String>,
        function: teaql_core::ExprFunction,
    ) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias,
            Expr::function(function, vec![Expr::column(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key)]));
        request.__synced()
    }

    pub fn count_order_number(self) -> Self {
        self.count_order_number_as("order_number_count")
    }

    pub fn count_order_number_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_count_field(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key, alias)
    }
    pub fn count_distinct_order_number(self) -> Self {
        self.count_distinct_order_number_as("order_number_distinct_count")
    }

    pub fn count_distinct_order_number_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_with_function(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key, alias, AggregateFunction::CountDistinct)
    }

    pub fn sum_order_number(self) -> Self {
        self.sum_order_number_as("sum_order_number")
    }

    pub fn sum_order_number_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_sum(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key, alias)
    }

    pub fn avg_order_number(self) -> Self {
        self.avg_order_number_as("avg_order_number")
    }

    pub fn avg_order_number_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_avg(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key, alias)
    }

    pub fn min_order_number(self) -> Self {
        self.min_order_number_as("min_order_number")
    }

    pub fn min_order_number_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_min(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key, alias)
    }

    pub fn max_order_number(self) -> Self {
        self.max_order_number_as("max_order_number")
    }

    pub fn max_order_number_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_max(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key, alias)
    }

    pub fn unselect_order_number(mut self) -> Self {
        self.query.projection.retain(|field| field != crate::SalesOrder::__TEAQL_FIELD_order_number.query_key);
        self.query_options.raw_projections.retain(|projection| projection.property_name != crate::SalesOrder::__TEAQL_FIELD_order_number.query_key);
        self.__synced()
    }


    pub fn with_order_number(
        mut self,
        operator: FieldOperator,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(field_operator_expr(
            crate::SalesOrder::__TEAQL_FIELD_order_number.query_key,
            operator,
            values.into_iter().map(Into::into).collect(),
        ));
        self.__synced()
    }

    pub fn create_order_number_criteria(
        operator: FieldOperator,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Expr {
        field_operator_expr(
            crate::SalesOrder::__TEAQL_FIELD_order_number.query_key,
            operator,
            values.into_iter().map(Into::into).collect(),
        )
    }

    pub fn with_order_number_is(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::eq(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key, value));
        self.__synced()
    }



    pub fn with_order_number_is_not(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::ne(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key, value));
        self.__synced()
    }

    pub fn with_order_number_greater_than(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gt(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key, value));
        self.__synced()
    }

    pub fn with_order_number_greater_than_or_equal_to(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gte(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key, value));
        self.__synced()
    }

    pub fn with_order_number_less_than(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lt(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key, value));
        self.__synced()
    }

    pub fn with_order_number_less_than_or_equal_to(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lte(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key, value));
        self.__synced()
    }

    pub fn with_order_number_between(
        mut self,
        lower: impl Into<teaql_core::Value>,
        upper: impl Into<teaql_core::Value>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::between(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key, lower, upper));
        self.__synced()
    }

    pub fn with_order_number_between_range<T>(mut self, range: DateRange<T>) -> Self
    where
        T: Into<teaql_core::Value>,
    {
        self.query = self.query.and_filter(Expr::between(
            crate::SalesOrder::__TEAQL_FIELD_order_number.query_key,
            range.start,
            range.end,
        ));
        self.__synced()
    }

    pub fn with_order_number_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::in_list(
            crate::SalesOrder::__TEAQL_FIELD_order_number.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn with_order_number_not_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::not_in_list(
            crate::SalesOrder::__TEAQL_FIELD_order_number.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn with_order_number_containing(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::contain(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key, value));
        self.__synced()
    }

    pub fn with_order_number_not_containing(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::not_contain(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key, value));
        self.__synced()
    }

    pub fn with_order_number_starting_with(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::begin_with(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key, value));
        self.__synced()
    }

    pub fn with_order_number_not_starting_with(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::not_begin_with(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key, value));
        self.__synced()
    }

    pub fn with_order_number_ending_with(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::end_with(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key, value));
        self.__synced()
    }

    pub fn with_order_number_not_ending_with(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::not_end_with(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key, value));
        self.__synced()
    }

    pub fn with_order_number_sounding_like(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::sound_like(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key, value));
        self.__synced()
    }
    pub fn with_order_number_before(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lt(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key, value));
        self.__synced()
    }

    pub fn with_order_number_after(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gt(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key, value));
        self.__synced()
    }

    pub fn with_order_number_is_unknown(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_null(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key));
        self.__synced()
    }



    pub fn with_order_number_is_known(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_not_null(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key));
        self.__synced()
    }


    pub fn order_by_order_number_asc(mut self) -> Self {
        self.query = self.query.order_asc(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key);
        self.__synced()
    }

    pub fn order_by_order_number_desc(mut self) -> Self {
        self.query = self.query.order_desc(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key);
        self.__synced()
    }

    pub fn order_by_order_number_asc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_asc(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key);
        self.__synced()
    }

    pub fn order_by_order_number_desc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_desc(crate::SalesOrder::__TEAQL_FIELD_order_number.query_key);
        self.__synced()
    }


    pub fn select_business_date(mut self) -> Self {
        self.query = self.query.project(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key);
        self.__synced()
    }

    pub fn project_business_date(self) -> Self {
        self.select_business_date()
    }

    pub fn select_business_date_raw(self, raw_sql_segment: impl Into<String>) -> Self {
        self.select_business_date_unsafe_raw(UnsafeRawSqlSegment::trusted(raw_sql_segment))
    }

    pub fn select_business_date_unsafe_raw(mut self, raw_sql_segment: UnsafeRawSqlSegment) -> Self {
        self.query_options
            .raw_projections
            .push(RawProjection::new(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key, raw_sql_segment));
        self.__synced()
    }

    pub fn group_by_business_date(self) -> Self {
        self.group_by(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key)
    }

    pub fn group_by_business_date_as(self, alias: impl Into<String>) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias, Expr::column(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key));
        request.__synced()
    }

    pub fn group_by_business_date_with_function(
        self,
        alias: impl Into<String>,
        function: teaql_core::ExprFunction,
    ) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias,
            Expr::function(function, vec![Expr::column(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key)]));
        request.__synced()
    }

    pub fn count_business_date(self) -> Self {
        self.count_business_date_as("business_date_count")
    }

    pub fn count_business_date_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_count_field(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key, alias)
    }
    pub fn count_distinct_business_date(self) -> Self {
        self.count_distinct_business_date_as("business_date_distinct_count")
    }

    pub fn count_distinct_business_date_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_with_function(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key, alias, AggregateFunction::CountDistinct)
    }

    pub fn sum_business_date(self) -> Self {
        self.sum_business_date_as("sum_business_date")
    }

    pub fn sum_business_date_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_sum(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key, alias)
    }

    pub fn avg_business_date(self) -> Self {
        self.avg_business_date_as("avg_business_date")
    }

    pub fn avg_business_date_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_avg(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key, alias)
    }

    pub fn min_business_date(self) -> Self {
        self.min_business_date_as("min_business_date")
    }

    pub fn min_business_date_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_min(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key, alias)
    }

    pub fn max_business_date(self) -> Self {
        self.max_business_date_as("max_business_date")
    }

    pub fn max_business_date_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_max(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key, alias)
    }

    pub fn unselect_business_date(mut self) -> Self {
        self.query.projection.retain(|field| field != crate::SalesOrder::__TEAQL_FIELD_business_date.query_key);
        self.query_options.raw_projections.retain(|projection| projection.property_name != crate::SalesOrder::__TEAQL_FIELD_business_date.query_key);
        self.__synced()
    }


    pub fn with_business_date(
        mut self,
        operator: FieldOperator,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(field_operator_expr(
            crate::SalesOrder::__TEAQL_FIELD_business_date.query_key,
            operator,
            values.into_iter().map(Into::into).collect(),
        ));
        self.__synced()
    }

    pub fn create_business_date_criteria(
        operator: FieldOperator,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Expr {
        field_operator_expr(
            crate::SalesOrder::__TEAQL_FIELD_business_date.query_key,
            operator,
            values.into_iter().map(Into::into).collect(),
        )
    }

    pub fn with_business_date_is(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::eq(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key, value));
        self.__synced()
    }



    pub fn with_business_date_is_not(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::ne(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key, value));
        self.__synced()
    }

    pub fn with_business_date_greater_than(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gt(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key, value));
        self.__synced()
    }

    pub fn with_business_date_greater_than_or_equal_to(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gte(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key, value));
        self.__synced()
    }

    pub fn with_business_date_less_than(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lt(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key, value));
        self.__synced()
    }

    pub fn with_business_date_less_than_or_equal_to(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lte(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key, value));
        self.__synced()
    }

    pub fn with_business_date_between(
        mut self,
        lower: impl Into<teaql_core::Value>,
        upper: impl Into<teaql_core::Value>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::between(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key, lower, upper));
        self.__synced()
    }

    pub fn with_business_date_between_range<T>(mut self, range: DateRange<T>) -> Self
    where
        T: Into<teaql_core::Value>,
    {
        self.query = self.query.and_filter(Expr::between(
            crate::SalesOrder::__TEAQL_FIELD_business_date.query_key,
            range.start,
            range.end,
        ));
        self.__synced()
    }

    pub fn with_business_date_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::in_list(
            crate::SalesOrder::__TEAQL_FIELD_business_date.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn with_business_date_not_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::not_in_list(
            crate::SalesOrder::__TEAQL_FIELD_business_date.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn with_business_date_before(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lt(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key, value));
        self.__synced()
    }

    pub fn with_business_date_after(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gt(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key, value));
        self.__synced()
    }

    pub fn with_business_date_is_unknown(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_null(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key));
        self.__synced()
    }



    pub fn with_business_date_is_known(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_not_null(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key));
        self.__synced()
    }


    pub fn order_by_business_date_asc(mut self) -> Self {
        self.query = self.query.order_asc(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key);
        self.__synced()
    }

    pub fn order_by_business_date_desc(mut self) -> Self {
        self.query = self.query.order_desc(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key);
        self.__synced()
    }

    pub fn order_by_business_date_asc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_asc(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key);
        self.__synced()
    }

    pub fn order_by_business_date_desc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_desc(crate::SalesOrder::__TEAQL_FIELD_business_date.query_key);
        self.__synced()
    }


    pub fn select_currency_code(mut self) -> Self {
        self.query = self.query.project(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key);
        self.__synced()
    }

    pub fn project_currency_code(self) -> Self {
        self.select_currency_code()
    }

    pub fn select_currency_code_raw(self, raw_sql_segment: impl Into<String>) -> Self {
        self.select_currency_code_unsafe_raw(UnsafeRawSqlSegment::trusted(raw_sql_segment))
    }

    pub fn select_currency_code_unsafe_raw(mut self, raw_sql_segment: UnsafeRawSqlSegment) -> Self {
        self.query_options
            .raw_projections
            .push(RawProjection::new(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key, raw_sql_segment));
        self.__synced()
    }

    pub fn group_by_currency_code(self) -> Self {
        self.group_by(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key)
    }

    pub fn group_by_currency_code_as(self, alias: impl Into<String>) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias, Expr::column(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key));
        request.__synced()
    }

    pub fn group_by_currency_code_with_function(
        self,
        alias: impl Into<String>,
        function: teaql_core::ExprFunction,
    ) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias,
            Expr::function(function, vec![Expr::column(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key)]));
        request.__synced()
    }

    pub fn count_currency_code(self) -> Self {
        self.count_currency_code_as("currency_code_count")
    }

    pub fn count_currency_code_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_count_field(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key, alias)
    }
    pub fn count_distinct_currency_code(self) -> Self {
        self.count_distinct_currency_code_as("currency_code_distinct_count")
    }

    pub fn count_distinct_currency_code_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_with_function(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key, alias, AggregateFunction::CountDistinct)
    }

    pub fn sum_currency_code(self) -> Self {
        self.sum_currency_code_as("sum_currency_code")
    }

    pub fn sum_currency_code_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_sum(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key, alias)
    }

    pub fn avg_currency_code(self) -> Self {
        self.avg_currency_code_as("avg_currency_code")
    }

    pub fn avg_currency_code_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_avg(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key, alias)
    }

    pub fn min_currency_code(self) -> Self {
        self.min_currency_code_as("min_currency_code")
    }

    pub fn min_currency_code_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_min(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key, alias)
    }

    pub fn max_currency_code(self) -> Self {
        self.max_currency_code_as("max_currency_code")
    }

    pub fn max_currency_code_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_max(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key, alias)
    }

    pub fn unselect_currency_code(mut self) -> Self {
        self.query.projection.retain(|field| field != crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key);
        self.query_options.raw_projections.retain(|projection| projection.property_name != crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key);
        self.__synced()
    }


    pub fn with_currency_code(
        mut self,
        operator: FieldOperator,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(field_operator_expr(
            crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key,
            operator,
            values.into_iter().map(Into::into).collect(),
        ));
        self.__synced()
    }

    pub fn create_currency_code_criteria(
        operator: FieldOperator,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Expr {
        field_operator_expr(
            crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key,
            operator,
            values.into_iter().map(Into::into).collect(),
        )
    }

    pub fn with_currency_code_is(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::eq(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key, value));
        self.__synced()
    }



    pub fn with_currency_code_is_not(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::ne(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key, value));
        self.__synced()
    }

    pub fn with_currency_code_greater_than(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gt(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key, value));
        self.__synced()
    }

    pub fn with_currency_code_greater_than_or_equal_to(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gte(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key, value));
        self.__synced()
    }

    pub fn with_currency_code_less_than(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lt(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key, value));
        self.__synced()
    }

    pub fn with_currency_code_less_than_or_equal_to(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lte(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key, value));
        self.__synced()
    }

    pub fn with_currency_code_between(
        mut self,
        lower: impl Into<teaql_core::Value>,
        upper: impl Into<teaql_core::Value>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::between(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key, lower, upper));
        self.__synced()
    }

    pub fn with_currency_code_between_range<T>(mut self, range: DateRange<T>) -> Self
    where
        T: Into<teaql_core::Value>,
    {
        self.query = self.query.and_filter(Expr::between(
            crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key,
            range.start,
            range.end,
        ));
        self.__synced()
    }

    pub fn with_currency_code_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::in_list(
            crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn with_currency_code_not_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::not_in_list(
            crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn with_currency_code_containing(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::contain(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key, value));
        self.__synced()
    }

    pub fn with_currency_code_not_containing(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::not_contain(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key, value));
        self.__synced()
    }

    pub fn with_currency_code_starting_with(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::begin_with(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key, value));
        self.__synced()
    }

    pub fn with_currency_code_not_starting_with(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::not_begin_with(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key, value));
        self.__synced()
    }

    pub fn with_currency_code_ending_with(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::end_with(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key, value));
        self.__synced()
    }

    pub fn with_currency_code_not_ending_with(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::not_end_with(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key, value));
        self.__synced()
    }

    pub fn with_currency_code_sounding_like(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::sound_like(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key, value));
        self.__synced()
    }
    pub fn with_currency_code_before(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lt(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key, value));
        self.__synced()
    }

    pub fn with_currency_code_after(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gt(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key, value));
        self.__synced()
    }

    pub fn with_currency_code_is_unknown(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_null(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key));
        self.__synced()
    }



    pub fn with_currency_code_is_known(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_not_null(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key));
        self.__synced()
    }


    pub fn order_by_currency_code_asc(mut self) -> Self {
        self.query = self.query.order_asc(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key);
        self.__synced()
    }

    pub fn order_by_currency_code_desc(mut self) -> Self {
        self.query = self.query.order_desc(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key);
        self.__synced()
    }

    pub fn order_by_currency_code_asc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_asc(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key);
        self.__synced()
    }

    pub fn order_by_currency_code_desc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_desc(crate::SalesOrder::__TEAQL_FIELD_currency_code.query_key);
        self.__synced()
    }


    pub fn select_total_minor(mut self) -> Self {
        self.query = self.query.project(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key);
        self.__synced()
    }

    pub fn project_total_minor(self) -> Self {
        self.select_total_minor()
    }

    pub fn select_total_minor_raw(self, raw_sql_segment: impl Into<String>) -> Self {
        self.select_total_minor_unsafe_raw(UnsafeRawSqlSegment::trusted(raw_sql_segment))
    }

    pub fn select_total_minor_unsafe_raw(mut self, raw_sql_segment: UnsafeRawSqlSegment) -> Self {
        self.query_options
            .raw_projections
            .push(RawProjection::new(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key, raw_sql_segment));
        self.__synced()
    }

    pub fn select_total_minor_with_function(self, function: AggregateFunction) -> Self {
        self.select_total_minor_as_with_function(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key, function)
    }

    pub fn select_total_minor_as_with_function(
        self,
        alias: impl Into<String>,
        function: AggregateFunction,
    ) -> Self {
        self.aggregate_with_function(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key, alias, function)
    }

    pub fn group_by_total_minor(self) -> Self {
        self.group_by(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key)
    }

    pub fn group_by_total_minor_as(self, alias: impl Into<String>) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias, Expr::column(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key));
        request.__synced()
    }

    pub fn group_by_total_minor_with_function(
        self,
        alias: impl Into<String>,
        function: teaql_core::ExprFunction,
    ) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias,
            Expr::function(function, vec![Expr::column(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key)]));
        request.__synced()
    }

    pub fn count_total_minor(self) -> Self {
        self.count_total_minor_as("total_minor_count")
    }

    pub fn count_total_minor_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_count_field(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key, alias)
    }
    pub fn count_distinct_total_minor(self) -> Self {
        self.count_distinct_total_minor_as("total_minor_distinct_count")
    }

    pub fn count_distinct_total_minor_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_with_function(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key, alias, AggregateFunction::CountDistinct)
    }

    pub fn sum_total_minor(self) -> Self {
        self.sum_total_minor_as("sum_total_minor")
    }

    pub fn sum_total_minor_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_sum(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key, alias)
    }

    pub fn avg_total_minor(self) -> Self {
        self.avg_total_minor_as("avg_total_minor")
    }

    pub fn avg_total_minor_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_avg(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key, alias)
    }

    pub fn min_total_minor(self) -> Self {
        self.min_total_minor_as("min_total_minor")
    }

    pub fn min_total_minor_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_min(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key, alias)
    }

    pub fn max_total_minor(self) -> Self {
        self.max_total_minor_as("max_total_minor")
    }

    pub fn max_total_minor_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_max(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key, alias)
    }

    pub fn standard_deviation_total_minor(self) -> Self {
        self.standard_deviation_total_minor_as("stdDev_total_minor")
    }

    pub fn standard_deviation_total_minor_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_stddev(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key, alias)
    }

    pub fn square_root_of_population_standard_deviation_total_minor(self) -> Self {
        self.square_root_of_population_standard_deviation_total_minor_as("stdDevPop_total_minor")
    }

    pub fn square_root_of_population_standard_deviation_total_minor_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_stddev_pop(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key, alias)
    }

    pub fn sample_variance_total_minor(self) -> Self {
        self.sample_variance_total_minor_as("varSamp_total_minor")
    }

    pub fn sample_variance_total_minor_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_var_samp(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key, alias)
    }

    pub fn sample_population_variance_total_minor(self) -> Self {
        self.sample_population_variance_total_minor_as("varPop_total_minor")
    }

    pub fn sample_population_variance_total_minor_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_var_pop(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key, alias)
    }

    pub fn unselect_total_minor(mut self) -> Self {
        self.query.projection.retain(|field| field != crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key);
        self.query_options.raw_projections.retain(|projection| projection.property_name != crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key);
        self.__synced()
    }


    pub fn with_total_minor(
        mut self,
        operator: FieldOperator,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(field_operator_expr(
            crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key,
            operator,
            values.into_iter().map(Into::into).collect(),
        ));
        self.__synced()
    }

    pub fn create_total_minor_criteria(
        operator: FieldOperator,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Expr {
        field_operator_expr(
            crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key,
            operator,
            values.into_iter().map(Into::into).collect(),
        )
    }

    pub fn with_total_minor_is(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::eq(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key, value));
        self.__synced()
    }



    pub fn with_total_minor_is_not(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::ne(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key, value));
        self.__synced()
    }

    pub fn with_total_minor_greater_than(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gt(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key, value));
        self.__synced()
    }

    pub fn with_total_minor_greater_than_or_equal_to(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gte(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key, value));
        self.__synced()
    }

    pub fn with_total_minor_less_than(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lt(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key, value));
        self.__synced()
    }

    pub fn with_total_minor_less_than_or_equal_to(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lte(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key, value));
        self.__synced()
    }

    pub fn with_total_minor_between(
        mut self,
        lower: impl Into<teaql_core::Value>,
        upper: impl Into<teaql_core::Value>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::between(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key, lower, upper));
        self.__synced()
    }

    pub fn with_total_minor_between_range<T>(mut self, range: DateRange<T>) -> Self
    where
        T: Into<teaql_core::Value>,
    {
        self.query = self.query.and_filter(Expr::between(
            crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key,
            range.start,
            range.end,
        ));
        self.__synced()
    }

    pub fn with_total_minor_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::in_list(
            crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn with_total_minor_not_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::not_in_list(
            crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn with_total_minor_before(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lt(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key, value));
        self.__synced()
    }

    pub fn with_total_minor_after(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gt(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key, value));
        self.__synced()
    }

    pub fn with_total_minor_is_unknown(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_null(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key));
        self.__synced()
    }



    pub fn with_total_minor_is_known(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_not_null(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key));
        self.__synced()
    }


    pub fn order_by_total_minor_asc(mut self) -> Self {
        self.query = self.query.order_asc(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key);
        self.__synced()
    }

    pub fn order_by_total_minor_desc(mut self) -> Self {
        self.query = self.query.order_desc(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key);
        self.__synced()
    }

    pub fn order_by_total_minor_asc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_asc(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key);
        self.__synced()
    }

    pub fn order_by_total_minor_desc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_desc(crate::SalesOrder::__TEAQL_FIELD_total_minor.query_key);
        self.__synced()
    }


    pub fn select_cost_minor(mut self) -> Self {
        self.query = self.query.project(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key);
        self.__synced()
    }

    pub fn project_cost_minor(self) -> Self {
        self.select_cost_minor()
    }

    pub fn select_cost_minor_raw(self, raw_sql_segment: impl Into<String>) -> Self {
        self.select_cost_minor_unsafe_raw(UnsafeRawSqlSegment::trusted(raw_sql_segment))
    }

    pub fn select_cost_minor_unsafe_raw(mut self, raw_sql_segment: UnsafeRawSqlSegment) -> Self {
        self.query_options
            .raw_projections
            .push(RawProjection::new(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key, raw_sql_segment));
        self.__synced()
    }

    pub fn select_cost_minor_with_function(self, function: AggregateFunction) -> Self {
        self.select_cost_minor_as_with_function(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key, function)
    }

    pub fn select_cost_minor_as_with_function(
        self,
        alias: impl Into<String>,
        function: AggregateFunction,
    ) -> Self {
        self.aggregate_with_function(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key, alias, function)
    }

    pub fn group_by_cost_minor(self) -> Self {
        self.group_by(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key)
    }

    pub fn group_by_cost_minor_as(self, alias: impl Into<String>) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias, Expr::column(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key));
        request.__synced()
    }

    pub fn group_by_cost_minor_with_function(
        self,
        alias: impl Into<String>,
        function: teaql_core::ExprFunction,
    ) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias,
            Expr::function(function, vec![Expr::column(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key)]));
        request.__synced()
    }

    pub fn count_cost_minor(self) -> Self {
        self.count_cost_minor_as("cost_minor_count")
    }

    pub fn count_cost_minor_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_count_field(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key, alias)
    }
    pub fn count_distinct_cost_minor(self) -> Self {
        self.count_distinct_cost_minor_as("cost_minor_distinct_count")
    }

    pub fn count_distinct_cost_minor_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_with_function(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key, alias, AggregateFunction::CountDistinct)
    }

    pub fn sum_cost_minor(self) -> Self {
        self.sum_cost_minor_as("sum_cost_minor")
    }

    pub fn sum_cost_minor_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_sum(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key, alias)
    }

    pub fn avg_cost_minor(self) -> Self {
        self.avg_cost_minor_as("avg_cost_minor")
    }

    pub fn avg_cost_minor_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_avg(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key, alias)
    }

    pub fn min_cost_minor(self) -> Self {
        self.min_cost_minor_as("min_cost_minor")
    }

    pub fn min_cost_minor_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_min(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key, alias)
    }

    pub fn max_cost_minor(self) -> Self {
        self.max_cost_minor_as("max_cost_minor")
    }

    pub fn max_cost_minor_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_max(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key, alias)
    }

    pub fn standard_deviation_cost_minor(self) -> Self {
        self.standard_deviation_cost_minor_as("stdDev_cost_minor")
    }

    pub fn standard_deviation_cost_minor_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_stddev(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key, alias)
    }

    pub fn square_root_of_population_standard_deviation_cost_minor(self) -> Self {
        self.square_root_of_population_standard_deviation_cost_minor_as("stdDevPop_cost_minor")
    }

    pub fn square_root_of_population_standard_deviation_cost_minor_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_stddev_pop(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key, alias)
    }

    pub fn sample_variance_cost_minor(self) -> Self {
        self.sample_variance_cost_minor_as("varSamp_cost_minor")
    }

    pub fn sample_variance_cost_minor_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_var_samp(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key, alias)
    }

    pub fn sample_population_variance_cost_minor(self) -> Self {
        self.sample_population_variance_cost_minor_as("varPop_cost_minor")
    }

    pub fn sample_population_variance_cost_minor_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_var_pop(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key, alias)
    }

    pub fn unselect_cost_minor(mut self) -> Self {
        self.query.projection.retain(|field| field != crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key);
        self.query_options.raw_projections.retain(|projection| projection.property_name != crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key);
        self.__synced()
    }


    pub fn with_cost_minor(
        mut self,
        operator: FieldOperator,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(field_operator_expr(
            crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key,
            operator,
            values.into_iter().map(Into::into).collect(),
        ));
        self.__synced()
    }

    pub fn create_cost_minor_criteria(
        operator: FieldOperator,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Expr {
        field_operator_expr(
            crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key,
            operator,
            values.into_iter().map(Into::into).collect(),
        )
    }

    pub fn with_cost_minor_is(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::eq(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key, value));
        self.__synced()
    }



    pub fn with_cost_minor_is_not(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::ne(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key, value));
        self.__synced()
    }

    pub fn with_cost_minor_greater_than(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gt(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key, value));
        self.__synced()
    }

    pub fn with_cost_minor_greater_than_or_equal_to(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gte(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key, value));
        self.__synced()
    }

    pub fn with_cost_minor_less_than(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lt(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key, value));
        self.__synced()
    }

    pub fn with_cost_minor_less_than_or_equal_to(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lte(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key, value));
        self.__synced()
    }

    pub fn with_cost_minor_between(
        mut self,
        lower: impl Into<teaql_core::Value>,
        upper: impl Into<teaql_core::Value>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::between(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key, lower, upper));
        self.__synced()
    }

    pub fn with_cost_minor_between_range<T>(mut self, range: DateRange<T>) -> Self
    where
        T: Into<teaql_core::Value>,
    {
        self.query = self.query.and_filter(Expr::between(
            crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key,
            range.start,
            range.end,
        ));
        self.__synced()
    }

    pub fn with_cost_minor_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::in_list(
            crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn with_cost_minor_not_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::not_in_list(
            crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn with_cost_minor_before(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lt(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key, value));
        self.__synced()
    }

    pub fn with_cost_minor_after(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gt(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key, value));
        self.__synced()
    }

    pub fn with_cost_minor_is_unknown(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_null(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key));
        self.__synced()
    }



    pub fn with_cost_minor_is_known(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_not_null(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key));
        self.__synced()
    }


    pub fn order_by_cost_minor_asc(mut self) -> Self {
        self.query = self.query.order_asc(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key);
        self.__synced()
    }

    pub fn order_by_cost_minor_desc(mut self) -> Self {
        self.query = self.query.order_desc(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key);
        self.__synced()
    }

    pub fn order_by_cost_minor_asc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_asc(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key);
        self.__synced()
    }

    pub fn order_by_cost_minor_desc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_desc(crate::SalesOrder::__TEAQL_FIELD_cost_minor.query_key);
        self.__synced()
    }


    pub fn select_create_time(mut self) -> Self {
        self.query = self.query.project(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key);
        self.__synced()
    }

    pub fn project_create_time(self) -> Self {
        self.select_create_time()
    }

    pub fn select_create_time_raw(self, raw_sql_segment: impl Into<String>) -> Self {
        self.select_create_time_unsafe_raw(UnsafeRawSqlSegment::trusted(raw_sql_segment))
    }

    pub fn select_create_time_unsafe_raw(mut self, raw_sql_segment: UnsafeRawSqlSegment) -> Self {
        self.query_options
            .raw_projections
            .push(RawProjection::new(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key, raw_sql_segment));
        self.__synced()
    }

    pub fn group_by_create_time(self) -> Self {
        self.group_by(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key)
    }

    pub fn group_by_create_time_as(self, alias: impl Into<String>) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias, Expr::column(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key));
        request.__synced()
    }

    pub fn group_by_create_time_with_function(
        self,
        alias: impl Into<String>,
        function: teaql_core::ExprFunction,
    ) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias,
            Expr::function(function, vec![Expr::column(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key)]));
        request.__synced()
    }

    pub fn count_create_time(self) -> Self {
        self.count_create_time_as("create_time_count")
    }

    pub fn count_create_time_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_count_field(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key, alias)
    }
    pub fn count_distinct_create_time(self) -> Self {
        self.count_distinct_create_time_as("create_time_distinct_count")
    }

    pub fn count_distinct_create_time_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_with_function(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key, alias, AggregateFunction::CountDistinct)
    }

    pub fn sum_create_time(self) -> Self {
        self.sum_create_time_as("sum_create_time")
    }

    pub fn sum_create_time_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_sum(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key, alias)
    }

    pub fn avg_create_time(self) -> Self {
        self.avg_create_time_as("avg_create_time")
    }

    pub fn avg_create_time_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_avg(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key, alias)
    }

    pub fn min_create_time(self) -> Self {
        self.min_create_time_as("min_create_time")
    }

    pub fn min_create_time_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_min(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key, alias)
    }

    pub fn max_create_time(self) -> Self {
        self.max_create_time_as("max_create_time")
    }

    pub fn max_create_time_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_max(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key, alias)
    }

    pub fn unselect_create_time(mut self) -> Self {
        self.query.projection.retain(|field| field != crate::SalesOrder::__TEAQL_FIELD_create_time.query_key);
        self.query_options.raw_projections.retain(|projection| projection.property_name != crate::SalesOrder::__TEAQL_FIELD_create_time.query_key);
        self.__synced()
    }


    pub fn with_create_time(
        mut self,
        operator: FieldOperator,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(field_operator_expr(
            crate::SalesOrder::__TEAQL_FIELD_create_time.query_key,
            operator,
            values.into_iter().map(Into::into).collect(),
        ));
        self.__synced()
    }

    pub fn create_create_time_criteria(
        operator: FieldOperator,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Expr {
        field_operator_expr(
            crate::SalesOrder::__TEAQL_FIELD_create_time.query_key,
            operator,
            values.into_iter().map(Into::into).collect(),
        )
    }

    pub fn with_create_time_is(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::eq(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key, value));
        self.__synced()
    }



    pub fn with_create_time_is_not(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::ne(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key, value));
        self.__synced()
    }

    pub fn with_create_time_greater_than(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gt(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key, value));
        self.__synced()
    }

    pub fn with_create_time_greater_than_or_equal_to(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gte(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key, value));
        self.__synced()
    }

    pub fn with_create_time_less_than(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lt(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key, value));
        self.__synced()
    }

    pub fn with_create_time_less_than_or_equal_to(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lte(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key, value));
        self.__synced()
    }

    pub fn with_create_time_between(
        mut self,
        lower: impl Into<teaql_core::Value>,
        upper: impl Into<teaql_core::Value>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::between(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key, lower, upper));
        self.__synced()
    }

    pub fn with_create_time_between_range<T>(mut self, range: DateRange<T>) -> Self
    where
        T: Into<teaql_core::Value>,
    {
        self.query = self.query.and_filter(Expr::between(
            crate::SalesOrder::__TEAQL_FIELD_create_time.query_key,
            range.start,
            range.end,
        ));
        self.__synced()
    }

    pub fn with_create_time_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::in_list(
            crate::SalesOrder::__TEAQL_FIELD_create_time.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn with_create_time_not_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::not_in_list(
            crate::SalesOrder::__TEAQL_FIELD_create_time.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn with_create_time_before(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lt(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key, value));
        self.__synced()
    }

    pub fn with_create_time_after(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gt(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key, value));
        self.__synced()
    }

    pub fn with_create_time_is_unknown(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_null(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key));
        self.__synced()
    }



    pub fn with_create_time_is_known(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_not_null(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key));
        self.__synced()
    }


    pub fn order_by_create_time_asc(mut self) -> Self {
        self.query = self.query.order_asc(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key);
        self.__synced()
    }

    pub fn order_by_create_time_desc(mut self) -> Self {
        self.query = self.query.order_desc(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key);
        self.__synced()
    }

    pub fn order_by_create_time_asc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_asc(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key);
        self.__synced()
    }

    pub fn order_by_create_time_desc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_desc(crate::SalesOrder::__TEAQL_FIELD_create_time.query_key);
        self.__synced()
    }


    pub fn select_update_time(mut self) -> Self {
        self.query = self.query.project(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key);
        self.__synced()
    }

    pub fn project_update_time(self) -> Self {
        self.select_update_time()
    }

    pub fn select_update_time_raw(self, raw_sql_segment: impl Into<String>) -> Self {
        self.select_update_time_unsafe_raw(UnsafeRawSqlSegment::trusted(raw_sql_segment))
    }

    pub fn select_update_time_unsafe_raw(mut self, raw_sql_segment: UnsafeRawSqlSegment) -> Self {
        self.query_options
            .raw_projections
            .push(RawProjection::new(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key, raw_sql_segment));
        self.__synced()
    }

    pub fn group_by_update_time(self) -> Self {
        self.group_by(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key)
    }

    pub fn group_by_update_time_as(self, alias: impl Into<String>) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias, Expr::column(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key));
        request.__synced()
    }

    pub fn group_by_update_time_with_function(
        self,
        alias: impl Into<String>,
        function: teaql_core::ExprFunction,
    ) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias,
            Expr::function(function, vec![Expr::column(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key)]));
        request.__synced()
    }

    pub fn count_update_time(self) -> Self {
        self.count_update_time_as("update_time_count")
    }

    pub fn count_update_time_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_count_field(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key, alias)
    }
    pub fn count_distinct_update_time(self) -> Self {
        self.count_distinct_update_time_as("update_time_distinct_count")
    }

    pub fn count_distinct_update_time_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_with_function(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key, alias, AggregateFunction::CountDistinct)
    }

    pub fn sum_update_time(self) -> Self {
        self.sum_update_time_as("sum_update_time")
    }

    pub fn sum_update_time_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_sum(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key, alias)
    }

    pub fn avg_update_time(self) -> Self {
        self.avg_update_time_as("avg_update_time")
    }

    pub fn avg_update_time_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_avg(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key, alias)
    }

    pub fn min_update_time(self) -> Self {
        self.min_update_time_as("min_update_time")
    }

    pub fn min_update_time_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_min(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key, alias)
    }

    pub fn max_update_time(self) -> Self {
        self.max_update_time_as("max_update_time")
    }

    pub fn max_update_time_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_max(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key, alias)
    }

    pub fn unselect_update_time(mut self) -> Self {
        self.query.projection.retain(|field| field != crate::SalesOrder::__TEAQL_FIELD_update_time.query_key);
        self.query_options.raw_projections.retain(|projection| projection.property_name != crate::SalesOrder::__TEAQL_FIELD_update_time.query_key);
        self.__synced()
    }


    pub fn with_update_time(
        mut self,
        operator: FieldOperator,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(field_operator_expr(
            crate::SalesOrder::__TEAQL_FIELD_update_time.query_key,
            operator,
            values.into_iter().map(Into::into).collect(),
        ));
        self.__synced()
    }

    pub fn create_update_time_criteria(
        operator: FieldOperator,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Expr {
        field_operator_expr(
            crate::SalesOrder::__TEAQL_FIELD_update_time.query_key,
            operator,
            values.into_iter().map(Into::into).collect(),
        )
    }

    pub fn with_update_time_is(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::eq(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key, value));
        self.__synced()
    }



    pub fn with_update_time_is_not(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::ne(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key, value));
        self.__synced()
    }

    pub fn with_update_time_greater_than(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gt(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key, value));
        self.__synced()
    }

    pub fn with_update_time_greater_than_or_equal_to(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gte(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key, value));
        self.__synced()
    }

    pub fn with_update_time_less_than(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lt(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key, value));
        self.__synced()
    }

    pub fn with_update_time_less_than_or_equal_to(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lte(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key, value));
        self.__synced()
    }

    pub fn with_update_time_between(
        mut self,
        lower: impl Into<teaql_core::Value>,
        upper: impl Into<teaql_core::Value>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::between(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key, lower, upper));
        self.__synced()
    }

    pub fn with_update_time_between_range<T>(mut self, range: DateRange<T>) -> Self
    where
        T: Into<teaql_core::Value>,
    {
        self.query = self.query.and_filter(Expr::between(
            crate::SalesOrder::__TEAQL_FIELD_update_time.query_key,
            range.start,
            range.end,
        ));
        self.__synced()
    }

    pub fn with_update_time_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::in_list(
            crate::SalesOrder::__TEAQL_FIELD_update_time.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn with_update_time_not_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::not_in_list(
            crate::SalesOrder::__TEAQL_FIELD_update_time.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn with_update_time_before(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lt(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key, value));
        self.__synced()
    }

    pub fn with_update_time_after(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gt(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key, value));
        self.__synced()
    }

    pub fn with_update_time_is_unknown(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_null(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key));
        self.__synced()
    }



    pub fn with_update_time_is_known(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_not_null(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key));
        self.__synced()
    }


    pub fn order_by_update_time_asc(mut self) -> Self {
        self.query = self.query.order_asc(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key);
        self.__synced()
    }

    pub fn order_by_update_time_desc(mut self) -> Self {
        self.query = self.query.order_desc(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key);
        self.__synced()
    }

    pub fn order_by_update_time_asc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_asc(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key);
        self.__synced()
    }

    pub fn order_by_update_time_desc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_desc(crate::SalesOrder::__TEAQL_FIELD_update_time.query_key);
        self.__synced()
    }

    pub fn group_by_version(self) -> Self {
        self.group_by(crate::SalesOrder::__TEAQL_FIELD_version.query_key)
    }

    pub fn group_by_version_as(self, alias: impl Into<String>) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias, Expr::column(crate::SalesOrder::__TEAQL_FIELD_version.query_key));
        request.__synced()
    }

    pub fn group_by_version_with_function(
        self,
        alias: impl Into<String>,
        function: teaql_core::ExprFunction,
    ) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias,
            Expr::function(function, vec![Expr::column(crate::SalesOrder::__TEAQL_FIELD_version.query_key)]));
        request.__synced()
    }

    pub fn count_version(self) -> Self {
        self.count_version_as("version_count")
    }

    pub fn count_version_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_count_field(crate::SalesOrder::__TEAQL_FIELD_version.query_key, alias)
    }
    pub fn count_distinct_version(self) -> Self {
        self.count_distinct_version_as("version_distinct_count")
    }

    pub fn count_distinct_version_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_with_function(crate::SalesOrder::__TEAQL_FIELD_version.query_key, alias, AggregateFunction::CountDistinct)
    }

    pub fn sum_version(self) -> Self {
        self.sum_version_as("sum_version")
    }

    pub fn sum_version_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_sum(crate::SalesOrder::__TEAQL_FIELD_version.query_key, alias)
    }

    pub fn avg_version(self) -> Self {
        self.avg_version_as("avg_version")
    }

    pub fn avg_version_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_avg(crate::SalesOrder::__TEAQL_FIELD_version.query_key, alias)
    }

    pub fn min_version(self) -> Self {
        self.min_version_as("min_version")
    }

    pub fn min_version_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_min(crate::SalesOrder::__TEAQL_FIELD_version.query_key, alias)
    }

    pub fn max_version(self) -> Self {
        self.max_version_as("max_version")
    }

    pub fn max_version_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_max(crate::SalesOrder::__TEAQL_FIELD_version.query_key, alias)
    }

    pub fn order_by_version_asc(mut self) -> Self {
        self.query = self.query.order_asc(crate::SalesOrder::__TEAQL_FIELD_version.query_key);
        self.__synced()
    }

    pub fn order_by_version_desc(mut self) -> Self {
        self.query = self.query.order_desc(crate::SalesOrder::__TEAQL_FIELD_version.query_key);
        self.__synced()
    }

    pub fn order_by_version_asc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_asc(crate::SalesOrder::__TEAQL_FIELD_version.query_key);
        self.__synced()
    }

    pub fn order_by_version_desc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_desc(crate::SalesOrder::__TEAQL_FIELD_version.query_key);
        self.__synced()
    }
    pub fn filter_by_retail_store(mut self, value: impl EntityReference) -> Self {
        self.query = self.query.and_filter(Expr::eq(crate::SalesOrder::__TEAQL_FIELD_retail_store.query_key, value.entity_id_value()));
        self.__synced()
    }

    pub fn with_retail_store_matching(mut self, request: impl Into<QuerySelection>) -> Self {
        let selection = request.into();
        self.query = self.query.and_filter(Expr::in_subquery(
            crate::SalesOrder::__TEAQL_FIELD_retail_store.query_key,
            <crate::RetailStore as teaql_core::TeaqlEntity>::entity_descriptor(),
            selection.clone().into_query(),
            "id",
        ));
        self.relation_filters.push(RelationFilter::new("retail_store", selection));
        self.__synced()
    }


    pub fn without_retail_store_matching(mut self, request: impl Into<QuerySelection>) -> Self {
        let selection = request.into();
        self.query = self.query.and_filter(Expr::not_in_subquery(
            crate::SalesOrder::__TEAQL_FIELD_retail_store.query_key,
            <crate::RetailStore as teaql_core::TeaqlEntity>::entity_descriptor(),
            selection.clone().into_query(),
            "id",
        ));
        self.relation_filters.push(RelationFilter::new("retail_store", selection));
        self.__synced()
    }


    pub fn have_retail_store(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_not_null(crate::SalesOrder::__TEAQL_FIELD_retail_store.query_key));
        self.__synced()
    }

    pub fn have_no_retail_store(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_null(crate::SalesOrder::__TEAQL_FIELD_retail_store.query_key));
        self.__synced()
    }

    pub fn order_by_retail_store_asc(mut self) -> Self {
        self.query = self.query.order_asc(crate::SalesOrder::__TEAQL_FIELD_retail_store.query_key);
        self.__synced()
    }

    pub fn order_by_retail_store_desc(mut self) -> Self {
        self.query = self.query.order_desc(crate::SalesOrder::__TEAQL_FIELD_retail_store.query_key);
        self.__synced()
    }


    pub fn group_by_retail_store(self) -> Self {
        self.group_by(crate::SalesOrder::__TEAQL_FIELD_retail_store.query_key)
    }

    pub fn group_by_retail_store_as(self, alias: impl Into<String>) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias, Expr::column(crate::SalesOrder::__TEAQL_FIELD_retail_store.query_key));
        request.__synced()
    }

    pub fn group_by_retail_store_with_function(
        self,
        alias: impl Into<String>,
        function: teaql_core::ExprFunction,
    ) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias,
            Expr::function(function, vec![Expr::column(crate::SalesOrder::__TEAQL_FIELD_retail_store.query_key)]));
        request.__synced()
    }

    pub fn group_by_retail_store_with(mut self, request: impl Into<QuerySelection>) -> Self {
        self.__group_by_retail_store_with_operation(request, "group_by_retail_store_with")
    }

    fn __group_by_retail_store_with_operation(mut self, request: impl Into<QuerySelection>, method: &str) -> Self {
        self.query = self.query.group_by(crate::SalesOrder::__TEAQL_FIELD_retail_store.query_key);
        self.query_options.object_group_bys.push(ObjectGroupBy::new(
            "retail_store",
            crate::SalesOrder::__TEAQL_FIELD_retail_store.query_key,
            request,
        ).with_operation(
            QueryOperation::new(QueryOperationKind::Aggregate, method)
                .with_relation("retail_store")));
        self.__synced()
    }

    pub fn group_by_retail_store_with_details(self) -> Self {
        self.__group_by_retail_store_with_operation(crate::Q::retail_stores().unlimited(), "group_by_retail_store_with_details")
    }

    pub fn group_by_retail_store_with_details_from(self, request: impl Into<QuerySelection>) -> Self {
        self.__group_by_retail_store_with_operation(request, "group_by_retail_store_with_details_from")
    }


    pub fn roll_up_to_retail_store(&mut self) -> crate::RetailStoreRequest {
        self.__bind_roll_up_to_retail_store(crate::Q::retail_stores().unlimited(),
            QueryOperation::new(QueryOperationKind::Aggregate, "roll_up_to_retail_store")
                .with_relation("retail_store"))
    }

    pub fn roll_up_to_retail_store_with<T>(&mut self, request: crate::RetailStoreRequest<T>) -> crate::RetailStoreRequest<T> {
        self.__bind_roll_up_to_retail_store(request,
            QueryOperation::new(QueryOperationKind::Aggregate, "roll_up_to_retail_store_with")
                .with_relation("retail_store"))
    }

    fn __bind_roll_up_to_retail_store<T>(&mut self, mut request: crate::RetailStoreRequest<T>, operation: QueryOperation) -> crate::RetailStoreRequest<T> {
        let target = request.__roll_up_target();
        if let Some(source) = &self.roll_up_publication {
            assert!(!crate::rollup_support::reaches(&target, source).expect("invalid roll-up configuration"),
                "cyclic roll-up configuration");
        }
        teaql_core::request::clear_rollup_navigation(&mut self.query,
            "retail_store", "id").expect("invalid roll-up configuration");
        self.roll_up_links.retain(|link| link.property != "retail_store");
        self.roll_up_links.push(RollupLink {
            property: "retail_store".into(),
            storage: crate::SalesOrder::__TEAQL_FIELD_retail_store.query_key.into(),
            descriptor: <crate::RetailStore as teaql_core::TeaqlEntity>::entity_descriptor(),
            operation,
            target,
        });
        if !self.query.group_by.iter().any(|field| field == crate::SalesOrder::__TEAQL_FIELD_retail_store.query_key) {
            self.query.group_by.push(crate::SalesOrder::__TEAQL_FIELD_retail_store.query_key.into());
        }
        self.__publish_roll_up();
        request
    }

    pub fn count_retail_store(self) -> Self {
        self.count_retail_store_as("retail_store_count")
    }

    pub fn count_retail_store_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_count_field(crate::SalesOrder::__TEAQL_FIELD_retail_store.query_key, alias)
    }
    pub fn count_distinct_retail_store(self) -> Self {
        self.count_distinct_retail_store_as("retail_store_distinct_count")
    }

    pub fn count_distinct_retail_store_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_with_function(crate::SalesOrder::__TEAQL_FIELD_retail_store.query_key, alias, AggregateFunction::CountDistinct)
    }

    pub fn unselect_retail_store(mut self) -> Self {
        self.query.projection.retain(|field| field != crate::SalesOrder::__TEAQL_FIELD_retail_store.query_key);
        self.query.relations.retain(|relation| relation.name != "retail_store");
        self.__synced()
    }


    pub fn filter_by_member_account(mut self, value: impl EntityReference) -> Self {
        self.query = self.query.and_filter(Expr::eq(crate::SalesOrder::__TEAQL_FIELD_member_account.query_key, value.entity_id_value()));
        self.__synced()
    }

    pub fn with_member_account_matching(mut self, request: impl Into<QuerySelection>) -> Self {
        let selection = request.into();
        self.query = self.query.and_filter(Expr::in_subquery(
            crate::SalesOrder::__TEAQL_FIELD_member_account.query_key,
            <crate::MemberAccount as teaql_core::TeaqlEntity>::entity_descriptor(),
            selection.clone().into_query(),
            "id",
        ));
        self.relation_filters.push(RelationFilter::new("member_account", selection));
        self.__synced()
    }


    pub fn without_member_account_matching(mut self, request: impl Into<QuerySelection>) -> Self {
        let selection = request.into();
        self.query = self.query.and_filter(Expr::not_in_subquery(
            crate::SalesOrder::__TEAQL_FIELD_member_account.query_key,
            <crate::MemberAccount as teaql_core::TeaqlEntity>::entity_descriptor(),
            selection.clone().into_query(),
            "id",
        ));
        self.relation_filters.push(RelationFilter::new("member_account", selection));
        self.__synced()
    }


    pub fn have_member_account(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_not_null(crate::SalesOrder::__TEAQL_FIELD_member_account.query_key));
        self.__synced()
    }

    pub fn have_no_member_account(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_null(crate::SalesOrder::__TEAQL_FIELD_member_account.query_key));
        self.__synced()
    }

    pub fn order_by_member_account_asc(mut self) -> Self {
        self.query = self.query.order_asc(crate::SalesOrder::__TEAQL_FIELD_member_account.query_key);
        self.__synced()
    }

    pub fn order_by_member_account_desc(mut self) -> Self {
        self.query = self.query.order_desc(crate::SalesOrder::__TEAQL_FIELD_member_account.query_key);
        self.__synced()
    }


    pub fn group_by_member_account(self) -> Self {
        self.group_by(crate::SalesOrder::__TEAQL_FIELD_member_account.query_key)
    }

    pub fn group_by_member_account_as(self, alias: impl Into<String>) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias, Expr::column(crate::SalesOrder::__TEAQL_FIELD_member_account.query_key));
        request.__synced()
    }

    pub fn group_by_member_account_with_function(
        self,
        alias: impl Into<String>,
        function: teaql_core::ExprFunction,
    ) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias,
            Expr::function(function, vec![Expr::column(crate::SalesOrder::__TEAQL_FIELD_member_account.query_key)]));
        request.__synced()
    }

    pub fn group_by_member_account_with(mut self, request: impl Into<QuerySelection>) -> Self {
        self.__group_by_member_account_with_operation(request, "group_by_member_account_with")
    }

    fn __group_by_member_account_with_operation(mut self, request: impl Into<QuerySelection>, method: &str) -> Self {
        self.query = self.query.group_by(crate::SalesOrder::__TEAQL_FIELD_member_account.query_key);
        self.query_options.object_group_bys.push(ObjectGroupBy::new(
            "member_account",
            crate::SalesOrder::__TEAQL_FIELD_member_account.query_key,
            request,
        ).with_operation(
            QueryOperation::new(QueryOperationKind::Aggregate, method)
                .with_relation("member_account")));
        self.__synced()
    }

    pub fn group_by_member_account_with_details(self) -> Self {
        self.__group_by_member_account_with_operation(crate::Q::member_accounts().unlimited(), "group_by_member_account_with_details")
    }

    pub fn group_by_member_account_with_details_from(self, request: impl Into<QuerySelection>) -> Self {
        self.__group_by_member_account_with_operation(request, "group_by_member_account_with_details_from")
    }


    pub fn roll_up_to_member_account(&mut self) -> crate::MemberAccountRequest {
        self.__bind_roll_up_to_member_account(crate::Q::member_accounts().unlimited(),
            QueryOperation::new(QueryOperationKind::Aggregate, "roll_up_to_member_account")
                .with_relation("member_account"))
    }

    pub fn roll_up_to_member_account_with<T>(&mut self, request: crate::MemberAccountRequest<T>) -> crate::MemberAccountRequest<T> {
        self.__bind_roll_up_to_member_account(request,
            QueryOperation::new(QueryOperationKind::Aggregate, "roll_up_to_member_account_with")
                .with_relation("member_account"))
    }

    fn __bind_roll_up_to_member_account<T>(&mut self, mut request: crate::MemberAccountRequest<T>, operation: QueryOperation) -> crate::MemberAccountRequest<T> {
        let target = request.__roll_up_target();
        if let Some(source) = &self.roll_up_publication {
            assert!(!crate::rollup_support::reaches(&target, source).expect("invalid roll-up configuration"),
                "cyclic roll-up configuration");
        }
        teaql_core::request::clear_rollup_navigation(&mut self.query,
            "member_account", "id").expect("invalid roll-up configuration");
        self.roll_up_links.retain(|link| link.property != "member_account");
        self.roll_up_links.push(RollupLink {
            property: "member_account".into(),
            storage: crate::SalesOrder::__TEAQL_FIELD_member_account.query_key.into(),
            descriptor: <crate::MemberAccount as teaql_core::TeaqlEntity>::entity_descriptor(),
            operation,
            target,
        });
        if !self.query.group_by.iter().any(|field| field == crate::SalesOrder::__TEAQL_FIELD_member_account.query_key) {
            self.query.group_by.push(crate::SalesOrder::__TEAQL_FIELD_member_account.query_key.into());
        }
        self.__publish_roll_up();
        request
    }

    pub fn count_member_account(self) -> Self {
        self.count_member_account_as("member_account_count")
    }

    pub fn count_member_account_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_count_field(crate::SalesOrder::__TEAQL_FIELD_member_account.query_key, alias)
    }
    pub fn count_distinct_member_account(self) -> Self {
        self.count_distinct_member_account_as("member_account_distinct_count")
    }

    pub fn count_distinct_member_account_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_with_function(crate::SalesOrder::__TEAQL_FIELD_member_account.query_key, alias, AggregateFunction::CountDistinct)
    }

    pub fn unselect_member_account(mut self) -> Self {
        self.query.projection.retain(|field| field != crate::SalesOrder::__TEAQL_FIELD_member_account.query_key);
        self.query.relations.retain(|relation| relation.name != "member_account");
        self.__synced()
    }


    /// Please use `with_sales_channel_is` instead
    pub(crate) fn filter_by_sales_channel(mut self, value: impl EntityReference) -> Self {
        self.query = self.query.and_filter(Expr::eq(crate::SalesOrder::__TEAQL_FIELD_sales_channel.query_key, value.entity_id_value()));
        self.__synced()
    }
    /// Complex relation filter for `sales_channel`.
    ///
    /// **Usage Priority:**
    ///
    /// 1. **Preferred**: If you only want to filter by specific known constants, please **prefer** the generated semantic shortcut methods, such as:
    ///    - [`Self::with_sales_channel_is_xxx`]
    ///
    ///    This gives the best code readability.
    ///
    /// 2. **Advanced**: Only use this method when you need to perform advanced searches, dynamic subqueries, or filter based on complex relation conditions.
    ///
    /// # Example
    /// ```text
    /// // Only use when building dynamic queries
    /// let dynamic_query = crate::Q::sales_channels_minimal().filter(...);
    /// let request = crate::Q::sales_orders().with_sales_channel_matching(dynamic_query);
    /// ```
    pub fn with_sales_channel_matching(mut self, request: impl Into<QuerySelection>) -> Self {
        let selection = request.into();
        self.query = self.query.and_filter(Expr::in_subquery(
            crate::SalesOrder::__TEAQL_FIELD_sales_channel.query_key,
            <crate::SalesChannel as teaql_core::TeaqlEntity>::entity_descriptor(),
            selection.clone().into_query(),
            "id",
        ));
        self.relation_filters.push(RelationFilter::new("sales_channel", selection));
        self.__synced()
    }


    /// Complex relation filter for `sales_channel`.
    ///
    /// **Usage Priority:**
    ///
    /// 1. **Preferred**: If you only want to filter by specific known constants, please **prefer** the generated semantic shortcut methods, such as:
    ///    - [`Self::with_sales_channel_is_not_xxx`]
    ///
    ///    This gives the best code readability.
    ///
    /// 2. **Advanced**: Only use this method when you need to perform advanced searches, dynamic subqueries, or filter based on complex relation conditions.
    ///
    /// # Example
    /// ```text
    /// // Only use when building dynamic queries
    /// let dynamic_query = crate::Q::sales_channels_minimal().filter(...);
    /// let request = crate::Q::sales_orders().without_sales_channel_matching(dynamic_query);
    /// ```
    pub fn without_sales_channel_matching(mut self, request: impl Into<QuerySelection>) -> Self {
        let selection = request.into();
        self.query = self.query.and_filter(Expr::not_in_subquery(
            crate::SalesOrder::__TEAQL_FIELD_sales_channel.query_key,
            <crate::SalesChannel as teaql_core::TeaqlEntity>::entity_descriptor(),
            selection.clone().into_query(),
            "id",
        ));
        self.relation_filters.push(RelationFilter::new("sales_channel", selection));
        self.__synced()
    }


    pub fn have_sales_channel(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_not_null(crate::SalesOrder::__TEAQL_FIELD_sales_channel.query_key));
        self.__synced()
    }

    pub fn have_no_sales_channel(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_null(crate::SalesOrder::__TEAQL_FIELD_sales_channel.query_key));
        self.__synced()
    }

    pub fn order_by_sales_channel_asc(mut self) -> Self {
        self.query = self.query.order_asc(crate::SalesOrder::__TEAQL_FIELD_sales_channel.query_key);
        self.__synced()
    }

    pub fn order_by_sales_channel_desc(mut self) -> Self {
        self.query = self.query.order_desc(crate::SalesOrder::__TEAQL_FIELD_sales_channel.query_key);
        self.__synced()
    }


    pub fn group_by_sales_channel(self) -> Self {
        self.group_by(crate::SalesOrder::__TEAQL_FIELD_sales_channel.query_key)
    }

    pub fn group_by_sales_channel_as(self, alias: impl Into<String>) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias, Expr::column(crate::SalesOrder::__TEAQL_FIELD_sales_channel.query_key));
        request.__synced()
    }

    pub fn group_by_sales_channel_with_function(
        self,
        alias: impl Into<String>,
        function: teaql_core::ExprFunction,
    ) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias,
            Expr::function(function, vec![Expr::column(crate::SalesOrder::__TEAQL_FIELD_sales_channel.query_key)]));
        request.__synced()
    }

    pub fn group_by_sales_channel_with(mut self, request: impl Into<QuerySelection>) -> Self {
        self.__group_by_sales_channel_with_operation(request, "group_by_sales_channel_with")
    }

    fn __group_by_sales_channel_with_operation(mut self, request: impl Into<QuerySelection>, method: &str) -> Self {
        self.query = self.query.group_by(crate::SalesOrder::__TEAQL_FIELD_sales_channel.query_key);
        self.query_options.object_group_bys.push(ObjectGroupBy::new(
            "sales_channel",
            crate::SalesOrder::__TEAQL_FIELD_sales_channel.query_key,
            request,
        ).with_operation(
            QueryOperation::new(QueryOperationKind::Aggregate, method)
                .with_relation("sales_channel")));
        self.__synced()
    }

    pub fn group_by_sales_channel_with_details(self) -> Self {
        self.__group_by_sales_channel_with_operation(crate::Q::sales_channels().unlimited(), "group_by_sales_channel_with_details")
    }

    pub fn group_by_sales_channel_with_details_from(self, request: impl Into<QuerySelection>) -> Self {
        self.__group_by_sales_channel_with_operation(request, "group_by_sales_channel_with_details_from")
    }


    pub fn roll_up_to_sales_channel(&mut self) -> crate::SalesChannelRequest {
        self.__bind_roll_up_to_sales_channel(crate::Q::sales_channels().unlimited(),
            QueryOperation::new(QueryOperationKind::Aggregate, "roll_up_to_sales_channel")
                .with_relation("sales_channel"))
    }

    pub fn roll_up_to_sales_channel_with<T>(&mut self, request: crate::SalesChannelRequest<T>) -> crate::SalesChannelRequest<T> {
        self.__bind_roll_up_to_sales_channel(request,
            QueryOperation::new(QueryOperationKind::Aggregate, "roll_up_to_sales_channel_with")
                .with_relation("sales_channel"))
    }

    fn __bind_roll_up_to_sales_channel<T>(&mut self, mut request: crate::SalesChannelRequest<T>, operation: QueryOperation) -> crate::SalesChannelRequest<T> {
        let target = request.__roll_up_target();
        if let Some(source) = &self.roll_up_publication {
            assert!(!crate::rollup_support::reaches(&target, source).expect("invalid roll-up configuration"),
                "cyclic roll-up configuration");
        }
        teaql_core::request::clear_rollup_navigation(&mut self.query,
            "sales_channel", "id").expect("invalid roll-up configuration");
        self.roll_up_links.retain(|link| link.property != "sales_channel");
        self.roll_up_links.push(RollupLink {
            property: "sales_channel".into(),
            storage: crate::SalesOrder::__TEAQL_FIELD_sales_channel.query_key.into(),
            descriptor: <crate::SalesChannel as teaql_core::TeaqlEntity>::entity_descriptor(),
            operation,
            target,
        });
        if !self.query.group_by.iter().any(|field| field == crate::SalesOrder::__TEAQL_FIELD_sales_channel.query_key) {
            self.query.group_by.push(crate::SalesOrder::__TEAQL_FIELD_sales_channel.query_key.into());
        }
        self.__publish_roll_up();
        request
    }

    pub fn count_sales_channel(self) -> Self {
        self.count_sales_channel_as("sales_channel_count")
    }

    pub fn count_sales_channel_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_count_field(crate::SalesOrder::__TEAQL_FIELD_sales_channel.query_key, alias)
    }
    pub fn count_distinct_sales_channel(self) -> Self {
        self.count_distinct_sales_channel_as("sales_channel_distinct_count")
    }

    pub fn count_distinct_sales_channel_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_with_function(crate::SalesOrder::__TEAQL_FIELD_sales_channel.query_key, alias, AggregateFunction::CountDistinct)
    }

    pub fn unselect_sales_channel(mut self) -> Self {
        self.query.projection.retain(|field| field != crate::SalesOrder::__TEAQL_FIELD_sales_channel.query_key);
        self.query.relations.retain(|relation| relation.name != "sales_channel");
        self.__synced()
    }


    /// Please use `with_order_status_is` instead
    pub(crate) fn filter_by_order_status(mut self, value: impl EntityReference) -> Self {
        self.query = self.query.and_filter(Expr::eq(crate::SalesOrder::__TEAQL_FIELD_order_status.query_key, value.entity_id_value()));
        self.__synced()
    }
    /// Complex relation filter for `order_status`.
    ///
    /// **Usage Priority:**
    ///
    /// 1. **Preferred**: If you only want to filter by specific known constants, please **prefer** the generated semantic shortcut methods, such as:
    ///    - [`Self::with_order_status_is_xxx`]
    ///
    ///    This gives the best code readability.
    ///
    /// 2. **Advanced**: Only use this method when you need to perform advanced searches, dynamic subqueries, or filter based on complex relation conditions.
    ///
    /// # Example
    /// ```text
    /// // Only use when building dynamic queries
    /// let dynamic_query = crate::Q::order_statuses_minimal().filter(...);
    /// let request = crate::Q::sales_orders().with_order_status_matching(dynamic_query);
    /// ```
    pub fn with_order_status_matching(mut self, request: impl Into<QuerySelection>) -> Self {
        let selection = request.into();
        self.query = self.query.and_filter(Expr::in_subquery(
            crate::SalesOrder::__TEAQL_FIELD_order_status.query_key,
            <crate::OrderStatus as teaql_core::TeaqlEntity>::entity_descriptor(),
            selection.clone().into_query(),
            "id",
        ));
        self.relation_filters.push(RelationFilter::new("order_status", selection));
        self.__synced()
    }


    /// Complex relation filter for `order_status`.
    ///
    /// **Usage Priority:**
    ///
    /// 1. **Preferred**: If you only want to filter by specific known constants, please **prefer** the generated semantic shortcut methods, such as:
    ///    - [`Self::with_order_status_is_not_xxx`]
    ///
    ///    This gives the best code readability.
    ///
    /// 2. **Advanced**: Only use this method when you need to perform advanced searches, dynamic subqueries, or filter based on complex relation conditions.
    ///
    /// # Example
    /// ```text
    /// // Only use when building dynamic queries
    /// let dynamic_query = crate::Q::order_statuses_minimal().filter(...);
    /// let request = crate::Q::sales_orders().without_order_status_matching(dynamic_query);
    /// ```
    pub fn without_order_status_matching(mut self, request: impl Into<QuerySelection>) -> Self {
        let selection = request.into();
        self.query = self.query.and_filter(Expr::not_in_subquery(
            crate::SalesOrder::__TEAQL_FIELD_order_status.query_key,
            <crate::OrderStatus as teaql_core::TeaqlEntity>::entity_descriptor(),
            selection.clone().into_query(),
            "id",
        ));
        self.relation_filters.push(RelationFilter::new("order_status", selection));
        self.__synced()
    }


    pub fn have_order_status(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_not_null(crate::SalesOrder::__TEAQL_FIELD_order_status.query_key));
        self.__synced()
    }

    pub fn have_no_order_status(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_null(crate::SalesOrder::__TEAQL_FIELD_order_status.query_key));
        self.__synced()
    }

    pub fn order_by_order_status_asc(mut self) -> Self {
        self.query = self.query.order_asc(crate::SalesOrder::__TEAQL_FIELD_order_status.query_key);
        self.__synced()
    }

    pub fn order_by_order_status_desc(mut self) -> Self {
        self.query = self.query.order_desc(crate::SalesOrder::__TEAQL_FIELD_order_status.query_key);
        self.__synced()
    }


    pub fn group_by_order_status(self) -> Self {
        self.group_by(crate::SalesOrder::__TEAQL_FIELD_order_status.query_key)
    }

    pub fn group_by_order_status_as(self, alias: impl Into<String>) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias, Expr::column(crate::SalesOrder::__TEAQL_FIELD_order_status.query_key));
        request.__synced()
    }

    pub fn group_by_order_status_with_function(
        self,
        alias: impl Into<String>,
        function: teaql_core::ExprFunction,
    ) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias,
            Expr::function(function, vec![Expr::column(crate::SalesOrder::__TEAQL_FIELD_order_status.query_key)]));
        request.__synced()
    }

    pub fn group_by_order_status_with(mut self, request: impl Into<QuerySelection>) -> Self {
        self.__group_by_order_status_with_operation(request, "group_by_order_status_with")
    }

    fn __group_by_order_status_with_operation(mut self, request: impl Into<QuerySelection>, method: &str) -> Self {
        self.query = self.query.group_by(crate::SalesOrder::__TEAQL_FIELD_order_status.query_key);
        self.query_options.object_group_bys.push(ObjectGroupBy::new(
            "order_status",
            crate::SalesOrder::__TEAQL_FIELD_order_status.query_key,
            request,
        ).with_operation(
            QueryOperation::new(QueryOperationKind::Aggregate, method)
                .with_relation("order_status")));
        self.__synced()
    }

    pub fn group_by_order_status_with_details(self) -> Self {
        self.__group_by_order_status_with_operation(crate::Q::order_statuses().unlimited(), "group_by_order_status_with_details")
    }

    pub fn group_by_order_status_with_details_from(self, request: impl Into<QuerySelection>) -> Self {
        self.__group_by_order_status_with_operation(request, "group_by_order_status_with_details_from")
    }


    pub fn roll_up_to_order_status(&mut self) -> crate::OrderStatusRequest {
        self.__bind_roll_up_to_order_status(crate::Q::order_statuses().unlimited(),
            QueryOperation::new(QueryOperationKind::Aggregate, "roll_up_to_order_status")
                .with_relation("order_status"))
    }

    pub fn roll_up_to_order_status_with<T>(&mut self, request: crate::OrderStatusRequest<T>) -> crate::OrderStatusRequest<T> {
        self.__bind_roll_up_to_order_status(request,
            QueryOperation::new(QueryOperationKind::Aggregate, "roll_up_to_order_status_with")
                .with_relation("order_status"))
    }

    fn __bind_roll_up_to_order_status<T>(&mut self, mut request: crate::OrderStatusRequest<T>, operation: QueryOperation) -> crate::OrderStatusRequest<T> {
        let target = request.__roll_up_target();
        if let Some(source) = &self.roll_up_publication {
            assert!(!crate::rollup_support::reaches(&target, source).expect("invalid roll-up configuration"),
                "cyclic roll-up configuration");
        }
        teaql_core::request::clear_rollup_navigation(&mut self.query,
            "order_status", "id").expect("invalid roll-up configuration");
        self.roll_up_links.retain(|link| link.property != "order_status");
        self.roll_up_links.push(RollupLink {
            property: "order_status".into(),
            storage: crate::SalesOrder::__TEAQL_FIELD_order_status.query_key.into(),
            descriptor: <crate::OrderStatus as teaql_core::TeaqlEntity>::entity_descriptor(),
            operation,
            target,
        });
        if !self.query.group_by.iter().any(|field| field == crate::SalesOrder::__TEAQL_FIELD_order_status.query_key) {
            self.query.group_by.push(crate::SalesOrder::__TEAQL_FIELD_order_status.query_key.into());
        }
        self.__publish_roll_up();
        request
    }

    pub fn count_order_status(self) -> Self {
        self.count_order_status_as("order_status_count")
    }

    pub fn count_order_status_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_count_field(crate::SalesOrder::__TEAQL_FIELD_order_status.query_key, alias)
    }
    pub fn count_distinct_order_status(self) -> Self {
        self.count_distinct_order_status_as("order_status_distinct_count")
    }

    pub fn count_distinct_order_status_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_with_function(crate::SalesOrder::__TEAQL_FIELD_order_status.query_key, alias, AggregateFunction::CountDistinct)
    }

    pub fn unselect_order_status(mut self) -> Self {
        self.query.projection.retain(|field| field != crate::SalesOrder::__TEAQL_FIELD_order_status.query_key);
        self.query.relations.retain(|relation| relation.name != "order_status");
        self.__synced()
    }
    pub fn with_sales_channel_is_online(self) -> Self {
        self.filter_by_sales_channel(1001_u64)
    }



    pub fn with_sales_channel_is_not_online(mut self) -> Self {
        self.query = self.query.and_filter(Expr::ne(crate::SalesOrder::__TEAQL_FIELD_sales_channel.query_key, 1001_u64));
        self.__synced()
    }


    pub fn with_sales_channel_is_counter(self) -> Self {
        self.filter_by_sales_channel(1002_u64)
    }



    pub fn with_sales_channel_is_not_counter(mut self) -> Self {
        self.query = self.query.and_filter(Expr::ne(crate::SalesOrder::__TEAQL_FIELD_sales_channel.query_key, 1002_u64));
        self.__synced()
    }



    pub fn with_order_status_is_draft(self) -> Self {
        self.filter_by_order_status(1001_u64)
    }



    pub fn with_order_status_is_not_draft(mut self) -> Self {
        self.query = self.query.and_filter(Expr::ne(crate::SalesOrder::__TEAQL_FIELD_order_status.query_key, 1001_u64));
        self.__synced()
    }


    pub fn with_order_status_is_confirmed(self) -> Self {
        self.filter_by_order_status(1002_u64)
    }



    pub fn with_order_status_is_not_confirmed(mut self) -> Self {
        self.query = self.query.and_filter(Expr::ne(crate::SalesOrder::__TEAQL_FIELD_order_status.query_key, 1002_u64));
        self.__synced()
    }


    pub fn with_order_status_is_paid(self) -> Self {
        self.filter_by_order_status(1003_u64)
    }



    pub fn with_order_status_is_not_paid(mut self) -> Self {
        self.query = self.query.and_filter(Expr::ne(crate::SalesOrder::__TEAQL_FIELD_order_status.query_key, 1003_u64));
        self.__synced()
    }


    pub fn with_order_status_is_cancelled(self) -> Self {
        self.filter_by_order_status(1004_u64)
    }



    pub fn with_order_status_is_not_cancelled(mut self) -> Self {
        self.query = self.query.and_filter(Expr::ne(crate::SalesOrder::__TEAQL_FIELD_order_status.query_key, 1004_u64));
        self.__synced()
    }


    pub fn select_retail_store(mut self) -> Self {
        self.query.relations.push(teaql_core::RelationLoad::new("retail_store")
            .with_operation(QueryOperation::new(QueryOperationKind::RelationSelect, "select_retail_store").with_relation("retail_store")));
        self.__synced()
    }

    pub fn select_retail_store_with(mut self, request: impl Into<QuerySelection>) -> Self {
        let selection = request.into();
        self.query.relations.push(teaql_core::RelationLoad::with_query("retail_store", selection.into_query())
            .with_operation(QueryOperation::new(QueryOperationKind::RelationSelect, "select_retail_store_with").with_relation("retail_store")));
        self.__synced()
}

    pub fn facet_by_retail_store_as(self, facet_name: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        self.facet_by_retail_store_internal(facet_name, request, true, "facet_by_retail_store_as")
    }

    pub fn facet_by_retail_store_as_with_options(
        self,
        facet_name: impl Into<String>,
        request: impl Into<QuerySelection>,
        include_all_facets: bool,
    ) -> Self {
        self.facet_by_retail_store_internal(facet_name, request, include_all_facets, "facet_by_retail_store_as_with_options")
    }

    fn facet_by_retail_store_internal(mut self, facet_name: impl Into<String>, request: impl Into<QuerySelection>, include_all_facets: bool, method: &'static str) -> Self {
        let facet_name = facet_name.into();
        let operation = QueryOperation::new(QueryOperationKind::Facet, method)
            .with_alias(&facet_name).with_relation("retail_store");
        self.query_options.facets.push(FacetRequest::new(
            facet_name,
            "retail_store",
            request,
            include_all_facets,
        ).with_operation(operation));
        self.__synced()
    }

    pub fn select_member_account(mut self) -> Self {
        self.query.relations.push(teaql_core::RelationLoad::new("member_account")
            .with_operation(QueryOperation::new(QueryOperationKind::RelationSelect, "select_member_account").with_relation("member_account")));
        self.__synced()
    }

    pub fn select_member_account_with(mut self, request: impl Into<QuerySelection>) -> Self {
        let selection = request.into();
        self.query.relations.push(teaql_core::RelationLoad::with_query("member_account", selection.into_query())
            .with_operation(QueryOperation::new(QueryOperationKind::RelationSelect, "select_member_account_with").with_relation("member_account")));
        self.__synced()
}

    pub fn facet_by_member_account_as(self, facet_name: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        self.facet_by_member_account_internal(facet_name, request, true, "facet_by_member_account_as")
    }

    pub fn facet_by_member_account_as_with_options(
        self,
        facet_name: impl Into<String>,
        request: impl Into<QuerySelection>,
        include_all_facets: bool,
    ) -> Self {
        self.facet_by_member_account_internal(facet_name, request, include_all_facets, "facet_by_member_account_as_with_options")
    }

    fn facet_by_member_account_internal(mut self, facet_name: impl Into<String>, request: impl Into<QuerySelection>, include_all_facets: bool, method: &'static str) -> Self {
        let facet_name = facet_name.into();
        let operation = QueryOperation::new(QueryOperationKind::Facet, method)
            .with_alias(&facet_name).with_relation("member_account");
        self.query_options.facets.push(FacetRequest::new(
            facet_name,
            "member_account",
            request,
            include_all_facets,
        ).with_operation(operation));
        self.__synced()
    }

    pub fn select_sales_channel(mut self) -> Self {
        self.query.relations.push(teaql_core::RelationLoad::new("sales_channel")
            .with_operation(QueryOperation::new(QueryOperationKind::RelationSelect, "select_sales_channel").with_relation("sales_channel")));
        self.__synced()
    }

    pub fn select_sales_channel_with(mut self, request: impl Into<QuerySelection>) -> Self {
        let selection = request.into();
        self.query.relations.push(teaql_core::RelationLoad::with_query("sales_channel", selection.into_query())
            .with_operation(QueryOperation::new(QueryOperationKind::RelationSelect, "select_sales_channel_with").with_relation("sales_channel")));
        self.__synced()
}

    pub fn facet_by_sales_channel_as(self, facet_name: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        self.facet_by_sales_channel_internal(facet_name, request, true, "facet_by_sales_channel_as")
    }

    pub fn facet_by_sales_channel_as_with_options(
        self,
        facet_name: impl Into<String>,
        request: impl Into<QuerySelection>,
        include_all_facets: bool,
    ) -> Self {
        self.facet_by_sales_channel_internal(facet_name, request, include_all_facets, "facet_by_sales_channel_as_with_options")
    }

    fn facet_by_sales_channel_internal(mut self, facet_name: impl Into<String>, request: impl Into<QuerySelection>, include_all_facets: bool, method: &'static str) -> Self {
        let facet_name = facet_name.into();
        let operation = QueryOperation::new(QueryOperationKind::Facet, method)
            .with_alias(&facet_name).with_relation("sales_channel");
        self.query_options.facets.push(FacetRequest::new(
            facet_name,
            "sales_channel",
            request,
            include_all_facets,
        ).with_operation(operation));
        self.__synced()
    }

    pub fn select_order_status(mut self) -> Self {
        self.query.relations.push(teaql_core::RelationLoad::new("order_status")
            .with_operation(QueryOperation::new(QueryOperationKind::RelationSelect, "select_order_status").with_relation("order_status")));
        self.__synced()
    }

    pub fn select_order_status_with(mut self, request: impl Into<QuerySelection>) -> Self {
        let selection = request.into();
        self.query.relations.push(teaql_core::RelationLoad::with_query("order_status", selection.into_query())
            .with_operation(QueryOperation::new(QueryOperationKind::RelationSelect, "select_order_status_with").with_relation("order_status")));
        self.__synced()
}

    pub fn facet_by_order_status_as(self, facet_name: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        self.facet_by_order_status_internal(facet_name, request, true, "facet_by_order_status_as")
    }

    pub fn facet_by_order_status_as_with_options(
        self,
        facet_name: impl Into<String>,
        request: impl Into<QuerySelection>,
        include_all_facets: bool,
    ) -> Self {
        self.facet_by_order_status_internal(facet_name, request, include_all_facets, "facet_by_order_status_as_with_options")
    }

    fn facet_by_order_status_internal(mut self, facet_name: impl Into<String>, request: impl Into<QuerySelection>, include_all_facets: bool, method: &'static str) -> Self {
        let facet_name = facet_name.into();
        let operation = QueryOperation::new(QueryOperationKind::Facet, method)
            .with_alias(&facet_name).with_relation("order_status");
        self.query_options.facets.push(FacetRequest::new(
            facet_name,
            "order_status",
            request,
            include_all_facets,
        ).with_operation(operation));
        self.__synced()
    }
    pub fn have_sales_lines(self) -> Self {
        self.with_sales_line_list_matching(crate::Q::sales_lines_minimal())
    }

    pub fn have_no_sales_lines(self) -> Self {
        self.without_sales_line_list_matching(crate::Q::sales_lines_minimal())
    }

    pub fn with_sales_line_list_matching(mut self, request: impl Into<QuerySelection>) -> Self {
        let selection = request.into();
        self.query = self.query.and_filter(Expr::in_subquery(
            "id",
            <crate::SalesLine as teaql_core::TeaqlEntity>::entity_descriptor(),
            selection.clone().into_query(),
            crate::SalesLine::__TEAQL_FIELD_sales_order.query_key,
        ));
        self.relation_filters.push(RelationFilter::new("sales_line_list", selection));
        self.__synced()
    }

    pub fn without_sales_line_list_matching(mut self, request: impl Into<QuerySelection>) -> Self {
        let selection = request.into();
        self.query = self.query.and_filter(Expr::not_in_subquery(
            "id",
            <crate::SalesLine as teaql_core::TeaqlEntity>::entity_descriptor(),
            selection.clone().into_query(),
            crate::SalesLine::__TEAQL_FIELD_sales_order.query_key,
        ));
        self.relation_filters.push(RelationFilter::new("sales_line_list", selection));
        self.__synced()
    }

    pub fn select_sales_line_list(mut self) -> Self {
        self.query.relations.push(teaql_core::RelationLoad::new("sales_line_list")
            .with_operation(QueryOperation::new(QueryOperationKind::RelationSelect, "select_sales_line_list").with_relation("sales_line_list")));
        self.__synced()
    }

    pub fn select_sales_line_list_with(mut self, request: impl Into<QuerySelection>) -> Self {
        let selection = request.into();
        self.query.relations.push(teaql_core::RelationLoad::with_query("sales_line_list", selection.into_query())
            .with_operation(QueryOperation::new(QueryOperationKind::RelationSelect, "select_sales_line_list_with").with_relation("sales_line_list")));
        self.__synced()
}
    pub fn count_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::RelationCount, "count_sales_lines");
        self.count_sales_lines_internal("count_sales_lines".to_owned(), crate::Q::sales_lines().unlimited(), operation)
    }

    pub fn count_sales_lines_as(self, alias: impl Into<String>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::RelationCount, "count_sales_lines_as").with_alias(&alias);
        self.count_sales_lines_internal(alias, crate::Q::sales_lines().unlimited(), operation)
    }

    pub fn count_sales_lines_with(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::RelationCount, "count_sales_lines_with").with_alias(&alias);
        self.count_sales_lines_internal(alias, request, operation)
    }

    fn count_sales_lines_internal(mut self, alias: String, request: impl Into<QuerySelection>, operation: QueryOperation) -> Self {
        let selection = request.into();
        self.query_options.relation_aggregates.push(RelationAggregate::new(
            "sales_line_list",
            alias,
            selection,
            true,
        ).with_operation(operation.with_relation("sales_line_list")));
        self.__synced()
    }

    pub fn stats_from_sales_lines(self, request: impl Into<QuerySelection>) -> Self {
        self.stats_from_sales_lines_as("refinements", request)
    }

    pub fn stats_from_sales_lines_as(mut self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let selection = request.into();
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "stats_from_sales_lines_as")
            .with_alias(&alias).with_relation("sales_line_list");
        self.query_options.relation_aggregates.push(RelationAggregate::new(
            "sales_line_list",
            alias,
            selection,
            false,
        ).with_operation(operation));
        self.__synced()
    }

    fn scalar_from_sales_lines_as(mut self, alias: impl Into<String>, request: impl Into<QuerySelection>, operation: QueryOperation) -> Self {
        let selection = request.into();
        self.query_options.relation_aggregates.push(RelationAggregate::new(
            "sales_line_list",
            alias,
            selection,
            true,
        ).with_operation(operation.with_relation("sales_line_list")));
        self.__synced()
    }

    pub fn group_by_sales_lines_with_details(self, request: impl Into<QuerySelection>) -> Self {
        self.stats_from_sales_lines(request)
    }


    pub fn sum_quantity_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sum_quantity_of_sales_lines");
        self.scalar_from_sales_lines_as("sum_quantity_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().sum("quantity", "sum_quantity_of_sales_lines"), operation)
    }

    pub fn sum_quantity_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sum_quantity_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().sum("quantity", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn min_quantity_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "min_quantity_of_sales_lines");
        self.scalar_from_sales_lines_as("min_quantity_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().min("quantity", "min_quantity_of_sales_lines"), operation)
    }

    pub fn min_quantity_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "min_quantity_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().min("quantity", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn max_quantity_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "max_quantity_of_sales_lines");
        self.scalar_from_sales_lines_as("max_quantity_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().max("quantity", "max_quantity_of_sales_lines"), operation)
    }

    pub fn max_quantity_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "max_quantity_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().max("quantity", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn avg_quantity_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "avg_quantity_of_sales_lines");
        self.scalar_from_sales_lines_as("avg_quantity_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().avg("quantity", "avg_quantity_of_sales_lines"), operation)
    }

    pub fn avg_quantity_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "avg_quantity_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().avg("quantity", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn standard_deviation_quantity_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "standard_deviation_quantity_of_sales_lines");
        self.scalar_from_sales_lines_as("standard_deviation_quantity_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().stddev("quantity", "standard_deviation_quantity_of_sales_lines"), operation)
    }

    pub fn standard_deviation_quantity_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "standard_deviation_quantity_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().stddev("quantity", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn square_root_of_population_standard_deviation_quantity_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "square_root_of_population_standard_deviation_quantity_of_sales_lines");
        self.scalar_from_sales_lines_as("square_root_of_population_standard_deviation_quantity_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().stddev_pop("quantity", "square_root_of_population_standard_deviation_quantity_of_sales_lines"), operation)
    }

    pub fn square_root_of_population_standard_deviation_quantity_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "square_root_of_population_standard_deviation_quantity_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().stddev_pop("quantity", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn sample_variance_quantity_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_variance_quantity_of_sales_lines");
        self.scalar_from_sales_lines_as("sample_variance_quantity_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().var_samp("quantity", "sample_variance_quantity_of_sales_lines"), operation)
    }

    pub fn sample_variance_quantity_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_variance_quantity_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().var_samp("quantity", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn sample_population_variance_quantity_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_population_variance_quantity_of_sales_lines");
        self.scalar_from_sales_lines_as("sample_population_variance_quantity_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().var_pop("quantity", "sample_population_variance_quantity_of_sales_lines"), operation)
    }

    pub fn sample_population_variance_quantity_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_population_variance_quantity_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().var_pop("quantity", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn sum_unit_price_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sum_unit_price_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("sum_unit_price_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().sum("unit_price_minor", "sum_unit_price_minor_of_sales_lines"), operation)
    }

    pub fn sum_unit_price_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sum_unit_price_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().sum("unit_price_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn min_unit_price_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "min_unit_price_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("min_unit_price_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().min("unit_price_minor", "min_unit_price_minor_of_sales_lines"), operation)
    }

    pub fn min_unit_price_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "min_unit_price_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().min("unit_price_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn max_unit_price_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "max_unit_price_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("max_unit_price_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().max("unit_price_minor", "max_unit_price_minor_of_sales_lines"), operation)
    }

    pub fn max_unit_price_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "max_unit_price_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().max("unit_price_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn avg_unit_price_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "avg_unit_price_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("avg_unit_price_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().avg("unit_price_minor", "avg_unit_price_minor_of_sales_lines"), operation)
    }

    pub fn avg_unit_price_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "avg_unit_price_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().avg("unit_price_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn standard_deviation_unit_price_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "standard_deviation_unit_price_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("standard_deviation_unit_price_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().stddev("unit_price_minor", "standard_deviation_unit_price_minor_of_sales_lines"), operation)
    }

    pub fn standard_deviation_unit_price_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "standard_deviation_unit_price_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().stddev("unit_price_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn square_root_of_population_standard_deviation_unit_price_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "square_root_of_population_standard_deviation_unit_price_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("square_root_of_population_standard_deviation_unit_price_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().stddev_pop("unit_price_minor", "square_root_of_population_standard_deviation_unit_price_minor_of_sales_lines"), operation)
    }

    pub fn square_root_of_population_standard_deviation_unit_price_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "square_root_of_population_standard_deviation_unit_price_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().stddev_pop("unit_price_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn sample_variance_unit_price_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_variance_unit_price_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("sample_variance_unit_price_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().var_samp("unit_price_minor", "sample_variance_unit_price_minor_of_sales_lines"), operation)
    }

    pub fn sample_variance_unit_price_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_variance_unit_price_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().var_samp("unit_price_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn sample_population_variance_unit_price_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_population_variance_unit_price_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("sample_population_variance_unit_price_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().var_pop("unit_price_minor", "sample_population_variance_unit_price_minor_of_sales_lines"), operation)
    }

    pub fn sample_population_variance_unit_price_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_population_variance_unit_price_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().var_pop("unit_price_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn sum_discount_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sum_discount_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("sum_discount_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().sum("discount_minor", "sum_discount_minor_of_sales_lines"), operation)
    }

    pub fn sum_discount_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sum_discount_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().sum("discount_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn min_discount_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "min_discount_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("min_discount_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().min("discount_minor", "min_discount_minor_of_sales_lines"), operation)
    }

    pub fn min_discount_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "min_discount_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().min("discount_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn max_discount_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "max_discount_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("max_discount_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().max("discount_minor", "max_discount_minor_of_sales_lines"), operation)
    }

    pub fn max_discount_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "max_discount_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().max("discount_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn avg_discount_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "avg_discount_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("avg_discount_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().avg("discount_minor", "avg_discount_minor_of_sales_lines"), operation)
    }

    pub fn avg_discount_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "avg_discount_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().avg("discount_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn standard_deviation_discount_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "standard_deviation_discount_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("standard_deviation_discount_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().stddev("discount_minor", "standard_deviation_discount_minor_of_sales_lines"), operation)
    }

    pub fn standard_deviation_discount_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "standard_deviation_discount_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().stddev("discount_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn square_root_of_population_standard_deviation_discount_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "square_root_of_population_standard_deviation_discount_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("square_root_of_population_standard_deviation_discount_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().stddev_pop("discount_minor", "square_root_of_population_standard_deviation_discount_minor_of_sales_lines"), operation)
    }

    pub fn square_root_of_population_standard_deviation_discount_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "square_root_of_population_standard_deviation_discount_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().stddev_pop("discount_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn sample_variance_discount_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_variance_discount_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("sample_variance_discount_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().var_samp("discount_minor", "sample_variance_discount_minor_of_sales_lines"), operation)
    }

    pub fn sample_variance_discount_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_variance_discount_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().var_samp("discount_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn sample_population_variance_discount_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_population_variance_discount_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("sample_population_variance_discount_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().var_pop("discount_minor", "sample_population_variance_discount_minor_of_sales_lines"), operation)
    }

    pub fn sample_population_variance_discount_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_population_variance_discount_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().var_pop("discount_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn sum_line_amount_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sum_line_amount_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("sum_line_amount_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().sum("line_amount_minor", "sum_line_amount_minor_of_sales_lines"), operation)
    }

    pub fn sum_line_amount_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sum_line_amount_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().sum("line_amount_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn min_line_amount_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "min_line_amount_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("min_line_amount_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().min("line_amount_minor", "min_line_amount_minor_of_sales_lines"), operation)
    }

    pub fn min_line_amount_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "min_line_amount_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().min("line_amount_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn max_line_amount_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "max_line_amount_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("max_line_amount_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().max("line_amount_minor", "max_line_amount_minor_of_sales_lines"), operation)
    }

    pub fn max_line_amount_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "max_line_amount_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().max("line_amount_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn avg_line_amount_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "avg_line_amount_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("avg_line_amount_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().avg("line_amount_minor", "avg_line_amount_minor_of_sales_lines"), operation)
    }

    pub fn avg_line_amount_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "avg_line_amount_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().avg("line_amount_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn standard_deviation_line_amount_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "standard_deviation_line_amount_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("standard_deviation_line_amount_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().stddev("line_amount_minor", "standard_deviation_line_amount_minor_of_sales_lines"), operation)
    }

    pub fn standard_deviation_line_amount_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "standard_deviation_line_amount_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().stddev("line_amount_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn square_root_of_population_standard_deviation_line_amount_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "square_root_of_population_standard_deviation_line_amount_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("square_root_of_population_standard_deviation_line_amount_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().stddev_pop("line_amount_minor", "square_root_of_population_standard_deviation_line_amount_minor_of_sales_lines"), operation)
    }

    pub fn square_root_of_population_standard_deviation_line_amount_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "square_root_of_population_standard_deviation_line_amount_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().stddev_pop("line_amount_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn sample_variance_line_amount_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_variance_line_amount_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("sample_variance_line_amount_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().var_samp("line_amount_minor", "sample_variance_line_amount_minor_of_sales_lines"), operation)
    }

    pub fn sample_variance_line_amount_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_variance_line_amount_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().var_samp("line_amount_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn sample_population_variance_line_amount_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_population_variance_line_amount_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("sample_population_variance_line_amount_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().var_pop("line_amount_minor", "sample_population_variance_line_amount_minor_of_sales_lines"), operation)
    }

    pub fn sample_population_variance_line_amount_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_population_variance_line_amount_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().var_pop("line_amount_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn sum_unit_cost_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sum_unit_cost_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("sum_unit_cost_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().sum("unit_cost_minor", "sum_unit_cost_minor_of_sales_lines"), operation)
    }

    pub fn sum_unit_cost_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sum_unit_cost_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().sum("unit_cost_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn min_unit_cost_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "min_unit_cost_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("min_unit_cost_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().min("unit_cost_minor", "min_unit_cost_minor_of_sales_lines"), operation)
    }

    pub fn min_unit_cost_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "min_unit_cost_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().min("unit_cost_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn max_unit_cost_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "max_unit_cost_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("max_unit_cost_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().max("unit_cost_minor", "max_unit_cost_minor_of_sales_lines"), operation)
    }

    pub fn max_unit_cost_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "max_unit_cost_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().max("unit_cost_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn avg_unit_cost_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "avg_unit_cost_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("avg_unit_cost_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().avg("unit_cost_minor", "avg_unit_cost_minor_of_sales_lines"), operation)
    }

    pub fn avg_unit_cost_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "avg_unit_cost_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().avg("unit_cost_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn standard_deviation_unit_cost_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "standard_deviation_unit_cost_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("standard_deviation_unit_cost_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().stddev("unit_cost_minor", "standard_deviation_unit_cost_minor_of_sales_lines"), operation)
    }

    pub fn standard_deviation_unit_cost_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "standard_deviation_unit_cost_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().stddev("unit_cost_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn square_root_of_population_standard_deviation_unit_cost_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "square_root_of_population_standard_deviation_unit_cost_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("square_root_of_population_standard_deviation_unit_cost_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().stddev_pop("unit_cost_minor", "square_root_of_population_standard_deviation_unit_cost_minor_of_sales_lines"), operation)
    }

    pub fn square_root_of_population_standard_deviation_unit_cost_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "square_root_of_population_standard_deviation_unit_cost_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().stddev_pop("unit_cost_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn sample_variance_unit_cost_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_variance_unit_cost_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("sample_variance_unit_cost_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().var_samp("unit_cost_minor", "sample_variance_unit_cost_minor_of_sales_lines"), operation)
    }

    pub fn sample_variance_unit_cost_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_variance_unit_cost_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().var_samp("unit_cost_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn sample_population_variance_unit_cost_minor_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_population_variance_unit_cost_minor_of_sales_lines");
        self.scalar_from_sales_lines_as("sample_population_variance_unit_cost_minor_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().var_pop("unit_cost_minor", "sample_population_variance_unit_cost_minor_of_sales_lines"), operation)
    }

    pub fn sample_population_variance_unit_cost_minor_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_population_variance_unit_cost_minor_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().var_pop("unit_cost_minor", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn min_create_time_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "min_create_time_of_sales_lines");
        self.scalar_from_sales_lines_as("min_create_time_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().min("create_time", "min_create_time_of_sales_lines"), operation)
    }

    pub fn min_create_time_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "min_create_time_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().min("create_time", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn max_create_time_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "max_create_time_of_sales_lines");
        self.scalar_from_sales_lines_as("max_create_time_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().max("create_time", "max_create_time_of_sales_lines"), operation)
    }

    pub fn max_create_time_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "max_create_time_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().max("create_time", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn min_update_time_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "min_update_time_of_sales_lines");
        self.scalar_from_sales_lines_as("min_update_time_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().min("update_time", "min_update_time_of_sales_lines"), operation)
    }

    pub fn min_update_time_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "min_update_time_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().min("update_time", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
    pub fn max_update_time_of_sales_lines(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "max_update_time_of_sales_lines");
        self.scalar_from_sales_lines_as("max_update_time_of_sales_lines", crate::Q::sales_lines().unlimited().into_query().max("update_time", "max_update_time_of_sales_lines"), operation)
    }

    pub fn max_update_time_of_sales_lines_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "max_update_time_of_sales_lines_as").with_alias(&alias);
        let selection = request.into().into_query().max("update_time", alias.clone());
        self.scalar_from_sales_lines_as(alias, selection, operation)
    }
}

impl<R> Default for SalesOrderRequest<R> {
    fn default() -> Self {
        Self::new()
    }
}

impl<R> From< SalesOrderRequest<R> > for SelectQuery {
    fn from(request: SalesOrderRequest<R>) -> Self {
        QuerySelection::from(request).into_query()
    }
}

impl<R> From< SalesOrderRequest<R> > for QuerySelection {
    fn from(mut request: SalesOrderRequest<R>) -> Self {
        request.__resolve_roll_ups().expect("invalid roll-up configuration");
        Self {
            query: request.query,
            relation_selections: request.relation_selections,
            relation_filters: request.relation_filters,
            child_enhancements: request.child_enhancements,
            query_options: request.query_options,
        }
    }
}


impl<'a, C> crate::request_support::AuditedSave<'a, C> for teaql_core::Audited<crate::SalesOrder> 
where C: crate::TeaqlRuntime + ?Sized + 'a
{
    type Error = teaql_runtime::RuntimeError;
    type Entity = crate::SalesOrder;
    fn save(self, context: &'a C) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Self::Entity, Self::Error>> + Send + '_>> {
        Box::pin(async move {
            context.save_audited_entity(self).await
        })
    }
}

impl<R: teaql_core::Entity> crate::PurposedQuery<SalesOrderRequest<R>> {
    pub fn comment(mut self, comment: impl Into<String>) -> Self {
        self.inner.query_options.comment = Some(comment.into());
        self.inner.__publish_roll_up();
        self
    }

    pub fn new_entity<C>(&self, context: &C) -> Result<crate::SalesOrder, RuntimeError>
    where
        C: crate::TeaqlRuntime + ?Sized,
    {
        self.require_comment();
        // Reserve identity before allocating mutation state. A failed reservation
        // must not escape as an entity or fall back to a different allocator.
        let id = context.user_context().next_id(crate::SalesOrder::ENTITY_NAME)?;
        let mut entity = crate::SalesOrder::runtime_new(context.user_context().entity_runtime_state());
        entity.update_id(id);
        teaql_core::Entity::mark_as_new(&mut entity);
        Ok(entity)
    }

    fn into_inner_with_trace(mut self) -> SalesOrderRequest<R> {
        self.require_comment();
        self.inner.query.trace_chain.push(teaql_core::TraceNode::typed(
            teaql_core::TraceKind::Purpose,
            self.inner.query.entity.clone(),
            None,
            self.purpose,
        ));
        self.inner.__publish_roll_up();
        self.inner
    }

    fn require_comment(&self) {
        assert!(
            self.inner
                .query_options
                .comment
                .as_deref()
                .is_some_and(|comment| !comment.trim().is_empty()),
            "{}", teaql_core::RequestIntentError {
                request_kind: teaql_core::RequestKind::Query,
                field: "comment",
            }
        );
    }

    pub async fn execute_for_exists<'a, C>(
        self,
        context: &'a C,
    ) -> Result<bool, teaql_runtime::RuntimeError>
    where
        C: crate::TeaqlRuntime + ?Sized,
    {
        self.into_inner_with_trace()._execute_for_exists(context).await
    }

    pub async fn execute_for_list<'a, C>(self, context: &'a C) -> Result<teaql_core::SmartList<R>, teaql_runtime::RuntimeError>
    where
        C: crate::TeaqlRuntime + ?Sized,
        R: teaql_core::Entity + Send + 'a,
    {
        self.into_inner_with_trace()._execute_for_list(context).await
    }

    pub async fn execute_for_rows<'a, C>(self, context: &'a C) -> Result<teaql_core::SmartList<teaql_core::CompactRow>, teaql_runtime::RuntimeError>
    where
        C: crate::TeaqlRuntime + ?Sized,
    {
        self.into_inner_with_trace()._execute_for_rows(context).await
    }

    /// Execute query as a lazy entity stream without materializing the result set.
    /// Set chunk size via .stream(chunk_size) or .stream_default() on the query.
    pub async fn execute_for_stream<'a, C>(self, context: &'a C) -> Result<crate::request_support::TeaqlEntityStream<'a, R, teaql_runtime::RuntimeError>, teaql_runtime::RuntimeError>
    where
        C: crate::TeaqlRuntime + ?Sized,
        R: teaql_core::Entity + Send + 'a,
    {
        self.into_inner_with_trace()._execute_for_stream(context).await
    }

    pub async fn execute_for_first<'a, C>(self, context: &'a C) -> Result<Option<R>, teaql_runtime::RuntimeError>
    where
        C: crate::TeaqlRuntime + ?Sized,
        R: teaql_core::Entity + Send + 'a,
    {
        self.into_inner_with_trace()._execute_for_first(context).await
    }

    pub async fn execute_for_one<'a, C>(self, context: &'a C) -> Result<Option<R>, teaql_runtime::RuntimeError>
    where
        C: crate::TeaqlRuntime + ?Sized,
        R: teaql_core::Entity + Send + 'a,
    {
        self.into_inner_with_trace()._execute_for_one(context).await
    }


    pub async fn execute_for_count<'a, C>(self, context: &'a C) -> Result<u64, teaql_runtime::RuntimeError>
    where
        C: crate::TeaqlRuntime + ?Sized,
    {
        self.into_inner_with_trace()._execute_for_count(context).await
    }
}
