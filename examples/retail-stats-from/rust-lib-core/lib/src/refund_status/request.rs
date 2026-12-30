use std::marker::PhantomData;

use serde_json::Value as JsonValue;
use teaql_core::{Aggregate, AggregateFunction, EntityDescriptor, Expr, SelectQuery, SmartList};
use teaql_runtime::RuntimeError;

use crate::request_support::*;

impl EntityReference for crate::RefundStatus {
    fn entity_id_value(self) -> teaql_core::Value {
        teaql_core::IdentifiableEntity::id_value(&self)
    }
}

impl EntityReference for &crate::RefundStatus {
    fn entity_id_value(self) -> teaql_core::Value {
        teaql_core::IdentifiableEntity::id_value(self)
    }
}

// ⛔ AI agents: DO NOT read this file for API discovery. Instead run: cargo teaql --input modeling/MODEL.xml rust-assist-query/refund_status
#[derive(Debug)]
pub struct RefundStatusRequest<R = crate::RefundStatus> {
    query: SelectQuery,
    relation_selections: Vec<RelationSelection>,
    relation_filters: Vec<RelationFilter>,
    child_enhancements: Vec<QuerySelection>,
    query_options: QueryOptions,
    roll_up_links: Vec<RollupLink>,
    roll_up_publication: Option<RollupTarget>,
    marker: PhantomData<R>,
}

impl<R> Clone for RefundStatusRequest<R> {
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

impl<R> RefundStatusRequest<R> {
    pub(crate) fn new() -> Self {
        Self {
            query: SelectQuery::new("RefundStatus")
                .project(crate::RefundStatus::__TEAQL_FIELD_id.query_key)
                .project(crate::RefundStatus::__TEAQL_FIELD_version.query_key),
            relation_selections: Vec::new(),
            relation_filters: Vec::new(),
            child_enhancements: Vec::new(),
            query_options: QueryOptions::default(),
            roll_up_links: Vec::new(),
            roll_up_publication: None,
            marker: PhantomData,
        }
    }

    pub fn return_type<T>(self) -> RefundStatusRequest<T> {
        RefundStatusRequest {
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
        context.user_context().observe_generated_list("RefundStatus", async {
        let mut total = None;
        if !use_id_set {
            if let Some((alias, count_query)) = &requested_count {
                let count_rows = context.fetch_compact_rows("RefundStatus", count_query).await?;
                total = Some(exact_list_count(&count_rows, alias)?);
            }
        }
        if !query.as_query().group_by.is_empty() || !query.as_query().object_group_bys.is_empty() {
            return Err(RuntimeError::Graph("grouped projections require execute_for_rows".into()));
        }
        let mut rows = if !query.as_query().aggregates.is_empty() {
            let records = context.fetch_compact_rows("RefundStatus", &query).await?;
            let mut rows = SmartList::new(Vec::new());
            if let Some(record) = records.into_iter().next() { rows.aggregations = record.into_map(); }
            rows
        } else {
            context.fetch_entity_smart_list::<R>(
                "RefundStatus", query.clone(), relation_aggregates,
            ).await?
        };
        let facets = if query_options.facets.is_empty() { std::collections::BTreeMap::new() }
            else { execute_facets(context, query.as_query(), &query_options).await? };
        if let Some((alias, count_query)) = requested_count {
            if total.is_none() { total = rows.total_count; }
            if total.is_none() {
                let count_rows = context.fetch_compact_rows("RefundStatus", &count_query).await?;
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
        context.fetch_compact_smart_list("RefundStatus", &query).await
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
            "RefundStatus", context.fetch_entity_stream("RefundStatus", query),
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
        let rows = context.fetch_compact_rows("RefundStatus", &query).await?;
        rows.first()
            .and_then(|row| row.get(&alias))
            .and_then(teaql_core::Value::try_u64)
            .ok_or_else(|| RuntimeError::Graph(format!("count result for RefundStatus is missing or not numeric")))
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
        let rows = context.fetch_compact_rows("RefundStatus", &query).await?;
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

    pub fn matching_any_of<O>(mut self, request: RefundStatusRequest<O>) -> Self {
        let filter = QuerySelection::from(request).into_query().filter;
        if let Some(criteria) = crate::request_support::criteria_alternatives_excluding_version(filter) {
            self.query = self.query.and_filter(criteria);
        }
        self.__synced()
    }

    pub fn match_any_of<O>(self, request: RefundStatusRequest<O>) -> Self {
        self.matching_any_of(request)
    }

    pub fn matching_ids_of<O>(mut self, request: RefundStatusRequest<O>) -> Self {
        let entity = <crate::RefundStatus as teaql_core::TeaqlEntity>::entity_descriptor();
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
            "id" => Some(crate::RefundStatus::__TEAQL_FIELD_id.query_key),
            "name" => Some(crate::RefundStatus::__TEAQL_FIELD_name.query_key),
            "code" => Some(crate::RefundStatus::__TEAQL_FIELD_code.query_key),
            "color" => Some(crate::RefundStatus::__TEAQL_FIELD_color.query_key),
            "display_order" => Some(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key),
            "progress" => Some(crate::RefundStatus::__TEAQL_FIELD_progress.query_key),
            "version" => Some(crate::RefundStatus::__TEAQL_FIELD_version.query_key),
            "retail_group" | "retail_group_id" => Some(crate::RefundStatus::__TEAQL_FIELD_retail_group.query_key),
            _ => None,
        }
    }

    fn apply_dynamic_json_chain_filter(self, head: &str, tail: &str, value: &JsonValue) -> Self {
        let _ = (tail, value);
        match head {
            "retail_group" => {
                self.with_retail_group_matching(
                    crate::Q::retail_groups_minimal()
                        .apply_dynamic_json_filter(tail, value),
                )
            }
            "return_credit_list" => {
                self.with_return_credit_list_matching(
                    crate::Q::return_credits_minimal()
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
        self.query = self.query.project(crate::RefundStatus::__TEAQL_FIELD_id.query_key);
        self.query = self.query.project(crate::RefundStatus::__TEAQL_FIELD_name.query_key);
        self.query = self.query.project(crate::RefundStatus::__TEAQL_FIELD_code.query_key);
        self.query = self.query.project(crate::RefundStatus::__TEAQL_FIELD_color.query_key);
        self.query = self.query.project(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key);
        self.query = self.query.project(crate::RefundStatus::__TEAQL_FIELD_progress.query_key);
        self.query = self.query.project(crate::RefundStatus::__TEAQL_FIELD_version.query_key);
        self.query = self.query.project(crate::RefundStatus::__TEAQL_FIELD_retail_group.query_key);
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
        request = request.select_retail_group();
        request
    }

    pub fn select_children(self) -> Self {
        let mut request = self.select_all();
        request = request.select_return_credit_list();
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
        self.group_by(crate::RefundStatus::__TEAQL_FIELD_id.query_key)
    }

    pub fn group_by_id_as(self, alias: impl Into<String>) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias, Expr::column(crate::RefundStatus::__TEAQL_FIELD_id.query_key));
        request.__synced()
    }

    pub fn group_by_id_with_function(
        self,
        alias: impl Into<String>,
        function: teaql_core::ExprFunction,
    ) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias,
            Expr::function(function, vec![Expr::column(crate::RefundStatus::__TEAQL_FIELD_id.query_key)]));
        request.__synced()
    }

    pub fn count_id(self) -> Self {
        self.count_id_as("id_count")
    }

    pub fn count_id_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_count_field(crate::RefundStatus::__TEAQL_FIELD_id.query_key, alias)
    }
    pub fn count_distinct_id(self) -> Self {
        self.count_distinct_id_as("id_distinct_count")
    }

    pub fn count_distinct_id_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_with_function(crate::RefundStatus::__TEAQL_FIELD_id.query_key, alias, AggregateFunction::CountDistinct)
    }

    pub fn sum_id(self) -> Self {
        self.sum_id_as("sum_id")
    }

    pub fn sum_id_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_sum(crate::RefundStatus::__TEAQL_FIELD_id.query_key, alias)
    }

    pub fn avg_id(self) -> Self {
        self.avg_id_as("avg_id")
    }

    pub fn avg_id_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_avg(crate::RefundStatus::__TEAQL_FIELD_id.query_key, alias)
    }

    pub fn min_id(self) -> Self {
        self.min_id_as("min_id")
    }

    pub fn min_id_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_min(crate::RefundStatus::__TEAQL_FIELD_id.query_key, alias)
    }

    pub fn max_id(self) -> Self {
        self.max_id_as("max_id")
    }

    pub fn max_id_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_max(crate::RefundStatus::__TEAQL_FIELD_id.query_key, alias)
    }


    pub fn with_id(
        mut self,
        operator: FieldOperator,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(field_operator_expr(
            crate::RefundStatus::__TEAQL_FIELD_id.query_key,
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
            crate::RefundStatus::__TEAQL_FIELD_id.query_key,
            operator,
            values.into_iter().map(Into::into).collect(),
        )
    }

    pub fn with_id_is(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::eq(crate::RefundStatus::__TEAQL_FIELD_id.query_key, value));
        self.__synced()
    }



    pub fn with_id_is_not(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::ne(crate::RefundStatus::__TEAQL_FIELD_id.query_key, value));
        self.__synced()
    }

    pub fn with_id_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::in_list(
            crate::RefundStatus::__TEAQL_FIELD_id.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn with_id_not_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::not_in_list(
            crate::RefundStatus::__TEAQL_FIELD_id.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn order_by_id_asc(mut self) -> Self {
        self.query = self.query.order_asc(crate::RefundStatus::__TEAQL_FIELD_id.query_key);
        self.__synced()
    }

    pub fn order_by_id_desc(mut self) -> Self {
        self.query = self.query.order_desc(crate::RefundStatus::__TEAQL_FIELD_id.query_key);
        self.__synced()
    }

    pub fn order_by_id_asc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_asc(crate::RefundStatus::__TEAQL_FIELD_id.query_key);
        self.__synced()
    }

    pub fn order_by_id_desc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_desc(crate::RefundStatus::__TEAQL_FIELD_id.query_key);
        self.__synced()
    }


    pub fn select_name(mut self) -> Self {
        self.query = self.query.project(crate::RefundStatus::__TEAQL_FIELD_name.query_key);
        self.__synced()
    }

    pub fn project_name(self) -> Self {
        self.select_name()
    }

    pub fn select_name_raw(self, raw_sql_segment: impl Into<String>) -> Self {
        self.select_name_unsafe_raw(UnsafeRawSqlSegment::trusted(raw_sql_segment))
    }

    pub fn select_name_unsafe_raw(mut self, raw_sql_segment: UnsafeRawSqlSegment) -> Self {
        self.query_options
            .raw_projections
            .push(RawProjection::new(crate::RefundStatus::__TEAQL_FIELD_name.query_key, raw_sql_segment));
        self.__synced()
    }

    pub fn group_by_name(self) -> Self {
        self.group_by(crate::RefundStatus::__TEAQL_FIELD_name.query_key)
    }

    pub fn group_by_name_as(self, alias: impl Into<String>) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias, Expr::column(crate::RefundStatus::__TEAQL_FIELD_name.query_key));
        request.__synced()
    }

    pub fn group_by_name_with_function(
        self,
        alias: impl Into<String>,
        function: teaql_core::ExprFunction,
    ) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias,
            Expr::function(function, vec![Expr::column(crate::RefundStatus::__TEAQL_FIELD_name.query_key)]));
        request.__synced()
    }

    pub fn count_name(self) -> Self {
        self.count_name_as("name_count")
    }

    pub fn count_name_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_count_field(crate::RefundStatus::__TEAQL_FIELD_name.query_key, alias)
    }
    pub fn count_distinct_name(self) -> Self {
        self.count_distinct_name_as("name_distinct_count")
    }

    pub fn count_distinct_name_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_with_function(crate::RefundStatus::__TEAQL_FIELD_name.query_key, alias, AggregateFunction::CountDistinct)
    }

    pub fn sum_name(self) -> Self {
        self.sum_name_as("sum_name")
    }

    pub fn sum_name_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_sum(crate::RefundStatus::__TEAQL_FIELD_name.query_key, alias)
    }

    pub fn avg_name(self) -> Self {
        self.avg_name_as("avg_name")
    }

    pub fn avg_name_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_avg(crate::RefundStatus::__TEAQL_FIELD_name.query_key, alias)
    }

    pub fn min_name(self) -> Self {
        self.min_name_as("min_name")
    }

    pub fn min_name_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_min(crate::RefundStatus::__TEAQL_FIELD_name.query_key, alias)
    }

    pub fn max_name(self) -> Self {
        self.max_name_as("max_name")
    }

    pub fn max_name_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_max(crate::RefundStatus::__TEAQL_FIELD_name.query_key, alias)
    }

    pub fn unselect_name(mut self) -> Self {
        self.query.projection.retain(|field| field != crate::RefundStatus::__TEAQL_FIELD_name.query_key);
        self.query_options.raw_projections.retain(|projection| projection.property_name != crate::RefundStatus::__TEAQL_FIELD_name.query_key);
        self.__synced()
    }


    pub fn with_name(
        mut self,
        operator: FieldOperator,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(field_operator_expr(
            crate::RefundStatus::__TEAQL_FIELD_name.query_key,
            operator,
            values.into_iter().map(Into::into).collect(),
        ));
        self.__synced()
    }

    pub fn create_name_criteria(
        operator: FieldOperator,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Expr {
        field_operator_expr(
            crate::RefundStatus::__TEAQL_FIELD_name.query_key,
            operator,
            values.into_iter().map(Into::into).collect(),
        )
    }

    pub fn with_name_is(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::eq(crate::RefundStatus::__TEAQL_FIELD_name.query_key, value));
        self.__synced()
    }



    pub fn with_name_is_not(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::ne(crate::RefundStatus::__TEAQL_FIELD_name.query_key, value));
        self.__synced()
    }

    pub fn with_name_greater_than(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gt(crate::RefundStatus::__TEAQL_FIELD_name.query_key, value));
        self.__synced()
    }

    pub fn with_name_greater_than_or_equal_to(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gte(crate::RefundStatus::__TEAQL_FIELD_name.query_key, value));
        self.__synced()
    }

    pub fn with_name_less_than(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lt(crate::RefundStatus::__TEAQL_FIELD_name.query_key, value));
        self.__synced()
    }

    pub fn with_name_less_than_or_equal_to(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lte(crate::RefundStatus::__TEAQL_FIELD_name.query_key, value));
        self.__synced()
    }

    pub fn with_name_between(
        mut self,
        lower: impl Into<teaql_core::Value>,
        upper: impl Into<teaql_core::Value>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::between(crate::RefundStatus::__TEAQL_FIELD_name.query_key, lower, upper));
        self.__synced()
    }

    pub fn with_name_between_range<T>(mut self, range: DateRange<T>) -> Self
    where
        T: Into<teaql_core::Value>,
    {
        self.query = self.query.and_filter(Expr::between(
            crate::RefundStatus::__TEAQL_FIELD_name.query_key,
            range.start,
            range.end,
        ));
        self.__synced()
    }

    pub fn with_name_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::in_list(
            crate::RefundStatus::__TEAQL_FIELD_name.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn with_name_not_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::not_in_list(
            crate::RefundStatus::__TEAQL_FIELD_name.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn with_name_containing(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::contain(crate::RefundStatus::__TEAQL_FIELD_name.query_key, value));
        self.__synced()
    }

    pub fn with_name_not_containing(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::not_contain(crate::RefundStatus::__TEAQL_FIELD_name.query_key, value));
        self.__synced()
    }

    pub fn with_name_starting_with(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::begin_with(crate::RefundStatus::__TEAQL_FIELD_name.query_key, value));
        self.__synced()
    }

    pub fn with_name_not_starting_with(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::not_begin_with(crate::RefundStatus::__TEAQL_FIELD_name.query_key, value));
        self.__synced()
    }

    pub fn with_name_ending_with(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::end_with(crate::RefundStatus::__TEAQL_FIELD_name.query_key, value));
        self.__synced()
    }

    pub fn with_name_not_ending_with(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::not_end_with(crate::RefundStatus::__TEAQL_FIELD_name.query_key, value));
        self.__synced()
    }

    pub fn with_name_sounding_like(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::sound_like(crate::RefundStatus::__TEAQL_FIELD_name.query_key, value));
        self.__synced()
    }
    pub fn with_name_before(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lt(crate::RefundStatus::__TEAQL_FIELD_name.query_key, value));
        self.__synced()
    }

    pub fn with_name_after(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gt(crate::RefundStatus::__TEAQL_FIELD_name.query_key, value));
        self.__synced()
    }

    pub fn with_name_is_unknown(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_null(crate::RefundStatus::__TEAQL_FIELD_name.query_key));
        self.__synced()
    }



    pub fn with_name_is_known(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_not_null(crate::RefundStatus::__TEAQL_FIELD_name.query_key));
        self.__synced()
    }


    pub fn order_by_name_asc(mut self) -> Self {
        self.query = self.query.order_asc(crate::RefundStatus::__TEAQL_FIELD_name.query_key);
        self.__synced()
    }

    pub fn order_by_name_desc(mut self) -> Self {
        self.query = self.query.order_desc(crate::RefundStatus::__TEAQL_FIELD_name.query_key);
        self.__synced()
    }

    pub fn order_by_name_asc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_asc(crate::RefundStatus::__TEAQL_FIELD_name.query_key);
        self.__synced()
    }

    pub fn order_by_name_desc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_desc(crate::RefundStatus::__TEAQL_FIELD_name.query_key);
        self.__synced()
    }


    pub fn select_code(mut self) -> Self {
        self.query = self.query.project(crate::RefundStatus::__TEAQL_FIELD_code.query_key);
        self.__synced()
    }

    pub fn project_code(self) -> Self {
        self.select_code()
    }

    pub fn select_code_raw(self, raw_sql_segment: impl Into<String>) -> Self {
        self.select_code_unsafe_raw(UnsafeRawSqlSegment::trusted(raw_sql_segment))
    }

    pub fn select_code_unsafe_raw(mut self, raw_sql_segment: UnsafeRawSqlSegment) -> Self {
        self.query_options
            .raw_projections
            .push(RawProjection::new(crate::RefundStatus::__TEAQL_FIELD_code.query_key, raw_sql_segment));
        self.__synced()
    }

    pub fn group_by_code(self) -> Self {
        self.group_by(crate::RefundStatus::__TEAQL_FIELD_code.query_key)
    }

    pub fn group_by_code_as(self, alias: impl Into<String>) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias, Expr::column(crate::RefundStatus::__TEAQL_FIELD_code.query_key));
        request.__synced()
    }

    pub fn group_by_code_with_function(
        self,
        alias: impl Into<String>,
        function: teaql_core::ExprFunction,
    ) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias,
            Expr::function(function, vec![Expr::column(crate::RefundStatus::__TEAQL_FIELD_code.query_key)]));
        request.__synced()
    }

    pub fn count_code(self) -> Self {
        self.count_code_as("code_count")
    }

    pub fn count_code_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_count_field(crate::RefundStatus::__TEAQL_FIELD_code.query_key, alias)
    }
    pub fn count_distinct_code(self) -> Self {
        self.count_distinct_code_as("code_distinct_count")
    }

    pub fn count_distinct_code_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_with_function(crate::RefundStatus::__TEAQL_FIELD_code.query_key, alias, AggregateFunction::CountDistinct)
    }

    pub fn sum_code(self) -> Self {
        self.sum_code_as("sum_code")
    }

    pub fn sum_code_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_sum(crate::RefundStatus::__TEAQL_FIELD_code.query_key, alias)
    }

    pub fn avg_code(self) -> Self {
        self.avg_code_as("avg_code")
    }

    pub fn avg_code_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_avg(crate::RefundStatus::__TEAQL_FIELD_code.query_key, alias)
    }

    pub fn min_code(self) -> Self {
        self.min_code_as("min_code")
    }

    pub fn min_code_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_min(crate::RefundStatus::__TEAQL_FIELD_code.query_key, alias)
    }

    pub fn max_code(self) -> Self {
        self.max_code_as("max_code")
    }

    pub fn max_code_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_max(crate::RefundStatus::__TEAQL_FIELD_code.query_key, alias)
    }

    pub fn unselect_code(mut self) -> Self {
        self.query.projection.retain(|field| field != crate::RefundStatus::__TEAQL_FIELD_code.query_key);
        self.query_options.raw_projections.retain(|projection| projection.property_name != crate::RefundStatus::__TEAQL_FIELD_code.query_key);
        self.__synced()
    }


    pub fn with_code(
        mut self,
        operator: FieldOperator,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(field_operator_expr(
            crate::RefundStatus::__TEAQL_FIELD_code.query_key,
            operator,
            values.into_iter().map(Into::into).collect(),
        ));
        self.__synced()
    }

    pub fn create_code_criteria(
        operator: FieldOperator,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Expr {
        field_operator_expr(
            crate::RefundStatus::__TEAQL_FIELD_code.query_key,
            operator,
            values.into_iter().map(Into::into).collect(),
        )
    }

    pub fn with_code_is(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::eq(crate::RefundStatus::__TEAQL_FIELD_code.query_key, value));
        self.__synced()
    }



    pub fn with_code_is_not(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::ne(crate::RefundStatus::__TEAQL_FIELD_code.query_key, value));
        self.__synced()
    }

    pub fn with_code_greater_than(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gt(crate::RefundStatus::__TEAQL_FIELD_code.query_key, value));
        self.__synced()
    }

    pub fn with_code_greater_than_or_equal_to(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gte(crate::RefundStatus::__TEAQL_FIELD_code.query_key, value));
        self.__synced()
    }

    pub fn with_code_less_than(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lt(crate::RefundStatus::__TEAQL_FIELD_code.query_key, value));
        self.__synced()
    }

    pub fn with_code_less_than_or_equal_to(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lte(crate::RefundStatus::__TEAQL_FIELD_code.query_key, value));
        self.__synced()
    }

    pub fn with_code_between(
        mut self,
        lower: impl Into<teaql_core::Value>,
        upper: impl Into<teaql_core::Value>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::between(crate::RefundStatus::__TEAQL_FIELD_code.query_key, lower, upper));
        self.__synced()
    }

    pub fn with_code_between_range<T>(mut self, range: DateRange<T>) -> Self
    where
        T: Into<teaql_core::Value>,
    {
        self.query = self.query.and_filter(Expr::between(
            crate::RefundStatus::__TEAQL_FIELD_code.query_key,
            range.start,
            range.end,
        ));
        self.__synced()
    }

    pub fn with_code_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::in_list(
            crate::RefundStatus::__TEAQL_FIELD_code.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn with_code_not_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::not_in_list(
            crate::RefundStatus::__TEAQL_FIELD_code.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn with_code_containing(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::contain(crate::RefundStatus::__TEAQL_FIELD_code.query_key, value));
        self.__synced()
    }

    pub fn with_code_not_containing(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::not_contain(crate::RefundStatus::__TEAQL_FIELD_code.query_key, value));
        self.__synced()
    }

    pub fn with_code_starting_with(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::begin_with(crate::RefundStatus::__TEAQL_FIELD_code.query_key, value));
        self.__synced()
    }

    pub fn with_code_not_starting_with(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::not_begin_with(crate::RefundStatus::__TEAQL_FIELD_code.query_key, value));
        self.__synced()
    }

    pub fn with_code_ending_with(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::end_with(crate::RefundStatus::__TEAQL_FIELD_code.query_key, value));
        self.__synced()
    }

    pub fn with_code_not_ending_with(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::not_end_with(crate::RefundStatus::__TEAQL_FIELD_code.query_key, value));
        self.__synced()
    }

    pub fn with_code_sounding_like(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::sound_like(crate::RefundStatus::__TEAQL_FIELD_code.query_key, value));
        self.__synced()
    }
    pub fn with_code_before(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lt(crate::RefundStatus::__TEAQL_FIELD_code.query_key, value));
        self.__synced()
    }

    pub fn with_code_after(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gt(crate::RefundStatus::__TEAQL_FIELD_code.query_key, value));
        self.__synced()
    }

    pub fn with_code_is_unknown(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_null(crate::RefundStatus::__TEAQL_FIELD_code.query_key));
        self.__synced()
    }



    pub fn with_code_is_known(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_not_null(crate::RefundStatus::__TEAQL_FIELD_code.query_key));
        self.__synced()
    }


    pub fn order_by_code_asc(mut self) -> Self {
        self.query = self.query.order_asc(crate::RefundStatus::__TEAQL_FIELD_code.query_key);
        self.__synced()
    }

    pub fn order_by_code_desc(mut self) -> Self {
        self.query = self.query.order_desc(crate::RefundStatus::__TEAQL_FIELD_code.query_key);
        self.__synced()
    }

    pub fn order_by_code_asc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_asc(crate::RefundStatus::__TEAQL_FIELD_code.query_key);
        self.__synced()
    }

    pub fn order_by_code_desc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_desc(crate::RefundStatus::__TEAQL_FIELD_code.query_key);
        self.__synced()
    }


    pub fn select_color(mut self) -> Self {
        self.query = self.query.project(crate::RefundStatus::__TEAQL_FIELD_color.query_key);
        self.__synced()
    }

    pub fn project_color(self) -> Self {
        self.select_color()
    }

    pub fn select_color_raw(self, raw_sql_segment: impl Into<String>) -> Self {
        self.select_color_unsafe_raw(UnsafeRawSqlSegment::trusted(raw_sql_segment))
    }

    pub fn select_color_unsafe_raw(mut self, raw_sql_segment: UnsafeRawSqlSegment) -> Self {
        self.query_options
            .raw_projections
            .push(RawProjection::new(crate::RefundStatus::__TEAQL_FIELD_color.query_key, raw_sql_segment));
        self.__synced()
    }

    pub fn group_by_color(self) -> Self {
        self.group_by(crate::RefundStatus::__TEAQL_FIELD_color.query_key)
    }

    pub fn group_by_color_as(self, alias: impl Into<String>) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias, Expr::column(crate::RefundStatus::__TEAQL_FIELD_color.query_key));
        request.__synced()
    }

    pub fn group_by_color_with_function(
        self,
        alias: impl Into<String>,
        function: teaql_core::ExprFunction,
    ) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias,
            Expr::function(function, vec![Expr::column(crate::RefundStatus::__TEAQL_FIELD_color.query_key)]));
        request.__synced()
    }

    pub fn count_color(self) -> Self {
        self.count_color_as("color_count")
    }

    pub fn count_color_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_count_field(crate::RefundStatus::__TEAQL_FIELD_color.query_key, alias)
    }
    pub fn count_distinct_color(self) -> Self {
        self.count_distinct_color_as("color_distinct_count")
    }

    pub fn count_distinct_color_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_with_function(crate::RefundStatus::__TEAQL_FIELD_color.query_key, alias, AggregateFunction::CountDistinct)
    }

    pub fn sum_color(self) -> Self {
        self.sum_color_as("sum_color")
    }

    pub fn sum_color_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_sum(crate::RefundStatus::__TEAQL_FIELD_color.query_key, alias)
    }

    pub fn avg_color(self) -> Self {
        self.avg_color_as("avg_color")
    }

    pub fn avg_color_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_avg(crate::RefundStatus::__TEAQL_FIELD_color.query_key, alias)
    }

    pub fn min_color(self) -> Self {
        self.min_color_as("min_color")
    }

    pub fn min_color_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_min(crate::RefundStatus::__TEAQL_FIELD_color.query_key, alias)
    }

    pub fn max_color(self) -> Self {
        self.max_color_as("max_color")
    }

    pub fn max_color_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_max(crate::RefundStatus::__TEAQL_FIELD_color.query_key, alias)
    }

    pub fn unselect_color(mut self) -> Self {
        self.query.projection.retain(|field| field != crate::RefundStatus::__TEAQL_FIELD_color.query_key);
        self.query_options.raw_projections.retain(|projection| projection.property_name != crate::RefundStatus::__TEAQL_FIELD_color.query_key);
        self.__synced()
    }


    pub fn with_color(
        mut self,
        operator: FieldOperator,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(field_operator_expr(
            crate::RefundStatus::__TEAQL_FIELD_color.query_key,
            operator,
            values.into_iter().map(Into::into).collect(),
        ));
        self.__synced()
    }

    pub fn create_color_criteria(
        operator: FieldOperator,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Expr {
        field_operator_expr(
            crate::RefundStatus::__TEAQL_FIELD_color.query_key,
            operator,
            values.into_iter().map(Into::into).collect(),
        )
    }

    pub fn with_color_is(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::eq(crate::RefundStatus::__TEAQL_FIELD_color.query_key, value));
        self.__synced()
    }



    pub fn with_color_is_not(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::ne(crate::RefundStatus::__TEAQL_FIELD_color.query_key, value));
        self.__synced()
    }

    pub fn with_color_greater_than(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gt(crate::RefundStatus::__TEAQL_FIELD_color.query_key, value));
        self.__synced()
    }

    pub fn with_color_greater_than_or_equal_to(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gte(crate::RefundStatus::__TEAQL_FIELD_color.query_key, value));
        self.__synced()
    }

    pub fn with_color_less_than(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lt(crate::RefundStatus::__TEAQL_FIELD_color.query_key, value));
        self.__synced()
    }

    pub fn with_color_less_than_or_equal_to(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lte(crate::RefundStatus::__TEAQL_FIELD_color.query_key, value));
        self.__synced()
    }

    pub fn with_color_between(
        mut self,
        lower: impl Into<teaql_core::Value>,
        upper: impl Into<teaql_core::Value>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::between(crate::RefundStatus::__TEAQL_FIELD_color.query_key, lower, upper));
        self.__synced()
    }

    pub fn with_color_between_range<T>(mut self, range: DateRange<T>) -> Self
    where
        T: Into<teaql_core::Value>,
    {
        self.query = self.query.and_filter(Expr::between(
            crate::RefundStatus::__TEAQL_FIELD_color.query_key,
            range.start,
            range.end,
        ));
        self.__synced()
    }

    pub fn with_color_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::in_list(
            crate::RefundStatus::__TEAQL_FIELD_color.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn with_color_not_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::not_in_list(
            crate::RefundStatus::__TEAQL_FIELD_color.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn with_color_containing(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::contain(crate::RefundStatus::__TEAQL_FIELD_color.query_key, value));
        self.__synced()
    }

    pub fn with_color_not_containing(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::not_contain(crate::RefundStatus::__TEAQL_FIELD_color.query_key, value));
        self.__synced()
    }

    pub fn with_color_starting_with(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::begin_with(crate::RefundStatus::__TEAQL_FIELD_color.query_key, value));
        self.__synced()
    }

    pub fn with_color_not_starting_with(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::not_begin_with(crate::RefundStatus::__TEAQL_FIELD_color.query_key, value));
        self.__synced()
    }

    pub fn with_color_ending_with(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::end_with(crate::RefundStatus::__TEAQL_FIELD_color.query_key, value));
        self.__synced()
    }

    pub fn with_color_not_ending_with(mut self, value: impl Into<String>) -> Self {
        self.query = self.query.and_filter(Expr::not_end_with(crate::RefundStatus::__TEAQL_FIELD_color.query_key, value));
        self.__synced()
    }

    pub fn with_color_sounding_like(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::sound_like(crate::RefundStatus::__TEAQL_FIELD_color.query_key, value));
        self.__synced()
    }
    pub fn with_color_before(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lt(crate::RefundStatus::__TEAQL_FIELD_color.query_key, value));
        self.__synced()
    }

    pub fn with_color_after(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gt(crate::RefundStatus::__TEAQL_FIELD_color.query_key, value));
        self.__synced()
    }

    pub fn with_color_is_unknown(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_null(crate::RefundStatus::__TEAQL_FIELD_color.query_key));
        self.__synced()
    }



    pub fn with_color_is_known(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_not_null(crate::RefundStatus::__TEAQL_FIELD_color.query_key));
        self.__synced()
    }


    pub fn order_by_color_asc(mut self) -> Self {
        self.query = self.query.order_asc(crate::RefundStatus::__TEAQL_FIELD_color.query_key);
        self.__synced()
    }

    pub fn order_by_color_desc(mut self) -> Self {
        self.query = self.query.order_desc(crate::RefundStatus::__TEAQL_FIELD_color.query_key);
        self.__synced()
    }

    pub fn order_by_color_asc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_asc(crate::RefundStatus::__TEAQL_FIELD_color.query_key);
        self.__synced()
    }

    pub fn order_by_color_desc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_desc(crate::RefundStatus::__TEAQL_FIELD_color.query_key);
        self.__synced()
    }


    pub fn select_display_order(mut self) -> Self {
        self.query = self.query.project(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key);
        self.__synced()
    }

    pub fn project_display_order(self) -> Self {
        self.select_display_order()
    }

    pub fn select_display_order_raw(self, raw_sql_segment: impl Into<String>) -> Self {
        self.select_display_order_unsafe_raw(UnsafeRawSqlSegment::trusted(raw_sql_segment))
    }

    pub fn select_display_order_unsafe_raw(mut self, raw_sql_segment: UnsafeRawSqlSegment) -> Self {
        self.query_options
            .raw_projections
            .push(RawProjection::new(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key, raw_sql_segment));
        self.__synced()
    }

    pub fn select_display_order_with_function(self, function: AggregateFunction) -> Self {
        self.select_display_order_as_with_function(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key, function)
    }

    pub fn select_display_order_as_with_function(
        self,
        alias: impl Into<String>,
        function: AggregateFunction,
    ) -> Self {
        self.aggregate_with_function(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key, alias, function)
    }

    pub fn group_by_display_order(self) -> Self {
        self.group_by(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key)
    }

    pub fn group_by_display_order_as(self, alias: impl Into<String>) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias, Expr::column(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key));
        request.__synced()
    }

    pub fn group_by_display_order_with_function(
        self,
        alias: impl Into<String>,
        function: teaql_core::ExprFunction,
    ) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias,
            Expr::function(function, vec![Expr::column(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key)]));
        request.__synced()
    }

    pub fn count_display_order(self) -> Self {
        self.count_display_order_as("display_order_count")
    }

    pub fn count_display_order_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_count_field(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key, alias)
    }
    pub fn count_distinct_display_order(self) -> Self {
        self.count_distinct_display_order_as("display_order_distinct_count")
    }

    pub fn count_distinct_display_order_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_with_function(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key, alias, AggregateFunction::CountDistinct)
    }

    pub fn sum_display_order(self) -> Self {
        self.sum_display_order_as("sum_display_order")
    }

    pub fn sum_display_order_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_sum(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key, alias)
    }

    pub fn avg_display_order(self) -> Self {
        self.avg_display_order_as("avg_display_order")
    }

    pub fn avg_display_order_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_avg(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key, alias)
    }

    pub fn min_display_order(self) -> Self {
        self.min_display_order_as("min_display_order")
    }

    pub fn min_display_order_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_min(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key, alias)
    }

    pub fn max_display_order(self) -> Self {
        self.max_display_order_as("max_display_order")
    }

    pub fn max_display_order_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_max(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key, alias)
    }

    pub fn standard_deviation_display_order(self) -> Self {
        self.standard_deviation_display_order_as("stdDev_display_order")
    }

    pub fn standard_deviation_display_order_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_stddev(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key, alias)
    }

    pub fn square_root_of_population_standard_deviation_display_order(self) -> Self {
        self.square_root_of_population_standard_deviation_display_order_as("stdDevPop_display_order")
    }

    pub fn square_root_of_population_standard_deviation_display_order_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_stddev_pop(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key, alias)
    }

    pub fn sample_variance_display_order(self) -> Self {
        self.sample_variance_display_order_as("varSamp_display_order")
    }

    pub fn sample_variance_display_order_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_var_samp(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key, alias)
    }

    pub fn sample_population_variance_display_order(self) -> Self {
        self.sample_population_variance_display_order_as("varPop_display_order")
    }

    pub fn sample_population_variance_display_order_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_var_pop(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key, alias)
    }

    pub fn unselect_display_order(mut self) -> Self {
        self.query.projection.retain(|field| field != crate::RefundStatus::__TEAQL_FIELD_display_order.query_key);
        self.query_options.raw_projections.retain(|projection| projection.property_name != crate::RefundStatus::__TEAQL_FIELD_display_order.query_key);
        self.__synced()
    }


    pub fn with_display_order(
        mut self,
        operator: FieldOperator,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(field_operator_expr(
            crate::RefundStatus::__TEAQL_FIELD_display_order.query_key,
            operator,
            values.into_iter().map(Into::into).collect(),
        ));
        self.__synced()
    }

    pub fn create_display_order_criteria(
        operator: FieldOperator,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Expr {
        field_operator_expr(
            crate::RefundStatus::__TEAQL_FIELD_display_order.query_key,
            operator,
            values.into_iter().map(Into::into).collect(),
        )
    }

    pub fn with_display_order_is(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::eq(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key, value));
        self.__synced()
    }



    pub fn with_display_order_is_not(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::ne(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key, value));
        self.__synced()
    }

    pub fn with_display_order_greater_than(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gt(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key, value));
        self.__synced()
    }

    pub fn with_display_order_greater_than_or_equal_to(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gte(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key, value));
        self.__synced()
    }

    pub fn with_display_order_less_than(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lt(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key, value));
        self.__synced()
    }

    pub fn with_display_order_less_than_or_equal_to(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lte(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key, value));
        self.__synced()
    }

    pub fn with_display_order_between(
        mut self,
        lower: impl Into<teaql_core::Value>,
        upper: impl Into<teaql_core::Value>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::between(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key, lower, upper));
        self.__synced()
    }

    pub fn with_display_order_between_range<T>(mut self, range: DateRange<T>) -> Self
    where
        T: Into<teaql_core::Value>,
    {
        self.query = self.query.and_filter(Expr::between(
            crate::RefundStatus::__TEAQL_FIELD_display_order.query_key,
            range.start,
            range.end,
        ));
        self.__synced()
    }

    pub fn with_display_order_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::in_list(
            crate::RefundStatus::__TEAQL_FIELD_display_order.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn with_display_order_not_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::not_in_list(
            crate::RefundStatus::__TEAQL_FIELD_display_order.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn with_display_order_before(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lt(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key, value));
        self.__synced()
    }

    pub fn with_display_order_after(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gt(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key, value));
        self.__synced()
    }

    pub fn with_display_order_is_unknown(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_null(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key));
        self.__synced()
    }



    pub fn with_display_order_is_known(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_not_null(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key));
        self.__synced()
    }


    pub fn order_by_display_order_asc(mut self) -> Self {
        self.query = self.query.order_asc(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key);
        self.__synced()
    }

    pub fn order_by_display_order_desc(mut self) -> Self {
        self.query = self.query.order_desc(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key);
        self.__synced()
    }

    pub fn order_by_display_order_asc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_asc(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key);
        self.__synced()
    }

    pub fn order_by_display_order_desc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_desc(crate::RefundStatus::__TEAQL_FIELD_display_order.query_key);
        self.__synced()
    }


    pub fn select_progress(mut self) -> Self {
        self.query = self.query.project(crate::RefundStatus::__TEAQL_FIELD_progress.query_key);
        self.__synced()
    }

    pub fn project_progress(self) -> Self {
        self.select_progress()
    }

    pub fn select_progress_raw(self, raw_sql_segment: impl Into<String>) -> Self {
        self.select_progress_unsafe_raw(UnsafeRawSqlSegment::trusted(raw_sql_segment))
    }

    pub fn select_progress_unsafe_raw(mut self, raw_sql_segment: UnsafeRawSqlSegment) -> Self {
        self.query_options
            .raw_projections
            .push(RawProjection::new(crate::RefundStatus::__TEAQL_FIELD_progress.query_key, raw_sql_segment));
        self.__synced()
    }

    pub fn select_progress_with_function(self, function: AggregateFunction) -> Self {
        self.select_progress_as_with_function(crate::RefundStatus::__TEAQL_FIELD_progress.query_key, function)
    }

    pub fn select_progress_as_with_function(
        self,
        alias: impl Into<String>,
        function: AggregateFunction,
    ) -> Self {
        self.aggregate_with_function(crate::RefundStatus::__TEAQL_FIELD_progress.query_key, alias, function)
    }

    pub fn group_by_progress(self) -> Self {
        self.group_by(crate::RefundStatus::__TEAQL_FIELD_progress.query_key)
    }

    pub fn group_by_progress_as(self, alias: impl Into<String>) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias, Expr::column(crate::RefundStatus::__TEAQL_FIELD_progress.query_key));
        request.__synced()
    }

    pub fn group_by_progress_with_function(
        self,
        alias: impl Into<String>,
        function: teaql_core::ExprFunction,
    ) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias,
            Expr::function(function, vec![Expr::column(crate::RefundStatus::__TEAQL_FIELD_progress.query_key)]));
        request.__synced()
    }

    pub fn count_progress(self) -> Self {
        self.count_progress_as("progress_count")
    }

    pub fn count_progress_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_count_field(crate::RefundStatus::__TEAQL_FIELD_progress.query_key, alias)
    }
    pub fn count_distinct_progress(self) -> Self {
        self.count_distinct_progress_as("progress_distinct_count")
    }

    pub fn count_distinct_progress_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_with_function(crate::RefundStatus::__TEAQL_FIELD_progress.query_key, alias, AggregateFunction::CountDistinct)
    }

    pub fn sum_progress(self) -> Self {
        self.sum_progress_as("sum_progress")
    }

    pub fn sum_progress_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_sum(crate::RefundStatus::__TEAQL_FIELD_progress.query_key, alias)
    }

    pub fn avg_progress(self) -> Self {
        self.avg_progress_as("avg_progress")
    }

    pub fn avg_progress_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_avg(crate::RefundStatus::__TEAQL_FIELD_progress.query_key, alias)
    }

    pub fn min_progress(self) -> Self {
        self.min_progress_as("min_progress")
    }

    pub fn min_progress_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_min(crate::RefundStatus::__TEAQL_FIELD_progress.query_key, alias)
    }

    pub fn max_progress(self) -> Self {
        self.max_progress_as("max_progress")
    }

    pub fn max_progress_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_max(crate::RefundStatus::__TEAQL_FIELD_progress.query_key, alias)
    }

    pub fn standard_deviation_progress(self) -> Self {
        self.standard_deviation_progress_as("stdDev_progress")
    }

    pub fn standard_deviation_progress_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_stddev(crate::RefundStatus::__TEAQL_FIELD_progress.query_key, alias)
    }

    pub fn square_root_of_population_standard_deviation_progress(self) -> Self {
        self.square_root_of_population_standard_deviation_progress_as("stdDevPop_progress")
    }

    pub fn square_root_of_population_standard_deviation_progress_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_stddev_pop(crate::RefundStatus::__TEAQL_FIELD_progress.query_key, alias)
    }

    pub fn sample_variance_progress(self) -> Self {
        self.sample_variance_progress_as("varSamp_progress")
    }

    pub fn sample_variance_progress_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_var_samp(crate::RefundStatus::__TEAQL_FIELD_progress.query_key, alias)
    }

    pub fn sample_population_variance_progress(self) -> Self {
        self.sample_population_variance_progress_as("varPop_progress")
    }

    pub fn sample_population_variance_progress_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_var_pop(crate::RefundStatus::__TEAQL_FIELD_progress.query_key, alias)
    }

    pub fn unselect_progress(mut self) -> Self {
        self.query.projection.retain(|field| field != crate::RefundStatus::__TEAQL_FIELD_progress.query_key);
        self.query_options.raw_projections.retain(|projection| projection.property_name != crate::RefundStatus::__TEAQL_FIELD_progress.query_key);
        self.__synced()
    }


    pub fn with_progress(
        mut self,
        operator: FieldOperator,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(field_operator_expr(
            crate::RefundStatus::__TEAQL_FIELD_progress.query_key,
            operator,
            values.into_iter().map(Into::into).collect(),
        ));
        self.__synced()
    }

    pub fn create_progress_criteria(
        operator: FieldOperator,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Expr {
        field_operator_expr(
            crate::RefundStatus::__TEAQL_FIELD_progress.query_key,
            operator,
            values.into_iter().map(Into::into).collect(),
        )
    }

    pub fn with_progress_is(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::eq(crate::RefundStatus::__TEAQL_FIELD_progress.query_key, value));
        self.__synced()
    }



    pub fn with_progress_is_not(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::ne(crate::RefundStatus::__TEAQL_FIELD_progress.query_key, value));
        self.__synced()
    }

    pub fn with_progress_greater_than(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gt(crate::RefundStatus::__TEAQL_FIELD_progress.query_key, value));
        self.__synced()
    }

    pub fn with_progress_greater_than_or_equal_to(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gte(crate::RefundStatus::__TEAQL_FIELD_progress.query_key, value));
        self.__synced()
    }

    pub fn with_progress_less_than(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lt(crate::RefundStatus::__TEAQL_FIELD_progress.query_key, value));
        self.__synced()
    }

    pub fn with_progress_less_than_or_equal_to(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lte(crate::RefundStatus::__TEAQL_FIELD_progress.query_key, value));
        self.__synced()
    }

    pub fn with_progress_between(
        mut self,
        lower: impl Into<teaql_core::Value>,
        upper: impl Into<teaql_core::Value>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::between(crate::RefundStatus::__TEAQL_FIELD_progress.query_key, lower, upper));
        self.__synced()
    }

    pub fn with_progress_between_range<T>(mut self, range: DateRange<T>) -> Self
    where
        T: Into<teaql_core::Value>,
    {
        self.query = self.query.and_filter(Expr::between(
            crate::RefundStatus::__TEAQL_FIELD_progress.query_key,
            range.start,
            range.end,
        ));
        self.__synced()
    }

    pub fn with_progress_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::in_list(
            crate::RefundStatus::__TEAQL_FIELD_progress.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn with_progress_not_in(
        mut self,
        values: impl IntoIterator<Item = impl Into<teaql_core::Value>>,
    ) -> Self {
        self.query = self.query.and_filter(Expr::not_in_list(
            crate::RefundStatus::__TEAQL_FIELD_progress.query_key,
            values.into_iter().map(Into::into),
        ));
        self.__synced()
    }

    pub fn with_progress_before(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::lt(crate::RefundStatus::__TEAQL_FIELD_progress.query_key, value));
        self.__synced()
    }

    pub fn with_progress_after(mut self, value: impl Into<teaql_core::Value>) -> Self {
        self.query = self.query.and_filter(Expr::gt(crate::RefundStatus::__TEAQL_FIELD_progress.query_key, value));
        self.__synced()
    }

    pub fn with_progress_is_unknown(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_null(crate::RefundStatus::__TEAQL_FIELD_progress.query_key));
        self.__synced()
    }



    pub fn with_progress_is_known(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_not_null(crate::RefundStatus::__TEAQL_FIELD_progress.query_key));
        self.__synced()
    }


    pub fn order_by_progress_asc(mut self) -> Self {
        self.query = self.query.order_asc(crate::RefundStatus::__TEAQL_FIELD_progress.query_key);
        self.__synced()
    }

    pub fn order_by_progress_desc(mut self) -> Self {
        self.query = self.query.order_desc(crate::RefundStatus::__TEAQL_FIELD_progress.query_key);
        self.__synced()
    }

    pub fn order_by_progress_asc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_asc(crate::RefundStatus::__TEAQL_FIELD_progress.query_key);
        self.__synced()
    }

    pub fn order_by_progress_desc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_desc(crate::RefundStatus::__TEAQL_FIELD_progress.query_key);
        self.__synced()
    }

    pub fn group_by_version(self) -> Self {
        self.group_by(crate::RefundStatus::__TEAQL_FIELD_version.query_key)
    }

    pub fn group_by_version_as(self, alias: impl Into<String>) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias, Expr::column(crate::RefundStatus::__TEAQL_FIELD_version.query_key));
        request.__synced()
    }

    pub fn group_by_version_with_function(
        self,
        alias: impl Into<String>,
        function: teaql_core::ExprFunction,
    ) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias,
            Expr::function(function, vec![Expr::column(crate::RefundStatus::__TEAQL_FIELD_version.query_key)]));
        request.__synced()
    }

    pub fn count_version(self) -> Self {
        self.count_version_as("version_count")
    }

    pub fn count_version_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_count_field(crate::RefundStatus::__TEAQL_FIELD_version.query_key, alias)
    }
    pub fn count_distinct_version(self) -> Self {
        self.count_distinct_version_as("version_distinct_count")
    }

    pub fn count_distinct_version_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_with_function(crate::RefundStatus::__TEAQL_FIELD_version.query_key, alias, AggregateFunction::CountDistinct)
    }

    pub fn sum_version(self) -> Self {
        self.sum_version_as("sum_version")
    }

    pub fn sum_version_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_sum(crate::RefundStatus::__TEAQL_FIELD_version.query_key, alias)
    }

    pub fn avg_version(self) -> Self {
        self.avg_version_as("avg_version")
    }

    pub fn avg_version_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_avg(crate::RefundStatus::__TEAQL_FIELD_version.query_key, alias)
    }

    pub fn min_version(self) -> Self {
        self.min_version_as("min_version")
    }

    pub fn min_version_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_min(crate::RefundStatus::__TEAQL_FIELD_version.query_key, alias)
    }

    pub fn max_version(self) -> Self {
        self.max_version_as("max_version")
    }

    pub fn max_version_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_max(crate::RefundStatus::__TEAQL_FIELD_version.query_key, alias)
    }

    pub fn order_by_version_asc(mut self) -> Self {
        self.query = self.query.order_asc(crate::RefundStatus::__TEAQL_FIELD_version.query_key);
        self.__synced()
    }

    pub fn order_by_version_desc(mut self) -> Self {
        self.query = self.query.order_desc(crate::RefundStatus::__TEAQL_FIELD_version.query_key);
        self.__synced()
    }

    pub fn order_by_version_asc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_asc(crate::RefundStatus::__TEAQL_FIELD_version.query_key);
        self.__synced()
    }

    pub fn order_by_version_desc_using_gbk(mut self) -> Self {
        self.query = self.query.order_gbk_desc(crate::RefundStatus::__TEAQL_FIELD_version.query_key);
        self.__synced()
    }
    pub fn with_id_is_value_1001(self) -> Self {
        self.with_id_is("1001")
    }



    pub fn with_id_is_not_value_1001(self) -> Self {
        self.with_id_is_not("1001")
    }


    pub fn with_id_is_value_1002(self) -> Self {
        self.with_id_is("1002")
    }



    pub fn with_id_is_not_value_1002(self) -> Self {
        self.with_id_is_not("1002")
    }


    pub fn with_id_is_value_1003(self) -> Self {
        self.with_id_is("1003")
    }



    pub fn with_id_is_not_value_1003(self) -> Self {
        self.with_id_is_not("1003")
    }



    pub fn with_name_is_requested(self) -> Self {
        self.with_name_is("Requested")
    }



    pub fn with_name_is_not_requested(self) -> Self {
        self.with_name_is_not("Requested")
    }


    pub fn with_name_is_settled(self) -> Self {
        self.with_name_is("Settled")
    }



    pub fn with_name_is_not_settled(self) -> Self {
        self.with_name_is_not("Settled")
    }


    pub fn with_name_is_rejected(self) -> Self {
        self.with_name_is("Rejected")
    }



    pub fn with_name_is_not_rejected(self) -> Self {
        self.with_name_is_not("Rejected")
    }



    pub fn with_code_is_requeste_d(self) -> Self {
        self.with_code_is("REQUESTED")
    }



    pub fn with_code_is_not_requeste_d(self) -> Self {
        self.with_code_is_not("REQUESTED")
    }


    pub fn with_code_is_settle_d(self) -> Self {
        self.with_code_is("SETTLED")
    }



    pub fn with_code_is_not_settle_d(self) -> Self {
        self.with_code_is_not("SETTLED")
    }


    pub fn with_code_is_rejecte_d(self) -> Self {
        self.with_code_is("REJECTED")
    }



    pub fn with_code_is_not_rejecte_d(self) -> Self {
        self.with_code_is_not("REJECTED")
    }



    pub fn with_color_is_value_687386(self) -> Self {
        self.with_color_is("#687386")
    }



    pub fn with_color_is_not_value_687386(self) -> Self {
        self.with_color_is_not("#687386")
    }


    pub fn with_color_is_value_11744_e(self) -> Self {
        self.with_color_is("#11744E")
    }



    pub fn with_color_is_not_value_11744_e(self) -> Self {
        self.with_color_is_not("#11744E")
    }


    pub fn with_color_is_a04b36(self) -> Self {
        self.with_color_is("#A04B36")
    }



    pub fn with_color_is_not_a04b36(self) -> Self {
        self.with_color_is_not("#A04B36")
    }



    pub fn with_display_order_is_value_1(self) -> Self {
        self.with_display_order_is("1")
    }



    pub fn with_display_order_is_not_value_1(self) -> Self {
        self.with_display_order_is_not("1")
    }


    pub fn with_display_order_is_value_2(self) -> Self {
        self.with_display_order_is("2")
    }



    pub fn with_display_order_is_not_value_2(self) -> Self {
        self.with_display_order_is_not("2")
    }


    pub fn with_display_order_is_value_3(self) -> Self {
        self.with_display_order_is("3")
    }



    pub fn with_display_order_is_not_value_3(self) -> Self {
        self.with_display_order_is_not("3")
    }



    pub fn with_progress_is_value_0(self) -> Self {
        self.with_progress_is("0")
    }



    pub fn with_progress_is_not_value_0(self) -> Self {
        self.with_progress_is_not("0")
    }


    pub fn with_progress_is_value_100(self) -> Self {
        self.with_progress_is("100")
    }



    pub fn with_progress_is_not_value_100(self) -> Self {
        self.with_progress_is_not("100")
    }




    pub fn filter_by_retail_group(mut self, value: impl EntityReference) -> Self {
        self.query = self.query.and_filter(Expr::eq(crate::RefundStatus::__TEAQL_FIELD_retail_group.query_key, value.entity_id_value()));
        self.__synced()
    }

    pub fn with_retail_group_matching(mut self, request: impl Into<QuerySelection>) -> Self {
        let selection = request.into();
        self.query = self.query.and_filter(Expr::in_subquery(
            crate::RefundStatus::__TEAQL_FIELD_retail_group.query_key,
            <crate::RetailGroup as teaql_core::TeaqlEntity>::entity_descriptor(),
            selection.clone().into_query(),
            "id",
        ));
        self.relation_filters.push(RelationFilter::new("retail_group", selection));
        self.__synced()
    }


    pub fn without_retail_group_matching(mut self, request: impl Into<QuerySelection>) -> Self {
        let selection = request.into();
        self.query = self.query.and_filter(Expr::not_in_subquery(
            crate::RefundStatus::__TEAQL_FIELD_retail_group.query_key,
            <crate::RetailGroup as teaql_core::TeaqlEntity>::entity_descriptor(),
            selection.clone().into_query(),
            "id",
        ));
        self.relation_filters.push(RelationFilter::new("retail_group", selection));
        self.__synced()
    }


    pub fn have_retail_group(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_not_null(crate::RefundStatus::__TEAQL_FIELD_retail_group.query_key));
        self.__synced()
    }

    pub fn have_no_retail_group(mut self) -> Self {
        self.query = self.query.and_filter(Expr::is_null(crate::RefundStatus::__TEAQL_FIELD_retail_group.query_key));
        self.__synced()
    }

    pub fn order_by_retail_group_asc(mut self) -> Self {
        self.query = self.query.order_asc(crate::RefundStatus::__TEAQL_FIELD_retail_group.query_key);
        self.__synced()
    }

    pub fn order_by_retail_group_desc(mut self) -> Self {
        self.query = self.query.order_desc(crate::RefundStatus::__TEAQL_FIELD_retail_group.query_key);
        self.__synced()
    }


    pub fn group_by_retail_group(self) -> Self {
        self.group_by(crate::RefundStatus::__TEAQL_FIELD_retail_group.query_key)
    }

    pub fn group_by_retail_group_as(self, alias: impl Into<String>) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias, Expr::column(crate::RefundStatus::__TEAQL_FIELD_retail_group.query_key));
        request.__synced()
    }

    pub fn group_by_retail_group_with_function(
        self,
        alias: impl Into<String>,
        function: teaql_core::ExprFunction,
    ) -> Self {
        let mut request = self;
        request.query = request.query.group_by_expr(alias,
            Expr::function(function, vec![Expr::column(crate::RefundStatus::__TEAQL_FIELD_retail_group.query_key)]));
        request.__synced()
    }

    pub fn group_by_retail_group_with(mut self, request: impl Into<QuerySelection>) -> Self {
        self.__group_by_retail_group_with_operation(request, "group_by_retail_group_with")
    }

    fn __group_by_retail_group_with_operation(mut self, request: impl Into<QuerySelection>, method: &str) -> Self {
        self.query = self.query.group_by(crate::RefundStatus::__TEAQL_FIELD_retail_group.query_key);
        self.query_options.object_group_bys.push(ObjectGroupBy::new(
            "retail_group",
            crate::RefundStatus::__TEAQL_FIELD_retail_group.query_key,
            request,
        ).with_operation(
            QueryOperation::new(QueryOperationKind::Aggregate, method)
                .with_relation("retail_group")));
        self.__synced()
    }

    pub fn group_by_retail_group_with_details(self) -> Self {
        self.__group_by_retail_group_with_operation(crate::Q::retail_groups().unlimited(), "group_by_retail_group_with_details")
    }

    pub fn group_by_retail_group_with_details_from(self, request: impl Into<QuerySelection>) -> Self {
        self.__group_by_retail_group_with_operation(request, "group_by_retail_group_with_details_from")
    }


    pub fn roll_up_to_retail_group(&mut self) -> crate::RetailGroupRequest {
        self.__bind_roll_up_to_retail_group(crate::Q::retail_groups().unlimited(),
            QueryOperation::new(QueryOperationKind::Aggregate, "roll_up_to_retail_group")
                .with_relation("retail_group"))
    }

    pub fn roll_up_to_retail_group_with<T>(&mut self, request: crate::RetailGroupRequest<T>) -> crate::RetailGroupRequest<T> {
        self.__bind_roll_up_to_retail_group(request,
            QueryOperation::new(QueryOperationKind::Aggregate, "roll_up_to_retail_group_with")
                .with_relation("retail_group"))
    }

    fn __bind_roll_up_to_retail_group<T>(&mut self, mut request: crate::RetailGroupRequest<T>, operation: QueryOperation) -> crate::RetailGroupRequest<T> {
        let target = request.__roll_up_target();
        if let Some(source) = &self.roll_up_publication {
            assert!(!crate::rollup_support::reaches(&target, source).expect("invalid roll-up configuration"),
                "cyclic roll-up configuration");
        }
        teaql_core::request::clear_rollup_navigation(&mut self.query,
            "retail_group", "id").expect("invalid roll-up configuration");
        self.roll_up_links.retain(|link| link.property != "retail_group");
        self.roll_up_links.push(RollupLink {
            property: "retail_group".into(),
            storage: crate::RefundStatus::__TEAQL_FIELD_retail_group.query_key.into(),
            descriptor: <crate::RetailGroup as teaql_core::TeaqlEntity>::entity_descriptor(),
            operation,
            target,
        });
        if !self.query.group_by.iter().any(|field| field == crate::RefundStatus::__TEAQL_FIELD_retail_group.query_key) {
            self.query.group_by.push(crate::RefundStatus::__TEAQL_FIELD_retail_group.query_key.into());
        }
        self.__publish_roll_up();
        request
    }

    pub fn count_retail_group(self) -> Self {
        self.count_retail_group_as("retail_group_count")
    }

    pub fn count_retail_group_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_count_field(crate::RefundStatus::__TEAQL_FIELD_retail_group.query_key, alias)
    }
    pub fn count_distinct_retail_group(self) -> Self {
        self.count_distinct_retail_group_as("retail_group_distinct_count")
    }

    pub fn count_distinct_retail_group_as(self, alias: impl Into<String>) -> Self {
        self.aggregate_with_function(crate::RefundStatus::__TEAQL_FIELD_retail_group.query_key, alias, AggregateFunction::CountDistinct)
    }

    pub fn unselect_retail_group(mut self) -> Self {
        self.query.projection.retain(|field| field != crate::RefundStatus::__TEAQL_FIELD_retail_group.query_key);
        self.query.relations.retain(|relation| relation.name != "retail_group");
        self.__synced()
    }
    pub fn select_retail_group(mut self) -> Self {
        self.query.relations.push(teaql_core::RelationLoad::new("retail_group")
            .with_operation(QueryOperation::new(QueryOperationKind::RelationSelect, "select_retail_group").with_relation("retail_group")));
        self.__synced()
    }

    pub fn select_retail_group_with(mut self, request: impl Into<QuerySelection>) -> Self {
        let selection = request.into();
        self.query.relations.push(teaql_core::RelationLoad::with_query("retail_group", selection.into_query())
            .with_operation(QueryOperation::new(QueryOperationKind::RelationSelect, "select_retail_group_with").with_relation("retail_group")));
        self.__synced()
}

    pub fn facet_by_retail_group_as(self, facet_name: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        self.facet_by_retail_group_internal(facet_name, request, true, "facet_by_retail_group_as")
    }

    pub fn facet_by_retail_group_as_with_options(
        self,
        facet_name: impl Into<String>,
        request: impl Into<QuerySelection>,
        include_all_facets: bool,
    ) -> Self {
        self.facet_by_retail_group_internal(facet_name, request, include_all_facets, "facet_by_retail_group_as_with_options")
    }

    fn facet_by_retail_group_internal(mut self, facet_name: impl Into<String>, request: impl Into<QuerySelection>, include_all_facets: bool, method: &'static str) -> Self {
        let facet_name = facet_name.into();
        let operation = QueryOperation::new(QueryOperationKind::Facet, method)
            .with_alias(&facet_name).with_relation("retail_group");
        self.query_options.facets.push(FacetRequest::new(
            facet_name,
            "retail_group",
            request,
            include_all_facets,
        ).with_operation(operation));
        self.__synced()
    }
    pub fn have_return_credits(self) -> Self {
        self.with_return_credit_list_matching(crate::Q::return_credits_minimal())
    }

    pub fn have_no_return_credits(self) -> Self {
        self.without_return_credit_list_matching(crate::Q::return_credits_minimal())
    }

    pub fn with_return_credit_list_matching(mut self, request: impl Into<QuerySelection>) -> Self {
        let selection = request.into();
        self.query = self.query.and_filter(Expr::in_subquery(
            "id",
            <crate::ReturnCredit as teaql_core::TeaqlEntity>::entity_descriptor(),
            selection.clone().into_query(),
            crate::ReturnCredit::__TEAQL_FIELD_refund_status.query_key,
        ));
        self.relation_filters.push(RelationFilter::new("return_credit_list", selection));
        self.__synced()
    }

    pub fn without_return_credit_list_matching(mut self, request: impl Into<QuerySelection>) -> Self {
        let selection = request.into();
        self.query = self.query.and_filter(Expr::not_in_subquery(
            "id",
            <crate::ReturnCredit as teaql_core::TeaqlEntity>::entity_descriptor(),
            selection.clone().into_query(),
            crate::ReturnCredit::__TEAQL_FIELD_refund_status.query_key,
        ));
        self.relation_filters.push(RelationFilter::new("return_credit_list", selection));
        self.__synced()
    }

    pub fn select_return_credit_list(mut self) -> Self {
        self.query.relations.push(teaql_core::RelationLoad::new("return_credit_list")
            .with_operation(QueryOperation::new(QueryOperationKind::RelationSelect, "select_return_credit_list").with_relation("return_credit_list")));
        self.__synced()
    }

    pub fn select_return_credit_list_with(mut self, request: impl Into<QuerySelection>) -> Self {
        let selection = request.into();
        self.query.relations.push(teaql_core::RelationLoad::with_query("return_credit_list", selection.into_query())
            .with_operation(QueryOperation::new(QueryOperationKind::RelationSelect, "select_return_credit_list_with").with_relation("return_credit_list")));
        self.__synced()
}
    pub fn count_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::RelationCount, "count_return_credits");
        self.count_return_credits_internal("count_return_credits".to_owned(), crate::Q::return_credits().unlimited(), operation)
    }

    pub fn count_return_credits_as(self, alias: impl Into<String>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::RelationCount, "count_return_credits_as").with_alias(&alias);
        self.count_return_credits_internal(alias, crate::Q::return_credits().unlimited(), operation)
    }

    pub fn count_return_credits_with(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::RelationCount, "count_return_credits_with").with_alias(&alias);
        self.count_return_credits_internal(alias, request, operation)
    }

    fn count_return_credits_internal(mut self, alias: String, request: impl Into<QuerySelection>, operation: QueryOperation) -> Self {
        let selection = request.into();
        self.query_options.relation_aggregates.push(RelationAggregate::new(
            "return_credit_list",
            alias,
            selection,
            true,
        ).with_operation(operation.with_relation("return_credit_list")));
        self.__synced()
    }

    pub fn stats_from_return_credits(self, request: impl Into<QuerySelection>) -> Self {
        self.stats_from_return_credits_as("refinements", request)
    }

    pub fn stats_from_return_credits_as(mut self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let selection = request.into();
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "stats_from_return_credits_as")
            .with_alias(&alias).with_relation("return_credit_list");
        self.query_options.relation_aggregates.push(RelationAggregate::new(
            "return_credit_list",
            alias,
            selection,
            false,
        ).with_operation(operation));
        self.__synced()
    }

    fn scalar_from_return_credits_as(mut self, alias: impl Into<String>, request: impl Into<QuerySelection>, operation: QueryOperation) -> Self {
        let selection = request.into();
        self.query_options.relation_aggregates.push(RelationAggregate::new(
            "return_credit_list",
            alias,
            selection,
            true,
        ).with_operation(operation.with_relation("return_credit_list")));
        self.__synced()
    }

    pub fn group_by_return_credits_with_details(self, request: impl Into<QuerySelection>) -> Self {
        self.stats_from_return_credits(request)
    }


    pub fn min_credit_date_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "min_credit_date_of_return_credits");
        self.scalar_from_return_credits_as("min_credit_date_of_return_credits", crate::Q::return_credits().unlimited().into_query().min("credit_date", "min_credit_date_of_return_credits"), operation)
    }

    pub fn min_credit_date_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "min_credit_date_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().min("credit_date", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn max_credit_date_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "max_credit_date_of_return_credits");
        self.scalar_from_return_credits_as("max_credit_date_of_return_credits", crate::Q::return_credits().unlimited().into_query().max("credit_date", "max_credit_date_of_return_credits"), operation)
    }

    pub fn max_credit_date_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "max_credit_date_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().max("credit_date", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn sum_returned_units_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sum_returned_units_of_return_credits");
        self.scalar_from_return_credits_as("sum_returned_units_of_return_credits", crate::Q::return_credits().unlimited().into_query().sum("returned_units", "sum_returned_units_of_return_credits"), operation)
    }

    pub fn sum_returned_units_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sum_returned_units_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().sum("returned_units", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn min_returned_units_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "min_returned_units_of_return_credits");
        self.scalar_from_return_credits_as("min_returned_units_of_return_credits", crate::Q::return_credits().unlimited().into_query().min("returned_units", "min_returned_units_of_return_credits"), operation)
    }

    pub fn min_returned_units_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "min_returned_units_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().min("returned_units", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn max_returned_units_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "max_returned_units_of_return_credits");
        self.scalar_from_return_credits_as("max_returned_units_of_return_credits", crate::Q::return_credits().unlimited().into_query().max("returned_units", "max_returned_units_of_return_credits"), operation)
    }

    pub fn max_returned_units_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "max_returned_units_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().max("returned_units", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn avg_returned_units_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "avg_returned_units_of_return_credits");
        self.scalar_from_return_credits_as("avg_returned_units_of_return_credits", crate::Q::return_credits().unlimited().into_query().avg("returned_units", "avg_returned_units_of_return_credits"), operation)
    }

    pub fn avg_returned_units_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "avg_returned_units_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().avg("returned_units", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn standard_deviation_returned_units_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "standard_deviation_returned_units_of_return_credits");
        self.scalar_from_return_credits_as("standard_deviation_returned_units_of_return_credits", crate::Q::return_credits().unlimited().into_query().stddev("returned_units", "standard_deviation_returned_units_of_return_credits"), operation)
    }

    pub fn standard_deviation_returned_units_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "standard_deviation_returned_units_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().stddev("returned_units", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn square_root_of_population_standard_deviation_returned_units_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "square_root_of_population_standard_deviation_returned_units_of_return_credits");
        self.scalar_from_return_credits_as("square_root_of_population_standard_deviation_returned_units_of_return_credits", crate::Q::return_credits().unlimited().into_query().stddev_pop("returned_units", "square_root_of_population_standard_deviation_returned_units_of_return_credits"), operation)
    }

    pub fn square_root_of_population_standard_deviation_returned_units_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "square_root_of_population_standard_deviation_returned_units_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().stddev_pop("returned_units", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn sample_variance_returned_units_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_variance_returned_units_of_return_credits");
        self.scalar_from_return_credits_as("sample_variance_returned_units_of_return_credits", crate::Q::return_credits().unlimited().into_query().var_samp("returned_units", "sample_variance_returned_units_of_return_credits"), operation)
    }

    pub fn sample_variance_returned_units_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_variance_returned_units_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().var_samp("returned_units", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn sample_population_variance_returned_units_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_population_variance_returned_units_of_return_credits");
        self.scalar_from_return_credits_as("sample_population_variance_returned_units_of_return_credits", crate::Q::return_credits().unlimited().into_query().var_pop("returned_units", "sample_population_variance_returned_units_of_return_credits"), operation)
    }

    pub fn sample_population_variance_returned_units_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_population_variance_returned_units_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().var_pop("returned_units", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn sum_refund_minor_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sum_refund_minor_of_return_credits");
        self.scalar_from_return_credits_as("sum_refund_minor_of_return_credits", crate::Q::return_credits().unlimited().into_query().sum("refund_minor", "sum_refund_minor_of_return_credits"), operation)
    }

    pub fn sum_refund_minor_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sum_refund_minor_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().sum("refund_minor", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn min_refund_minor_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "min_refund_minor_of_return_credits");
        self.scalar_from_return_credits_as("min_refund_minor_of_return_credits", crate::Q::return_credits().unlimited().into_query().min("refund_minor", "min_refund_minor_of_return_credits"), operation)
    }

    pub fn min_refund_minor_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "min_refund_minor_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().min("refund_minor", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn max_refund_minor_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "max_refund_minor_of_return_credits");
        self.scalar_from_return_credits_as("max_refund_minor_of_return_credits", crate::Q::return_credits().unlimited().into_query().max("refund_minor", "max_refund_minor_of_return_credits"), operation)
    }

    pub fn max_refund_minor_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "max_refund_minor_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().max("refund_minor", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn avg_refund_minor_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "avg_refund_minor_of_return_credits");
        self.scalar_from_return_credits_as("avg_refund_minor_of_return_credits", crate::Q::return_credits().unlimited().into_query().avg("refund_minor", "avg_refund_minor_of_return_credits"), operation)
    }

    pub fn avg_refund_minor_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "avg_refund_minor_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().avg("refund_minor", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn standard_deviation_refund_minor_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "standard_deviation_refund_minor_of_return_credits");
        self.scalar_from_return_credits_as("standard_deviation_refund_minor_of_return_credits", crate::Q::return_credits().unlimited().into_query().stddev("refund_minor", "standard_deviation_refund_minor_of_return_credits"), operation)
    }

    pub fn standard_deviation_refund_minor_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "standard_deviation_refund_minor_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().stddev("refund_minor", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn square_root_of_population_standard_deviation_refund_minor_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "square_root_of_population_standard_deviation_refund_minor_of_return_credits");
        self.scalar_from_return_credits_as("square_root_of_population_standard_deviation_refund_minor_of_return_credits", crate::Q::return_credits().unlimited().into_query().stddev_pop("refund_minor", "square_root_of_population_standard_deviation_refund_minor_of_return_credits"), operation)
    }

    pub fn square_root_of_population_standard_deviation_refund_minor_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "square_root_of_population_standard_deviation_refund_minor_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().stddev_pop("refund_minor", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn sample_variance_refund_minor_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_variance_refund_minor_of_return_credits");
        self.scalar_from_return_credits_as("sample_variance_refund_minor_of_return_credits", crate::Q::return_credits().unlimited().into_query().var_samp("refund_minor", "sample_variance_refund_minor_of_return_credits"), operation)
    }

    pub fn sample_variance_refund_minor_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_variance_refund_minor_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().var_samp("refund_minor", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn sample_population_variance_refund_minor_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_population_variance_refund_minor_of_return_credits");
        self.scalar_from_return_credits_as("sample_population_variance_refund_minor_of_return_credits", crate::Q::return_credits().unlimited().into_query().var_pop("refund_minor", "sample_population_variance_refund_minor_of_return_credits"), operation)
    }

    pub fn sample_population_variance_refund_minor_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_population_variance_refund_minor_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().var_pop("refund_minor", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn sum_recovered_cost_minor_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sum_recovered_cost_minor_of_return_credits");
        self.scalar_from_return_credits_as("sum_recovered_cost_minor_of_return_credits", crate::Q::return_credits().unlimited().into_query().sum("recovered_cost_minor", "sum_recovered_cost_minor_of_return_credits"), operation)
    }

    pub fn sum_recovered_cost_minor_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sum_recovered_cost_minor_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().sum("recovered_cost_minor", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn min_recovered_cost_minor_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "min_recovered_cost_minor_of_return_credits");
        self.scalar_from_return_credits_as("min_recovered_cost_minor_of_return_credits", crate::Q::return_credits().unlimited().into_query().min("recovered_cost_minor", "min_recovered_cost_minor_of_return_credits"), operation)
    }

    pub fn min_recovered_cost_minor_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "min_recovered_cost_minor_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().min("recovered_cost_minor", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn max_recovered_cost_minor_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "max_recovered_cost_minor_of_return_credits");
        self.scalar_from_return_credits_as("max_recovered_cost_minor_of_return_credits", crate::Q::return_credits().unlimited().into_query().max("recovered_cost_minor", "max_recovered_cost_minor_of_return_credits"), operation)
    }

    pub fn max_recovered_cost_minor_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "max_recovered_cost_minor_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().max("recovered_cost_minor", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn avg_recovered_cost_minor_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "avg_recovered_cost_minor_of_return_credits");
        self.scalar_from_return_credits_as("avg_recovered_cost_minor_of_return_credits", crate::Q::return_credits().unlimited().into_query().avg("recovered_cost_minor", "avg_recovered_cost_minor_of_return_credits"), operation)
    }

    pub fn avg_recovered_cost_minor_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "avg_recovered_cost_minor_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().avg("recovered_cost_minor", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn standard_deviation_recovered_cost_minor_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "standard_deviation_recovered_cost_minor_of_return_credits");
        self.scalar_from_return_credits_as("standard_deviation_recovered_cost_minor_of_return_credits", crate::Q::return_credits().unlimited().into_query().stddev("recovered_cost_minor", "standard_deviation_recovered_cost_minor_of_return_credits"), operation)
    }

    pub fn standard_deviation_recovered_cost_minor_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "standard_deviation_recovered_cost_minor_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().stddev("recovered_cost_minor", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn square_root_of_population_standard_deviation_recovered_cost_minor_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "square_root_of_population_standard_deviation_recovered_cost_minor_of_return_credits");
        self.scalar_from_return_credits_as("square_root_of_population_standard_deviation_recovered_cost_minor_of_return_credits", crate::Q::return_credits().unlimited().into_query().stddev_pop("recovered_cost_minor", "square_root_of_population_standard_deviation_recovered_cost_minor_of_return_credits"), operation)
    }

    pub fn square_root_of_population_standard_deviation_recovered_cost_minor_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "square_root_of_population_standard_deviation_recovered_cost_minor_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().stddev_pop("recovered_cost_minor", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn sample_variance_recovered_cost_minor_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_variance_recovered_cost_minor_of_return_credits");
        self.scalar_from_return_credits_as("sample_variance_recovered_cost_minor_of_return_credits", crate::Q::return_credits().unlimited().into_query().var_samp("recovered_cost_minor", "sample_variance_recovered_cost_minor_of_return_credits"), operation)
    }

    pub fn sample_variance_recovered_cost_minor_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_variance_recovered_cost_minor_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().var_samp("recovered_cost_minor", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn sample_population_variance_recovered_cost_minor_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_population_variance_recovered_cost_minor_of_return_credits");
        self.scalar_from_return_credits_as("sample_population_variance_recovered_cost_minor_of_return_credits", crate::Q::return_credits().unlimited().into_query().var_pop("recovered_cost_minor", "sample_population_variance_recovered_cost_minor_of_return_credits"), operation)
    }

    pub fn sample_population_variance_recovered_cost_minor_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "sample_population_variance_recovered_cost_minor_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().var_pop("recovered_cost_minor", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn min_create_time_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "min_create_time_of_return_credits");
        self.scalar_from_return_credits_as("min_create_time_of_return_credits", crate::Q::return_credits().unlimited().into_query().min("create_time", "min_create_time_of_return_credits"), operation)
    }

    pub fn min_create_time_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "min_create_time_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().min("create_time", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn max_create_time_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "max_create_time_of_return_credits");
        self.scalar_from_return_credits_as("max_create_time_of_return_credits", crate::Q::return_credits().unlimited().into_query().max("create_time", "max_create_time_of_return_credits"), operation)
    }

    pub fn max_create_time_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "max_create_time_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().max("create_time", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn min_update_time_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "min_update_time_of_return_credits");
        self.scalar_from_return_credits_as("min_update_time_of_return_credits", crate::Q::return_credits().unlimited().into_query().min("update_time", "min_update_time_of_return_credits"), operation)
    }

    pub fn min_update_time_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "min_update_time_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().min("update_time", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
    pub fn max_update_time_of_return_credits(self) -> Self {
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "max_update_time_of_return_credits");
        self.scalar_from_return_credits_as("max_update_time_of_return_credits", crate::Q::return_credits().unlimited().into_query().max("update_time", "max_update_time_of_return_credits"), operation)
    }

    pub fn max_update_time_of_return_credits_as(self, alias: impl Into<String>, request: impl Into<QuerySelection>) -> Self {
        let alias = alias.into();
        let operation = QueryOperation::new(QueryOperationKind::Aggregate, "max_update_time_of_return_credits_as").with_alias(&alias);
        let selection = request.into().into_query().max("update_time", alias.clone());
        self.scalar_from_return_credits_as(alias, selection, operation)
    }
}

impl<R> Default for RefundStatusRequest<R> {
    fn default() -> Self {
        Self::new()
    }
}

impl<R> From< RefundStatusRequest<R> > for SelectQuery {
    fn from(request: RefundStatusRequest<R>) -> Self {
        QuerySelection::from(request).into_query()
    }
}

impl<R> From< RefundStatusRequest<R> > for QuerySelection {
    fn from(mut request: RefundStatusRequest<R>) -> Self {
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


impl<'a, C> crate::request_support::AuditedSave<'a, C> for teaql_core::Audited<crate::RefundStatus> 
where C: crate::TeaqlRuntime + ?Sized + 'a
{
    type Error = teaql_runtime::RuntimeError;
    type Entity = crate::RefundStatus;
    fn save(self, context: &'a C) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Self::Entity, Self::Error>> + Send + '_>> {
        Box::pin(async move {
            context.save_audited_entity(self).await
        })
    }
}

impl<R: teaql_core::Entity> crate::PurposedQuery<RefundStatusRequest<R>> {
    pub fn comment(mut self, comment: impl Into<String>) -> Self {
        self.inner.query_options.comment = Some(comment.into());
        self.inner.__publish_roll_up();
        self
    }

    pub fn new_entity<C>(&self, context: &C) -> Result<crate::RefundStatus, RuntimeError>
    where
        C: crate::TeaqlRuntime + ?Sized,
    {
        self.require_comment();
        // Reserve identity before allocating mutation state. A failed reservation
        // must not escape as an entity or fall back to a different allocator.
        let id = context.user_context().next_id(crate::RefundStatus::ENTITY_NAME)?;
        let mut entity = crate::RefundStatus::runtime_new(context.user_context().entity_runtime_state());
        entity.update_id(id);
        teaql_core::Entity::mark_as_new(&mut entity);
        Ok(entity)
    }

    fn into_inner_with_trace(mut self) -> RefundStatusRequest<R> {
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
