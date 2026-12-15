// Compatibility adapters retained while generated callers move to the public resolved API.
#![allow(dead_code, clippy::type_complexity)]

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use teaql_core::{
    AggregationCacheOptions, CompactRow, DeleteCommand, Entity, Expr, InsertCommand, Record,
    RecoverCommand, RelationAggregate, SelectQuery, SmartList, SortDirection, UpdateCommand, Value,
};
use teaql_data_service::{QueryExecutor, StreamQueryExecutor};

use crate::{
    CheckObjectStatus, ContinuousPageCursor, DataServiceError, EntityDataServiceBehavior,
    MetadataStore, PurposedSelectQuery, RawAuditEvent, RetainedIdSet, RuntimeError,
    clear_entity_status, mark_entity_status,
};

use super::{
    AggregationCacheBackend, ContextDataService, EntityDataService, InMemoryAggregationCache,
    UserContextMetadata, helpers::*,
};

#[derive(Debug, Clone)]
struct ContinuousPageExecution {
    query_key: String,
    direction: SortDirection,
    page_size: u64,
    original_offset: u64,
    ttl_seconds: u64,
    optimized: bool,
    seek_cursor_id: Option<String>,
}

fn request_trace(query: &SelectQuery, capture: bool) -> Vec<teaql_core::TraceNode> {
    if capture {
        return query.trace_chain.clone();
    }
    Vec::new()
}

fn take_request_trace(query: &mut SelectQuery, capture: bool) -> Vec<teaql_core::TraceNode> {
    if capture {
        return std::mem::take(&mut query.trace_chain);
    }
    query.trace_chain.clear();
    Vec::new()
}

/// Earlier events need a copy. The last event can take ownership.
fn batch_event_value<T: Clone + Default>(value: &mut T, index: usize, count: usize) -> T {
    if index + 1 == count {
        return std::mem::take(value);
    }
    value.clone()
}

fn with_total_count<T>(mut list: SmartList<T>, total_count: Option<u64>) -> SmartList<T> {
    if let Some(total_count) = total_count {
        list.total_count = Some(total_count);
    }
    list
}

fn decode_compact_rows<T: Entity>(
    rows: Vec<CompactRow>,
    root: &crate::EntityRuntimeState,
) -> Result<Vec<T>, teaql_core::EntityError> {
    crate::registry::decode_compact_rows_with_read_metadata(rows, root)
}

impl<'a, E> EntityDataService<'a, E>
where
    E: teaql_data_service::QueryExecutor + teaql_data_service::MutationExecutor + Send + Sync,
{
    fn decode_with_dynamic_fields<'b, T: Entity + 'b>(
        &'b self,
        rows: Vec<CompactRow>,
        root: &'b crate::EntityRuntimeState,
        selection: &'b teaql_core::dynamic_fields::DynamicFieldSelection,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<Vec<T>, DataServiceError<E::Error>>>
                + Send
                + 'b,
        >,
    > {
        // A rare extension path must not enlarge ordinary graph/readback futures.
        Box::pin(async move {
            if !T::supports_dynamic_field_load() {
                return Err(DataServiceError::Entity(teaql_core::EntityError::new(
                    T::ENTITY_NAME,
                    "dynamic fields require a runtime-owned indexed entity carrier",
                )));
            }
            let intent = self.request_intent.as_ref().ok_or_else(|| {
                DataServiceError::Runtime(RuntimeError::Graph(
                    "dynamic-field loading requires validated query intent".to_owned(),
                ))
            })?;
            let mut rows = rows;
            self.load_dynamic_fields_into_rows(&mut rows, T::ENTITY_NAME, selection, intent)
                .await?;
            decode_compact_rows::<T>(rows, root).map_err(DataServiceError::Entity)
        })
    }

    pub(super) async fn load_dynamic_fields_into_rows(
        &self,
        rows: &mut [CompactRow],
        owner_type: &str,
        selection: &teaql_core::dynamic_fields::DynamicFieldSelection,
        intent: &teaql_core::QueryIntent,
    ) -> Result<(), DataServiceError<E::Error>> {
        if rows.is_empty() {
            return Ok(());
        }
        let ids = rows
            .iter()
            .map(|row| {
                row.get("id").and_then(Value::try_u64).ok_or_else(|| {
                    DataServiceError::Entity(teaql_core::EntityError::new(
                        owner_type,
                        "dynamic-field owner ID is not loaded",
                    ))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let batch = self
            .data_service
            .metadata
            .context
            .load_dynamic_fields(owner_type, &ids, selection, intent)
            .await
            .map_err(|error| DataServiceError::Runtime(RuntimeError::DynamicField(error)))?;
        let fields = batch
            .into_values(owner_type, &ids, selection)
            .map_err(|error| DataServiceError::Runtime(RuntimeError::DynamicField(error)))?;
        let mut shapes = teaql_core::dynamic_fields::DynamicFieldMergeShapes::default();
        for (row, values) in rows.iter_mut().zip(fields) {
            row.merge_loaded_dynamic_fields(values, &mut shapes)
                .map_err(|error| DataServiceError::Runtime(RuntimeError::DynamicField(error)))?;
        }
        Ok(())
    }

    fn flatten_relation_graph(
        &self,
        entity_name: &str,
        record: &mut CompactRow,
        root: &crate::EntityRuntimeState,
        graph: &mut crate::EntityGraphBuilder,
        installed: &mut BTreeSet<(String, u64)>,
    ) -> Result<(), teaql_core::EntityError> {
        let context = self.data_service.metadata.context;
        let relations = context
            .entity(entity_name)
            .map(|descriptor| descriptor.relations.clone())
            .unwrap_or_default();

        for relation in relations {
            if !context.has_entity_graph_decoder(&relation.target_entity) {
                continue;
            }
            let loaded = record.take_loaded_relation(&relation.name);
            let value = match record.remove(&relation.name) {
                Some(value) => value,
                _ => {
                    continue;
                }
            };
            if !relation.many
                && let Some(list) = loaded.as_ref().filter(|list| !list.facets.is_empty())
            {
                let owner_id = record.get("id").and_then(Value::try_u64).ok_or_else(|| {
                    teaql_core::EntityError::new(entity_name, "Facet owner is missing its u64 id")
                })?;
                graph.install_relation_facets(
                    entity_name,
                    owner_id,
                    &relation.name,
                    list.facets.clone(),
                );
            }
            if !relation.many && matches!(value, Value::Null | Value::TypedNull(_)) {
                record.insert(relation.name, value);
                continue;
            }
            let mut facets = BTreeMap::new();
            let mut child_records = match loaded {
                Some(list) => {
                    facets = list.facets;
                    list.data
                }
                _ => match value {
                    Value::Object(child) => vec![CompactRow::from_map(child)],
                    Value::List(values) => values
                        .into_iter()
                        .filter_map(|value| match value {
                            Value::Object(child) => Some(CompactRow::from_map(child)),
                            _ => None,
                        })
                        .collect(),
                    Value::Null | Value::TypedNull(_) => Vec::new(),
                    other => {
                        record.insert(relation.name, other);
                        continue;
                    }
                },
            };

            for child in &mut child_records {
                self.flatten_relation_graph(
                    &relation.target_entity,
                    child,
                    root,
                    graph,
                    installed,
                )?;
            }

            if !relation.many
                && relation.local_key != "id"
                && let Some(key) = child_records
                    .first()
                    .and_then(|child| child.get(&relation.foreign_key))
                    .cloned()
            {
                record.insert(relation.local_key.clone(), key);
            }

            if relation.many || relation.local_key == "id" {
                let owner_id = record.get("id").and_then(Value::try_u64).ok_or_else(|| {
                    teaql_core::EntityError::new(
                        entity_name,
                        "loaded reverse relation owner is missing its u64 id",
                    )
                })?;
                match relation.many {
                    true => {
                        context.decode_compact_smart_list_into_graph(
                            &relation.target_entity,
                            SmartList {
                                facets,
                                ..SmartList::new(child_records)
                            },
                            root,
                            graph,
                            entity_name,
                            owner_id,
                            &relation.name,
                        )?;
                    }
                    false => {
                        context.decode_compact_entity_option_into_graph(
                            &relation.target_entity,
                            child_records,
                            root,
                            graph,
                            entity_name,
                            owner_id,
                            &relation.name,
                        )?;
                    }
                }
                continue;
            }

            // An identity-only forward view is edge-owned. Publishing it to
            // the shared table could either hide a visible sibling's detail or
            // expose that sibling's detail through this filtered reference.
            if child_records.len() == 1
                && child_records[0].len() == 1
                && child_records[0].contains_key(&relation.foreign_key)
            {
                let owner_id = record.get("id").and_then(Value::try_u64).ok_or_else(|| {
                    teaql_core::EntityError::new(
                        entity_name,
                        "forward relation owner is missing its u64 id",
                    )
                })?;
                context.decode_compact_entity_option_into_graph(
                    &relation.target_entity,
                    child_records,
                    root,
                    graph,
                    entity_name,
                    owner_id,
                    &relation.name,
                )?;
                continue;
            }

            for child in child_records {
                let id = child.get("id").and_then(Value::try_u64).ok_or_else(|| {
                    teaql_core::EntityError::new(
                        &relation.target_entity,
                        "loaded relation is missing its u64 id",
                    )
                })?;
                if installed.insert((relation.target_entity.clone(), id)) {
                    context.decode_compact_entity_into_graph(
                        &relation.target_entity,
                        child,
                        root,
                        graph,
                    )?;
                }
            }
            let mut shapes = teaql_core::RelationShapeCache::default();
            record.mark_relation_loaded(&relation.name, &mut shapes);
        }
        Ok(())
    }

    fn attach_flat_relation_graph(
        &self,
        entity_name: &str,
        rows: &mut [teaql_core::CompactRow],
    ) -> Result<crate::EntityRuntimeState, teaql_core::EntityError> {
        let root = crate::EntityRuntimeState::default();
        let mut graph = crate::EntityGraphBuilder::default();
        let mut installed = BTreeSet::new();
        for row in rows {
            self.flatten_relation_graph(entity_name, row, &root, &mut graph, &mut installed)?;
        }
        root.freeze_graph(graph).map_err(|_| {
            teaql_core::EntityError::new(entity_name, "identity graph was already frozen")
        })?;
        Ok(root)
    }

    pub(super) fn query_behavior(
        &self,
        entity: &str,
    ) -> Option<Arc<dyn EntityDataServiceBehavior>> {
        if self
            .data_service
            .metadata
            .context
            .is_generated_schema_bootstrap()
        {
            return None;
        }
        self.data_service
            .metadata
            .context
            .entity_data_service_behavior(entity)
    }

    pub(super) fn behavior(&self) -> Option<Arc<dyn EntityDataServiceBehavior>> {
        if self
            .data_service
            .metadata
            .context
            .is_generated_schema_bootstrap()
        {
            return None;
        }
        self.data_service
            .metadata
            .context
            .entity_data_service_behavior(&self.entity)
    }

    pub fn entity(&self) -> &str {
        &self.entity
    }

    pub fn select(&self) -> SelectQuery {
        SelectQuery::new(self.entity.clone())
    }

    pub fn insert_command(&self) -> InsertCommand {
        InsertCommand::new(self.entity.clone())
    }

    fn enforce_insert_policy(&self, command: &mut InsertCommand) -> Result<(), RuntimeError> {
        if let Some(policy) = self.data_service.metadata.context.request_policy.as_ref() {
            policy.enforce_insert(self.data_service.metadata.context, command)?;
        }
        Ok(())
    }

    fn enforce_update_policy(&self, command: &mut UpdateCommand) -> Result<(), RuntimeError> {
        if let Some(policy) = self.data_service.metadata.context.request_policy.as_ref() {
            policy.enforce_update(self.data_service.metadata.context, command)?;
        }
        Ok(())
    }

    fn enforce_delete_policy(&self, command: &mut DeleteCommand) -> Result<(), RuntimeError> {
        if let Some(policy) = self.data_service.metadata.context.request_policy.as_ref() {
            policy.enforce_delete(self.data_service.metadata.context, command)?;
        }
        Ok(())
    }

    fn enforce_recover_policy(&self, command: &mut RecoverCommand) -> Result<(), RuntimeError> {
        if let Some(policy) = self.data_service.metadata.context.request_policy.as_ref() {
            policy.enforce_recover(self.data_service.metadata.context, command)?;
        }
        Ok(())
    }

    fn prepare_select_query(&self, query: &SelectQuery) -> Result<SelectQuery, RuntimeError> {
        self.prepare_select_query_owned(query.clone())
    }

    pub(super) fn prepare_select_query_owned(
        &self,
        mut query: SelectQuery,
    ) -> Result<SelectQuery, RuntimeError> {
        let intent = self.request_intent_for(&query)?;
        let scope = query
            .request_scope()
            .cloned()
            .or_else(|| self.request_scope.clone())
            .unwrap_or_else(|| {
                teaql_core::QueryRequestScope::root(query.entity.clone(), intent.clone())
            });
        query = query.with_request_scope(scope);
        query.comment = Some(intent.comment().to_owned());
        query.purpose = Some(intent.purpose().to_owned());
        let mut full_trace = self.trace_context.clone();
        full_trace.extend(query.trace_chain);
        query.trace_chain = full_trace;

        if let Some(behavior) = self.query_behavior(&query.entity) {
            behavior.before_select(self.data_service.metadata.context, &mut query)?;
        }
        if let Some(policy) = self.data_service.metadata.context.request_policy.as_ref() {
            policy.enforce_select(self.data_service.metadata.context, &mut query)?;
        }
        // Ensure local_key fields for relation loads are projected so that
        // enhance_query_relations can match parent rows to child records.
        if !query.relations.is_empty()
            && let Some(descriptor) = self.data_service.metadata.context.entity(&query.entity)
        {
            for load in &query.relations {
                if let Some(relation) = descriptor.relation_by_name(&load.name)
                    && !query.projection.contains(&relation.local_key)
                {
                    query.projection.push(relation.local_key.clone());
                }
            }
        }
        Ok(query)
    }

    fn ensure_entity_identity_projection(&self, query: &mut SelectQuery) {
        // An empty projection means all mapped properties. Once callers use a
        // reduced projection, entity hydration must still retain identity and
        // the optimistic-lock token. Aggregate/DTO paths do not call this
        // helper, so their SQL shape is left untouched.
        if query.projection.is_empty() {
            return;
        }
        let descriptor = match self.data_service.metadata.context.entity(&query.entity) {
            Some(descriptor) => descriptor,
            _ => {
                return;
            }
        };
        if let Some(id) = descriptor.id_property() {
            ensure_projection(query, &id.name);
        }
        if let Some(version) = descriptor.version_property() {
            ensure_projection(query, &version.name);
        }
    }

    pub fn prepare_insert_command(
        &self,
        command: &InsertCommand,
    ) -> Result<InsertCommand, RuntimeError> {
        let mut command = command.clone();
        if let Some(behavior) = self.behavior() {
            behavior.before_insert(self.data_service.metadata.context, &mut command)?;
        }
        self.enforce_insert_policy(&mut command)?;

        let entity = self
            .data_service
            .metadata
            .context
            .require_entity(&command.entity)?;
        if let Some(id_property) = entity.id_property() {
            let needs_id = !command.values.contains_key(&id_property.name)
                || is_unassigned_id(command.values.get(&id_property.name));
            if needs_id {
                let id = self
                    .data_service
                    .metadata
                    .context
                    .next_id(&command.entity)?;
                command
                    .values
                    .insert(id_property.name.clone(), Value::U64(id));
            }
        }
        ensure_initial_version(&mut command.values, entity);
        let mut checked_values: crate::EntityValues = command.values.into();
        mark_entity_status(&mut checked_values, CheckObjectStatus::Create);
        let check_result = self
            .data_service
            .metadata
            .context
            .check_and_fix_storage_values_at(
                &command.entity,
                &mut checked_values,
                &crate::ObjectLocation::root(),
            );
        clear_entity_status(&mut checked_values);
        check_result?;
        command.values = checked_values.into();

        Ok(command)
    }

    pub fn update_command(&self, id: impl Into<Value>) -> UpdateCommand {
        UpdateCommand::new(self.entity.clone(), id)
    }

    pub fn prepare_update_command(
        &self,
        command: &UpdateCommand,
    ) -> Result<UpdateCommand, RuntimeError> {
        crate::mutation_version::updated(&command.entity, command.expected_version)?;
        let mut command = command.clone();
        if let Some(behavior) = self.behavior() {
            behavior.before_update(self.data_service.metadata.context, &mut command)?;
        }
        crate::mutation_version::updated(&command.entity, command.expected_version)?;
        self.enforce_update_policy(&mut command)?;
        crate::mutation_version::updated(&command.entity, command.expected_version)?;

        Ok(command)
    }

    pub fn delete_command(&self, id: impl Into<Value>) -> DeleteCommand {
        DeleteCommand::new(self.entity.clone(), id)
    }

    pub fn recover_command(&self, id: impl Into<Value>, expected_version: i64) -> RecoverCommand {
        RecoverCommand::new(self.entity.clone(), id, expected_version)
    }

    pub(crate) async fn fetch_all_internal(
        &self,
        query: &SelectQuery,
    ) -> Result<Vec<teaql_core::CompactRow>, DataServiceError<E::Error>> {
        let query = self
            .prepare_select_query(query)
            .map_err(DataServiceError::Runtime)?;
        let query = query
            .prepare_for_list()
            .map_err(|message| DataServiceError::Runtime(RuntimeError::Graph(message)))?;
        if query.continuous_page_fetch.is_none()
            && query.object_group_bys.is_empty()
            && query.child_enhancements.is_empty()
            && query.relations.is_empty()
        {
            let query = self
                .prepare_nested_statistical_layers(query)
                .map_err(DataServiceError::Runtime)?;
            return self.fetch_prepared_query_owned(query).await;
        }
        self.fetch_prepared_all(&query).await
    }

    async fn fetch_all_owned_internal(
        &self,
        query: SelectQuery,
    ) -> Result<Vec<teaql_core::CompactRow>, DataServiceError<E::Error>> {
        let query = self
            .prepare_select_query_owned(query)
            .map_err(DataServiceError::Runtime)?
            .prepare_for_list()
            .map_err(|message| DataServiceError::Runtime(RuntimeError::Graph(message)))?;
        if query.continuous_page_fetch.is_none()
            && query.object_group_bys.is_empty()
            && query.child_enhancements.is_empty()
            && query.relations.is_empty()
        {
            let query = self
                .prepare_nested_statistical_layers(query)
                .map_err(DataServiceError::Runtime)?;
            return self.fetch_prepared_query_owned(query).await;
        }
        self.fetch_prepared_all(&query).await
    }

    pub(crate) async fn fetch_compact_all_internal(
        &self,
        query: SelectQuery,
    ) -> Result<Vec<teaql_core::CompactRow>, DataServiceError<E::Error>> {
        let query = self
            .prepare_select_query_owned(query)
            .map_err(DataServiceError::Runtime)?;
        // Framework-owned relation/statistical populations are not outer pages.
        // Keep an explicit business slice, but never invent a 10,000-row cutoff.
        // Relation probes build a fresh, runtime-owned query for every foreign key.
        // Keep that ownership all the way into the provider when no runtime
        // enhancement needs to retain the query. Going through
        // `fetch_prepared_all(&query)` cloned the complete SelectQuery (including
        // projections and expression trees) twice for every probe.
        if query.continuous_page_fetch.is_none()
            && query.relation_aggregates.is_empty()
            && query.object_group_bys.is_empty()
            && query.child_enhancements.is_empty()
            && query.relations.is_empty()
        {
            let query = self
                .prepare_nested_statistical_layers(query)
                .map_err(DataServiceError::Runtime)?;
            return self.fetch_prepared_query_owned(query).await;
        }
        self.fetch_prepared_all_with_aggregates(&query, &[], false)
            .await
    }

    async fn prepare_continuous_page(
        &self,
        query: SelectQuery,
    ) -> (SelectQuery, Option<ContinuousPageExecution>) {
        if self
            .data_service
            .metadata
            .context
            .bound_transaction
            .is_some()
        {
            return (query, None);
        }
        let options = match query.continuous_page_fetch.as_ref() {
            Some(options) => options,
            _ => {
                self.data_service
                    .metadata
                    .context
                    .observe_continuous_page("DISABLED", None);
                return (query, None);
            }
        };
        let slice = match query.slice.as_ref() {
            Some(slice) => slice,
            _ => {
                self.data_service
                    .metadata
                    .context
                    .observe_continuous_page("OFFSET_FALLBACK:INVALID_SLICE", None);
                return (query, None);
            }
        };
        let page_size = match slice.limit {
            Some(page_size) => page_size,
            _ => {
                self.data_service
                    .metadata
                    .context
                    .observe_continuous_page("OFFSET_FALLBACK:INVALID_SLICE", None);
                return (query, None);
            }
        };
        if query.partition_by.is_some()
            || !query.aggregates.is_empty()
            || !query.group_by.is_empty()
        {
            self.data_service
                .metadata
                .context
                .observe_continuous_page("OFFSET_FALLBACK:UNSUPPORTED_QUERY_SHAPE", None);
            return (query, None);
        }
        if query.order_by.len() != 1
            || query.order_by[0].field != "id"
            || query.order_by[0].expr.is_some()
        {
            self.data_service
                .metadata
                .context
                .observe_continuous_page("OFFSET_FALLBACK:ORDER_NOT_SEEKABLE_ID", None);
            return (query, None);
        }
        let direction = query.order_by[0].direction;
        let query_key = self.continuous_page_query_key(&query, &options.namespace);
        let execution = ContinuousPageExecution {
            query_key: query_key.clone(),
            direction,
            page_size,
            original_offset: slice.offset,
            ttl_seconds: options.ttl_seconds,
            optimized: false,
            seek_cursor_id: None,
        };
        if slice.offset == 0 {
            self.data_service
                .metadata
                .context
                .observe_continuous_page("OFFSET_FALLBACK:FIRST_PAGE", None);
            return (query, Some(execution));
        }
        let cursor = match self
            .data_service
            .metadata
            .context
            .continuous_page_cursor_store()
            .get(&query_key, slice.offset)
            .await
        {
            Ok(Some(cursor)) => cursor,
            Ok(None) => {
                self.data_service
                    .metadata
                    .context
                    .observe_continuous_page("OFFSET_FALLBACK:CACHE_MISS", None);
                return (query, Some(execution));
            }
            Err(_) => {
                self.data_service
                    .metadata
                    .context
                    .observe_continuous_page("OFFSET_FALLBACK:STORE_UNAVAILABLE", None);
                return (query, Some(execution));
            }
        };
        if cursor.entity != query.entity
            || cursor.direction != direction
            || cursor.page_size != page_size
            || cursor.next_offset != slice.offset
            || cursor.expires_at <= SystemTime::now()
        {
            self.data_service
                .metadata
                .context
                .observe_continuous_page("OFFSET_FALLBACK:CURSOR_INVALID", None);
            return (query, Some(execution));
        }
        let mut optimized = query;
        optimized.slice.as_mut().expect("validated slice").offset = 0;
        optimized = optimized.and_filter(match direction {
            SortDirection::Asc => Expr::gt("id", cursor.boundary.clone()),
            SortDirection::Desc => Expr::lt("id", cursor.boundary.clone()),
        });
        let seek_cursor_id = cursor.cursor_id;
        self.data_service
            .metadata
            .context
            .observe_continuous_page("CURSOR_SEEK", Some(seek_cursor_id.clone()));
        (
            optimized,
            Some(ContinuousPageExecution {
                optimized: true,
                seek_cursor_id: Some(seek_cursor_id),
                ..execution
            }),
        )
    }

    async fn register_continuous_page(
        &self,
        execution: &Option<ContinuousPageExecution>,
        rows: &[teaql_core::CompactRow],
    ) {
        let execution = match execution {
            Some(execution) => execution,
            _ => return,
        };
        if rows.len() as u64 != execution.page_size {
            return;
        }
        let boundary = match rows.last().and_then(|row| row.get("id")).cloned() {
            Some(boundary) => boundary,
            _ => {
                return;
            }
        };
        let cursor_id = format!(
            "cpg_{:x}",
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        );
        let cursor = ContinuousPageCursor {
            cursor_id,
            query_key: execution.query_key.clone(),
            entity: self.entity.clone(),
            direction: execution.direction,
            boundary,
            page_size: execution.page_size,
            next_offset: execution.original_offset + rows.len() as u64,
            expires_at: SystemTime::now() + Duration::from_secs(execution.ttl_seconds),
        };
        if self
            .data_service
            .metadata
            .context
            .continuous_page_cursor_store()
            .put(cursor)
            .await
            .is_err()
        {
            self.data_service
                .metadata
                .context
                .observe_continuous_page("OFFSET_FALLBACK:STORE_UNAVAILABLE", None);
            return;
        }
        if execution.optimized {
            self.data_service
                .metadata
                .context
                .observe_continuous_page("CURSOR_SEEK", execution.seek_cursor_id.clone());
            return;
        }
        self.data_service
            .metadata
            .context
            .observe_continuous_page("OFFSET_FALLBACK:FIRST_PAGE", None);
    }

    fn continuous_page_query_key(&self, query: &SelectQuery, namespace: &str) -> String {
        let mut normalized = query.clone();
        if let Some(slice) = normalized.slice.as_mut() {
            slice.offset = 0;
        }
        normalized.comment = None;
        normalized.clear_request_scope();
        normalized.trace_chain.clear();
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        namespace.hash(&mut hasher);
        format!("{normalized:?}").hash(&mut hasher);
        self.data_service
            .metadata
            .context
            .user_identifier()
            .hash(&mut hasher);
        format!("teaql:continuous-page:v1:{:016x}", hasher.finish())
    }

    fn id_set_query_key(&self, query: &SelectQuery, namespace: &str) -> String {
        let mut normalized = query.clone();
        normalized.slice = None;
        normalized.projection.clear();
        normalized.expr_projection.clear();
        normalized.relations.clear();
        normalized.child_enhancements.clear();
        normalized.object_group_bys.clear();
        normalized.comment = None;
        normalized.clear_request_scope();
        normalized.trace_chain.clear();
        normalized.id_set_pagination = None;
        normalized.continuous_page_fetch = None;
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        namespace.hash(&mut hasher);
        format!("{normalized:?}").hash(&mut hasher);
        self.data_service
            .metadata
            .context
            .user_identifier()
            .hash(&mut hasher);
        if let Some(root) = self.data_service.metadata.context.active_root_ref() {
            root.entity_type.hash(&mut hasher);
            root.id.hash(&mut hasher);
        }
        format!("teaql:id-set:v1:{:016x}", hasher.finish())
    }

    async fn prepare_id_set_page(
        &self,
        mut query: SelectQuery,
    ) -> Result<(SelectQuery, Option<u64>), DataServiceError<E::Error>> {
        if self
            .data_service
            .metadata
            .context
            .bound_transaction
            .is_some()
        {
            return Ok((query, None));
        }
        let options = match query.id_set_pagination.clone() {
            Some(options) => options,
            _ => {
                self.data_service
                    .metadata
                    .context
                    .observe_id_set("ID_SET_DISABLED", None);
                return Ok((query, None));
            }
        };
        let slice = match query.slice {
            Some(slice) => slice,
            _ => {
                self.data_service
                    .metadata
                    .context
                    .observe_id_set("ID_SET_FALLBACK_UNSUPPORTED_SHAPE", None);
                return Ok((query, None));
            }
        };
        let _page_size = match slice.limit {
            Some(_page_size) => _page_size,
            _ => {
                self.data_service
                    .metadata
                    .context
                    .observe_id_set("ID_SET_FALLBACK_UNSUPPORTED_SHAPE", None);
                return Ok((query, None));
            }
        };
        if query.continuous_page_fetch.is_some()
            || query.partition_by.is_some()
            || !query.aggregates.is_empty()
            || !query.group_by.is_empty()
            || query.having.is_some()
            || query.raw_sql.is_some()
            || query.order_by.iter().any(|order| order.expr.is_some())
        {
            self.data_service
                .metadata
                .context
                .observe_id_set("ID_SET_FALLBACK_UNSUPPORTED_SHAPE", None);
            return Ok((query, None));
        }

        // A unique final key makes the retained order deterministic even when
        // the caller's preceding sort fields contain ties.
        if !query
            .order_by
            .iter()
            .any(|order| order.field == "id" && order.expr.is_none())
        {
            query = query.order_asc("id");
        }

        let query_key = self.id_set_query_key(&query, &options.namespace);
        let retained = match self
            .data_service
            .metadata
            .context
            .id_set_store()
            .get(&query_key)
            .await
        {
            Ok(Some(retained)) => {
                self.data_service
                    .metadata
                    .context
                    .observe_id_set("ID_SET_HIT", Some(retained.ids.len() as u64));
                retained
            }
            Ok(None) => {
                let build_lock = self
                    .data_service
                    .metadata
                    .context
                    .id_set_build_lock(&query_key);
                let _build_guard = build_lock.lock().await;
                match self
                    .data_service
                    .metadata
                    .context
                    .id_set_store()
                    .get(&query_key)
                    .await
                {
                    Ok(Some(retained)) => {
                        self.data_service
                            .metadata
                            .context
                            .observe_id_set("ID_SET_HIT", Some(retained.ids.len() as u64));
                        return self.id_set_page_query(query, slice, retained);
                    }
                    Ok(None) => {}
                    Err(_) => {
                        self.data_service
                            .metadata
                            .context
                            .observe_id_set("ID_SET_FALLBACK_STORE_UNAVAILABLE", None);
                        return Ok((query, None));
                    }
                }
                let mut id_query = query.clone();
                id_query.projection.clear();
                id_query.projection.push("id".to_owned());
                id_query.expr_projection.clear();
                id_query.relations.clear();
                id_query.child_enhancements.clear();
                id_query.dynamic_properties.clear();
                id_query.raw_projections.clear();
                id_query.object_group_bys.clear();
                id_query.id_set_pagination = None;
                id_query.continuous_page_fetch = None;
                id_query.hard_limit = options.max_ids.saturating_add(1);
                id_query.slice = Some(teaql_core::Slice {
                    offset: 0,
                    limit: Some(options.max_ids.saturating_add(1)),
                });
                let intent = self
                    .request_intent_for(&id_query)
                    .map_err(DataServiceError::Runtime)?;
                let parent = query
                    .request_scope()
                    .cloned()
                    .or_else(|| self.request_scope.clone())
                    .unwrap_or_else(|| {
                        teaql_core::QueryRequestScope::root(query.entity.clone(), intent)
                    });
                let helper = parent
                    .derive_helper(
                        &query.entity,
                        format!("collect {} IDs for pagination", query.entity),
                    )
                    .map_err(|error| DataServiceError::Runtime(error.into()))?;
                id_query = id_query.with_request_scope(helper);
                let rows = self.fetch_prepared_query_owned(id_query).await?;
                let mut ids = Vec::with_capacity(rows.len());
                for row in rows {
                    let id = match row.get("id").and_then(Value::try_u64) {
                        Some(id) => id,
                        _ => {
                            self.data_service
                                .metadata
                                .context
                                .observe_id_set("ID_SET_FALLBACK_UNSUPPORTED_SHAPE", None);
                            return Ok((query, None));
                        }
                    };
                    ids.push(id);
                }
                if ids.len() as u64 > options.max_ids {
                    self.data_service.metadata.context.observe_id_set(
                        "ID_SET_FALLBACK_LIMIT_EXCEEDED",
                        Some(options.max_ids.saturating_add(1)),
                    );
                    return Ok((query, None));
                }
                let retained = RetainedIdSet {
                    query_key: query_key.clone(),
                    ids: std::sync::Arc::new(ids),
                    expires_at: SystemTime::now() + Duration::from_secs(options.ttl_seconds),
                };
                if self
                    .data_service
                    .metadata
                    .context
                    .id_set_store()
                    .put(retained.clone())
                    .await
                    .is_err()
                {
                    self.data_service
                        .metadata
                        .context
                        .observe_id_set("ID_SET_FALLBACK_STORE_UNAVAILABLE", None);
                    return Ok((query, None));
                }
                self.data_service
                    .metadata
                    .context
                    .observe_id_set("ID_SET_BUILD", Some(retained.ids.len() as u64));
                retained
            }
            Err(_) => {
                self.data_service
                    .metadata
                    .context
                    .observe_id_set("ID_SET_FALLBACK_STORE_UNAVAILABLE", None);
                return Ok((query, None));
            }
        };

        self.id_set_page_query(query, slice, retained)
    }

    fn id_set_page_query(
        &self,
        mut query: SelectQuery,
        slice: teaql_core::Slice,
        retained: RetainedIdSet,
    ) -> Result<(SelectQuery, Option<u64>), DataServiceError<E::Error>> {
        let page_size = slice.limit.expect("validated ID set page size");
        let start = usize::try_from(slice.offset).unwrap_or(usize::MAX);
        let page_size = usize::try_from(page_size).unwrap_or(usize::MAX);
        let end = start.saturating_add(page_size).min(retained.ids.len());
        let page_ids = retained
            .ids
            .get(start..end)
            .unwrap_or_default()
            .iter()
            .copied()
            .map(Value::U64)
            .collect::<Vec<_>>();
        let (limit, filter) = match page_ids.as_slice() {
            [] => (0, Expr::value(false)),
            _ => (page_size as u64, Expr::in_list("id", page_ids)),
        };
        query.slice = Some(teaql_core::Slice {
            offset: 0,
            limit: Some(limit),
        });
        query.id_set_pagination = None;
        query = query.and_filter(filter);
        Ok((query, Some(retained.ids.len() as u64)))
    }

    /// Fetch root records from the provider cursor without materializing them.
    /// Relation and aggregate enhancement needs a separate batched protocol and
    /// is rejected here instead of silently returning incomplete entities.
    pub(crate) async fn fetch_stream_internal(
        &self,
        query: &SelectQuery,
    ) -> Result<
        std::pin::Pin<
            Box<
                dyn futures_core::Stream<
                        Item = Result<teaql_data_service::StreamChunk, DataServiceError<E::Error>>,
                    > + '_,
            >,
        >,
        DataServiceError<E::Error>,
    >
    where
        E: teaql_data_service::StreamQueryExecutor,
    {
        self.fetch_stream_with_source_internal(query, query).await
    }

    async fn fetch_stream_with_source_internal(
        &self,
        query: &SelectQuery,
        diagnostic_source: &SelectQuery,
    ) -> Result<
        std::pin::Pin<
            Box<
                dyn futures_core::Stream<
                        Item = Result<teaql_data_service::StreamChunk, DataServiceError<E::Error>>,
                    > + '_,
            >,
        >,
        DataServiceError<E::Error>,
    >
    where
        E: teaql_data_service::StreamQueryExecutor,
    {
        // The observer owns this scoped service; no reference to a local scope
        // or mutable Context state survives into delayed cursor consumption.
        let scoped = self
            .query_scoped_service_with_source(query, diagnostic_source, &[])
            .map_err(DataServiceError::Runtime)?;
        let query = scoped
            .prepare_select_query(query)
            .map_err(DataServiceError::Runtime)?;
        let query = query
            .prepare_for_list()
            .map_err(|message| DataServiceError::Runtime(RuntimeError::Graph(message)))?;

        if !query.relations.is_empty()
            || !query.child_enhancements.is_empty()
            || !query.object_group_bys.is_empty()
        {
            return Err(DataServiceError::Runtime(RuntimeError::Graph(
                "streaming relation or aggregate enhancement is not supported; stream a root query or use execute_for_list"
                    .to_owned(),
            )));
        }

        // An entity stream can still contain statistical eligibility operands.
        // Give those children the same ownership and policy preparation as
        // entity lists before opening the physical cursor.
        let query = scoped
            .prepare_nested_statistical_layers(query)
            .map_err(DataServiceError::Runtime)?;

        let chunk_size = query
            .stream_config
            .as_ref()
            .map(|c| c.chunk_size)
            .unwrap_or(1000);

        let capture_metadata = self.data_service.metadata.capture_execution_metadata();
        let request = teaql_data_service::QueryRequest {
            query: query.clone(),
            trace_chain: request_trace(&query, capture_metadata),
            intent: self
                .request_intent_for(&query)
                .map_err(DataServiceError::Runtime)?,
            capture_debug_query: self.data_service.metadata.capture_query_debug(),
            capture_execution_metadata: capture_metadata,
        };

        let chunks = match &query.dynamic_field_selection {
            Some(selection) => {
                let store = self
                    .data_service
                    .executor
                    .dynamic_field_store()
                    .ok_or_else(|| {
                        DataServiceError::Runtime(RuntimeError::DynamicField(
                            teaql_core::dynamic_fields::DynamicFieldError {
                                code: "DYNAMIC_FIELD_STORAGE_UNSUPPORTED",
                                field: query.entity.clone(),
                            },
                        ))
                    })?;
                let plan = self
                    .data_service
                    .metadata
                    .context
                    .prepare_dynamic_field_stream(store, &query.entity, selection, &request.intent)
                    .map_err(|error| {
                        DataServiceError::Runtime(RuntimeError::DynamicField(error))
                    })?;
                let observer = capture_metadata.then(|| {
                    std::sync::Arc::new(move |metadata| scoped.record_query_metadata(&metadata))
                        as teaql_data_service::ExecutionObserver<'_>
                });
                self.data_service
                    .executor
                    .query_stream_with_dynamic_fields(request, chunk_size, plan, observer)
                    .map_err(|error| DataServiceError::Runtime(RuntimeError::DynamicField(error)))?
            }
            _ => match capture_metadata {
                true => self.data_service.executor.query_stream_observed(
                    request,
                    chunk_size,
                    std::sync::Arc::new(move |metadata| scoped.record_query_metadata(&metadata)),
                ),
                false => self.data_service.executor.query_stream(request, chunk_size),
            },
        };
        use futures_util::StreamExt;
        let property_definitions = query.dynamic_property_definitions.clone();
        Ok(Box::pin(chunks.map(move |item| {
            item.map(|mut chunk| {
                if let Some(definitions) = &property_definitions {
                    teaql_core::CompactRow::attach_dynamic_property_definitions(
                        &mut chunk.rows,
                        definitions.clone(),
                    );
                }
                chunk
            })
            .map_err(DataServiceError::Executor)
        })))
    }

    async fn fetch_prepared_all(
        &self,
        query: &SelectQuery,
    ) -> Result<Vec<teaql_core::CompactRow>, DataServiceError<E::Error>> {
        self.fetch_prepared_all_with_aggregates(query, &[], true)
            .await
    }

    async fn fetch_prepared_all_with_aggregates(
        &self,
        query: &SelectQuery,
        relation_aggregates: &[RelationAggregate],
        outer_materialization: bool,
    ) -> Result<Vec<teaql_core::CompactRow>, DataServiceError<E::Error>> {
        if !query.relation_aggregates.is_empty() {
            let mut execution = query.clone();
            let mut combined = std::mem::take(&mut execution.relation_aggregates);
            // Generated root requests also pass these selections explicitly;
            // execute each identical declaration once, not once per transport.
            for aggregate in relation_aggregates {
                if !combined.contains(aggregate) {
                    combined.push(aggregate.clone());
                }
            }
            return Box::pin(self.fetch_prepared_all_with_aggregates(
                &execution,
                &combined,
                outer_materialization,
            ))
            .await;
        }
        if self.request_intent.is_none() {
            return Box::pin(
                self.query_scoped_service_with_aggregates(query, relation_aggregates)
                    .map_err(DataServiceError::Runtime)?
                    .fetch_prepared_all_with_aggregates(
                        query,
                        relation_aggregates,
                        outer_materialization,
                    ),
            )
            .await;
        }
        // Facet result queries enter through the ordinary list facade but retain
        // an execution-owned child request scope. They are nested populations,
        // not a fresh user page. No caller-supplied wire flag controls this.
        let nested_scope = query
            .request_scope()
            .is_some_and(|scope| scope.parent_request().is_some());
        let query = match outer_materialization && !nested_scope {
            true => query
                .clone()
                .prepare_for_list()
                .map_err(|message| DataServiceError::Runtime(RuntimeError::Graph(message)))?,
            false => query.clone(),
        };
        if query.requires_statistical_plan() {
            if !relation_aggregates.is_empty()
                || !query.relations.is_empty()
                || !query.child_enhancements.is_empty()
                || query.continuous_page_fetch.is_some()
            {
                return Err(DataServiceError::Runtime(RuntimeError::Graph(
                    "layered statistics cannot use entity-row enhancements".into(),
                )));
            }
            let query = self
                .prepare_statistical_layers(query)
                .map_err(DataServiceError::Runtime)?;
            return Box::pin(self.fetch_prepared_query(&query)).await;
        }
        let query = self
            .prepare_nested_statistical_layers(query)
            .map_err(DataServiceError::Runtime)?;
        if relation_aggregates.is_empty()
            && query.continuous_page_fetch.is_none()
            && query.object_group_bys.is_empty()
            && query.child_enhancements.is_empty()
            && query.relations.is_empty()
        {
            return self.fetch_prepared_query(&query).await;
        }
        let (execution_query, continuous) = self.prepare_continuous_page(query).await;
        let mut rows = self.fetch_prepared_query(&execution_query).await?;
        // Aggregate assembly uses decoded scalar membership, never the result
        // of forward hydration or an alias written by another aggregate.
        let aggregate_keys = self
            .relation_aggregate_key_rows(&rows, relation_aggregates)
            .map_err(DataServiceError::Runtime)?;
        self.enhance_object_group_bys_internal(
            &mut rows,
            &execution_query.object_group_bys,
            &execution_query.trace_chain,
        )
        .await?;
        self.enhance_child_queries_internal(
            &mut rows,
            &execution_query.child_enhancements,
            &execution_query.trace_chain,
        )
        .await?;
        self.enhance_query_relations_internal(&mut rows, &execution_query)
            .await?;
        self.enhance_relation_aggregates_internal(
            &mut rows,
            &aggregate_keys,
            relation_aggregates,
            execution_query.aggregation_cache,
            &execution_query.trace_chain,
        )
        .await?;
        self.register_continuous_page(&continuous, &rows).await;
        Ok(rows)
    }

    async fn fetch_prepared_query(
        &self,
        query: &SelectQuery,
    ) -> Result<Vec<teaql_core::CompactRow>, DataServiceError<E::Error>> {
        if let Some(options) = query.aggregation_cache.filter(|options| options.enabled) {
            if let Some(cache) = self
                .data_service
                .metadata
                .context
                .get_resource::<Arc<dyn AggregationCacheBackend>>()
            {
                return self
                    .fetch_prepared_query_with_cache(query, options, cache.as_ref())
                    .await;
            }
            if let Some(cache) = self
                .data_service
                .metadata
                .context
                .get_resource::<InMemoryAggregationCache>()
            {
                return self
                    .fetch_prepared_query_with_cache(query, options, cache)
                    .await;
            }
        }
        let capture_metadata = self.data_service.metadata.capture_execution_metadata();
        let request = teaql_data_service::QueryRequest {
            query: query.clone(),
            trace_chain: request_trace(query, capture_metadata),
            intent: self
                .request_intent_for(query)
                .map_err(DataServiceError::Runtime)?,
            capture_debug_query: self.data_service.metadata.capture_query_debug(),
            capture_execution_metadata: capture_metadata,
        };
        let res = self
            .data_service
            .executor
            .query_observed(request, self.query_diagnostic_observer())
            .await
            .map_err(DataServiceError::Executor)?;
        self.record_query_metadata(&res.metadata);
        let mut rows = res.rows;
        if let Some(definitions) = &query.dynamic_property_definitions {
            teaql_core::CompactRow::attach_dynamic_property_definitions(
                &mut rows,
                definitions.clone(),
            );
        }
        Ok(rows)
    }

    async fn fetch_prepared_query_owned(
        &self,
        mut query: SelectQuery,
    ) -> Result<Vec<teaql_core::CompactRow>, DataServiceError<E::Error>> {
        if query
            .aggregation_cache
            .is_some_and(|options| options.enabled)
        {
            // Cache lookup/telemetry state belongs only to an enabled cache.
            // Keeping this awaited future inline inflates every ordinary read.
            return Box::pin(self.fetch_prepared_query(&query)).await;
        }
        let property_definitions = query.dynamic_property_definitions.clone();
        let capture_metadata = self.data_service.metadata.capture_execution_metadata();
        let trace_chain = take_request_trace(&mut query, capture_metadata);
        let request = teaql_data_service::QueryRequest {
            trace_chain,
            intent: self
                .request_intent_for(&query)
                .map_err(DataServiceError::Runtime)?,
            capture_debug_query: self.data_service.metadata.capture_query_debug(),
            capture_execution_metadata: capture_metadata,
            query,
        };
        let res = self
            .data_service
            .executor
            .query_observed(request, self.query_diagnostic_observer())
            .await
            .map_err(DataServiceError::Executor)?;
        self.record_query_metadata(&res.metadata);
        let mut rows = res.rows;
        if let Some(definitions) = property_definitions {
            teaql_core::CompactRow::attach_dynamic_property_definitions(&mut rows, definitions);
        }
        Ok(rows)
    }

    pub(crate) async fn fetch_prepared_compact_owned(
        &self,
        mut query: SelectQuery,
    ) -> Result<Vec<teaql_core::CompactRow>, DataServiceError<E::Error>> {
        let property_definitions = query.dynamic_property_definitions.clone();
        let capture_metadata = self.data_service.metadata.capture_execution_metadata();
        let trace_chain = take_request_trace(&mut query, capture_metadata);
        let request = teaql_data_service::QueryRequest {
            trace_chain,
            intent: self
                .request_intent_for(&query)
                .map_err(DataServiceError::Runtime)?,
            capture_debug_query: self.data_service.metadata.capture_query_debug(),
            capture_execution_metadata: capture_metadata,
            query,
        };
        let result = self
            .data_service
            .executor
            .query_observed(request, self.query_diagnostic_observer())
            .await
            .map_err(DataServiceError::Executor)?;
        self.record_query_metadata(&result.metadata);
        let mut rows = result.rows;
        if let Some(definitions) = property_definitions {
            teaql_core::CompactRow::attach_dynamic_property_definitions(&mut rows, definitions);
        }
        Ok(rows)
    }

    async fn fetch_prepared_query_with_cache(
        &self,
        query: &SelectQuery,
        options: AggregationCacheOptions,
        cache: &dyn AggregationCacheBackend,
    ) -> Result<Vec<teaql_core::CompactRow>, DataServiceError<E::Error>> {
        let key = aggregation_cache_key(
            cache.namespace(),
            &aggregation_cache_namespace(&query.entity),
            query,
        );
        let scope = self.data_service.metadata.context.start_runtime_operation(
            crate::RuntimeOperation::new("cache", format!("{}.aggregation.get", query.entity))
                .attribute("teaql.cache.operation", "get"),
        );
        let result = scope
            .run(async {
                if let Some(rows) = cache.get(&key, options.cache_expired_millis) {
                    if let Some(intent) = &self.query_log_intent {
                        // Reconstruct from the current query/compiler without a
                        // DB call. Never retain raw intent in a shared row cache,
                        // and never synthesize a SQL-success log for a cache hit.
                        let source = self.data_service.executor.query_log_intent(query);
                        intent
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .extend(&source);
                    }
                    return Ok((rows, "hit"));
                }
                let request = teaql_data_service::QueryRequest {
                    query: query.clone(),
                    trace_chain: query.trace_chain.clone(),
                    intent: self
                        .request_intent_for(query)
                        .map_err(DataServiceError::Runtime)?,
                    capture_debug_query: self.data_service.metadata.capture_query_debug(),
                    capture_execution_metadata: self
                        .data_service
                        .metadata
                        .capture_execution_metadata(),
                };
                let provider_kind = std::any::type_name::<E>().to_owned();
                let provider_scope = self.data_service.metadata.context.start_runtime_operation(
                    crate::RuntimeOperation::new("provider", format!("{provider_kind}.query"))
                        .attribute("teaql.provider.kind", provider_kind)
                        .attribute("teaql.provider.operation", "query"),
                );
                let provider_result = provider_scope
                    .run(
                        self.data_service.metadata.context.observe_sql_statements(
                            self.data_service
                                .executor
                                .query_observed(request, self.query_diagnostic_observer()),
                        ),
                    )
                    .await;
                let res = match provider_result {
                    Ok(value) => {
                        provider_scope.success(std::collections::BTreeMap::new());
                        value
                    }
                    Err(error) => {
                        provider_scope.failure("data_service_error");
                        return Err(DataServiceError::Executor(error));
                    }
                };
                self.record_query_metadata(&res.metadata);
                let rows = res.rows;
                cache.put(key, rows.clone());
                Ok((rows, "miss"))
            })
            .await;
        match result {
            Ok((mut rows, cache_result)) => {
                scope.success(std::collections::BTreeMap::from([(
                    "teaql.cache.result".to_owned(),
                    crate::RuntimeAttributeValue::from(cache_result),
                )]));
                if let Some(definitions) = &query.dynamic_property_definitions {
                    teaql_core::CompactRow::attach_dynamic_property_definitions(
                        &mut rows,
                        definitions.clone(),
                    );
                }
                Ok(rows)
            }
            Err(error) => {
                scope.failure("cache_load_error");
                Err(error)
            }
        }
    }

    pub(crate) async fn fetch_all_with_relation_aggregates_internal(
        &self,
        query: &SelectQuery,
        relation_aggregates: &[RelationAggregate],
    ) -> Result<Vec<teaql_core::CompactRow>, DataServiceError<E::Error>> {
        if self.request_intent.is_none() {
            return Box::pin(
                self.query_scoped_service_with_aggregates(query, relation_aggregates)
                    .map_err(DataServiceError::Runtime)?
                    .fetch_all_with_relation_aggregates_internal(query, relation_aggregates),
            )
            .await;
        }
        let query = self
            .prepare_select_query(query)
            .map_err(DataServiceError::Runtime)?;

        self.fetch_prepared_all_with_aggregates(&query, relation_aggregates, true)
            .await
    }

    pub(crate) async fn fetch_smart_list_internal(
        &self,
        query: &SelectQuery,
    ) -> Result<SmartList<teaql_core::CompactRow>, DataServiceError<E::Error>> {
        let query = self
            .prepare_select_query(query)
            .map_err(DataServiceError::Runtime)?;

        if !query.object_group_bys.is_empty()
            || !query.child_enhancements.is_empty()
            || !query.relations.is_empty()
            || !query.relation_aggregates.is_empty()
            || query.continuous_page_fetch.is_some()
        {
            // A row-shaped SmartList is not permission to discard requested
            // relation/group enhancements. Keep the ordinary compact fast path
            // below, and box the rich future so it cannot inflate every caller.
            return Box::pin(self.fetch_prepared_all(&query))
                .await
                .map(SmartList::from);
        }

        self.fetch_prepared_compact_owned(query)
            .await
            .map(SmartList::from)
    }

    pub(crate) async fn fetch_smart_list_with_relation_aggregates_internal(
        &self,
        query: &SelectQuery,
        relation_aggregates: &[RelationAggregate],
    ) -> Result<SmartList<teaql_core::CompactRow>, DataServiceError<E::Error>> {
        self.fetch_all_with_relation_aggregates_internal(query, relation_aggregates)
            .await
            .map(SmartList::from)
    }

    pub(crate) async fn fetch_entities_internal<T>(
        &self,
        query: &SelectQuery,
    ) -> Result<SmartList<T>, DataServiceError<E::Error>>
    where
        T: Entity,
    {
        let scoped = match query.dynamic_field_selection.is_some() && self.request_intent.is_none()
        {
            true => Some(Box::new(
                self.query_scoped_service(query)
                    .map_err(DataServiceError::Runtime)?,
            )),
            false => None,
        };
        let service = scoped.as_deref().unwrap_or(self);
        let mut query = service
            .prepare_select_query(query)
            .map_err(DataServiceError::Runtime)?;
        self.ensure_entity_identity_projection(&mut query);

        let selection = query.dynamic_field_selection.clone();
        let rows = service.fetch_prepared_compact_owned(query).await?;
        let root = crate::EntityRuntimeState::default();
        let decoded = match selection.as_ref().filter(|_| !rows.is_empty()) {
            Some(selection) => {
                service
                    .decode_with_dynamic_fields::<T>(rows, &root, selection)
                    .await
            }
            _ => decode_compact_rows::<T>(rows, &root).map_err(DataServiceError::Entity),
        };
        decoded.map(SmartList::from)
    }

    pub(crate) async fn fetch_entities_with_relation_aggregates_internal<T>(
        &self,
        query: &SelectQuery,
        relation_aggregates: &[RelationAggregate],
    ) -> Result<SmartList<T>, DataServiceError<E::Error>>
    where
        T: Entity,
    {
        let scoped = match query.dynamic_field_selection.is_some() && self.request_intent.is_none()
        {
            true => Some(Box::new(
                self.query_scoped_service_with_aggregates(query, relation_aggregates)
                    .map_err(DataServiceError::Runtime)?,
            )),
            false => None,
        };
        let service = scoped.as_deref().unwrap_or(self);
        let mut query = query.clone();
        self.ensure_entity_identity_projection(&mut query);
        let root = crate::EntityRuntimeState::default();
        let rows = service
            .fetch_all_with_relation_aggregates_internal(&query, relation_aggregates)
            .await?;
        let decoded = match query
            .dynamic_field_selection
            .as_ref()
            .filter(|_| !rows.is_empty())
        {
            Some(selection) => {
                service
                    .decode_with_dynamic_fields::<T>(rows, &root, selection)
                    .await
            }
            _ => decode_compact_rows::<T>(rows, &root).map_err(DataServiceError::Entity),
        };
        decoded.map(SmartList::from)
    }

    pub(crate) async fn fetch_enhanced_entities_with_relation_aggregates_internal<T>(
        &self,
        query: &SelectQuery,
        relation_aggregates: &[RelationAggregate],
    ) -> Result<SmartList<T>, DataServiceError<E::Error>>
    where
        T: Entity,
    {
        let mut query = self
            .prepare_select_query(query)
            .map_err(DataServiceError::Runtime)?;
        self.ensure_entity_identity_projection(&mut query);
        self.fetch_enhanced_entities_with_relation_aggregates_prepared(query, relation_aggregates)
            .await
    }

    async fn fetch_enhanced_entities_with_relation_aggregates_owned_internal<T>(
        &self,
        query: SelectQuery,
        relation_aggregates: &[RelationAggregate],
    ) -> Result<SmartList<T>, DataServiceError<E::Error>>
    where
        T: Entity,
    {
        let mut query = self
            .prepare_select_query_owned(query)
            .map_err(DataServiceError::Runtime)?;
        self.ensure_entity_identity_projection(&mut query);
        self.fetch_enhanced_entities_with_relation_aggregates_prepared(query, relation_aggregates)
            .await
    }

    async fn decode_simple_query<T: Entity>(
        &self,
        query: SelectQuery,
        total_count: Option<u64>,
        record_disabled_id_set: bool,
    ) -> Result<SmartList<T>, DataServiceError<E::Error>> {
        if record_disabled_id_set {
            self.data_service
                .metadata
                .context
                .observe_id_set("ID_SET_DISABLED", None);
        }
        let selection = query.dynamic_field_selection.clone();
        let query = query
            .prepare_for_list()
            .map_err(|message| DataServiceError::Runtime(RuntimeError::Graph(message)))?;
        let root = crate::EntityRuntimeState::default();
        let query = self
            .prepare_nested_statistical_layers(query)
            .map_err(DataServiceError::Runtime)?;
        let rows = self.fetch_prepared_query_owned(query).await?;
        let decoded = match selection.as_ref().filter(|_| !rows.is_empty()) {
            Some(selection) => {
                self.decode_with_dynamic_fields::<T>(rows, &root, selection)
                    .await
            }
            _ => decode_compact_rows::<T>(rows, &root).map_err(DataServiceError::Entity),
        };
        decoded
            .map(SmartList::from)
            .map(|list| with_total_count(list, total_count))
    }

    fn fetch_enhanced_entities_with_relation_aggregates_prepared<'b, T>(
        &'b self,
        query: SelectQuery,
        relation_aggregates: &'b [RelationAggregate],
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<SmartList<T>, DataServiceError<E::Error>>>
                + Send
                + 'b,
        >,
    >
    where
        T: Entity + 'b,
    {
        // Select the ordinary path before constructing the boxed async state.
        // A branch inside that state still reserves room for the largest graph
        // or ID-set future even when neither feature is requested. An unscoped
        // request must continue through the validated query-intent path below.
        if self.request_intent.is_some()
            && relation_aggregates.is_empty()
            && query.id_set_pagination.is_none()
            && query.relation_aggregates.is_empty()
            && query.continuous_page_fetch.is_none()
            && query.object_group_bys.is_empty()
            && query.child_enhancements.is_empty()
            && query.relations.is_empty()
        {
            return Box::pin(self.decode_simple_query::<T>(query, None, true));
        }
        Box::pin(async move {
            if self.request_intent.is_none() {
                return self
                    .query_scoped_service_with_aggregates(&query, relation_aggregates)
                    .map_err(DataServiceError::Runtime)?
                    .fetch_enhanced_entities_with_relation_aggregates_prepared(
                        query,
                        relation_aggregates,
                    )
                    .await;
            }
            let (mut query, id_set_total_count) = self.prepare_id_set_page(query).await?;
            if id_set_total_count.is_some()
                && query.slice.is_some_and(|slice| slice.limit == Some(0))
            {
                // The retained set already proves this page empty and owns its
                // exact count. Do not compile an empty IN or execute a row query.
                return Ok(with_total_count(SmartList::default(), id_set_total_count));
            }
            if relation_aggregates.is_empty()
                && query.relation_aggregates.is_empty()
                && query.continuous_page_fetch.is_none()
                && query.object_group_bys.is_empty()
                && query.child_enhancements.is_empty()
                && query.relations.is_empty()
            {
                return self
                    .decode_simple_query::<T>(query, id_set_total_count, false)
                    .await;
            }

            let flat_plans = self
                .flat_relation_plans(&query)
                .map_err(DataServiceError::Runtime)?;
            let use_flat_hydration = flat_plans.is_some();
            if use_flat_hydration {
                query.relations.clear();
            }
            let root_query = query;
            if relation_aggregates.is_empty()
                && root_query.relation_aggregates.is_empty()
                && root_query.continuous_page_fetch.is_none()
                && root_query.object_group_bys.is_empty()
                && root_query.child_enhancements.is_empty()
                && let Some((query_plans, behavior_plans)) = flat_plans.as_ref()
            {
                let selection = root_query.dynamic_field_selection.clone();
                let root_entity = root_query.entity.clone();
                let root_trace = root_query.trace_chain.clone();
                let root_query = root_query
                    .prepare_for_list()
                    .map_err(|message| DataServiceError::Runtime(RuntimeError::Graph(message)))?;
                let mut rows = self.fetch_prepared_compact_owned(root_query).await?;
                let root = crate::EntityRuntimeState::default();
                let mut graph = crate::EntityGraphBuilder::default();
                let traced = self
                    .scoped_data_service_internal(root_entity)
                    .with_trace_context(root_trace);
                traced
                    .hydrate_compact_flat_plans_internal(&mut rows, query_plans, &root, &mut graph)
                    .await?;
                traced
                    .hydrate_compact_flat_plans_internal(
                        &mut rows,
                        behavior_plans,
                        &root,
                        &mut graph,
                    )
                    .await?;
                root.freeze_graph(graph).map_err(|_| {
                    DataServiceError::Entity(teaql_core::EntityError::new(
                        T::ENTITY_NAME,
                        "identity graph was already frozen",
                    ))
                })?;
                let decoded = match selection.as_ref().filter(|_| !rows.is_empty()) {
                    Some(selection) => {
                        self.decode_with_dynamic_fields::<T>(rows, &root, selection)
                            .await
                    }
                    _ => decode_compact_rows::<T>(rows, &root).map_err(DataServiceError::Entity),
                };
                return decoded
                    .map(SmartList::from)
                    .map(|list| with_total_count(list, id_set_total_count));
            }
            let mut rows = self
                .fetch_prepared_all_with_aggregates(&root_query, relation_aggregates, true)
                .await?;
            let root = match flat_plans {
                Some((query_plans, behavior_plans)) => {
                    let root = crate::EntityRuntimeState::default();
                    let mut graph = crate::EntityGraphBuilder::default();
                    let traced = self
                        .scoped_data_service_internal(root_query.entity.clone())
                        .with_trace_context(root_query.trace_chain.clone());
                    traced
                        .hydrate_flat_plans_internal(&mut rows, &query_plans, &root, &mut graph)
                        .await?;
                    traced
                        .hydrate_flat_plans_internal(&mut rows, &behavior_plans, &root, &mut graph)
                        .await?;
                    root.freeze_graph(graph).map_err(|_| {
                        DataServiceError::Entity(teaql_core::EntityError::new(
                            &root_query.entity,
                            "identity graph was already frozen",
                        ))
                    })?;
                    root
                }
                _ => {
                    let traced = self
                        .scoped_data_service_internal(root_query.entity.clone())
                        .with_trace_context(root_query.trace_chain.clone());
                    traced.enhance_relations_internal(&mut rows).await?;
                    self.attach_flat_relation_graph(&root_query.entity, &mut rows)
                        .map_err(DataServiceError::Entity)?
                }
            };
            let decoded = match root_query
                .dynamic_field_selection
                .as_ref()
                .filter(|_| !rows.is_empty())
            {
                Some(selection) => {
                    self.decode_with_dynamic_fields::<T>(rows, &root, selection)
                        .await
                }
                _ => decode_compact_rows::<T>(rows, &root).map_err(DataServiceError::Entity),
            };
            decoded
                .map(SmartList::from)
                .map(|list| with_total_count(list, id_set_total_count))
        })
    }

    pub(crate) async fn fetch_enhanced_entities_internal<T>(
        &self,
        query: &SelectQuery,
    ) -> Result<SmartList<T>, DataServiceError<E::Error>>
    where
        T: Entity,
    {
        self.fetch_enhanced_entities_with_relation_aggregates_internal(query, &[])
            .await
    }

    #[doc(hidden)]
    pub async fn fetch_all(
        &self,
        query: &PurposedSelectQuery,
    ) -> Result<Vec<teaql_core::CompactRow>, DataServiceError<E::Error>> {
        let scoped = query
            .diagnostic_source()
            .map(|source| self.query_scoped_service_with_source(query.as_query(), source, &[]))
            .transpose()
            .map_err(DataServiceError::Runtime)?;
        // Keep one await site: duplicating the large hydration future in two
        // branches inflates native callers' stack frames even for ordinary Q.
        self.data_service
            .metadata
            .context
            .observe_data_service_request(self.entity(), async {
                scoped
                    .as_ref()
                    .unwrap_or(self)
                    .fetch_all_internal(query.as_query())
                    .await
            })
            .await
    }

    #[doc(hidden)]
    pub async fn fetch_all_owned(
        &self,
        query: PurposedSelectQuery,
    ) -> Result<Vec<teaql_core::CompactRow>, DataServiceError<E::Error>> {
        let scoped = query
            .diagnostic_source()
            .map(|source| self.query_scoped_service_with_source(query.as_query(), source, &[]))
            .transpose()
            .map_err(DataServiceError::Runtime)?;
        self.data_service
            .metadata
            .context
            .observe_data_service_request(self.entity(), async {
                scoped
                    .as_ref()
                    .unwrap_or(self)
                    .fetch_all_owned_internal(query.into_query())
                    .await
            })
            .await
    }

    #[doc(hidden)]
    pub async fn fetch_stream(
        &self,
        query: &PurposedSelectQuery,
    ) -> Result<
        std::pin::Pin<
            Box<
                dyn futures_core::Stream<
                        Item = Result<teaql_data_service::StreamChunk, DataServiceError<E::Error>>,
                    > + '_,
            >,
        >,
        DataServiceError<E::Error>,
    >
    where
        E: teaql_data_service::StreamQueryExecutor,
    {
        self.data_service
            .metadata
            .context
            .observe_data_service_request(
                self.entity(),
                self.fetch_stream_with_source_internal(
                    query.as_query(),
                    query.diagnostic_source().unwrap_or(query.as_query()),
                ),
            )
            .await
    }

    #[doc(hidden)]
    pub async fn fetch_smart_list(
        &self,
        query: &PurposedSelectQuery,
    ) -> Result<SmartList<teaql_core::CompactRow>, DataServiceError<E::Error>> {
        let scoped = query
            .diagnostic_source()
            .map(|source| self.query_scoped_service_with_source(query.as_query(), source, &[]))
            .transpose()
            .map_err(DataServiceError::Runtime)?;
        self.data_service
            .metadata
            .context
            .observe_data_service_request(self.entity(), async {
                scoped
                    .as_ref()
                    .unwrap_or(self)
                    .fetch_smart_list_internal(query.as_query())
                    .await
            })
            .await
    }

    #[doc(hidden)]
    pub async fn fetch_smart_list_with_relation_aggregates(
        &self,
        query: &PurposedSelectQuery,
        relation_aggregates: &[RelationAggregate],
    ) -> Result<SmartList<teaql_core::CompactRow>, DataServiceError<E::Error>> {
        let scoped = self
            .query_scoped_service_with_source(
                query.as_query(),
                query.diagnostic_source().unwrap_or(query.as_query()),
                relation_aggregates,
            )
            .map_err(DataServiceError::Runtime)?;
        self.data_service
            .metadata
            .context
            .observe_data_service_request(self.entity(), async {
                scoped
                    .fetch_smart_list_with_relation_aggregates_internal(
                        query.as_query(),
                        relation_aggregates,
                    )
                    .await
            })
            .await
    }

    #[doc(hidden)]
    pub async fn fetch_entities<T>(
        &self,
        query: &PurposedSelectQuery,
    ) -> Result<SmartList<T>, DataServiceError<E::Error>>
    where
        T: Entity,
    {
        let scoped = query
            .diagnostic_source()
            .map(|source| self.query_scoped_service_with_source(query.as_query(), source, &[]))
            .transpose()
            .map_err(DataServiceError::Runtime)?;
        self.data_service
            .metadata
            .context
            .observe_data_service_request(self.entity(), async {
                scoped
                    .as_ref()
                    .unwrap_or(self)
                    .fetch_entities_internal(query.as_query())
                    .await
            })
            .await
    }

    #[doc(hidden)]
    pub async fn fetch_enhanced_entities<T>(
        &self,
        query: &PurposedSelectQuery,
    ) -> Result<SmartList<T>, DataServiceError<E::Error>>
    where
        T: Entity,
    {
        let scoped = query
            .diagnostic_source()
            .map(|source| self.query_scoped_service_with_source(query.as_query(), source, &[]))
            .transpose()
            .map_err(DataServiceError::Runtime)?;
        self.data_service
            .metadata
            .context
            .observe_data_service_request(self.entity(), async {
                scoped
                    .as_ref()
                    .unwrap_or(self)
                    .fetch_enhanced_entities_internal(query.as_query())
                    .await
            })
            .await
    }

    #[doc(hidden)]
    pub async fn fetch_enhanced_entities_with_relation_aggregates<T>(
        &self,
        query: &PurposedSelectQuery,
        relation_aggregates: &[RelationAggregate],
    ) -> Result<SmartList<T>, DataServiceError<E::Error>>
    where
        T: Entity,
    {
        let scoped = self
            .query_scoped_service_with_source(
                query.as_query(),
                query.diagnostic_source().unwrap_or(query.as_query()),
                relation_aggregates,
            )
            .map_err(DataServiceError::Runtime)?;
        self.data_service
            .metadata
            .context
            .observe_data_service_request(self.entity(), async {
                scoped
                    .fetch_enhanced_entities_with_relation_aggregates_internal(
                        query.as_query(),
                        relation_aggregates,
                    )
                    .await
            })
            .await
    }

    #[doc(hidden)]
    pub async fn fetch_enhanced_entities_with_relation_aggregates_owned<T>(
        &self,
        query: PurposedSelectQuery,
        relation_aggregates: &[RelationAggregate],
    ) -> Result<SmartList<T>, DataServiceError<E::Error>>
    where
        T: Entity,
    {
        let scoped = self
            .query_scoped_service_with_source(
                query.as_query(),
                query.diagnostic_source().unwrap_or(query.as_query()),
                relation_aggregates,
            )
            .map_err(DataServiceError::Runtime)?;
        self.data_service
            .metadata
            .context
            .observe_data_service_request(self.entity(), async {
                scoped
                    .fetch_enhanced_entities_with_relation_aggregates_owned_internal(
                        query.into_query(),
                        relation_aggregates,
                    )
                    .await
            })
            .await
    }

    pub(crate) async fn insert_internal(
        &self,
        command: &InsertCommand,
    ) -> Result<u64, DataServiceError<E::Error>> {
        let command = self
            .prepare_insert_command(command)
            .map_err(DataServiceError::Runtime)?;
        self.execute_prepared_insert_with_comment(command, self.trace_context.clone())
            .await
    }

    pub(crate) async fn update_internal(
        &self,
        command: &UpdateCommand,
    ) -> Result<u64, DataServiceError<E::Error>> {
        let command = self
            .prepare_update_command(command)
            .map_err(DataServiceError::Runtime)?;
        self.execute_prepared_update_with_comment(command, self.trace_context.clone())
            .await
    }

    pub(crate) async fn delete_internal(
        &self,
        command: &DeleteCommand,
    ) -> Result<u64, DataServiceError<E::Error>> {
        let trace_chain = match command.trace_chain.is_empty() {
            true => self.trace_context.clone(),
            false => command.trace_chain.clone(),
        };
        self.delete_scoped_internal(command, trace_chain).await
    }

    pub(crate) async fn delete_scoped_internal(
        &self,
        command: &DeleteCommand,
        trace_chain: Vec<teaql_core::TraceNode>,
    ) -> Result<u64, DataServiceError<E::Error>> {
        if command.soft_delete {
            crate::mutation_version::deleted(&command.entity, command.expected_version)
                .map_err(DataServiceError::Runtime)?;
        }
        let mut command = command.clone();
        command.trace_chain = trace_chain.clone();
        if let Some(behavior) = self.behavior() {
            behavior
                .before_delete(self.data_service.metadata.context, &mut command)
                .map_err(DataServiceError::Runtime)?;
        }
        if command.soft_delete {
            crate::mutation_version::deleted(&command.entity, command.expected_version)
                .map_err(DataServiceError::Runtime)?;
        }
        self.enforce_delete_policy(&mut command)
            .map_err(DataServiceError::Runtime)?;
        if command.soft_delete {
            crate::mutation_version::deleted(&command.entity, command.expected_version)
                .map_err(DataServiceError::Runtime)?;
        }

        let old_values =
            self.fetch_current_event_row(&command.entity, &command.id, trace_chain.clone())?;
        let affected = self.data_service.delete(&command).await?;

        let mut event = RawAuditEvent::deleted_with_old_values(
            command.entity,
            command.id,
            command.expected_version,
            old_values,
        );
        event.trace_chain = trace_chain;
        self.emit_event(event).map_err(DataServiceError::Runtime)?;
        Ok(affected)
    }

    pub(crate) async fn recover_internal(
        &self,
        command: &RecoverCommand,
    ) -> Result<u64, DataServiceError<E::Error>> {
        crate::mutation_version::recovered(&command.entity, command.expected_version)
            .map_err(DataServiceError::Runtime)?;
        let mut command = command.clone();
        if command.trace_chain.is_empty() {
            command.trace_chain = self.trace_context.clone();
        }
        if let Some(behavior) = self.behavior() {
            behavior
                .before_recover(self.data_service.metadata.context, &mut command)
                .map_err(DataServiceError::Runtime)?;
        }
        crate::mutation_version::recovered(&command.entity, command.expected_version)
            .map_err(DataServiceError::Runtime)?;
        self.enforce_recover_policy(&mut command)
            .map_err(DataServiceError::Runtime)?;
        crate::mutation_version::recovered(&command.entity, command.expected_version)
            .map_err(DataServiceError::Runtime)?;
        let old_values = self.fetch_current_event_row(
            &command.entity,
            &command.id,
            command.trace_chain.clone(),
        )?;
        let affected = self.data_service.recover(&command).await?;
        let mut event = RawAuditEvent::recovered_with_changes(
            command.entity,
            command.id,
            command.expected_version,
            old_values,
            command.values.into(),
        )
        .map_err(|cause| {
            DataServiceError::Runtime(crate::mutation_version::error(&self.entity, cause))
        })?;
        event.trace_chain = command.trace_chain;
        self.emit_event(event).map_err(DataServiceError::Runtime)?;
        Ok(affected)
    }

    fn emit_event(&self, mut event: RawAuditEvent) -> Result<(), RuntimeError> {
        if let Ok(descriptor) = self
            .data_service
            .metadata
            .context
            .require_entity(&event.entity)
        {
            event.map_field_names(|field| {
                crate::ledger_keys::canonical_field_from_storage(descriptor, field)
                    .unwrap_or_else(|_| field.to_owned())
            });
        }
        event.diagnostic_redactions = self.data_service.mutation_privacy.clone();
        self.data_service.metadata.context.send_event(event)
    }

    #[allow(dead_code)]
    pub(super) async fn execute_prepared_insert(
        &self,
        command: InsertCommand,
    ) -> Result<u64, DataServiceError<E::Error>> {
        self.execute_prepared_insert_with_comment(command, Vec::new())
            .await
    }

    pub(super) async fn execute_prepared_insert_with_comment(
        &self,
        mut command: InsertCommand,
        trace_chain: Vec<teaql_core::TraceNode>,
    ) -> Result<u64, DataServiceError<E::Error>> {
        command.trace_chain = trace_chain;
        let affected = self.data_service.insert(&command).await?;
        let mut event = RawAuditEvent::created(command.entity, command.values.into());
        event.trace_chain = command.trace_chain;
        self.emit_event(event).map_err(DataServiceError::Runtime)?;
        Ok(affected)
    }

    pub(super) async fn execute_prepared_batch_insert(
        &self,
        mut command: teaql_core::BatchInsertCommand,
    ) -> Result<u64, DataServiceError<E::Error>> {
        if command.batch_values.is_empty() {
            return Ok(0);
        }
        let affected = self.data_service.batch_insert(&command).await?;

        let row_count = command.batch_values.len();
        for (i, values) in command.batch_values.into_iter().enumerate() {
            let entity = batch_event_value(&mut command.entity, i, row_count);
            let mut event = RawAuditEvent::created(entity, values.into());
            if let Some(trace_chain) = command.trace_chains.get_mut(i) {
                event.trace_chain = std::mem::take(trace_chain);
            }
            self.emit_event(event).map_err(DataServiceError::Runtime)?;
        }
        Ok(affected)
    }

    #[allow(dead_code)]
    pub(super) async fn execute_prepared_update(
        &self,
        command: UpdateCommand,
    ) -> Result<u64, DataServiceError<E::Error>> {
        self.execute_prepared_update_with_comment(command, Vec::new())
            .await
    }

    pub(super) async fn execute_prepared_update_with_comment(
        &self,
        mut command: UpdateCommand,
        trace_chain: Vec<teaql_core::TraceNode>,
    ) -> Result<u64, DataServiceError<E::Error>> {
        let next_version =
            crate::mutation_version::updated(&command.entity, command.expected_version)
                .map_err(DataServiceError::Runtime)?;
        command.trace_chain = trace_chain;

        let needs_fetch = match &command.old_values {
            Some(snapshot) => !command.values.keys().all(|k| snapshot.contains_key(k)),
            None => true,
        };
        let fetched_old_values = match needs_fetch {
            true => self
                .fetch_current_event_row(&command.entity, &command.id, command.trace_chain.clone())?
                .map(Into::into),
            false => None,
        };

        let affected = self.data_service.update(&command).await?;
        // Keep the provider's command intact until execution succeeds.
        let old_values = match needs_fetch {
            true => fetched_old_values,
            false => command.old_values,
        };
        let updated_fields = command
            .values
            .named_entries()
            .map(|(name, _)| name.to_owned())
            .collect();
        let mut values = command.values;
        values.insert("id".to_owned(), command.id);
        if let Some(version) = next_version {
            values.insert("version".to_owned(), Value::I64(version));
        }
        let mut new_values = old_values.clone().unwrap_or_default();
        for (field, value) in values.named_entries() {
            new_values.insert(field.to_owned(), value.clone());
        }
        let mut event = RawAuditEvent::updated_with_old_values(
            command.entity,
            values.into(),
            old_values.map(Into::into),
            new_values.into(),
            updated_fields,
        );
        event.trace_chain = command.trace_chain;
        self.emit_event(event).map_err(DataServiceError::Runtime)?;
        Ok(affected)
    }

    pub(super) async fn execute_prepared_batch_update(
        &self,
        mut command: teaql_core::BatchUpdateCommand,
    ) -> Result<u64, DataServiceError<E::Error>> {
        if command.batch_values.is_empty() {
            return Ok(0);
        }
        let next_versions = command
            .batch_expected_versions
            .iter()
            .map(|version| crate::mutation_version::updated(&command.entity, *version))
            .collect::<Result<Vec<_>, _>>()
            .map_err(DataServiceError::Runtime)?;
        let affected = self.data_service.batch_update(&command).await?;

        let row_count = command.batch_values.len();
        for (i, values) in command.batch_values.into_iter().enumerate() {
            let entity = batch_event_value(&mut command.entity, i, row_count);
            let mut full_values = values;
            full_values.insert(
                "id".to_owned(),
                std::mem::replace(&mut command.batch_ids[i], Value::Null),
            );
            if let Some(Some(version)) = next_versions.get(i) {
                full_values.insert("version".to_owned(), teaql_core::Value::I64(*version));
            }

            let old_values = command.batch_old_values.get_mut(i).and_then(Option::take);
            let mut new_values = old_values.clone().unwrap_or_default();
            for (field, value) in full_values.named_entries() {
                new_values.insert(field.to_owned(), value.clone());
            }

            let updated_fields = batch_event_value(&mut command.update_fields, i, row_count);
            let mut event = RawAuditEvent::updated_with_old_values(
                entity,
                full_values.into(),
                old_values.map(Into::into),
                new_values.into(),
                updated_fields,
            );
            if let Some(trace_chain) = command.trace_chains.get_mut(i) {
                event.trace_chain = std::mem::take(trace_chain);
            }
            self.emit_event(event).map_err(DataServiceError::Runtime)?;
        }
        Ok(affected)
    }

    fn fetch_current_event_row(
        &self,
        _entity: &str,
        _id: &Value,
        _trace_chain: Vec<teaql_core::TraceNode>,
    ) -> Result<Option<Record>, DataServiceError<E::Error>> {
        // PER THE USER: "我们不需要在审计的时候去抓旧的值"
        // Avoid DB queries during event emission. We rely on in-memory `original_values`.
        Ok(None)
    }

    pub(crate) fn scoped_data_service_internal(&self, entity: String) -> EntityDataService<'a, E> {
        EntityDataService {
            entity,
            data_service: ContextDataService {
                metadata: UserContextMetadata {
                    context: self.data_service.metadata.context,
                },
                executor: self.data_service.executor,
                mutation_intent: self.data_service.mutation_intent.clone(),
                mutation_privacy: self.data_service.mutation_privacy.clone(),
            },
            trace_context: Vec::new(),
            request_intent: self.request_intent.clone(),
            request_scope: self.request_scope.clone(),
            // Snapshot ancestry: descendants may add their own bindings without
            // changing their parent or an unrelated sibling relation.
            query_log_intent: self.query_intent_snapshot().map(std::sync::Mutex::new),
        }
    }

    // Classification may inspect a removed parent AST, but that AST must not
    // replace the actual execution request's owner (count, facet or stream).
    fn query_scoped_service_with_source(
        &self,
        query: &SelectQuery,
        source: &SelectQuery,
        aggregates: &[RelationAggregate],
    ) -> Result<EntityDataService<'a, E>, RuntimeError> {
        let intent = self.request_intent_for(query)?;
        let scope = query
            .request_scope()
            .cloned()
            .or_else(|| self.request_scope.clone())
            .unwrap_or_else(|| teaql_core::QueryRequestScope::root(query.entity.clone(), intent));
        Ok(self
            .query_scoped_service_with_aggregates(source, aggregates)?
            .with_request_scope(scope))
    }

    fn query_scoped_service_with_aggregates(
        &self,
        query: &SelectQuery,
        aggregates: &[RelationAggregate],
    ) -> Result<EntityDataService<'a, E>, RuntimeError> {
        if aggregates.is_empty() || !self.data_service.metadata.capture_execution_metadata() {
            return self.query_scoped_service(query);
        }
        // Aggregate selection is an execution argument, not a query relation.
        // Classify its bindings before parent SQL without executing extra work
        // or inserting fabricated relation frames into the real request.
        let mut source = query.clone();
        source
            .child_enhancements
            .extend(aggregates.iter().map(|aggregate| aggregate.query.clone()));
        self.query_scoped_service(&source)
    }

    fn query_scoped_service(
        &self,
        query: &SelectQuery,
    ) -> Result<EntityDataService<'a, E>, RuntimeError> {
        let mut scoped = self.scoped_data_service_internal(self.entity.clone());
        scoped.trace_context = self.trace_context.clone();
        scoped.request_intent = Some(self.request_intent_for(query)?);
        scoped.request_scope = query
            .request_scope()
            .cloned()
            .or_else(|| self.request_scope.clone())
            .or_else(|| {
                Some(teaql_core::QueryRequestScope::root(
                    query.entity.clone(),
                    scoped.request_intent.clone().unwrap(),
                ))
            });
        let mut redactions = self.query_intent_snapshot().unwrap_or_default();
        if self.data_service.metadata.capture_execution_metadata() {
            // A root comment can quote a future relation's sensitive binding.
            // Classify the complete request tree before the first SQL log, using
            // each node's own descriptor. This performs no database access.
            let mut diagnostic_source = query.clone();
            crate::generated_support::expand_query_facet_diagnostics(&mut diagnostic_source);
            let mut pending = vec![&diagnostic_source];
            while let Some(query) = pending.pop() {
                redactions.extend(&self.data_service.executor.query_log_intent(query));
                pending.extend(
                    query
                        .relations
                        .iter()
                        .filter_map(|relation| relation.query.as_deref()),
                );
                pending.extend(query.child_enhancements.iter());
                pending.extend(
                    query
                        .relation_aggregates
                        .iter()
                        .map(|aggregate| &aggregate.query),
                );
                pending.extend(query.object_group_bys.iter().map(|group| &group.query));
            }
        }
        scoped.query_log_intent = Some(std::sync::Mutex::new(redactions));
        Ok(scoped)
    }
}

#[cfg(test)]
#[path = "query_future_tests.rs"]
mod future_size_tests;
