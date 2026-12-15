// Recursive graph futures expose stable internal boundaries used during generator migration.
#![allow(dead_code, clippy::type_complexity)]

use std::collections::BTreeMap;
use std::sync::Arc;

use teaql_core::{
    DeleteCommand, Entity, EntityDescriptor, InsertCommand, MutationValues, PropertyDescriptor,
    UpdateCommand, Value,
};
use teaql_data_service::QueryExecutor;

use crate::entity_status::EntityStatus;
use crate::ledger_keys::storage_values_from_ledger;
use crate::{
    DataServiceError, GraphMutationKind, GraphMutationPlan, GraphNode, GraphOperation,
    RuntimeError, ScopedCommentNode, TraceScopeToken, sorted_update_fields,
};

use super::{EntityDataService, helpers::*};

/// Keep fields structured so the same owned names can reach the SQL command.
/// Ordering preserves the legacy comma-joined signature without allocating it.
#[derive(Debug, PartialEq, Eq)]
struct UpdateBatchKey {
    entity: String,
    fields: Vec<teaql_core::MutationField>,
}

fn joined_field_bytes(fields: &[teaql_core::MutationField]) -> impl Iterator<Item = u8> + '_ {
    fields.iter().enumerate().flat_map(|(index, field)| {
        std::iter::once(b',')
            .take(usize::from(index != 0))
            .chain(field.name().bytes())
    })
}

impl Ord for UpdateBatchKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.entity
            .cmp(&other.entity)
            .then_with(|| joined_field_bytes(&self.fields).cmp(joined_field_bytes(&other.fields)))
            // Distinct field lists must not collide even if a name has a comma.
            .then_with(|| self.fields.cmp(&other.fields))
    }
}

impl PartialOrd for UpdateBatchKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

#[cfg(test)]
#[path = "batch_field_key_tests.rs"]
mod batch_field_key_tests;

#[derive(Debug, Default)]
pub(crate) struct LedgerExecutionOutcome {
    pub(crate) generated_ids: BTreeMap<crate::EntityKey, Value>,
    pub(crate) dynamic_readbacks: Option<Box<DynamicReadbacks>>,
}

/// Rare-path payload stays behind one pointer to protect ordinary async stacks.
#[derive(Debug, Default)]
pub(crate) struct DynamicReadbacks {
    rows: BTreeMap<crate::EntityKey, teaql_core::dynamic_fields::DynamicFieldValues>,
}
impl std::ops::Deref for DynamicReadbacks {
    type Target = BTreeMap<crate::EntityKey, teaql_core::dynamic_fields::DynamicFieldValues>;
    fn deref(&self) -> &Self::Target {
        &self.rows
    }
}
impl std::ops::DerefMut for DynamicReadbacks {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.rows
    }
}

impl std::ops::Deref for LedgerExecutionOutcome {
    type Target = BTreeMap<crate::EntityKey, Value>;
    fn deref(&self) -> &Self::Target {
        &self.generated_ids
    }
}

fn recover_trace_or_default(token: &Option<Arc<TraceScopeToken>>) -> Vec<teaql_core::TraceNode> {
    token
        .as_ref()
        .map(|t| t.recover_trace_chain())
        .unwrap_or_default()
}

fn resolve_trace_chain(
    specific: Vec<teaql_core::TraceNode>,
    fallback: &[teaql_core::TraceNode],
) -> Vec<teaql_core::TraceNode> {
    if specific.is_empty() {
        return fallback.to_vec();
    }
    specific
}

impl<'a, E> EntityDataService<'a, E>
where
    E: teaql_data_service::QueryExecutor + teaql_data_service::MutationExecutor + Send + Sync,
{
    pub(crate) async fn save_graph_internal(
        &self,
        node: GraphNode,
    ) -> Result<GraphNode, DataServiceError<E::Error>> {
        if node.entity != self.entity {
            return Err(DataServiceError::Runtime(RuntimeError::Graph(format!(
                "entity data service {} cannot save graph root {}",
                self.entity, node.entity
            ))));
        }
        let plan = self.plan_graph(node).await?;
        let policy_plan = crate::graph_policy_plan(self.data_service.metadata.context, &plan)
            .map_err(DataServiceError::Runtime)?;
        let governance = self
            .data_service
            .metadata
            .context
            .review_mutation_plan(&policy_plan)
            .map_err(DataServiceError::Runtime)?;
        crate::with_mutation_governance(governance, self.execute_graph_plan_internal(plan)).await
    }

    pub(crate) async fn save_entity_graph_from_internal(
        &self,
        graph: teaql_core::EntityGraph,
    ) -> Result<GraphNode, DataServiceError<E::Error>> {
        fn convert(node: teaql_core::EntityGraphNode) -> GraphNode {
            let mut relations = BTreeMap::new();
            for (rel_name, child) in node.children {
                relations
                    .entry(rel_name)
                    .or_insert_with(Vec::new)
                    .push(convert(child));
            }
            GraphNode {
                entity: node.entity_type,
                values: node.values.into(),
                relations,
                operation: match node.operation {
                    teaql_core::EntityGraphOperation::Save => crate::GraphOperation::Upsert,
                    teaql_core::EntityGraphOperation::Delete => crate::GraphOperation::Remove,
                },
                comment: node.comment,
                dirty_fields: None,
                original_values: None,
                dynamic_fields: None,
            }
        }
        self.save_graph_internal(convert(graph.root)).await
    }

    pub(crate) async fn save_entity_graph_internal<T>(
        &self,
        entity: T,
    ) -> Result<GraphNode, DataServiceError<E::Error>>
    where
        T: Entity,
    {
        let node = self
            .graph_node_from_entity(entity)
            .map_err(DataServiceError::Runtime)?;
        self.save_graph_internal(node).await
    }

    pub(crate) async fn save_entity_internal<T>(
        &self,
        entity: T,
        status: EntityStatus,
    ) -> Result<GraphNode, DataServiceError<E::Error>>
    where
        T: Entity,
    {
        if !status.need_persist() {
            return Ok(GraphNode::new(&self.entity));
        }
        if status.is_deleted() {
            let mut node = self
                .graph_node_from_entity(entity)
                .map_err(DataServiceError::Runtime)?;
            node.operation = GraphOperation::Remove;
            node.relations.clear();
            return self.save_graph_internal(node).await;
        }
        self.save_entity_graph_internal(entity).await
    }
    pub(crate) async fn save_entity_with_comment_internal<T>(
        &self,
        entity: T,
        status: EntityStatus,
        comment: impl Into<String>,
    ) -> Result<GraphNode, DataServiceError<E::Error>>
    where
        T: Entity,
    {
        if status.is_deleted() {
            let mut node = self
                .graph_node_from_entity(entity)
                .map_err(DataServiceError::Runtime)?;
            node.operation = GraphOperation::Remove;
            node.relations.clear();
            node.set_comment(comment);
            return self.save_graph_internal(node).await;
        }
        self.save_entity_graph_with_comment_internal(entity, comment)
            .await
    }
    pub(crate) async fn save_entity_graph_with_comment_internal<T>(
        &self,
        entity: T,
        comment: impl Into<String>,
    ) -> Result<GraphNode, DataServiceError<E::Error>>
    where
        T: Entity,
    {
        let mut node = self
            .graph_node_from_entity(entity)
            .map_err(DataServiceError::Runtime)?;
        node.set_comment(comment);
        self.save_graph_internal(node).await
    }

    /// Create a new entity graph with an annotation comment on the root node.
    /// This assumes all new nodes do not exist in the database, skipping existence checks
    /// and throwing an exception on primary key conflict.
    pub(crate) async fn create_entity_graph_with_comment_internal<T>(
        &self,
        entity: T,
        comment: impl Into<String>,
    ) -> Result<GraphNode, DataServiceError<E::Error>>
    where
        T: Entity,
    {
        let mut node = self
            .graph_node_from_entity(entity)
            .map_err(DataServiceError::Runtime)?;
        node.operation = GraphOperation::Create;
        node.set_comment(comment);
        self.save_graph_internal(node).await
    }

    pub async fn plan_graph(
        &self,
        node: GraphNode,
    ) -> Result<GraphMutationPlan, DataServiceError<E::Error>> {
        let intent = teaql_core::MutationIntent::from_optional(node.comment.as_deref())
            .map_err(RuntimeError::from)
            .map_err(DataServiceError::Runtime)?;
        if node.entity != self.entity {
            return Err(DataServiceError::Runtime(RuntimeError::Graph(format!(
                "entity data service {} cannot plan graph root {}",
                self.entity, node.entity
            ))));
        }
        crate::mutation_version::graph_input(self.data_service.metadata.context, &node)
            .map_err(DataServiceError::Runtime)?;
        let mut node = node;
        let mut plan = GraphMutationPlan::default();
        self.with_mutation_intent(intent)
            .collect_graph_plan(&mut node, &mut plan, None, None, false)
            .await?;
        plan.planned_root = Some(node);
        plan.rebuild_batches();
        Ok(plan)
    }

    pub(crate) async fn execute_graph_plan_internal(
        &self,
        plan: GraphMutationPlan,
    ) -> Result<GraphNode, DataServiceError<E::Error>> {
        let intent = teaql_core::MutationIntent::from_optional(
            plan.planned_root
                .as_ref()
                .and_then(|node| node.comment.as_deref()),
        )
        .map_err(RuntimeError::from)
        .map_err(DataServiceError::Runtime)?;
        let scoped = self
            .with_mutation_intent(intent)
            .with_plan_privacy(&plan)
            .map_err(DataServiceError::Runtime)?;
        // Do not embed the complete executor state machine in each intent
        // boundary. Generated bootstrap also runs on small test-thread stacks.
        Box::pin(scoped.execute_graph_plan_scoped(plan)).await
    }

    async fn execute_graph_plan_scoped(
        &self,
        plan: GraphMutationPlan,
    ) -> Result<GraphNode, DataServiceError<E::Error>> {
        let mut root = match plan.planned_root {
            Some(root) => root,
            _ => {
                return Err(DataServiceError::Runtime(RuntimeError::Graph(
                    "graph mutation plan has no planned root".to_owned(),
                )));
            }
        };

        for batch in plan.batches {
            if batch.items.is_empty()
                || (matches!(batch.kind, GraphMutationKind::Update)
                    && batch.update_fields.is_empty())
            {
                continue;
            }
            match batch.kind {
                GraphMutationKind::Create => {
                    let mut cmd = teaql_core::BatchInsertCommand::new(&batch.entity);
                    for item in batch.items {
                        cmd.batch_values.push(item.values);
                        cmd.trace_chains
                            .push(recover_trace_or_default(&item.scope_token));
                    }
                    self.execute_prepared_batch_insert(cmd).await?;
                }
                GraphMutationKind::Update => {
                    if batch.update_fields.is_empty() {
                        continue;
                    }
                    let mut cmd =
                        teaql_core::BatchUpdateCommand::new(&batch.entity, batch.update_fields);
                    for item in batch.items {
                        let id = item.values.get("id").cloned().ok_or_else(|| {
                            DataServiceError::Runtime(RuntimeError::Graph(format!(
                                "update item in batch missing id for {}",
                                batch.entity
                            )))
                        })?;
                        let version = item.values.get("version").and_then(|v| match v {
                            teaql_core::Value::I64(n) => Some(*n),
                            _ => None,
                        });
                        cmd.batch_values.push(item.values);
                        cmd.batch_ids.push(id);
                        cmd.batch_expected_versions.push(version);
                        cmd.batch_old_values.push(item.old_values);
                        cmd.trace_chains
                            .push(recover_trace_or_default(&item.scope_token));
                    }
                    self.execute_prepared_batch_update(cmd).await?;
                }
                GraphMutationKind::Delete => {
                    // For now, loop individually since we lack BatchDeleteCommand
                    for item in batch.items {
                        let id = item.values.get("id").cloned().ok_or_else(|| {
                            DataServiceError::Runtime(RuntimeError::Graph(format!(
                                "delete item in batch missing id for {}",
                                batch.entity
                            )))
                        })?;
                        let mut cmd = teaql_core::DeleteCommand::new(&batch.entity, id);
                        if let Some(teaql_core::Value::I64(version)) = item.values.get("version") {
                            cmd = cmd.expected_version(*version);
                        }
                        let trace_chain = recover_trace_or_default(&item.scope_token);
                        self.delete_scoped_internal(&cmd, trace_chain).await?;
                    }
                }
                GraphMutationKind::Recover => {
                    for item in batch.items {
                        let id = item.values.get("id").cloned().ok_or_else(|| {
                            DataServiceError::Runtime(RuntimeError::Graph(
                                "recover item missing identity".into(),
                            ))
                        })?;
                        let version = item
                            .values
                            .get("version")
                            .and_then(Value::try_i64)
                            .ok_or_else(|| {
                                DataServiceError::Runtime(RuntimeError::Graph(
                                    "recover item missing original version".into(),
                                ))
                            })?;
                        let mut cmd = teaql_core::RecoverCommand::new(&batch.entity, id, version);
                        for field in &item.update_fields {
                            if let Some(value) = item.values.get(field) {
                                cmd.values.insert(field.clone(), value.clone());
                            }
                        }
                        cmd.trace_chain = recover_trace_or_default(&item.scope_token);
                        self.scoped_data_service_internal(batch.entity.clone())
                            .recover_internal(&cmd)
                            .await?;
                    }
                }
                GraphMutationKind::Reference => {
                    // References are skipped in execution, they only validate during traversal
                }
            }
        }

        if root.operation != GraphOperation::Remove {
            let descriptor = self
                .data_service
                .metadata
                .context
                .require_entity(&root.entity)
                .map_err(DataServiceError::Runtime)?;
            let id_property = descriptor.id_property().ok_or_else(|| {
                DataServiceError::Runtime(RuntimeError::Graph(format!(
                    "entity {} has no id property",
                    root.entity
                )))
            })?;
            let id = root.values.get(&id_property.name).cloned().ok_or_else(|| {
                DataServiceError::Runtime(RuntimeError::Graph(format!(
                    "saved {} missing identity field {}",
                    root.entity, id_property.name
                )))
            })?;
            root.values = self
                .fetch_graph_current_row_internal(
                    &root.entity,
                    &id_property.name,
                    &id,
                    root.comment
                        .clone()
                        .map(|comment| {
                            vec![teaql_core::TraceNode {
                                kind: teaql_core::TraceKind::AuditReason,
                                entity_type: root.entity.clone(),
                                entity_id: id.try_u64(),
                                comment,
                            }]
                        })
                        .unwrap_or_default(),
                )
                .await?
                .map(Into::into)
                .ok_or_else(|| {
                    DataServiceError::Runtime(RuntimeError::Graph(format!(
                        "persisted {} record could not be read back",
                        root.entity
                    )))
                })?;
        }

        Ok(root)
    }

    pub fn graph_node_from_entity<T>(&self, entity: T) -> Result<GraphNode, RuntimeError>
    where
        T: Entity,
    {
        let descriptor = T::entity_descriptor();
        if descriptor.name != self.entity {
            return Err(RuntimeError::Graph(format!(
                "entity data service {} cannot extract graph root {}",
                self.entity, descriptor.name
            )));
        }
        // Extract dirty field names before into_values() consumes the entity.
        // This is the Rust equivalent of Java's entity.getUpdatedProperties().
        let dirty_fields = entity.dirty_fields();
        let original_values = entity.original_values();
        let is_deleted = entity.is_marked_as_delete();
        let is_recovered = entity.is_marked_as_recover();
        let comment = entity.get_comment();
        let mut node = self.graph_node_from_values(&descriptor.name, entity.into_values())?;
        node.dirty_fields = dirty_fields;
        node.original_values = original_values;
        if is_deleted {
            node.operation = GraphOperation::Remove;
            node.relations.clear();
        }
        if is_recovered {
            node.operation = GraphOperation::Recover;
        }
        if let Some(c) = comment {
            node.set_comment(c);
        }
        Ok(node)
    }

    fn collect_graph_plan<'b, 's: 'b>(
        &'b self,
        node: &'b mut GraphNode,
        plan: &'b mut GraphMutationPlan,
        parent_scope: Option<&'s ScopedCommentNode<'s>>,
        parent_token: Option<Arc<TraceScopeToken>>,
        parent_is_create: bool,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<(), DataServiceError<E::Error>>> + Send + '_>,
    > {
        Box::pin(async move {
            match node.operation {
                GraphOperation::Reference => {
                    plan.push(
                        node.entity.clone(),
                        GraphMutationKind::Reference,
                        node.values.clone().into(),
                        Vec::new(),
                        parent_token,
                        node.original_values.clone(),
                    );
                    return Ok(());
                }
                GraphOperation::Remove => {
                    let scope = node.trace_scope(parent_token, plan.next_item_index);
                    plan.push(
                        node.entity.clone(),
                        GraphMutationKind::Delete,
                        node.values.clone().into(),
                        Vec::new(),
                        scope,
                        node.original_values.clone(),
                    );
                    return Ok(());
                }
                GraphOperation::Recover => {
                    let fields = node
                        .dirty_fields
                        .clone()
                        .unwrap_or_default()
                        .into_iter()
                        .filter(|field| field != "id" && field != "version")
                        .collect();
                    let scope = node.trace_scope(parent_token, plan.next_item_index);
                    plan.push(
                        node.entity.clone(),
                        GraphMutationKind::Recover,
                        node.values.clone().into(),
                        fields,
                        scope.clone(),
                        node.original_values.clone(),
                    );
                    for children in node.relations.values_mut() {
                        for child in children {
                            self.collect_graph_plan(
                                child,
                                plan,
                                parent_scope,
                                scope.clone(),
                                false,
                            )
                            .await?;
                        }
                    }
                    return Ok(());
                }
                GraphOperation::Upsert | GraphOperation::Create => {}
            }

            let descriptor = self
                .data_service
                .metadata
                .context
                .require_entity(&node.entity)
                .map_err(DataServiceError::Runtime)?;

            // Create scope node on the current stack frame if this node has a comment
            let current_scope = node.audit_trace_node().map(|track| ScopedCommentNode {
                parent: parent_scope,
                track,
            });
            let active_scope = current_scope.as_ref().or(parent_scope);

            let id_property = descriptor.id_property().cloned();
            let id = id_property.as_ref().and_then(|property| {
                node.values
                    .get(&property.name)
                    .filter(|value| !is_unassigned_id_value(value))
                    .cloned()
            });

            if let Some(id_val) = &id
                && !plan
                    .visited_nodes
                    .insert((node.entity.clone(), graph_identity_key(id_val)))
            {
                return Ok(());
            }

            let is_create_op = node.operation == GraphOperation::Create
                || (parent_is_create && node.operation == GraphOperation::Upsert);

            let is_update = match (id_property.as_ref(), id.as_ref()) {
                (Some(id_property), Some(id)) if !is_create_op => self
                    .fetch_graph_current_row_internal(
                        &node.entity,
                        &id_property.name,
                        id,
                        active_scope.map(|s| s.to_trace_chain()).unwrap_or_default(),
                    )
                    .await?
                    .is_some(),
                _ => false,
            };
            if !is_update {
                if let Some(id_property) = id_property.as_ref() {
                    let needs_id = !node.values.contains_key(&id_property.name)
                        || node
                            .values
                            .get(&id_property.name)
                            .is_some_and(is_unassigned_id_value);
                    if needs_id {
                        let id = self
                            .data_service
                            .metadata
                            .context
                            .next_id(&node.entity)
                            .map_err(DataServiceError::Runtime)?;
                        node.values.insert(id_property.name.clone(), Value::U64(id));
                    }
                }
                ensure_initial_version(&mut node.values, descriptor);
            }
            crate::data_service::helpers::ensure_timestamps(
                &mut node.values,
                descriptor,
                !is_update,
                self.data_service.metadata.context,
            );
            let mut update_fields = Vec::new();
            if is_update {
                let mut excluded = Vec::new();
                if let Some(id_property) = id_property.as_ref() {
                    excluded.push(id_property.name.clone());
                }
                if let Some(version_property) = descriptor.version_property() {
                    excluded.push(version_property.name.clone());
                }
                let mut fields = sorted_update_fields(&node.values, excluded);
                if let Some(dirty) = &node.dirty_fields {
                    fields.retain(|f| dirty.contains(f));
                }
                update_fields = fields;
            }

            // Build the TraceScopeToken for this node (only if it has a comment).
            // This is an Arc-linked persistent list: zero-copy, O(1) creation.
            let current_token = node.trace_scope(parent_token, plan.next_item_index);

            plan.push(
                node.entity.clone(),
                GraphMutationKind::for_update(is_update),
                node.values.clone().into(),
                update_fields,
                current_token.clone(),
                node.original_values.clone(),
            );

            for (name, children) in &mut node.relations {
                let relation = descriptor.relation_by_name(name).ok_or_else(|| {
                    DataServiceError::Runtime(RuntimeError::MissingRelation {
                        entity: node.entity.clone(),
                        relation: name.clone(),
                    })
                })?;
                let child_repo = self.scoped_data_service_internal(relation.target_entity.clone());
                for child in children {
                    ensure_relation_target(&node.entity, name, &relation.target_entity, child)?;
                    child_repo
                        .collect_graph_plan(
                            child,
                            plan,
                            active_scope,
                            current_token.clone(),
                            is_create_op,
                        )
                        .await?;
                }
            }
            Ok(())
        })
    }

    fn insert_graph_node_scoped<'b, 's: 'b>(
        &'b self,
        mut node: GraphNode,
        parent_scope: Option<&'s ScopedCommentNode<'s>>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<GraphNode, DataServiceError<E::Error>>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async move {
            match node.operation {
                GraphOperation::Upsert | GraphOperation::Create => {}
                GraphOperation::Reference => {
                    return self
                        .validate_reference_node(
                            node,
                            parent_scope.map(|s| s.to_trace_chain()).unwrap_or_default(),
                        )
                        .await;
                }
                GraphOperation::Remove | GraphOperation::Recover => {
                    return Err(DataServiceError::Runtime(RuntimeError::Graph(format!(
                        "create graph cannot remove node {}",
                        node.entity
                    ))));
                }
            }

            // Create scope node on the current stack frame if this node has a comment
            let current_scope = node.comment.as_ref().map(|c| ScopedCommentNode {
                parent: parent_scope,
                track: teaql_core::TraceNode {
                    kind: teaql_core::TraceKind::AuditReason,
                    entity_type: node.entity.clone(),
                    entity_id: node.id().and_then(|v| match v {
                        Value::U64(n) => Some(*n),
                        Value::I64(n) => Some(*n as u64),
                        _ => None,
                    }),
                    comment: c.clone(),
                },
            });
            let active_scope = current_scope.as_ref().or(parent_scope);

            let descriptor = self
                .data_service
                .metadata
                .context
                .require_entity(&node.entity)
                .map_err(DataServiceError::Runtime)?;

            let mut one_relations = Vec::new();
            let mut many_relations = Vec::new();
            for (name, children) in std::mem::take(&mut node.relations) {
                let relation = descriptor.relation_by_name(&name).ok_or_else(|| {
                    DataServiceError::Runtime(RuntimeError::MissingRelation {
                        entity: node.entity.clone(),
                        relation: name.clone(),
                    })
                })?;
                if relation.many {
                    many_relations.push((name, relation.clone(), children));
                    continue;
                }
                one_relations.push((name, relation.clone(), children));
            }

            for (name, relation, children) in one_relations {
                if children.len() > 1 {
                    return Err(DataServiceError::Runtime(RuntimeError::Graph(format!(
                        "relation {}.{} expects one child, got {}",
                        node.entity,
                        name,
                        children.len()
                    ))));
                }
                let mut saved_children = Vec::new();
                for child in children {
                    ensure_relation_target(&node.entity, &name, &relation.target_entity, &child)?;
                    let child_repo = self.scoped_data_service_internal(child.entity.clone());
                    let saved_child = child_repo
                        .insert_graph_node_scoped(child, active_scope)
                        .await?;
                    if relation.attach {
                        let foreign_value = saved_child
                            .values
                            .get(&relation.foreign_key)
                            .cloned()
                            .ok_or_else(|| {
                                DataServiceError::Runtime(RuntimeError::Graph(format!(
                                    "saved child {} missing foreign key {} for relation {}.{}",
                                    relation.target_entity, relation.foreign_key, node.entity, name
                                )))
                            })?;
                        node.values
                            .insert(relation.local_key.clone(), foreign_value);
                    }
                    saved_children.push(saved_child);
                }
                node.relations.insert(name, saved_children);
            }

            let command = self
                .prepare_insert_command(&InsertCommand {
                    entity: node.entity.clone(),
                    values: node.values.clone().into(),
                    trace_chain: Vec::new(),
                })
                .map_err(DataServiceError::Runtime)?;
            let lineage = active_scope.map(|s| s.to_trace_chain()).unwrap_or_default();
            self.execute_prepared_insert_with_comment(command.clone(), lineage)
                .await?;
            node.values = command.values.into();
            if let Some(id_property) = descriptor.id_property()
                && let Some(id) = node.values.get(&id_property.name).cloned()
            {
                node.values = self
                    .fetch_graph_current_row_internal(
                        &node.entity,
                        &id_property.name,
                        &id,
                        active_scope.map(|s| s.to_trace_chain()).unwrap_or_default(),
                    )
                    .await?
                    .map(Into::into)
                    .ok_or_else(|| {
                        DataServiceError::Runtime(RuntimeError::Graph(format!(
                            "persisted {} record could not be read back",
                            node.entity
                        )))
                    })?;
            }

            for (name, relation, children) in many_relations {
                let local_value =
                    node.values
                        .get(&relation.local_key)
                        .cloned()
                        .ok_or_else(|| {
                            DataServiceError::Runtime(RuntimeError::Graph(format!(
                                "parent {} missing local key {} for relation {}",
                                node.entity, relation.local_key, name
                            )))
                        })?;
                let mut saved_children = Vec::new();
                for mut child in children {
                    ensure_relation_target(&node.entity, &name, &relation.target_entity, &child)?;
                    if relation.attach {
                        child
                            .values
                            .insert(relation.foreign_key.clone(), local_value.clone());
                    }
                    let child_repo = self.scoped_data_service_internal(child.entity.clone());
                    saved_children.push(
                        child_repo
                            .insert_graph_node_scoped(child, active_scope)
                            .await?,
                    );
                }
                node.relations.insert(name, saved_children);
            }

            Ok(node)
        })
    }

    fn upsert_graph_node_scoped<'b, 's: 'b>(
        &'b self,
        mut node: GraphNode,
        parent_scope: Option<&'s ScopedCommentNode<'s>>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<GraphNode, DataServiceError<E::Error>>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async move {
            // Create scope node on the current stack frame if this node has a comment
            let current_scope = node.comment.as_ref().map(|c| ScopedCommentNode {
                parent: parent_scope,
                track: teaql_core::TraceNode {
                    kind: teaql_core::TraceKind::AuditReason,
                    entity_type: node.entity.clone(),
                    entity_id: node.id().and_then(|v| match v {
                        Value::U64(n) => Some(*n),
                        Value::I64(n) => Some(*n as u64),
                        _ => None,
                    }),
                    comment: c.clone(),
                },
            });
            let active_scope = current_scope.as_ref().or(parent_scope);

            match node.operation {
                GraphOperation::Upsert | GraphOperation::Create => {}
                GraphOperation::Reference => {
                    return self
                        .validate_reference_node(
                            node,
                            active_scope.map(|s| s.to_trace_chain()).unwrap_or_default(),
                        )
                        .await;
                }
                GraphOperation::Remove => {
                    self.validate_remove_node(
                        &node,
                        active_scope.map(|s| s.to_trace_chain()).unwrap_or_default(),
                    )
                    .await?;
                    self.delete_graph_node(&node, parent_scope).await?;
                    return Ok(node);
                }
                GraphOperation::Recover => {
                    let id = node.values.get("id").cloned().ok_or_else(|| {
                        DataServiceError::Runtime(RuntimeError::Graph(
                            "recover node missing identity".into(),
                        ))
                    })?;
                    let version = node
                        .values
                        .get("version")
                        .and_then(Value::try_i64)
                        .ok_or_else(|| {
                            DataServiceError::Runtime(RuntimeError::Graph(
                                "recover node missing original version".into(),
                            ))
                        })?;
                    let mut cmd = teaql_core::RecoverCommand::new(&node.entity, id, version);
                    if let Some(fields) = &node.dirty_fields {
                        for field in fields {
                            if let Some(value) = node.values.get(field) {
                                cmd.values.insert(field.clone(), value.clone());
                            }
                        }
                    }
                    cmd.trace_chain = active_scope
                        .map(|scope| scope.to_trace_chain())
                        .unwrap_or_default();
                    self.scoped_data_service_internal(node.entity.clone())
                        .recover_internal(&cmd)
                        .await?;
                    node.values.insert(
                        "version".into(),
                        Value::I64(
                            crate::mutation_version::recovered(&node.entity, version)
                                .map_err(DataServiceError::Runtime)?,
                        ),
                    );
                    return Ok(node);
                }
            }

            let descriptor = self
                .data_service
                .metadata
                .context
                .require_entity(&node.entity)
                .map_err(DataServiceError::Runtime)?;
            let id_property = match descriptor.id_property() {
                Some(id_property) => id_property,
                _ => {
                    return Err(DataServiceError::Runtime(RuntimeError::Graph(format!(
                        "entity {} has no id property for graph upsert",
                        node.entity
                    ))));
                }
            };
            let id = match node
                .values
                .get(&id_property.name)
                .filter(|value| !is_unassigned_id_value(value))
                .cloned()
            {
                Some(id) => id,
                _ => {
                    // Strip comment to prevent duplicate scope — already captured in active_scope
                    node.comment = None;
                    return self.insert_graph_node_scoped(node, active_scope).await;
                }
            };

            if node.operation == GraphOperation::Create
                || self
                    .fetch_graph_current_row_internal(
                        &node.entity,
                        &id_property.name,
                        &id,
                        active_scope.map(|s| s.to_trace_chain()).unwrap_or_default(),
                    )
                    .await?
                    .is_none()
            {
                node.comment = None;
                return self.insert_graph_node_scoped(node, active_scope).await;
            }

            let mut one_relations = Vec::new();
            let mut many_relations = Vec::new();
            for (name, children) in std::mem::take(&mut node.relations) {
                let relation = descriptor.relation_by_name(&name).ok_or_else(|| {
                    DataServiceError::Runtime(RuntimeError::MissingRelation {
                        entity: node.entity.clone(),
                        relation: name.clone(),
                    })
                })?;
                if relation.many {
                    many_relations.push((name, relation.clone(), children));
                    continue;
                }
                one_relations.push((name, relation.clone(), children));
            }

            for (name, relation, children) in one_relations {
                if children.len() > 1 {
                    return Err(DataServiceError::Runtime(RuntimeError::Graph(format!(
                        "relation {}.{} expects one child, got {}",
                        node.entity,
                        name,
                        children.len()
                    ))));
                }
                let mut saved_children = Vec::new();
                for child in children {
                    ensure_relation_target(&node.entity, &name, &relation.target_entity, &child)?;
                    let child_repo = self.scoped_data_service_internal(child.entity.clone());
                    let saved_child = child_repo
                        .upsert_graph_node_scoped(child, active_scope)
                        .await?;
                    if relation.attach {
                        let foreign_value = saved_child
                            .values
                            .get(&relation.foreign_key)
                            .cloned()
                            .ok_or_else(|| {
                                DataServiceError::Runtime(RuntimeError::Graph(format!(
                                    "saved child {} missing foreign key {} for relation {}.{}",
                                    relation.target_entity, relation.foreign_key, node.entity, name
                                )))
                            })?;
                        node.values
                            .insert(relation.local_key.clone(), foreign_value);
                    }
                    saved_children.push(saved_child);
                }
                node.relations.insert(name, saved_children);
            }

            let update = self.graph_update_command(&mut node, descriptor, id_property, &id)?;
            if !update.values.is_empty() {
                let prepared_update = self
                    .prepare_update_command(&update)
                    .map_err(DataServiceError::Runtime)?;
                let lineage = active_scope.map(|s| s.to_trace_chain()).unwrap_or_default();
                self.execute_prepared_update_with_comment(prepared_update.clone(), lineage)
                    .await?;
                for (field, value) in &prepared_update.values {
                    node.values.insert(field.clone(), value.clone());
                }
                if let Some(version_property) = descriptor.version_property()
                    && let Some(expected_version) = prepared_update.expected_version
                {
                    node.values.insert(
                        version_property.name.clone(),
                        Value::I64(
                            crate::mutation_version::updated(&node.entity, Some(expected_version))
                                .map_err(DataServiceError::Runtime)?
                                .unwrap(),
                        ),
                    );
                }
                node.values = self
                    .fetch_graph_current_row_internal(
                        &node.entity,
                        &id_property.name,
                        &id,
                        active_scope.map(|s| s.to_trace_chain()).unwrap_or_default(),
                    )
                    .await?
                    .map(Into::into)
                    .ok_or_else(|| {
                        DataServiceError::Runtime(RuntimeError::Graph(format!(
                            "persisted {} record could not be read back",
                            node.entity
                        )))
                    })?;
            }

            for (name, relation, children) in many_relations {
                let local_value =
                    node.values
                        .get(&relation.local_key)
                        .cloned()
                        .ok_or_else(|| {
                            DataServiceError::Runtime(RuntimeError::Graph(format!(
                                "parent {} missing local key {} for relation {}",
                                node.entity, relation.local_key, name
                            )))
                        })?;
                let child_repo = self.scoped_data_service_internal(relation.target_entity.clone());
                let child_descriptor = self
                    .data_service
                    .metadata
                    .context
                    .require_entity(&relation.target_entity)
                    .map_err(DataServiceError::Runtime)?;
                let child_id_property = child_descriptor.id_property().ok_or_else(|| {
                    DataServiceError::Runtime(RuntimeError::Graph(format!(
                        "entity {} has no id property",
                        relation.target_entity
                    )))
                })?;

                let mut seen = std::collections::BTreeSet::new();
                let mut saved_children = Vec::new();
                for mut child in children {
                    ensure_relation_target(&node.entity, &name, &relation.target_entity, &child)?;
                    if relation.attach && child.operation != GraphOperation::Reference {
                        child
                            .values
                            .insert(relation.foreign_key.clone(), local_value.clone());
                    }
                    if let Some(child_id) = child
                        .values
                        .get(&child_id_property.name)
                        .filter(|value| !is_unassigned_id_value(value))
                    {
                        let key = graph_identity_key(child_id);
                        if !seen.insert(key.clone()) {
                            return Err(DataServiceError::Runtime(RuntimeError::Graph(format!(
                                "duplicate child id {key} in relation {}.{}",
                                node.entity, name
                            ))));
                        }
                    }
                    saved_children.push(
                        child_repo
                            .upsert_graph_node_scoped(child, active_scope)
                            .await?,
                    );
                }

                node.relations.insert(name, saved_children);
            }

            Ok(node)
        })
    }

    async fn validate_reference_node(
        &self,
        node: GraphNode,
        trace_chain: Vec<teaql_core::TraceNode>,
    ) -> Result<GraphNode, DataServiceError<E::Error>> {
        if !node.relations.is_empty() {
            return Err(DataServiceError::Runtime(RuntimeError::Graph(format!(
                "reference node {} cannot contain child relations",
                node.entity
            ))));
        }
        let descriptor = self
            .data_service
            .metadata
            .context
            .require_entity(&node.entity)
            .map_err(DataServiceError::Runtime)?;
        let id_property = descriptor.id_property().ok_or_else(|| {
            DataServiceError::Runtime(RuntimeError::Graph(format!(
                "entity {} has no id property for graph reference",
                node.entity
            )))
        })?;
        let id = node
            .values
            .get(&id_property.name)
            .filter(|value| !is_unassigned_id_value(value))
            .cloned()
            .ok_or_else(|| {
                DataServiceError::Runtime(RuntimeError::Graph(format!(
                    "reference node {} missing id property {}",
                    node.entity, id_property.name
                )))
            })?;

        for field in node.values.keys() {
            if field == &id_property.name {
                continue;
            }
            if descriptor
                .version_property()
                .map(|property| field == &property.name)
                .unwrap_or(false)
            {
                continue;
            }
            return Err(DataServiceError::Runtime(RuntimeError::Graph(format!(
                "reference node {} cannot carry mutable field {}",
                node.entity, field
            ))));
        }

        let current = self
            .fetch_graph_current_row_internal(&node.entity, &id_property.name, &id, trace_chain)
            .await?
            .ok_or_else(|| {
                DataServiceError::Runtime(RuntimeError::Graph(format!(
                    "reference node {}({}) does not exist",
                    node.entity,
                    graph_identity_key(&id)
                )))
            })?;

        if let Some(version_property) = descriptor.version_property()
            && let Some(Value::I64(existing_version)) = current.get(&version_property.name)
        {
            if *existing_version < 0 {
                return Err(DataServiceError::Runtime(RuntimeError::Graph(format!(
                    "reference node {}({}) is deleted",
                    node.entity,
                    graph_identity_key(&id)
                ))));
            }
            if let Some(Value::I64(expected_version)) = node.values.get(&version_property.name)
                && expected_version != existing_version
            {
                return Err(DataServiceError::Runtime(
                    RuntimeError::OptimisticLockConflict {
                        entity: node.entity,
                        id: graph_identity_key(&id),
                    },
                ));
            }
        }

        Ok(GraphNode {
            entity: node.entity,
            values: current.into(),
            relations: BTreeMap::new(),
            operation: GraphOperation::Reference,
            comment: None,
            dirty_fields: None,
            original_values: None,
            dynamic_fields: node.dynamic_fields,
        })
    }

    async fn validate_remove_node(
        &self,
        node: &GraphNode,
        trace_chain: Vec<teaql_core::TraceNode>,
    ) -> Result<(), DataServiceError<E::Error>> {
        if !node.relations.is_empty() {
            return Err(DataServiceError::Runtime(RuntimeError::Graph(format!(
                "remove node {} cannot contain child relations",
                node.entity
            ))));
        }
        let descriptor = self
            .data_service
            .metadata
            .context
            .require_entity(&node.entity)
            .map_err(DataServiceError::Runtime)?;
        let id_property = descriptor.id_property().ok_or_else(|| {
            DataServiceError::Runtime(RuntimeError::Graph(format!(
                "entity {} has no id property for graph remove",
                node.entity
            )))
        })?;
        let id = node
            .values
            .get(&id_property.name)
            .filter(|value| !is_unassigned_id_value(value))
            .cloned()
            .ok_or_else(|| {
                DataServiceError::Runtime(RuntimeError::Graph(format!(
                    "remove node {} missing id property {}",
                    node.entity, id_property.name
                )))
            })?;
        let current = self
            .fetch_graph_current_row_internal(&node.entity, &id_property.name, &id, trace_chain)
            .await?
            .ok_or_else(|| {
                DataServiceError::Runtime(RuntimeError::Graph(format!(
                    "remove node {}({}) does not exist",
                    node.entity,
                    graph_identity_key(&id)
                )))
            })?;
        if let Some(version_property) = descriptor.version_property()
            && let Some(Value::I64(existing_version)) = current.get(&version_property.name)
            && *existing_version < 0
        {
            return Err(DataServiceError::Runtime(RuntimeError::Graph(format!(
                "remove node {}({}) is already deleted",
                node.entity,
                graph_identity_key(&id)
            ))));
        }
        Ok(())
    }

    fn graph_node_from_values(
        &self,
        entity: &str,
        values: MutationValues,
    ) -> Result<GraphNode, RuntimeError> {
        let descriptor = self.data_service.metadata.context.require_entity(entity)?;
        let mut node = GraphNode::new(entity);

        for (field, value) in values {
            if field == "_comment" {
                if let Value::Text(comment) = value {
                    node.set_comment(comment);
                }
                continue;
            }
            if field == "_dirty_fields" {
                if let Value::List(fields) = value {
                    let mut dirty = std::collections::BTreeSet::new();
                    for f in fields {
                        if let Value::Text(t) = f {
                            dirty.insert(t);
                        }
                    }
                    node.dirty_fields = Some(dirty);
                }
                continue;
            }
            if field == "_original_values" {
                if let Value::Object(orig) = value {
                    node.original_values = Some(orig.into());
                }
                continue;
            }
            if field == "_is_new" {
                if matches!(value, Value::Bool(true)) {
                    node.operation = GraphOperation::Create;
                }
                continue;
            }
            if field == "_is_deleted" {
                if matches!(value, Value::Bool(true)) {
                    node.operation = GraphOperation::Remove;
                }
                continue;
            }
            if field == "_is_recovered" {
                if matches!(value, Value::Bool(true)) {
                    node.operation = GraphOperation::Recover;
                }
                continue;
            }
            let relation = match descriptor.relation_by_name(&field) {
                Some(relation) => relation,
                _ => {
                    node.values.insert(field, value);
                    continue;
                }
            };

            match value {
                Value::Null => {
                    node.relations.entry(field).or_default();
                }
                Value::Object(record) => {
                    let child =
                        self.graph_node_from_values(&relation.target_entity, record.into())?;
                    node.relations.entry(field).or_default().push(child);
                }
                Value::List(values) => {
                    let children = node.relations.entry(field.clone()).or_default();
                    for value in values {
                        let record = match value {
                            Value::Object(record) => record,
                            _ => {
                                return Err(RuntimeError::Graph(format!(
                                    "relation {}.{} expects object children, got {:?}",
                                    entity, field, value
                                )));
                            }
                        };
                        children.push(
                            self.graph_node_from_values(&relation.target_entity, record.into())?,
                        );
                    }
                }
                other => {
                    return Err(RuntimeError::Graph(format!(
                        "relation {}.{} expects object/list/null, got {:?}",
                        entity, field, other
                    )));
                }
            }
        }

        Ok(node)
    }

    fn graph_update_command(
        &self,
        node: &mut GraphNode,
        descriptor: &EntityDescriptor,
        id_property: &PropertyDescriptor,
        id: &Value,
    ) -> Result<UpdateCommand, DataServiceError<E::Error>> {
        crate::mark_entity_status(&mut node.values, crate::CheckObjectStatus::Update);
        let check_result = self
            .data_service
            .metadata
            .context
            .check_and_fix_storage_values_at(
                &node.entity,
                &mut node.values,
                &crate::ObjectLocation::root(),
            );
        crate::clear_entity_status(&mut node.values);
        check_result.map_err(DataServiceError::Runtime)?;

        let mut command = UpdateCommand::new(node.entity.clone(), id.clone());
        command.old_values = node.original_values.clone();
        if let Some(version_property) = descriptor.version_property()
            && let Some(Value::I64(version)) = node.values.get(&version_property.name)
        {
            command = command.expected_version(*version);
        }
        // Filter properties by dirty_fields when available (Java-style minimal UPDATE).
        // When dirty_fields is Some, only modified fields are included in the SET clause.
        // When dirty_fields is None (no tracking), fall back to all fields in node.values.
        for property in descriptor.properties.iter().filter(|property| {
            !property.is_id
                && !property.is_version
                && property.name != id_property.name
                && match &node.dirty_fields {
                    Some(dirty) => dirty.contains(&property.name),
                    None => node.values.contains_key(&property.name),
                }
        }) {
            if let Some(value) = node.values.get(&property.name) {
                command.values.insert(property.name.clone(), value.clone());
            }
        }
        Ok(command)
    }

    fn delete_graph_node<'b, 's: 'b>(
        &'b self,
        node: &'b GraphNode,
        parent_scope: Option<&'s ScopedCommentNode<'s>>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<u64, DataServiceError<E::Error>>> + Send + '_>,
    > {
        Box::pin(async move {
            let descriptor = self
                .data_service
                .metadata
                .context
                .require_entity(&node.entity)
                .map_err(DataServiceError::Runtime)?;
            let id_property = descriptor.id_property().ok_or_else(|| {
                DataServiceError::Runtime(RuntimeError::Graph(format!(
                    "entity {} has no id property for graph remove",
                    node.entity
                )))
            })?;
            let id = node
                .values
                .get(&id_property.name)
                .filter(|value| !is_unassigned_id_value(value))
                .cloned()
                .ok_or_else(|| {
                    DataServiceError::Runtime(RuntimeError::Graph(format!(
                        "remove node {} missing id property {}",
                        node.entity, id_property.name
                    )))
                })?;
            let mut delete = DeleteCommand::new(node.entity.clone(), id);
            if let Some(version_property) = descriptor.version_property()
                && let Some(Value::I64(version)) = node.values.get(&version_property.name)
            {
                delete = delete.expected_version(*version);
            }

            // Create scope node for deletion if parent/node comment is present
            let current_scope = node.comment.as_ref().map(|c| ScopedCommentNode {
                parent: parent_scope,
                track: teaql_core::TraceNode {
                    kind: teaql_core::TraceKind::AuditReason,
                    entity_type: node.entity.clone(),
                    entity_id: node.id().and_then(|v| match v {
                        Value::U64(n) => Some(*n),
                        Value::I64(n) => Some(*n as u64),
                        _ => None,
                    }),
                    comment: c.clone(),
                },
            });
            let active_scope = current_scope.as_ref().or(parent_scope);
            let lineage = active_scope.map(|s| s.to_trace_chain()).unwrap_or_default();

            self.delete_scoped_internal(&delete, lineage).await
        })
    }

    pub(crate) async fn fetch_graph_current_row_internal(
        &self,
        entity: &str,
        id_property: &str,
        id: &teaql_core::Value,
        trace_chain: Vec<teaql_core::TraceNode>,
    ) -> Result<Option<teaql_core::CompactRow>, DataServiceError<E::Error>> {
        let mut query = teaql_core::SelectQuery::new(entity)
            .filter(teaql_core::Expr::eq(id_property, id.clone()));
        query.trace_chain = trace_chain;
        let mut scoped = self.scoped_data_service_internal(entity.to_owned());
        // The inherited mutation reason may mention this ID even though the
        // SELECT compiler correctly treats its binding as plain. Carry the
        // target only as free-text provenance, including IDs allocated during
        // the write, without changing bindings or the reusable parent scope.
        let mut redactions = scoped.query_intent_snapshot().unwrap_or_default();
        redactions.capture_target_id(id);
        scoped.query_log_intent = Some(std::sync::Mutex::new(redactions));
        let mut rows = scoped.fetch_all_internal(&query).await?;
        let row = rows.pop();
        if let Some(row) = row.as_ref() {
            let descriptor = self
                .data_service
                .metadata
                .context
                .require_entity(entity)
                .map_err(DataServiceError::Runtime)?;
            // Ordinary sparse Q results may omit fields. This full save
            // readback may not: absence must never masquerade as loaded NULL.
            // The normal compiler emits descriptor order, so validate that
            // shape in one allocation-free pass. Reordered provider results
            // remain legal and use the name-based fallback.
            let ordered_complete = row.len() == descriptor.properties.len()
                && row
                    .keys()
                    .zip(&descriptor.properties)
                    .all(|(name, property)| name == &property.name);
            if !ordered_complete {
                for property in &descriptor.properties {
                    if !row.contains_key(&property.name) {
                        return Err(DataServiceError::Runtime(RuntimeError::Graph(format!(
                            "authoritative readback missing mapped field {entity}.{}",
                            property.name,
                        ))));
                    }
                }
            }
        }
        Ok(row)
    }

    pub(crate) fn order_new_ledger_keys(
        &self,
        keys: impl IntoIterator<Item = crate::EntityKey>,
        changes: &std::collections::BTreeMap<crate::EntityKey, crate::EntityValues>,
    ) -> Result<Vec<crate::EntityKey>, RuntimeError> {
        let keys = keys.into_iter().collect::<std::collections::BTreeSet<_>>();
        let mut incoming = keys
            .iter()
            .cloned()
            .map(|key| (key, 0_usize))
            .collect::<std::collections::BTreeMap<_, _>>();
        let mut outgoing = std::collections::BTreeMap::<
            crate::EntityKey,
            std::collections::BTreeSet<crate::EntityKey>,
        >::new();

        let add_dependency =
            |parent: &crate::EntityKey,
             child: &crate::EntityKey,
             incoming: &mut std::collections::BTreeMap<crate::EntityKey, usize>,
             outgoing: &mut std::collections::BTreeMap<
                crate::EntityKey,
                std::collections::BTreeSet<crate::EntityKey>,
            >| {
                if parent != child
                    && outgoing
                        .entry(parent.clone())
                        .or_default()
                        .insert(child.clone())
                {
                    *incoming
                        .get_mut(child)
                        .expect("every inserted key has an indegree") += 1;
                }
            };

        for source in &keys {
            let descriptor = self
                .data_service
                .metadata
                .context
                .require_entity(source.entity.as_ref())?;
            let values = match changes.get(source) {
                Some(values) => values,
                _ => {
                    continue;
                }
            };
            for relation in &descriptor.relations {
                let source_value = match values
                    .get(&relation.local_key)
                    .filter(|value| !matches!(value, Value::Null | Value::TypedNull(_)))
                {
                    Some(source_value) => source_value,
                    _ => {
                        continue;
                    }
                };

                for target in keys
                    .iter()
                    .filter(|target| target.entity.as_ref() == relation.target_entity)
                {
                    let target_value = changes
                        .get(target)
                        .and_then(|record| record.get(&relation.foreign_key))
                        .or_else(|| (relation.foreign_key == "id").then_some(&target.id));
                    if target_value != Some(source_value) {
                        continue;
                    }
                    if relation.many {
                        add_dependency(source, target, &mut incoming, &mut outgoing);
                        continue;
                    }
                    add_dependency(target, source, &mut incoming, &mut outgoing);
                }
            }
        }

        let mut ready = incoming
            .iter()
            .filter(|(_, count)| **count == 0)
            .map(|(key, _)| key.clone())
            .collect::<std::collections::BTreeSet<_>>();
        let mut ordered = Vec::with_capacity(keys.len());
        while let Some(key) = ready.pop_first() {
            ordered.push(key.clone());
            if let Some(dependents) = outgoing.get(&key) {
                for dependent in dependents {
                    let count = incoming
                        .get_mut(dependent)
                        .expect("every dependent key has an indegree");
                    *count -= 1;
                    if *count == 0 {
                        ready.insert(dependent.clone());
                    }
                }
            }
        }

        if ordered.len() != keys.len() {
            let cyclic_entities = incoming
                .into_iter()
                .filter(|(_, count)| *count > 0)
                .map(|(key, _)| key.entity.into_owned())
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect::<Vec<_>>()
                .join(", ");
            return Err(RuntimeError::Graph(format!(
                "new entity graph contains a required foreign-key cycle among: {cyclic_entities}"
            )));
        }
        Ok(ordered)
    }

    /// Resolve only declared ID references after the whole graph is allocated.
    /// Do not rewrite arbitrary scalar values equal to a temporary ID, or mutate
    /// the retryable source ledger. Both forward and reverse descriptors can
    /// describe the same foreign key; their assignments must agree.
    fn rebind_allocated_ledger_relations(
        &self,
        changes: &mut std::collections::BTreeMap<crate::EntityKey, crate::EntityValues>,
        assigned: &std::collections::BTreeMap<crate::EntityKey, Value>,
    ) -> Result<(), RuntimeError> {
        if assigned.is_empty() {
            return Ok(());
        }
        let mut bindings = std::collections::BTreeMap::<(crate::EntityKey, String), Value>::new();
        for descriptor in self.data_service.metadata.context.all_entities() {
            for relation in &descriptor.relations {
                let (referencing_entity, referencing_field, referenced_entity) = match relation.many
                {
                    true if relation.local_key == "id" => (
                        &relation.target_entity,
                        &relation.foreign_key,
                        &descriptor.name,
                    ),
                    false if relation.foreign_key == "id" => (
                        &descriptor.name,
                        &relation.local_key,
                        &relation.target_entity,
                    ),
                    _ => {
                        continue;
                    }
                };
                for (key, record) in changes
                    .iter()
                    .filter(|(key, _)| key.entity.as_ref() == referencing_entity)
                {
                    let value = match record
                        .get(referencing_field)
                        .filter(|value| !matches!(value, Value::Null | Value::TypedNull(_)))
                    {
                        Some(value) => value,
                        _ => {
                            continue;
                        }
                    };
                    let reference = crate::EntityKey::new(referenced_entity.clone(), value.clone());
                    let allocated = match assigned.get(&reference) {
                        Some(allocated) => allocated,
                        _ => {
                            continue;
                        }
                    };
                    let binding = (key.clone(), referencing_field.clone());
                    if let Some(previous) = bindings.insert(binding, allocated.clone())
                        && previous != *allocated
                    {
                        return Err(RuntimeError::Graph(format!(
                            "conflicting allocated relation identities for {}.{}",
                            key.entity, referencing_field
                        )));
                    }
                }
            }
        }
        for ((key, field), id) in bindings {
            changes
                .get_mut(&key)
                .expect("binding owns a change record")
                .insert(field, id);
        }
        Ok(())
    }

    pub(crate) async fn execute_ledger_plan_internal(
        &self,
        root: crate::EntityRuntimeState,
        locations: &std::collections::BTreeMap<crate::EntityKey, crate::ObjectLocation>,
    ) -> Result<LedgerExecutionOutcome, DataServiceError<E::Error>> {
        let changes = root.current_change_set();
        self.execute_ledger_plan_internal_with_changes(root, locations, &changes)
            .await
    }

    pub(crate) async fn execute_ledger_plan_internal_with_changes(
        &self,
        root: crate::EntityRuntimeState,
        locations: &std::collections::BTreeMap<crate::EntityKey, crate::ObjectLocation>,
        changes: &crate::EntityChangeSet,
    ) -> Result<LedgerExecutionOutcome, DataServiceError<E::Error>> {
        if root.has_pending_dynamic_mutations() {
            self.data_service
                .metadata
                .context
                .dynamic_graph_provider()
                .map_err(DataServiceError::Runtime)?;
        }
        let intent = teaql_core::MutationIntent::from_optional(root.get_comment().as_deref())
            .map_err(RuntimeError::from)
            .map_err(DataServiceError::Runtime)?;
        let scoped = self
            .with_mutation_intent(intent)
            .with_ledger_privacy_from(&root, changes)
            .map_err(DataServiceError::Runtime)?;
        Box::pin(scoped.execute_ledger_plan_scoped(root, locations, changes)).await
    }

    async fn execute_ledger_plan_scoped(
        &self,
        root: crate::EntityRuntimeState,
        locations: &std::collections::BTreeMap<crate::EntityKey, crate::ObjectLocation>,
        change_set: &crate::EntityChangeSet,
    ) -> Result<LedgerExecutionOutcome, DataServiceError<E::Error>> {
        if let Some(error) = root.first_composition_error() {
            return Err(DataServiceError::Runtime(RuntimeError::Graph(format!(
                "generated entity graph attachment failed before save: {error}"
            ))));
        }
        let mut generated_ids = std::collections::BTreeMap::new();
        let comment = root.get_comment();
        let trace_chain = comment
            .map(|c| {
                vec![teaql_core::TraceNode {
                    kind: teaql_core::TraceKind::AuditReason,
                    entity_type: self.entity.clone(),
                    entity_id: None,
                    comment: c,
                }]
            })
            .unwrap_or_default();

        let deleted_keys = root.deleted_keys();
        let recovered_keys = root.recovered_keys();
        let new_keys = root.new_keys();

        // Resolve generated identities against this Context's model before any write.
        // A compatibility key may carry a name, but a typed key cannot silently bind
        // to another generation that happens to use the same name or numeric ID.
        for (_, symbols) in change_set
            .scoped_keys()
            .chain(deleted_keys.iter().map(|key| (key, key.symbols())))
            .chain(new_keys.iter().map(|key| (key, key.symbols())))
            .chain(recovered_keys.iter().map(|key| (key, key.symbols())))
        {
            if let Some(symbols) = symbols {
                self.data_service
                    .metadata
                    .context
                    .require_entity_symbols(symbols)
                    .map_err(DataServiceError::Runtime)?;
            }
        }
        for key in &recovered_keys {
            if new_keys.contains(key) || deleted_keys.contains(key) {
                return Err(DataServiceError::Runtime(RuntimeError::Graph(
                    "cannot recover a new entity or conflicting lifecycle intentions".into(),
                )));
            }
            let version = root.get_original_version(key).ok_or_else(|| {
                DataServiceError::Runtime(RuntimeError::Graph(
                    "recovery requires a loaded original tombstone version".into(),
                ))
            })?;
            crate::mutation_version::recovered(&key.entity, version)
                .map_err(DataServiceError::Runtime)?;
        }

        // Deletion of an existing versioned entity must carry the version
        // obtained by loading that entity. A newly created entity deleted
        // before save has no database row and is cancelled within the graph.
        for key in &deleted_keys {
            if new_keys.contains(key) {
                continue;
            }
            let descriptor = self
                .data_service
                .metadata
                .context
                .require_entity_key(key)
                .map_err(DataServiceError::Runtime)?;
            if descriptor.version_property().is_some() && root.get_original_version(key).is_none() {
                return Err(DataServiceError::Runtime(RuntimeError::Graph(format!(
                    "cannot delete {}({:?}) without its loaded original version; load the full entity before mutation",
                    key.entity, key.id
                ))));
            }
        }

        // `save_audited_ledger_entity` has already preflighted the complete
        // typed graph before entering this executor and merged every Fix value
        // back into the ledger.  Do not run Checker/Fix again over these sparse
        // change records: unchanged loaded fields are intentionally absent, and
        // a second pass both violates once-per-save semantics and misclassifies
        // them as NotLoaded.
        let mut checked_changes = std::collections::BTreeMap::new();
        for (key, record) in change_set.changes() {
            if deleted_keys.contains(key) {
                continue;
            }
            let descriptor = self
                .data_service
                .metadata
                .context
                .require_entity(&key.entity)
                .map_err(DataServiceError::Runtime)?;
            let mut checked = storage_values_from_ledger(descriptor, record)
                .map_err(DataServiceError::Runtime)?;
            checked
                .entry("id".to_owned())
                .or_insert_with(|| key.id.clone());
            checked_changes.insert(key.clone(), checked);
        }
        // Extension-only edits still require a native optimistic update.
        if let Some(dynamic) = change_set.dynamic_changes() {
            for key in dynamic.keys().filter(|key| !deleted_keys.contains(*key)) {
                checked_changes
                    .entry(key.clone())
                    .or_insert_with(|| BTreeMap::from([("id".into(), key.id.clone())]).into());
            }
        }

        // Plan updates and inserts before any mutation. A sparse ledger CREATE
        // must be validated against the exact payload sent to SQL, not merely
        // against the typed object's default-filled in-memory snapshot.
        let mut update_batches: BTreeMap<UpdateBatchKey, Vec<crate::EntityKey>> = BTreeMap::new();
        let mut insert_batches: std::collections::BTreeMap<String, Vec<crate::EntityKey>> =
            std::collections::BTreeMap::new();

        for (key, record) in &checked_changes {
            if deleted_keys.contains(key) || recovered_keys.contains(key) {
                continue;
            }
            let mut is_new = new_keys.contains(key);

            if !is_new {
                let descriptor = self
                    .data_service
                    .metadata
                    .context
                    .require_entity_key(key)
                    .map_err(DataServiceError::Runtime)?;
                let id_property = descriptor.id_property().ok_or_else(|| {
                    DataServiceError::Runtime(RuntimeError::Graph(format!(
                        "entity {} has no id property",
                        key.entity
                    )))
                })?;
                let my_trace = resolve_trace_chain(root.get_trace_chain(key), &trace_chain);
                let current_row = self
                    .fetch_graph_current_row_internal(
                        &key.entity,
                        &id_property.name,
                        &key.id,
                        my_trace,
                    )
                    .await?;
                match &current_row {
                    None => {
                        is_new = true;
                    }
                    Some(_)
                        if descriptor.version_property().is_some()
                            && root.get_original_version(key).is_none() =>
                    {
                        return Err(DataServiceError::Runtime(RuntimeError::Graph(format!(
                            "cannot update {}({:?}) without its loaded original version; load the full entity before mutation",
                            key.entity, key.id
                        ))));
                    }
                    _ => (),
                }
            }

            if is_new {
                insert_batches
                    .entry(key.entity.to_string())
                    .or_default()
                    .push(key.clone());
                continue;
            }
            // Slot and named fields iterate in the legacy lexical order.
            // The command may append update_time and version after grouping.
            let mut fields = Vec::with_capacity(record.len() + 2);
            fields.extend(record.fields().map(|(field, _)| field));
            update_batches
                .entry(UpdateBatchKey {
                    entity: key.entity.to_string(),
                    fields,
                })
                .or_default()
                .push(key.clone());
        }

        let ordered_insert_keys = self
            .order_new_ledger_keys(insert_batches.values().flatten().cloned(), &checked_changes)
            .map_err(DataServiceError::Runtime)?;
        // Allocate the whole graph before recovering any item lineage. A child
        // can inherit a root/ancestor scope created before its ID was known.
        for key in &ordered_insert_keys {
            if crate::data_service::helpers::is_unassigned_id_value(&key.id) {
                let id = self
                    .data_service
                    .metadata
                    .context
                    .next_id(&key.entity)
                    .map_err(DataServiceError::Runtime)?;
                generated_ids.insert(key.clone(), Value::U64(id));
            }
        }
        root.enrich_allocated_trace_scopes(&generated_ids);
        self.rebind_allocated_ledger_relations(&mut checked_changes, &generated_ids)
            .map_err(DataServiceError::Runtime)?;
        let mut dynamic_writes = Vec::new();
        let mut dynamic_keys = Vec::new();
        if let Some(dynamic) = change_set
            .dynamic_changes()
            .filter(|changes| !changes.is_empty())
        {
            let context = self.data_service.metadata.context;
            if !crate::commit_audit::has_scope(context) {
                return Err(DataServiceError::Runtime(RuntimeError::DynamicField(
                    teaql_core::dynamic_fields::DynamicFieldError {
                        code: "DYNAMIC_FIELD_AUDIT_SCOPE_REQUIRED",
                        field: "save".into(),
                    },
                )));
            }
            let provider = context
                .dynamic_graph_provider()
                .map_err(DataServiceError::Runtime)?;
            let store = self
                .data_service
                .executor
                .dynamic_field_store()
                .ok_or_else(|| {
                    DataServiceError::Runtime(RuntimeError::DynamicField(
                        teaql_core::dynamic_fields::DynamicFieldError {
                            code: "DYNAMIC_FIELD_TRANSACTION_BINDING_REQUIRED",
                            field: "save".into(),
                        },
                    ))
                })?;
            for (key, changes) in dynamic
                .iter()
                .filter(|(key, _)| !deleted_keys.contains(*key))
            {
                let definitions = change_set.dynamic_definitions(key).ok_or_else(|| {
                    DataServiceError::Runtime(RuntimeError::DynamicField(
                        teaql_core::dynamic_fields::DynamicFieldError {
                            code: "DYNAMIC_FIELD_DEFINITIONS_MISSING",
                            field: key.entity.to_string(),
                        },
                    ))
                })?;
                let id = generated_ids
                    .get(key)
                    .unwrap_or(&key.id)
                    .try_u64()
                    .ok_or_else(|| {
                        DataServiceError::Runtime(RuntimeError::DynamicField(
                            teaql_core::dynamic_fields::DynamicFieldError {
                                code: "DYNAMIC_FIELD_OWNER_ID_REQUIRED",
                                field: key.entity.to_string(),
                            },
                        ))
                    })?;
                dynamic_writes.push(
                    provider
                        .prepare_graph_write(context, store, definitions, id, changes)
                        .map_err(|error| {
                            DataServiceError::Runtime(RuntimeError::DynamicField(error))
                        })?,
                );
                dynamic_keys.push(key.clone());
            }
            store
                .validate_writes(&dynamic_writes)
                .map_err(|error| DataServiceError::Runtime(RuntimeError::DynamicField(error)))?;
        }
        let mut ordered_insert_batches = Vec::<(String, Vec<crate::EntityKey>)>::new();
        for key in ordered_insert_keys {
            let entity = key.entity.to_string();
            if let Some((batch_entity, keys)) = ordered_insert_batches.last_mut()
                && *batch_entity == entity
            {
                keys.push(key);
                continue;
            }
            ordered_insert_batches.push((entity, vec![key]));
        }

        let mut prepared_insert_batches = Vec::new();
        for (entity, keys) in ordered_insert_batches {
            let descriptor = self
                .data_service
                .metadata
                .context
                .require_entity(&entity)
                .map_err(DataServiceError::Runtime)?;
            let mut cmd = teaql_core::BatchInsertCommand::new(&descriptor.name);
            let mut traces = Vec::new();
            for key in &keys {
                let record = checked_changes.get(key).unwrap();
                let mut db_record: crate::EntityValues = record.clone_with_capacity(2).into();
                let real_id = generated_ids
                    .get(key)
                    .cloned()
                    .unwrap_or_else(|| key.id.clone());
                db_record.insert_named("id", real_id);
                crate::data_service::helpers::ensure_initial_version(&mut db_record, descriptor);
                crate::data_service::helpers::ensure_timestamps(
                    &mut db_record,
                    descriptor,
                    true,
                    self.data_service.metadata.context,
                );
                let location = locations.get(key).cloned().unwrap_or_default();
                self.data_service
                    .metadata
                    .context
                    .validate_required_create_payload(&entity, &db_record, &location)
                    .map_err(DataServiceError::Runtime)?;
                cmd.batch_values.push(db_record.into());
                let my_trace = resolve_trace_chain(root.get_trace_chain(key), &trace_chain);
                traces.push(my_trace);
            }
            cmd.trace_chains = traces;
            prepared_insert_batches.push(cmd);
        }

        // The required-field gate above is complete before Deletes, Inserts,
        // or Updates. Ledger deletion is versioned soft delete, so physical
        // foreign keys do not impose child-before-parent ordering here.
        for key in &deleted_keys {
            if new_keys.contains(key) {
                continue;
            }
            let id = key.id.clone();
            let mut cmd = teaql_core::DeleteCommand::new(key.entity.as_ref(), id);
            if let Some(version) = root.get_original_version(key) {
                cmd = cmd.expected_version(version);
            }
            cmd.trace_chain = resolve_trace_chain(root.get_trace_chain(key), &trace_chain);
            self.delete_internal(&cmd).await?;
        }

        for cmd in prepared_insert_batches {
            self.execute_prepared_batch_insert(cmd).await?;
        }

        for key in &recovered_keys {
            let version = root
                .get_original_version(key)
                .expect("recovery versions preflighted");
            let mut cmd =
                teaql_core::RecoverCommand::new(key.entity.as_ref(), key.id.clone(), version);
            if let Some(values) = checked_changes.get(key) {
                for (field, value) in values {
                    if field != "id" && field != "version" {
                        cmd.values.insert(field.clone(), value.clone());
                    }
                }
            }
            cmd.trace_chain = resolve_trace_chain(root.get_trace_chain(key), &trace_chain);
            self.scoped_data_service_internal(key.entity.to_string())
                .recover_internal(&cmd)
                .await?;
        }

        for (signature, keys) in update_batches {
            let descriptor = self
                .data_service
                .metadata
                .context
                .require_entity(&signature.entity)
                .map_err(DataServiceError::Runtime)?;
            let mut update_fields: Vec<String> = signature
                .fields
                .into_iter()
                .map(|field| field.name().to_owned())
                .collect();
            if descriptor
                .properties
                .iter()
                .any(|p| p.name == "update_time")
                && !update_fields.iter().any(|field| field == "update_time")
            {
                update_fields.push("update_time".to_owned());
            }
            if let Some(version_property) = descriptor.version_property()
                && !update_fields.contains(&version_property.name)
            {
                update_fields.push(version_property.name.clone());
            }
            let mut cmd = teaql_core::BatchUpdateCommand::new(&descriptor.name, update_fields);
            let mut traces = Vec::new();
            for key in &keys {
                let record = checked_changes.get(key).unwrap();
                let mut db_record: crate::EntityValues = record.clone_with_capacity(2).into();
                db_record.insert_named("id", key.id.clone());
                crate::data_service::helpers::increment_version(
                    &mut db_record,
                    descriptor,
                    root.get_original_version(key),
                )
                .map_err(DataServiceError::Runtime)?;
                crate::data_service::helpers::ensure_timestamps(
                    &mut db_record,
                    descriptor,
                    false,
                    self.data_service.metadata.context,
                );
                cmd.batch_values.push(db_record.into());
                cmd.batch_ids.push(key.id.clone());
                cmd.batch_expected_versions
                    .push(root.get_original_version(key));
                cmd.batch_old_values.push(root.original_values_for(key));
                let my_trace = resolve_trace_chain(root.get_trace_chain(key), &trace_chain);
                traces.push(my_trace);
            }
            cmd.trace_chains = traces;
            self.execute_prepared_batch_update(cmd).await?;
        }

        let mut outcome = LedgerExecutionOutcome {
            generated_ids,
            dynamic_readbacks: None,
        };
        if !dynamic_writes.is_empty() {
            outcome.dynamic_readbacks = Some(Box::new(DynamicReadbacks {
                rows: Box::pin(self.persist_dynamic_writes(
                    &root,
                    change_set,
                    &dynamic_keys,
                    &dynamic_writes,
                ))
                .await?,
            }));
        }
        Ok(outcome)
    }

    async fn persist_dynamic_writes(
        &self,
        root: &crate::EntityRuntimeState,
        change_set: &crate::EntityChangeSet,
        keys: &[crate::EntityKey],
        writes: &[teaql_data_service::dynamic_fields::DynamicFieldWrite],
    ) -> Result<
        BTreeMap<crate::EntityKey, teaql_core::dynamic_fields::DynamicFieldValues>,
        DataServiceError<E::Error>,
    > {
        use teaql_core::dynamic_fields::{
            DynamicFieldError, DynamicFieldMutation, DynamicFieldSelection, DynamicFieldValues,
        };
        let invalid = |code, field: String| {
            DataServiceError::Runtime(RuntimeError::DynamicField(DynamicFieldError {
                code,
                field,
            }))
        };
        let store = self
            .data_service
            .executor
            .dynamic_field_store()
            .ok_or_else(|| invalid("DYNAMIC_FIELD_TRANSACTION_BINDING_REQUIRED", "save".into()))?;
        let intent = teaql_core::MutationIntent::from_optional(root.get_comment().as_deref())
            .map_err(RuntimeError::from)
            .map_err(DataServiceError::Runtime)?;
        store
            .apply_writes(writes, &intent)
            .await
            .map_err(|error| DataServiceError::Runtime(RuntimeError::DynamicField(error)))?;
        let query_intent = teaql_core::QueryIntent::new(
            intent.comment(),
            "runtime: read authoritative graph extensions",
        )
        .map_err(RuntimeError::from)
        .map_err(DataServiceError::Runtime)?;
        let mut readbacks = BTreeMap::new();
        for (key, write) in keys.iter().zip(writes) {
            let mut codes = write
                .changes
                .keys()
                .cloned()
                .collect::<std::collections::BTreeSet<_>>();
            if key.entity.as_ref() == self.entity
                && let Some(loaded) = root.loaded_dynamic_fields()
            {
                codes.extend(loaded.selected_codes().iter().cloned());
            }
            let selection = DynamicFieldSelection::fields(
                codes
                    .into_iter()
                    .map(|code| {
                        write
                            .definitions
                            .data_type(&code)
                            .map(|data_type| (code, data_type))
                    })
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|error| {
                        DataServiceError::Runtime(RuntimeError::DynamicField(error))
                    })?,
            )
            .map_err(|error| DataServiceError::Runtime(RuntimeError::DynamicField(error)))?;
            let mut rows = store
                .load_values(
                    &write.namespace,
                    &write.definitions,
                    &[write.owner_id],
                    &selection,
                    &query_intent,
                )
                .await
                .map_err(|error| DataServiceError::Runtime(RuntimeError::DynamicField(error)))?;
            if rows.len() != 1 || !rows.contains_key(&write.owner_id) {
                return Err(invalid(
                    "DYNAMIC_FIELD_READBACK_MISMATCH",
                    key.entity.to_string(),
                ));
            }
            let values = rows.remove(&write.owner_id).unwrap();
            if values.keys().any(|code| !selection.contains(code)) {
                return Err(invalid(
                    "DYNAMIC_FIELD_UNSELECTED_VALUE",
                    key.entity.to_string(),
                ));
            }
            for (code, mutation) in &write.changes {
                if matches!(mutation, DynamicFieldMutation::Set(_)) != values.contains_key(code) {
                    return Err(invalid("DYNAMIC_FIELD_READBACK_MISMATCH", code.clone()));
                }
            }
            let fields = DynamicFieldValues::from_values(write.definitions.clone(), values)
                .map_err(|error| DataServiceError::Runtime(RuntimeError::DynamicField(error)))?;
            let changes = write
                .changes
                .iter()
                .map(|(code, mutation)| {
                    crate::EntityPropertyChange::new(
                        format!("#{code}"),
                        change_set
                            .dynamic_originals(key)
                            .and_then(|values| values.get(code))
                            .cloned()
                            .flatten(),
                        Some(crate::dynamic_fields::mutation_audit_value(
                            mutation,
                            fields.values().get(code),
                        )),
                    )
                })
                .collect::<Vec<_>>();
            crate::commit_audit::enrich_dynamic(
                self.data_service.metadata.context,
                &key.entity,
                write.owner_id,
                changes,
            )
            .map_err(DataServiceError::Runtime)?;
            readbacks.insert(key.clone(), fields);
        }
        Ok(readbacks)
    }
}

#[cfg(test)]
mod ledger_trace_resolution_tests {
    use super::resolve_trace_chain;
    use teaql_core::{TraceKind, TraceNode};

    #[test]
    fn complete_ledger_chain_replaces_fallback_and_empty_chain_inherits_it() {
        let root = TraceNode::typed(TraceKind::AuditReason, "CustomerOrder", Some(1), "root");
        let child = TraceNode::typed(TraceKind::AuditReason, "OrderItem", Some(1), "child");
        let fallback = vec![root.clone()];
        let specific = vec![root, child];
        assert_eq!(resolve_trace_chain(specific.clone(), &fallback), specific);
        assert_eq!(resolve_trace_chain(Vec::new(), &fallback), fallback);
        assert_eq!(resolve_trace_chain(Vec::new(), &[]), Vec::new());
        // Neither resolving the specific item nor its sibling consumes or
        // mutates the shared fallback. Equal numeric IDs remain typed.
        assert_eq!(resolve_trace_chain(Vec::new(), &fallback), fallback);
        assert_eq!(fallback.len(), 1);
    }
}
