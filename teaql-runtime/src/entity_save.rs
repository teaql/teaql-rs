#![allow(clippy::items_after_test_module)] // Save-contract tests intentionally sit near the API.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;

use teaql_core::{Entity, MutationValues, Value};

use crate::ledger_keys::{
    canonical_field_from_storage, canonical_values_from_storage, storage_fields_from_ledger,
    storage_values_from_ledger,
};
use crate::{
    DataServiceError, GraphNode, GraphOperation, ObjectLocation, RuntimeError, UserContext,
};

mod context_roots;
mod context_undo;
#[cfg(test)]
mod natural_message_tests;
mod restoration;
#[cfg(test)]
mod restoration_view_tests;

#[derive(Clone, Copy)]
struct FixClockSnapshot {
    context: usize,
    time: teaql_core::time::Timestamp,
}

impl FixClockSnapshot {
    fn capture(context: &UserContext) -> Self {
        Self {
            context: std::ptr::from_ref(context) as usize,
            time: teaql_core::time::Timestamp(context.business_time().timestamp_millis()),
        }
    }
}

tokio::task_local! {
    static GRAPH_FIX_TIME: FixClockSnapshot;
    static GRAPH_FIX_EVIDENCE: (usize, Arc<std::sync::Mutex<Vec<crate::FixEvidence>>>);
}

pub(crate) fn current_graph_fix_time(context: &UserContext) -> Option<teaql_core::time::Timestamp> {
    GRAPH_FIX_TIME
        .try_with(|value| {
            (value.context == std::ptr::from_ref(context) as usize).then_some(value.time)
        })
        .ok()
        .flatten()
}

/// A standalone checker is also one Fix invocation. Capture once, while
/// preserving the enclosing graph's snapshot for composed child checkers.
pub(crate) fn with_fix_time<T>(context: &UserContext, operation: impl FnOnce() -> T) -> T {
    if current_graph_fix_time(context).is_some() {
        return operation();
    }
    let snapshot = FixClockSnapshot::capture(context);
    let evidence = Arc::new(std::sync::Mutex::new(Vec::new()));
    let result = GRAPH_FIX_TIME.sync_scope(snapshot, || {
        GRAPH_FIX_EVIDENCE.sync_scope((snapshot.context, evidence.clone()), operation)
    });
    context.replace_last_fix_evidence(evidence.lock().unwrap().clone());
    result
}

async fn with_graph_fix_scope<F: Future>(context: &UserContext, operation: F) -> F::Output {
    let evidence = Arc::new(std::sync::Mutex::new(Vec::new()));
    let snapshot = FixClockSnapshot::capture(context);
    // A new graph always captures a new instant, even when invoked by another
    // operation in the same task. Contexts never inherit each other's clocks.
    let result = GRAPH_FIX_TIME
        .scope(
            snapshot,
            GRAPH_FIX_EVIDENCE.scope((snapshot.context, evidence.clone()), operation),
        )
        .await;
    context.replace_last_fix_evidence(evidence.lock().unwrap().clone());
    result
}

pub(crate) fn record_graph_fix_evidence(context: &UserContext, evidence: crate::FixEvidence) {
    let _ = GRAPH_FIX_EVIDENCE.try_with(|(owner, current)| {
        if *owner == std::ptr::from_ref(context) as usize {
            current.lock().unwrap().push(evidence);
        }
    });
}

#[cfg(test)]
mod fix_clock_scope_tests {
    use super::*;
    use chrono::{DateTime, TimeZone, Utc};
    use std::sync::atomic::{AtomicI64, Ordering};

    struct AdvancingClock(Arc<AtomicI64>);
    impl crate::BusinessClock for AdvancingClock {
        fn business_time(&self) -> DateTime<Utc> {
            Utc.timestamp_millis_opt(self.0.fetch_add(1, Ordering::SeqCst))
                .unwrap()
        }
    }

    #[tokio::test]
    async fn standalone_fixes_in_another_context_do_not_pollute_graph_evidence() {
        let first = UserContext::new();
        let second = UserContext::new();
        let evidence = |entity| {
            crate::FixEvidence::new(
                entity,
                "create_time",
                crate::FixEvidenceSource::Clock,
                "graphClock",
            )
        };
        with_graph_fix_scope(&first, async {
            first.record_fix_evidence(evidence("First"));
            with_fix_time(&second, || second.record_fix_evidence(evidence("Second")));
            assert_eq!(second.last_fix_evidence(), vec![evidence("Second")]);
        })
        .await;
        assert_eq!(first.last_fix_evidence(), vec![evidence("First")]);
    }

    #[tokio::test]
    async fn dropping_an_in_flight_graph_restores_the_clock_scope() {
        let ticks = Arc::new(AtomicI64::new(1000));
        let context = UserContext::new().with_business_clock(AdvancingClock(ticks.clone()));
        let mut pending = Box::pin(with_graph_fix_scope(&context, async {
            assert_eq!(context.fix_time().as_millis(), 1000);
            std::future::pending::<()>().await;
        }));
        std::future::poll_fn(|cx| {
            assert!(pending.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        drop(pending);
        assert!(current_graph_fix_time(&context).is_none());
        with_graph_fix_scope(&context, async {
            assert_eq!(context.fix_time().as_millis(), 1001);
        })
        .await;
    }

    #[tokio::test]
    async fn graph_and_standalone_fix_capture_once_and_restore_after_failure() {
        let ticks = Arc::new(AtomicI64::new(1_961_662_530_000));
        let context = UserContext::new().with_business_clock(AdvancingClock(ticks.clone()));
        let first = ticks.load(Ordering::SeqCst);
        let result: Result<(), ()> = with_graph_fix_scope(&context, async {
            assert_eq!(context.fix_time().as_millis(), first);
            tokio::task::yield_now().await;
            with_fix_time(&context, || {
                assert_eq!(context.fix_time().as_millis(), first)
            });
            assert_eq!(ticks.load(Ordering::SeqCst), first + 1);
            Err(())
        })
        .await;
        assert!(result.is_err());
        assert!(current_graph_fix_time(&context).is_none());
        with_fix_time(&context, || {
            assert_eq!(context.fix_time().as_millis(), first + 1);
            assert_eq!(context.fix_time().as_millis(), first + 1);
        });
        assert_eq!(ticks.load(Ordering::SeqCst), first + 2);
    }

    #[tokio::test]
    async fn independent_contexts_and_new_graphs_never_reuse_an_enclosing_snapshot() {
        let ticks = Arc::new(AtomicI64::new(1000));
        let first = UserContext::new().with_business_clock(AdvancingClock(ticks.clone()));
        let second = UserContext::new().with_business_clock(crate::FixedBusinessClock::new(
            Utc.timestamp_millis_opt(9000).unwrap(),
        ));
        with_graph_fix_scope(&first, async {
            assert_eq!(first.fix_time().as_millis(), 1000);
            assert_eq!(second.fix_time().as_millis(), 9000);
            with_graph_fix_scope(&first, async {
                assert_eq!(first.fix_time().as_millis(), 1001);
            })
            .await;
            assert_eq!(first.fix_time().as_millis(), 1000);
            with_graph_fix_scope(&second, async {
                assert_eq!(second.fix_time().as_millis(), 9000);
                assert!(current_graph_fix_time(&first).is_none());
            })
            .await;
            assert_eq!(first.fix_time().as_millis(), 1000);
        })
        .await;
        assert!(current_graph_fix_time(&first).is_none());
        assert!(current_graph_fix_time(&second).is_none());
    }
}

// An async save can be cancelled after the provider starts committing or
// rolling back. Without a confirmed acknowledgement, retrying its retained
// mutation ledger could duplicate durable business rows or Outbox events.
struct LedgerTransactionOutcomeGuard {
    root: crate::EntityRuntimeState,
    confirmed: bool,
}

impl LedgerTransactionOutcomeGuard {
    fn new(root: crate::EntityRuntimeState) -> Self {
        Self {
            root,
            confirmed: false,
        }
    }

    fn confirm(&mut self) {
        self.confirmed = true;
    }
}

impl Drop for LedgerTransactionOutcomeGuard {
    fn drop(&mut self) {
        if !self.confirmed {
            self.root.mark_transaction_outcome_unknown();
        }
    }
}

// ---------------------------------------------------------------------------
// DynGraphSaver — type-erased graph save capability
// ---------------------------------------------------------------------------

/// Object-safe trait for saving a [`GraphNode`] tree to the database.
///
/// A concrete implementation is registered in [`UserContext`] during setup so
/// that [`Audited::save`] can persist entities without exposing the underlying
/// executor type to business code.
pub(crate) trait DynGraphSaver: Send + Sync {
    fn save_graph_dyn<'a>(
        &'a self,
        context: &'a UserContext,
        node: GraphNode,
    ) -> Pin<Box<dyn Future<Output = Result<GraphNode, RuntimeError>> + Send + 'a>>;

    fn save_ledger_dyn<'a>(
        &'a self,
        context: &'a UserContext,
        node: GraphNode,
        root: crate::EntityRuntimeState,
        context_undo: Option<context_undo::ContextUndo>,
    ) -> Pin<Box<dyn Future<Output = Result<GraphNode, RuntimeError>> + Send + 'a>>;
}

/// Marker struct that implements [`DynGraphSaver`] for a specific executor type `E`.
///
/// `E` is the full executor type (e.g. `SqlDataServiceExecutor<SqliteDialect, …>`).
/// The struct itself is zero-sized; the actual executor is retrieved from
/// [`UserContext`] at call time.
pub(crate) struct GraphSaverFor<E> {
    _marker: PhantomData<fn() -> E>,
}

impl<E> GraphSaverFor<E> {
    pub(crate) fn new() -> Self {
        Self {
            _marker: PhantomData,
        }
    }
}

impl<E> DynGraphSaver for GraphSaverFor<E>
where
    E: teaql_data_service::QueryExecutor
        + teaql_data_service::MutationExecutor
        + teaql_data_service::TransactionExecutor
        + Send
        + Sync
        + 'static,
    for<'tx> <E as teaql_data_service::TransactionExecutor>::Tx<'tx>: Send + Sync,
{
    fn save_graph_dyn<'a>(
        &'a self,
        context: &'a UserContext,
        node: GraphNode,
    ) -> Pin<Box<dyn Future<Output = Result<GraphNode, RuntimeError>> + Send + 'a>> {
        Box::pin(async move {
            if context.committed_event_source().is_some() {
                return Err(RuntimeError::Graph(
                    "committed-event capture requires the audited Entity Mutation Ledger save path"
                        .into(),
                ));
            }
            teaql_core::MutationIntent::from_optional(node.comment.as_deref())?;
            let entity = node.entity.clone();
            let executor = context
                .require_resource::<E>()
                .map_err(|e| RuntimeError::Graph(e.to_string()))?;
            // Build and review the complete immutable plan before opening the
            // transaction. A denied policy therefore cannot begin a provider
            // transaction or perform a partial graph mutation.
            let plan = crate::EntityDataService::for_executor(context, &entity, executor)
                .plan_graph(node)
                .await
                .map_err(data_service_error_into_runtime)?;
            let policy_plan = crate::graph_policy_plan(context, &plan)?;
            let governance = context.review_mutation_plan(&policy_plan)?;
            let tx = teaql_data_service::TransactionExecutor::begin(executor)
                .await
                .map_err(|e| RuntimeError::Graph(e.to_string()))?;
            let (result, audit_events) = crate::commit_audit::collect(
                context,
                crate::with_mutation_governance(governance, async {
                    let eds = crate::EntityDataService::for_executor(context, entity, &tx);
                    eds.execute_graph_plan_internal(plan).await
                }),
            )
            .await;
            match result {
                Ok(saved) => {
                    teaql_data_service::Transaction::commit(tx)
                        .await
                        .map_err(|_| RuntimeError::TransactionOutcomeUnknown)?;
                    crate::commit_audit::deliver(context, audit_events)?;
                    Ok(saved)
                }
                Err(error) => {
                    teaql_data_service::Transaction::rollback(tx)
                        .await
                        .map_err(|_| RuntimeError::TransactionOutcomeUnknown)?;
                    Err(match error {
                        DataServiceError::Runtime(r) => r,
                        other => RuntimeError::Graph(other.to_string()),
                    })
                }
            }
        })
    }

    fn save_ledger_dyn<'a>(
        &'a self,
        context: &'a UserContext,
        mut node: GraphNode,
        root: crate::EntityRuntimeState,
        context_undo: Option<context_undo::ContextUndo>,
    ) -> Pin<Box<dyn Future<Output = Result<GraphNode, RuntimeError>> + Send + 'a>> {
        Box::pin(async move {
            root.require_known_transaction_outcome()?;
            if root.has_pending_dynamic_mutations() {
                context.dynamic_graph_provider()?;
            }
            capture_ledger_trace_scopes(&root, &node)?;
            let changes = root.current_change_set();
            let entity = node.entity.clone();
            let executor = context
                .require_resource::<E>()
                .map_err(|e| RuntimeError::Graph(e.to_string()))?;
            let descriptor = context.require_entity(&entity)?;
            let id_prop = descriptor.id_property().ok_or_else(|| {
                RuntimeError::Graph(format!("entity {entity} has no id property"))
            })?;
            let current_id = node
                .values
                .get(&id_prop.name)
                .cloned()
                .unwrap_or(Value::I64(0));
            let root_key = crate::EntityKey::new(entity.clone(), current_id);
            reject_cancelled_new_root(&root, &root_key)?;
            let policy_plan =
                crate::mutation_policy::ledger_policy_plan_from(context, &node, &root, &changes)?;
            let governance = context.review_mutation_plan(&policy_plan)?;
            let tx = teaql_data_service::TransactionExecutor::begin(executor)
                .await
                .map_err(|e| RuntimeError::Graph(e.to_string()))?;
            let mut outcome = LedgerTransactionOutcomeGuard::new(root.clone());
            let (result, audit_events) = crate::commit_audit::collect(
                context,
                crate::with_mutation_governance(governance, async {
                    let eds = crate::EntityDataService::for_executor(context, &entity, &tx)
                        .with_ledger_privacy_from(&root, &changes)
                        .map_err(DataServiceError::Runtime)?
                        .with_mutation_intent(
                            teaql_core::MutationIntent::from_optional(node.comment.as_deref())
                                .map_err(RuntimeError::from)
                                .map_err(DataServiceError::Runtime)?,
                        );
                    let update_preimages = match context.committed_event_source().is_some() {
                        true => {
                            crate::committed_events::capture_update_preimages(context, &eds, &root)
                                .await?
                        }
                        false => BTreeMap::new(),
                    };
                    let locations = ledger_object_locations(&node);
                    let mut generated_ids = eds
                        .execute_ledger_plan_internal_with_changes(
                            root.clone(),
                            &locations,
                            &changes,
                        )
                        .await?;
                    if let Some(readbacks) = &mut generated_ids.dynamic_readbacks {
                        node.dynamic_fields = readbacks
                            .remove(&root_key)
                            .map(Box::new)
                            .or(node.dynamic_fields.take());
                    }
                    if let Some(new_id) = generated_ids.get(&root_key) {
                        node.values.insert(id_prop.name.clone(), new_id.clone());
                    }
                    // The database is authoritative for IDs, versions, defaults,
                    // triggers and conversions. Read on the transaction-owned
                    // executor before commit; an ambient post-commit read can race
                    // another writer or fail after the write is irreversible.
                    let persisted_id =
                        node.values.get(&id_prop.name).cloned().ok_or_else(|| {
                            DataServiceError::Runtime(RuntimeError::Graph(format!(
                                "saved {entity} missing identity field {}",
                                id_prop.name
                            )))
                        })?;
                    node.values = eds
                        .fetch_graph_current_row_internal(
                            &entity,
                            &id_prop.name,
                            &persisted_id,
                            root.get_trace_chain(&root_key),
                        )
                        .await?
                        .map(Into::into)
                        .ok_or_else(|| {
                            DataServiceError::Runtime(RuntimeError::Graph(format!(
                                "persisted {entity} record could not be read back"
                            )))
                        })?;
                    if let Some(source) = context.committed_event_source()
                        && let Some(append) = crate::committed_events::freeze_ledger_set(
                            context,
                            &eds,
                            &root,
                            &generated_ids,
                            &update_preimages,
                            source,
                        )
                        .await?
                    {
                        let recorded =
                            teaql_data_service::Transaction::append_committed_set(&tx, &append)
                                .await
                                .map_err(|error| {
                                    DataServiceError::Runtime(RuntimeError::Graph(format!(
                                        "committed-event append failed: {error}"
                                    )))
                                })?;
                        if !recorded {
                            return Err(DataServiceError::Runtime(RuntimeError::Graph(
                                "committed-event capture is unsupported by this transaction".into(),
                            )));
                        }
                    }
                    Ok(())
                }),
            )
            .await;
            match result {
                Ok(()) => {
                    teaql_data_service::Transaction::commit(tx)
                        .await
                        .map_err(|_| {
                            root.mark_transaction_outcome_unknown();
                            RuntimeError::TransactionOutcomeUnknown
                        })?;
                }
                Err(error) => {
                    teaql_data_service::Transaction::rollback(tx)
                        .await
                        .map_err(|_| {
                            root.mark_transaction_outcome_unknown();
                            RuntimeError::TransactionOutcomeUnknown
                        })?;
                    outcome.confirm();
                    return Err(match error {
                        DataServiceError::Runtime(r) => r,
                        other => RuntimeError::Graph(other.to_string()),
                    });
                }
            }
            root.clear_committed();
            outcome.confirm();
            // A failure delivering committed audit facts must never restore
            // automatic fields that the same transaction already persisted.
            if let Some(mut undo) = context_undo {
                undo.accept();
            }
            crate::commit_audit::deliver(context, audit_events)?;
            Ok(node)
        })
    }
}

fn loaded_relation_fields<T: Entity>(entity: &T) -> Vec<String> {
    // Capture only immutable load markers before GraphNode extraction consumes
    // the entity. No relationship objects or mutation ownership are cloned.
    T::entity_descriptor()
        .relations
        .iter()
        .filter(|relation| entity.is_field_loaded(&relation.name))
        .map(|relation| relation.name.clone())
        .collect()
}

fn decode_saved_ledger_entity<T: Entity>(
    mut saved: GraphNode,
    root: &crate::EntityRuntimeState,
    preserve_relations: bool,
    original_relation_fields: &[String],
) -> Result<T, RuntimeError> {
    // An edge entry can be an unfetched identity-only placeholder. Only the
    // original entity's explicit load markers prove that detail was loaded.
    let restored_fields = (preserve_relations && !original_relation_fields.is_empty()).then(|| {
        let mut fields = saved.values.keys().cloned().collect::<BTreeSet<_>>();
        fields.extend(original_relation_fields.iter().cloned());
        fields
    });
    let fields = saved.dynamic_fields.take();
    let row = teaql_core::CompactRow::from_map(saved.values.into());
    let mut entity = match preserve_relations {
        true => T::from_compact_row_with_context(row, root),
        false => T::from_compact_row(row),
    }
    .map_err(|error| RuntimeError::Graph(error.to_string()))?;
    if let Some(fields) = restored_fields {
        // Authoritative scalar SQL does not repeat the relation columns. Keep
        // loaded markers only for the immutable edges intentionally retained.
        entity.set_checker_loaded_fields(fields);
    }
    if let Some(fields) = fields {
        let base = entity.loaded_state_snapshot().ok_or_else(|| {
            RuntimeError::Graph("indexed state missing from dynamic save result".into())
        })?;
        let state = teaql_core::LoadedSnapshot::with_dynamic_fields(&base, &fields)
            .map_err(RuntimeError::Graph)?;
        entity
            .install_loaded_dynamic_fields(*fields, state)
            .map_err(|error| RuntimeError::Graph(error.to_string()))?;
    }
    Ok(entity)
}

fn decode_unchanged_ledger_entity<T: Entity>(
    mut node: GraphNode,
    root: &crate::EntityRuntimeState,
    original_state: Option<Arc<teaql_core::LoadedSnapshot>>,
    original_relation_fields: &[String],
) -> Result<T, RuntimeError> {
    node.values.remove("_loaded_fields");
    // No SQL readback is available for a no-op. Rehydrate the input view's
    // readonly subtype tag without recording a business field or mutation.
    if let Some(name) = root.loaded_runtime_type(T::ENTITY_NAME) {
        node.values.insert("_type_".into(), Value::from(name));
    }
    let mut entity = decode_saved_ledger_entity::<T>(node, root, true, original_relation_fields)?;
    if let Some(state) = original_state {
        // No SQL readback occurred: the complete original view geometry remains
        // authoritative, including absent-but-typed properties, dynamic fields,
        // selected nulls and loaded edges. Never share the row-owned payload.
        entity
            .install_loaded_state_snapshot(state)
            .map_err(|error| RuntimeError::Graph(error.to_string()))?;
    }
    Ok(entity)
}

fn reject_cancelled_new_root(
    root: &crate::EntityRuntimeState,
    root_key: &crate::EntityKey,
) -> Result<(), RuntimeError> {
    if root.new_keys().contains(root_key) && root.deleted_keys().contains(root_key) {
        return Err(RuntimeError::Graph(format!(
            "cancelled new root {root_key:?}: create-then-delete has no persisted entity to return"
        )));
    }
    Ok(())
}

/// A scalar-only save can reuse an already loaded, immutable relation graph.
/// A changed relation key or a changed local FK would make that graph stale,
/// so the returned entity must expose those relations as NotLoaded instead.
fn can_preserve_loaded_relations(
    root: &crate::EntityRuntimeState,
    root_key: &crate::EntityKey,
    descriptor: &teaql_core::EntityDescriptor,
) -> bool {
    if !root.new_keys().is_empty()
        || !root.deleted_keys().is_empty()
        || !root.recovered_keys().is_empty()
    {
        return false;
    }
    if root
        .current_change_set()
        .dynamic_changes()
        .is_some_and(|changes| changes.keys().any(|key| key != root_key))
    {
        return false;
    }
    let changes = root.current_change_set();
    changes.changes().iter().all(|(key, fields)| {
        key == root_key
            && fields.keys().all(|field| {
                !descriptor
                    .relations
                    .iter()
                    .any(|relation| relation.name == *field || relation.local_key == *field)
            })
    })
}

#[cfg(test)]
mod save_relation_state_tests {
    use super::can_preserve_loaded_relations;
    use crate::{EntityKey, EntityRuntimeState};
    use teaql_core::{EntityDescriptor, RelationDescriptor, Value};

    fn descriptor() -> EntityDescriptor {
        let mut descriptor = EntityDescriptor::new("Order");
        descriptor
            .relations
            .push(RelationDescriptor::new("customer", "Customer").local_key("customer_id"));
        descriptor
    }

    #[test]
    fn scalar_change_keeps_snapshot_but_relation_changes_invalidate_it() {
        let root = EntityRuntimeState::default();
        let order = EntityKey::new("Order", Value::I64(1));
        let child = EntityKey::new("OrderLine", Value::I64(2));
        root.set(order.clone(), "total_amount", Value::I64(100));
        assert!(can_preserve_loaded_relations(&root, &order, &descriptor()));
        root.set(child, "sku", Value::Text("CHANGED".into()));
        assert!(!can_preserve_loaded_relations(&root, &order, &descriptor()));

        let root = EntityRuntimeState::default();
        root.set(order.clone(), "customer_id", Value::I64(3));
        assert!(!can_preserve_loaded_relations(&root, &order, &descriptor()));

        let root = EntityRuntimeState::default();
        root.set(order.clone(), "customer", Value::I64(3));
        assert!(!can_preserve_loaded_relations(&root, &order, &descriptor()));
    }

    #[derive(Clone, Debug, PartialEq, teaql_macros::TeaqlEntity)]
    #[teaql(entity = "ReadbackPlatform")]
    struct Platform {
        #[teaql(id)]
        id: u64,
        name: String,
    }

    #[teaql_macros::teaql_entity]
    #[derive(Clone, Debug, PartialEq, teaql_macros::TeaqlEntity)]
    #[teaql(entity = "ReadbackSchool")]
    struct School {
        #[teaql(id)]
        id: u64,
        #[teaql(version)]
        version: i64,
        name: String,
        platform_id: Option<u64>,
        #[teaql(relation(
            target = "ReadbackPlatform",
            local_key = "platform_id",
            foreign_key = "id"
        ))]
        platform: Option<Box<Platform>>,
        #[teaql(skip)]
        __load_state: teaql_core::eval::LoadState,
    }

    fn saved(id: u64, platform_id: Value) -> crate::GraphNode {
        let mut node = crate::GraphNode::new("ReadbackSchool");
        node.values.insert("id".into(), Value::U64(id));
        node.values.insert("version".into(), Value::I64(2));
        node.values
            .insert("name".into(), Value::Text("renamed".into()));
        node.values.insert("platform_id".into(), platform_id);
        node
    }

    #[test]
    fn scalar_readback_retains_exact_loaded_edge_marker_and_readonly_graph() {
        use crate::LedgerEntity as _;
        use teaql_core::Entity as _;
        let root = EntityRuntimeState::default();
        let mut graph = crate::EntityGraphBuilder::default();
        graph.install_relation_option(
            "ReadbackSchool",
            1,
            "platform",
            Some(Platform {
                id: 7,
                name: "campus".into(),
            }),
        );
        root.freeze_graph(graph).unwrap();
        let row = super::decode_saved_ledger_entity::<School>(
            saved(1, Value::U64(7)),
            &root,
            true,
            &["platform".into()],
        )
        .unwrap();
        assert!(row.is_field_loaded("name"));
        assert!(row.is_field_loaded("platform"));
        let state = row.entity_runtime_state().unwrap();
        assert_eq!(
            state
                .resolve_relation_option::<Platform>("ReadbackSchool", 1, "platform")
                .unwrap()
                .as_ref()
                .unwrap()
                .name,
            "campus"
        );
        assert!(state.current_change_set().is_empty());
        let invalidated = super::decode_saved_ledger_entity::<School>(
            saved(1, Value::U64(9)),
            &root,
            false,
            &["platform".into()],
        )
        .unwrap();
        assert!(!invalidated.is_field_loaded("platform"));
        assert!(
            invalidated
                .entity_runtime_state()
                .unwrap()
                .resolve_relation_option::<Platform>("ReadbackSchool", 1, "platform")
                .is_none()
        );
    }

    #[test]
    fn readback_never_invents_loaded_relation_from_fk_or_another_owner() {
        use teaql_core::Entity as _;
        let root = EntityRuntimeState::default();
        let mut graph = crate::EntityGraphBuilder::default();
        graph.install(
            7,
            Platform {
                id: 7,
                name: "cached entity alone is insufficient".into(),
            },
        );
        graph.install_relation_option("OtherOwner", 1, "platform", Some(7_u64));
        graph.install_relation_option("ReadbackSchool", 2, "platform", Some(7_u64));
        root.freeze_graph(graph).unwrap();
        let row =
            super::decode_saved_ledger_entity::<School>(saved(1, Value::U64(7)), &root, true, &[])
                .unwrap();
        assert!(!row.is_field_loaded("platform"));
    }

    #[test]
    fn readback_retains_explicit_loaded_null_without_marking_absent_null_loaded() {
        use teaql_core::Entity as _;
        let root = EntityRuntimeState::default();
        let mut graph = crate::EntityGraphBuilder::default();
        graph.install_relation_option::<Platform>("ReadbackSchool", 1, "platform", None);
        root.freeze_graph(graph).unwrap();
        let loaded = super::decode_saved_ledger_entity::<School>(
            saved(1, Value::Null),
            &root,
            true,
            &["platform".into()],
        )
        .unwrap();
        let absent =
            super::decode_saved_ledger_entity::<School>(saved(2, Value::Null), &root, true, &[])
                .unwrap();
        assert!(loaded.is_field_loaded("platform"));
        assert!(!absent.is_field_loaded("platform"));
    }

    #[test]
    fn scalar_readback_retains_original_loaded_marker_with_legacy_flat_entity_index() {
        use teaql_core::Entity as _;
        let root = EntityRuntimeState::default();
        let mut graph = crate::EntityGraphBuilder::default();
        graph.install(
            7,
            Platform {
                id: 7,
                name: "legacy flat graph".into(),
            },
        );
        root.freeze_graph(graph).unwrap();
        let mut original =
            super::decode_saved_ledger_entity::<School>(saved(1, Value::U64(7)), &root, true, &[])
                .unwrap();
        assert!(!original.is_field_loaded("platform"));
        original.set_checker_loaded_fields(
            ["id", "version", "name", "platform_id", "platform"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
        );
        let snapshot = super::loaded_relation_fields(&original);
        let row = super::decode_saved_ledger_entity::<School>(
            saved(1, Value::U64(7)),
            &root,
            true,
            &snapshot,
        )
        .unwrap();
        assert!(row.is_field_loaded("platform"));
    }
}

#[cfg(test)]
mod transactional_ledger_readback_tests {
    use super::{
        DynGraphSaver, GraphSaverFor, save_audited_ledger_entity,
        save_audited_ledger_entity_with_executor,
    };
    use crate::{
        CommittedEventSource, EntityKey, EntityRuntimeState, GraphNode, InMemoryMetadataStore,
        MutationDecision, MutationPlan, MutationPolicy, MutationPolicyIdentity,
        MutationPolicySource, RawAuditEvent, RawAuditEventSink, RuntimeError, UserContext,
    };
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};
    use teaql_core::{
        CompactRow, DataType, Entity, EntityDescriptor, EntityError, MutationValues,
        PropertyDescriptor, TeaqlEntity, Value,
    };
    use teaql_data_service::{
        CommittedSetAppend, DataServiceCapabilities, DataServiceExecutor, ExecutionMetadata,
        MutationExecutor, MutationRequest, MutationResult, QueryExecutor, QueryRequest,
        QueryResult, Transaction, TransactionExecutor,
    };

    #[derive(Default)]
    struct State {
        row: BTreeMap<String, Value>,
        calls: Vec<&'static str>,
        fail_readback: bool,
        sqlite: Option<rusqlite::Connection>,
    }

    #[derive(Clone)]
    struct Ambient(Arc<Mutex<State>>);

    struct Tx(Arc<Mutex<State>>);

    #[derive(Clone)]
    struct CaptureEvents(Arc<Mutex<Vec<RawAuditEvent>>>);

    impl RawAuditEventSink for CaptureEvents {
        fn on_event(
            &self,
            _context: &UserContext,
            event: &RawAuditEvent,
        ) -> Result<(), RuntimeError> {
            self.0.lock().unwrap().push(event.clone());
            Ok(())
        }
    }

    struct DenyTaskPolicy;

    impl MutationPolicy for DenyTaskPolicy {
        fn identity(&self) -> MutationPolicyIdentity {
            MutationPolicyIdentity::new("task-policy", "1", "sha256:deny-task")
        }

        fn review(&self, _context: &UserContext, plan: &MutationPlan) -> MutationDecision {
            assert_eq!(plan.request_key, "Task.saveGraph");
            assert_eq!(plan.operations.len(), 1);
            MutationDecision::deny("TASK-DENIED", "task mutation denied", ["Task.name"])
        }
    }

    fn row_result(state: &State) -> QueryResult {
        QueryResult {
            rows: vec![teaql_core::CompactRow::from_map(state.row.clone())],
            metadata: ExecutionMetadata::unrecorded_query(1),
        }
    }

    impl DataServiceExecutor for Ambient {
        type Error = std::io::Error;

        fn capabilities(&self) -> DataServiceCapabilities {
            DataServiceCapabilities {
                query: true,
                mutation: true,
                transaction: true,
                ..Default::default()
            }
        }
    }

    impl DataServiceExecutor for Tx {
        type Error = std::io::Error;

        fn capabilities(&self) -> DataServiceCapabilities {
            Ambient(self.0.clone()).capabilities()
        }
    }

    impl QueryExecutor for Ambient {
        async fn query(&self, _request: QueryRequest) -> Result<QueryResult, Self::Error> {
            let mut state = self.0.lock().unwrap();
            state.calls.push("ambient-query");
            Ok(row_result(&state))
        }
    }

    impl QueryExecutor for Tx {
        async fn query(&self, _request: QueryRequest) -> Result<QueryResult, Self::Error> {
            let mut state = self.0.lock().unwrap();
            state.calls.push("transaction-query");
            if state.fail_readback && state.calls.contains(&"transaction-mutate") {
                return Ok(QueryResult {
                    rows: Vec::new(),
                    metadata: ExecutionMetadata::unrecorded_query(0),
                });
            }
            if let Some(connection) = &state.sqlite {
                let (id, version, name): (i64, i64, String) = connection
                    .query_row(
                        "SELECT id, version, name FROM task WHERE id = 1",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    )
                    .map_err(std::io::Error::other)?;
                return Ok(QueryResult {
                    rows: vec![CompactRow::from_map(BTreeMap::from([
                        ("id".to_owned(), Value::I64(id)),
                        ("version".to_owned(), Value::I64(version)),
                        ("name".to_owned(), Value::Text(name)),
                    ]))],
                    metadata: ExecutionMetadata::unrecorded_query(1),
                });
            }
            Ok(row_result(&state))
        }
    }

    impl MutationExecutor for Ambient {
        async fn mutate(&self, _request: MutationRequest) -> Result<MutationResult, Self::Error> {
            panic!("ledger writes must use the transaction executor")
        }
    }

    impl MutationExecutor for Tx {
        async fn mutate(&self, request: MutationRequest) -> Result<MutationResult, Self::Error> {
            let mut state = self.0.lock().unwrap();
            state.calls.push("transaction-mutate");
            match request.command {
                teaql_data_service::MutationCommand::Update(command) => {
                    assert_eq!(command.expected_version, Some(1));
                    for (field, value) in command.values {
                        if field == "name"
                            && let Some(connection) = &state.sqlite
                        {
                            connection
                                .execute(
                                    "UPDATE task SET name = ?1, version = 2 WHERE id = 1 AND version = 1",
                                    [value.try_text().expect("text fixture")],
                                )
                                .map_err(std::io::Error::other)?;
                        }
                        state.row.insert(field, value);
                    }
                }
                teaql_data_service::MutationCommand::Delete(command) => {
                    assert_eq!(command.expected_version, Some(1));
                    state.row.insert("version".to_owned(), Value::I64(-2));
                }
                other => panic!("unexpected mutation: {other:?}"),
            }
            Ok(MutationResult {
                affected_rows: 1,
                generated_values: Default::default(),
                persisted_snapshot: None,
                metadata: ExecutionMetadata::unrecorded_query(0),
            })
        }
    }

    impl TransactionExecutor for Ambient {
        type Tx<'a> = Tx;

        async fn begin(&self) -> Result<Self::Tx<'_>, Self::Error> {
            let mut state = self.0.lock().unwrap();
            state.calls.push("begin");
            if let Some(connection) = &state.sqlite {
                connection
                    .execute_batch("BEGIN IMMEDIATE")
                    .map_err(std::io::Error::other)?;
            }
            Ok(Tx(self.0.clone()))
        }
    }

    impl Transaction for Tx {
        type Error = std::io::Error;

        async fn append_committed_set(
            &self,
            append: &CommittedSetAppend,
        ) -> Result<bool, Self::Error> {
            let mut state = self.0.lock().unwrap();
            state.calls.push("transaction-outbox-append");
            let connection = match &state.sqlite {
                Some(connection) => connection,
                _ => {
                    return Ok(false);
                }
            };
            connection
                .execute(
                    "INSERT INTO outbox (payload_json) VALUES (?1)",
                    [&append.payload_json],
                )
                .map_err(std::io::Error::other)?;
            Ok(true)
        }

        async fn commit(self) -> Result<(), Self::Error> {
            {
                let mut state = self.0.lock().unwrap();
                if state.calls.contains(&"simulate-commit-failure") {
                    if let Some(connection) = &state.sqlite {
                        connection
                            .execute_batch("ROLLBACK")
                            .map_err(std::io::Error::other)?;
                    }
                    state.calls.push("commit-failed");
                    return Err(std::io::Error::other("COMMIT-SECRET-CANARY"));
                }
                if state.calls.contains(&"simulate-commit-ack-loss") {
                    if let Some(connection) = &state.sqlite {
                        connection
                            .execute_batch("COMMIT")
                            .map_err(std::io::Error::other)?;
                    }
                    state.calls.push("commit-durable-ack-lost");
                    return Err(std::io::Error::other("COMMIT-SECRET-CANARY"));
                }
                match state.calls.contains(&"simulate-commit-ack-pending") {
                    true => {
                        if let Some(connection) = &state.sqlite {
                            connection
                                .execute_batch("COMMIT")
                                .map_err(std::io::Error::other)?;
                        }
                        state.calls.push("commit-durable-ack-pending");
                    }
                    false => {
                        if let Some(connection) = &state.sqlite {
                            connection
                                .execute_batch("COMMIT")
                                .map_err(std::io::Error::other)?;
                        }
                        state.calls.push("commit");
                        // Simulate a concurrent writer becoming visible just after commit.
                        state.row.insert("version".to_owned(), Value::I64(3));
                        state
                            .row
                            .insert("name".to_owned(), Value::Text("other writer".to_owned()));
                        return Ok(());
                    }
                }
            }
            std::future::pending().await
        }

        async fn rollback(self) -> Result<(), Self::Error> {
            let mut state = self.0.lock().unwrap();
            state.calls.push("rollback");
            if state.calls.contains(&"simulate-rollback-ack-loss") {
                // A transport/provider can fail to confirm rollback after the
                // database has already committed. The caller cannot infer the
                // durable state from the rollback error.
                if let Some(connection) = &state.sqlite {
                    connection
                        .execute_batch("COMMIT")
                        .map_err(std::io::Error::other)?;
                }
                return Err(std::io::Error::other("ROLLBACK-SECRET-CANARY"));
            }
            if let Some(connection) = &state.sqlite {
                connection
                    .execute_batch("ROLLBACK")
                    .map_err(std::io::Error::other)?;
            }
            state.row.insert("version".to_owned(), Value::I64(1));
            state
                .row
                .insert("name".to_owned(), Value::Text("before".to_owned()));
            Ok(())
        }
    }

    #[tokio::test]
    async fn ledger_save_returns_transaction_snapshot_before_concurrent_commit_race() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let state = Arc::new(Mutex::new(State {
            row: BTreeMap::from([
                ("id".to_owned(), Value::I64(1)),
                ("version".to_owned(), Value::I64(1)),
                ("name".to_owned(), Value::Text("before".to_owned())),
            ]),
            calls: Vec::new(),
            fail_readback: false,
            sqlite: None,
        }));
        let descriptor = EntityDescriptor::new("Task")
            .property(PropertyDescriptor::new("id", DataType::I64).id())
            .property(PropertyDescriptor::new("version", DataType::I64).version())
            .property(PropertyDescriptor::new("name", DataType::Text));
        let context = UserContext::default()
            .with_metadata(InMemoryMetadataStore::new().with_entity(descriptor))
            .with_event_sink(CaptureEvents(events.clone()));
        let root = EntityRuntimeState::default();
        let key = EntityKey::new_static("Task", 1_i64);
        root.set_original_version(key.clone(), 1);
        root.set(key, "name", Value::Text("updated".to_owned()));
        let node = GraphNode::new("Task")
            .comment("verify transaction-owned ledger readback")
            .value("id", Value::I64(1))
            .value("version", Value::I64(1))
            .value("name", Value::Text("before".to_owned()));
        let mut context = context;
        context.insert_resource(Ambient(state.clone()));

        let saved = GraphSaverFor::<Ambient>::new()
            .save_ledger_dyn(&context, node, root, None)
            .await
            .unwrap();
        assert_eq!(saved.values.get("version"), Some(&Value::I64(2)));
        assert_eq!(
            saved.values.get("name"),
            Some(&Value::Text("updated".to_owned()))
        );
        let state = state.lock().unwrap();
        assert_eq!(state.row.get("version"), Some(&Value::I64(3)));
        assert_eq!(state.calls.last(), Some(&"commit"));
        assert!(!state.calls.contains(&"ambient-query"));
        let events = events.lock().unwrap();
        assert!(!events.is_empty());
        let governance = events[0]
            .mutation_governance
            .as_ref()
            .expect("audit event must retain the mutation governance snapshot");
        assert_eq!(governance.request_key, "Task.saveGraph");
        assert_eq!(governance.source, MutationPolicySource::GeneratedDefault);
        assert_eq!(governance.operations.len(), 1);
    }

    #[tokio::test]
    async fn failed_authoritative_readback_rolls_back_before_reporting_failure() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let state = Arc::new(Mutex::new(State {
            row: BTreeMap::from([
                ("id".to_owned(), Value::I64(1)),
                ("version".to_owned(), Value::I64(1)),
                ("name".to_owned(), Value::Text("before".to_owned())),
            ]),
            calls: Vec::new(),
            fail_readback: true,
            sqlite: None,
        }));
        let descriptor = EntityDescriptor::new("Task")
            .property(PropertyDescriptor::new("id", DataType::I64).id())
            .property(PropertyDescriptor::new("version", DataType::I64).version())
            .property(PropertyDescriptor::new("name", DataType::Text));
        let mut context = UserContext::default()
            .with_metadata(InMemoryMetadataStore::new().with_entity(descriptor))
            .with_event_sink(CaptureEvents(events.clone()));
        context.insert_resource(Ambient(state.clone()));
        let root = EntityRuntimeState::default();
        let key = EntityKey::new_static("Task", 1_i64);
        root.set_original_version(key.clone(), 1);
        root.set(key, "name", Value::Text("updated".to_owned()));
        let node = GraphNode::new("Task")
            .comment("verify rollback when authoritative readback fails")
            .value("id", Value::I64(1))
            .value("version", Value::I64(1))
            .value("name", Value::Text("before".to_owned()));

        let error = GraphSaverFor::<Ambient>::new()
            .save_ledger_dyn(&context, node, root.clone(), None)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("could not be read back"));
        let state = state.lock().unwrap();
        assert_eq!(state.calls.last(), Some(&"rollback"));
        assert!(!state.calls.contains(&"commit"));
        assert_eq!(state.row.get("version"), Some(&Value::I64(1)));
        assert!(
            events.lock().unwrap().is_empty(),
            "a rolled-back write must not emit a committed audit event"
        );
        assert_eq!(
            root.get_original_version(&EntityKey::new_static("Task", 1_i64)),
            Some(1)
        );
        assert!(root.require_known_transaction_outcome().is_ok());
        assert!(!root.current_change_set().changes().is_empty());
    }

    #[tokio::test]
    async fn soft_delete_returns_authoritative_tombstone_before_commit() {
        let state = Arc::new(Mutex::new(State {
            row: BTreeMap::from([
                ("id".to_owned(), Value::I64(1)),
                ("version".to_owned(), Value::I64(1)),
                ("name".to_owned(), Value::Text("before".to_owned())),
            ]),
            calls: Vec::new(),
            fail_readback: false,
            sqlite: None,
        }));
        let descriptor = EntityDescriptor::new("Task")
            .property(PropertyDescriptor::new("id", DataType::I64).id())
            .property(PropertyDescriptor::new("version", DataType::I64).version())
            .property(PropertyDescriptor::new("name", DataType::Text));
        let mut context = UserContext::default()
            .with_metadata(InMemoryMetadataStore::new().with_entity(descriptor));
        context.insert_resource(Ambient(state.clone()));
        let root = EntityRuntimeState::default();
        let key = EntityKey::new_static("Task", 1_i64);
        root.set_original_version(key.clone(), 1);
        root.mark_as_delete(key);
        let node = GraphNode::new("Task")
            .comment("verify persisted soft-delete return value")
            .value("id", Value::I64(1))
            .value("version", Value::I64(1))
            .value("name", Value::Text("before".to_owned()));

        let saved = GraphSaverFor::<Ambient>::new()
            .save_ledger_dyn(&context, node, root, None)
            .await
            .unwrap();
        assert_eq!(saved.values.get("version"), Some(&Value::I64(-2)));
        let state = state.lock().unwrap();
        assert_eq!(state.calls.last(), Some(&"commit"));
        assert!(!state.calls.contains(&"ambient-query"));
    }

    #[tokio::test]
    async fn failed_commit_requires_reload_before_any_retry() {
        for failure_mode in ["simulate-commit-failure", "simulate-commit-ack-loss"] {
            let events = Arc::new(Mutex::new(Vec::new()));
            let connection = rusqlite::Connection::open_in_memory().unwrap();
            connection
                .execute_batch(
                    "CREATE TABLE task (id INTEGER PRIMARY KEY, version INTEGER NOT NULL, name TEXT NOT NULL); \
                     CREATE TABLE outbox (payload_json TEXT NOT NULL); \
                     INSERT INTO task (id, version, name) VALUES (1, 1, 'before')",
                )
                .unwrap();
            let state = Arc::new(Mutex::new(State {
                row: BTreeMap::from([
                    ("id".to_owned(), Value::I64(1)),
                    ("version".to_owned(), Value::I64(1)),
                    ("name".to_owned(), Value::Text("before".to_owned())),
                ]),
                calls: vec![failure_mode],
                fail_readback: false,
                sqlite: Some(connection),
            }));
            let descriptor = EntityDescriptor::new("Task")
                .property(PropertyDescriptor::new("id", DataType::I64).id())
                .property(PropertyDescriptor::new("version", DataType::I64).version())
                .property(PropertyDescriptor::new("name", DataType::Text));
            let mut context = UserContext::default()
                .with_metadata(InMemoryMetadataStore::new().with_entity(descriptor))
                .with_committed_event_source(
                    CommittedEventSource::new(
                        "transaction-unknown-test",
                        "sha256:0000000000000000000000000000000000000000000000000000000000000000",
                    )
                    .unwrap(),
                )
                .with_event_sink(CaptureEvents(events.clone()));
            context.insert_resource(Ambient(state.clone()));
            let root = EntityRuntimeState::default();
            let key = EntityKey::new_static("Task", 1_i64);
            root.set_original_version(key.clone(), 1);
            root.set(key, "name", Value::Text("updated".to_owned()));
            let node = GraphNode::new("Task")
                .comment("verify failed commit audit boundary")
                .value("id", 1_i64)
                .value("version", 1_i64)
                .value("name", "before");
            let error = GraphSaverFor::<Ambient>::new()
                .save_ledger_dyn(&context, node.clone(), root.clone(), None)
                .await
                .unwrap_err();
            assert!(error.to_string().contains("TRANSACTION_OUTCOME_UNKNOWN"));
            assert!(!error.to_string().contains("COMMIT-SECRET-CANARY"));
            assert!(events.lock().unwrap().is_empty());
            assert!(!root.current_change_set().changes().is_empty());
            let persisted_name: String = state
                .lock()
                .unwrap()
                .sqlite
                .as_ref()
                .unwrap()
                .query_row("SELECT name FROM task WHERE id = 1", [], |row| row.get(0))
                .unwrap();
            assert_eq!(
                persisted_name,
                match failure_mode == "simulate-commit-ack-loss" {
                    true => "updated",
                    false => "before",
                }
            );
            let durable_outbox_count: i64 = state
                .lock()
                .unwrap()
                .sqlite
                .as_ref()
                .unwrap()
                .query_row("SELECT COUNT(*) FROM outbox", [], |row| row.get(0))
                .unwrap();
            assert_eq!(
                durable_outbox_count,
                match failure_mode == "simulate-commit-ack-loss" {
                    true => 1,
                    false => 0,
                }
            );
            let calls_before_retry = state.lock().unwrap().calls.len();
            let retry_error = GraphSaverFor::<Ambient>::new()
                .save_ledger_dyn(&context, node, root.clone(), None)
                .await
                .unwrap_err();
            assert!(
                retry_error
                    .to_string()
                    .contains("TRANSACTION_OUTCOME_UNKNOWN_RELOAD_REQUIRED")
            );
            assert_eq!(state.lock().unwrap().calls.len(), calls_before_retry);
        }
    }

    #[tokio::test]
    async fn failed_rollback_after_sqlite_durable_write_requires_reload() {
        let connection = rusqlite::Connection::open_in_memory().unwrap();
        connection
            .execute_batch(
                "CREATE TABLE task (id INTEGER PRIMARY KEY, version INTEGER NOT NULL, name TEXT NOT NULL); \
                 INSERT INTO task (id, version, name) VALUES (1, 1, 'before')",
            )
            .unwrap();
        let state = Arc::new(Mutex::new(State {
            row: BTreeMap::from([
                ("id".to_owned(), Value::I64(1)),
                ("version".to_owned(), Value::I64(1)),
                ("name".to_owned(), Value::Text("before".to_owned())),
            ]),
            calls: vec!["simulate-rollback-ack-loss"],
            fail_readback: true,
            sqlite: Some(connection),
        }));
        let descriptor = EntityDescriptor::new("Task")
            .property(PropertyDescriptor::new("id", DataType::I64).id())
            .property(PropertyDescriptor::new("version", DataType::I64).version())
            .property(PropertyDescriptor::new("name", DataType::Text));
        let mut context = UserContext::default()
            .with_metadata(InMemoryMetadataStore::new().with_entity(descriptor));
        context.insert_resource(Ambient(state.clone()));
        let root = EntityRuntimeState::default();
        let key = EntityKey::new_static("Task", 1_i64);
        root.set_original_version(key.clone(), 1);
        root.set(key, "name", Value::Text("updated".to_owned()));
        let node = GraphNode::new("Task")
            .comment("verify failed rollback audit boundary")
            .value("id", 1_i64)
            .value("version", 1_i64)
            .value("name", "before");
        let error = GraphSaverFor::<Ambient>::new()
            .save_ledger_dyn(&context, node.clone(), root.clone(), None)
            .await
            .unwrap_err();
        assert!(matches!(error, RuntimeError::TransactionOutcomeUnknown));
        assert!(!error.to_string().contains("ROLLBACK-SECRET-CANARY"));
        let persisted_name: String = state
            .lock()
            .unwrap()
            .sqlite
            .as_ref()
            .unwrap()
            .query_row("SELECT name FROM task WHERE id = 1", [], |row| row.get(0))
            .unwrap();
        assert_eq!(persisted_name, "updated");
        let calls_before_retry = state.lock().unwrap().calls.len();
        let retry_error = GraphSaverFor::<Ambient>::new()
            .save_ledger_dyn(&context, node, root, None)
            .await
            .unwrap_err();
        assert!(matches!(
            retry_error,
            RuntimeError::TransactionOutcomeUnknownReloadRequired
        ));
        assert_eq!(state.lock().unwrap().calls.len(), calls_before_retry);
    }

    #[tokio::test]
    async fn cancelled_commit_after_durable_sqlite_write_requires_reload() {
        let connection = rusqlite::Connection::open_in_memory().unwrap();
        connection
            .execute_batch(
                "CREATE TABLE task (id INTEGER PRIMARY KEY, version INTEGER NOT NULL, name TEXT NOT NULL); \
                 CREATE TABLE outbox (payload_json TEXT NOT NULL); \
                 INSERT INTO task (id, version, name) VALUES (1, 1, 'before')",
            )
            .unwrap();
        let state = Arc::new(Mutex::new(State {
            row: BTreeMap::from([
                ("id".to_owned(), Value::I64(1)),
                ("version".to_owned(), Value::I64(1)),
                ("name".to_owned(), Value::Text("before".to_owned())),
            ]),
            calls: vec!["simulate-commit-ack-pending"],
            fail_readback: false,
            sqlite: Some(connection),
        }));
        let descriptor = EntityDescriptor::new("Task")
            .property(PropertyDescriptor::new("id", DataType::I64).id())
            .property(PropertyDescriptor::new("version", DataType::I64).version())
            .property(PropertyDescriptor::new("name", DataType::Text));
        let mut context = UserContext::default()
            .with_metadata(InMemoryMetadataStore::new().with_entity(descriptor))
            .with_committed_event_source(
                CommittedEventSource::new(
                    "transaction-cancelled-test",
                    "sha256:0000000000000000000000000000000000000000000000000000000000000000",
                )
                .unwrap(),
            );
        context.insert_resource(Ambient(state.clone()));
        let root = EntityRuntimeState::default();
        let key = EntityKey::new_static("Task", 1_i64);
        root.set_original_version(key.clone(), 1);
        root.set(key, "name", Value::Text("updated".to_owned()));
        let node = GraphNode::new("Task")
            .comment("verify cancelled commit acknowledgement")
            .value("id", 1_i64)
            .value("version", 1_i64)
            .value("name", "before");
        let cancelled = tokio::time::timeout(
            std::time::Duration::from_millis(10),
            GraphSaverFor::<Ambient>::new().save_ledger_dyn(
                &context,
                node.clone(),
                root.clone(),
                None,
            ),
        )
        .await;
        assert!(
            cancelled.is_err(),
            "fixture must cancel the pending commit acknowledgement"
        );
        let calls_before_retry = {
            let state_guard = state.lock().unwrap();
            assert!(state_guard.calls.contains(&"commit-durable-ack-pending"));
            let connection = state_guard.sqlite.as_ref().unwrap();
            let persisted_name: String = connection
                .query_row("SELECT name FROM task WHERE id = 1", [], |row| row.get(0))
                .unwrap();
            assert_eq!(persisted_name, "updated");
            let outbox_count: i64 = connection
                .query_row("SELECT COUNT(*) FROM outbox", [], |row| row.get(0))
                .unwrap();
            assert_eq!(outbox_count, 1);
            state_guard.calls.len()
        };
        assert!(matches!(
            root.require_known_transaction_outcome(),
            Err(RuntimeError::TransactionOutcomeUnknownReloadRequired)
        ));
        let retry_error = GraphSaverFor::<Ambient>::new()
            .save_ledger_dyn(&context, node, root, None)
            .await
            .unwrap_err();
        assert!(matches!(
            retry_error,
            RuntimeError::TransactionOutcomeUnknownReloadRequired
        ));
        assert_eq!(state.lock().unwrap().calls.len(), calls_before_retry);
    }

    struct FailingAuditSink;

    struct RejectAfterCommitTask {
        root: EntityRuntimeState,
        comment: Option<String>,
    }

    impl TeaqlEntity for RejectAfterCommitTask {
        const ENTITY_NAME: &'static str = "Task";

        fn entity_descriptor() -> EntityDescriptor {
            EntityDescriptor::new("Task")
                .property(PropertyDescriptor::new("id", DataType::I64).id())
                .property(PropertyDescriptor::new("version", DataType::I64).version())
                .property(PropertyDescriptor::new("name", DataType::Text))
        }
    }

    impl Entity for RejectAfterCommitTask {
        fn from_compact_row(_row: CompactRow) -> Result<Self, EntityError> {
            Err(EntityError::new(
                "Task",
                "synthetic entity hydration rejected",
            ))
        }

        fn into_values(self) -> MutationValues {
            BTreeMap::from([
                ("id".to_owned(), Value::I64(1)),
                ("version".to_owned(), Value::I64(1)),
                ("name".to_owned(), Value::Text("before".to_owned())),
            ])
            .into()
        }

        fn get_comment(&self) -> Option<String> {
            self.comment.clone()
        }

        fn set_comment(&mut self, comment: String) {
            self.comment = Some(comment);
        }
    }

    impl crate::LedgerEntity for RejectAfterCommitTask {
        fn entity_runtime_state(&self) -> Option<EntityRuntimeState> {
            Some(self.root.clone())
        }
    }

    #[tokio::test]
    async fn public_audited_save_paths_reject_unknown_graph_before_provider_io() {
        let state = Arc::new(Mutex::new(State::default()));
        let mut context = UserContext::default().with_metadata(
            InMemoryMetadataStore::new().with_entity(RejectAfterCommitTask::entity_descriptor()),
        );
        context.register_executor(Ambient(state.clone()));
        let root = EntityRuntimeState::default();
        root.mark_transaction_outcome_unknown();
        let entity = || RejectAfterCommitTask {
            root: root.clone(),
            comment: None,
        };
        let error =
            save_audited_ledger_entity(entity().audit_as("reject unknown-outcome graph"), &context)
                .await
                .err()
                .expect("audited save must reject unknown transaction outcome");
        assert!(matches!(
            error,
            RuntimeError::TransactionOutcomeUnknownReloadRequired
        ));
        let error = save_audited_ledger_entity_with_executor(
            entity().audit_as("reject caller-owned unknown-outcome graph"),
            &context,
            &Ambient(state.clone()),
        )
        .await
        .err()
        .expect("caller-owned save must reject unknown transaction outcome");
        assert!(matches!(
            error,
            RuntimeError::TransactionOutcomeUnknownReloadRequired
        ));
        assert!(state.lock().unwrap().calls.is_empty());
    }

    #[tokio::test]
    async fn committed_save_reports_reconciliation_failure_as_non_retryable() {
        let state = Arc::new(Mutex::new(State {
            row: BTreeMap::from([
                ("id".to_owned(), Value::I64(1)),
                ("version".to_owned(), Value::I64(1)),
                ("name".to_owned(), Value::Text("before".to_owned())),
            ]),
            ..Default::default()
        }));
        let events = Arc::new(Mutex::new(Vec::new()));
        let mut context = UserContext::default()
            .with_metadata(
                InMemoryMetadataStore::new()
                    .with_entity(RejectAfterCommitTask::entity_descriptor()),
            )
            .with_event_sink(CaptureEvents(events.clone()));
        context.register_executor(Ambient(state.clone()));
        let root = EntityRuntimeState::default();
        let key = EntityKey::new_static("Task", 1_i64);
        root.set_original_version(key.clone(), 1);
        root.set(key, "name", Value::Text("updated".to_owned()));
        let entity = RejectAfterCommitTask {
            root: root.clone(),
            comment: None,
        };

        let error = match save_audited_ledger_entity(
            entity.audit_as("verify committed hydration failure"),
            &context,
        )
        .await
        {
            Ok(_) => panic!("synthetic hydration must reject"),
            Err(error) => error,
        };
        assert!(state.lock().unwrap().calls.contains(&"commit"));
        assert!(root.current_change_set().changes().is_empty());
        assert_eq!(events.lock().unwrap().len(), 1);
        assert!(
            error
                .to_string()
                .contains("COMMITTED_STATE_RELOAD_REQUIRED")
        );
        assert!(matches!(error, RuntimeError::CommittedStateReconciliation));
    }

    #[tokio::test]
    async fn outer_transaction_hydration_failure_does_not_claim_commit() {
        let state = Arc::new(Mutex::new(State {
            row: BTreeMap::from([
                ("id".to_owned(), Value::I64(1)),
                ("version".to_owned(), Value::I64(1)),
                ("name".to_owned(), Value::Text("before".to_owned())),
            ]),
            ..Default::default()
        }));
        let context = UserContext::default().with_metadata(
            InMemoryMetadataStore::new().with_entity(RejectAfterCommitTask::entity_descriptor()),
        );
        let root = EntityRuntimeState::default();
        let key = EntityKey::new_static("Task", 1_i64);
        root.set_original_version(key.clone(), 1);
        root.set(key, "name", Value::Text("updated".to_owned()));
        let entity = RejectAfterCommitTask {
            root: root.clone(),
            comment: None,
        };

        let error = match save_audited_ledger_entity_with_executor(
            entity.audit_as("verify caller-owned transaction boundary"),
            &context,
            &Tx(state.clone()),
        )
        .await
        {
            Ok(_) => panic!("synthetic hydration must reject before owner commit"),
            Err(error) => error,
        };
        assert!(matches!(error, RuntimeError::Graph(_)));
        assert!(!state.lock().unwrap().calls.contains(&"commit"));
        assert!(!root.current_change_set().changes().is_empty());
    }

    #[tokio::test]
    async fn legacy_graph_save_hydration_failure_reports_committed_outcome() {
        let state = Arc::new(Mutex::new(State {
            row: BTreeMap::from([
                ("id".to_owned(), Value::I64(1)),
                ("version".to_owned(), Value::I64(1)),
                ("name".to_owned(), Value::Text("before".to_owned())),
            ]),
            ..Default::default()
        }));
        let mut context = UserContext::default().with_metadata(
            InMemoryMetadataStore::new().with_entity(RejectAfterCommitTask::entity_descriptor()),
        );
        context.register_executor(Ambient(state.clone()));
        let entity = RejectAfterCommitTask {
            root: EntityRuntimeState::default(),
            comment: None,
        };

        let error = match crate::AuditedSaveExt::save(
            entity.audit_as("verify legacy committed hydration failure"),
            &context,
        )
        .await
        {
            Ok(_) => panic!("synthetic hydration must reject after graph commit"),
            Err(error) => error,
        };
        assert!(state.lock().unwrap().calls.contains(&"commit"));
        assert!(
            error
                .to_string()
                .contains("COMMITTED_STATE_RELOAD_REQUIRED")
        );
        assert!(matches!(error, RuntimeError::CommittedStateReconciliation));
    }

    impl RawAuditEventSink for FailingAuditSink {
        fn on_event(&self, _: &UserContext, _: &RawAuditEvent) -> Result<(), RuntimeError> {
            Err(RuntimeError::Event("P1-AUDIT-SECRET-CANARY".to_owned()))
        }
    }

    #[tokio::test]
    async fn audit_sink_failure_is_reported_as_already_committed_without_replaying_ledger() {
        let state = Arc::new(Mutex::new(State {
            row: BTreeMap::from([
                ("id".to_owned(), Value::I64(1)),
                ("version".to_owned(), Value::I64(1)),
                ("name".to_owned(), Value::Text("before".to_owned())),
            ]),
            ..Default::default()
        }));
        let descriptor = EntityDescriptor::new("Task")
            .property(PropertyDescriptor::new("id", DataType::I64).id())
            .property(PropertyDescriptor::new("version", DataType::I64).version())
            .property(PropertyDescriptor::new("name", DataType::Text));
        let mut context = UserContext::default()
            .with_metadata(InMemoryMetadataStore::new().with_entity(descriptor))
            .with_event_sink(FailingAuditSink);
        context.insert_resource(Ambient(state.clone()));
        let root = EntityRuntimeState::default();
        let key = EntityKey::new_static("Task", 1_i64);
        root.set_original_version(key.clone(), 1);
        root.set(key, "name", Value::Text("updated".to_owned()));
        let node = GraphNode::new("Task")
            .comment("verify post-commit audit failure")
            .value("id", 1_i64)
            .value("version", 1_i64)
            .value("name", "before");
        let error = GraphSaverFor::<Ambient>::new()
            .save_ledger_dyn(&context, node, root.clone(), None)
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            RuntimeError::AuditAfterCommit { failures: 1 }
        ));
        assert!(error.to_string().contains("AUDIT_DELIVERY_AFTER_COMMIT"));
        assert!(!error.to_string().contains("P1-AUDIT-SECRET-CANARY"));
        assert!(!format!("{error:?}").contains("P1-AUDIT-SECRET-CANARY"));
        assert!(state.lock().unwrap().calls.contains(&"commit"));
        assert!(!state.lock().unwrap().calls.contains(&"rollback"));
        assert!(root.current_change_set().changes().is_empty());
    }

    #[tokio::test]
    async fn cancelled_new_root_cannot_return_a_fictitious_persisted_entity() {
        let state = Arc::new(Mutex::new(State::default()));
        let descriptor = EntityDescriptor::new("Task")
            .property(PropertyDescriptor::new("id", DataType::I64).id())
            .property(PropertyDescriptor::new("version", DataType::I64).version())
            .property(PropertyDescriptor::new("name", DataType::Text));
        let mut context = UserContext::default()
            .with_metadata(InMemoryMetadataStore::new().with_entity(descriptor));
        context.insert_resource(Ambient(state.clone()));
        let root = EntityRuntimeState::default();
        let key = EntityKey::new_static("Task", 7_i64);
        root.mark_as_new(key.clone());
        root.mark_as_delete(key);
        let node = GraphNode::new("Task")
            .comment("verify cancellation of a newly created root")
            .value("id", Value::I64(7))
            .value("version", Value::I64(0))
            .value("name", Value::Text("cancelled".to_owned()));

        let error = GraphSaverFor::<Ambient>::new()
            .save_ledger_dyn(&context, node, root, None)
            .await
            .expect_err("cancelled root has no persisted row to return");
        assert!(error.to_string().contains("cancelled new root"));
        let calls = &state.lock().unwrap().calls;
        assert!(!calls.contains(&"transaction-mutate"));
        assert!(!calls.contains(&"commit"));
    }

    async fn assert_tombstone_rejected_before_policy(ledger: bool) {
        for version in [i64::MIN, -902, -2, -1, 0] {
            let state = Arc::new(Mutex::new(State {
                row: BTreeMap::from([
                    ("id".to_owned(), Value::I64(1)),
                    ("version".to_owned(), Value::I64(version)),
                    ("name".to_owned(), Value::Text("deleted row".to_owned())),
                ]),
                ..Default::default()
            }));
            let descriptor = EntityDescriptor::new("Task")
                .property(PropertyDescriptor::new("id", DataType::I64).id())
                .property(PropertyDescriptor::new("version", DataType::I64).version())
                .property(PropertyDescriptor::new("name", DataType::Text));
            let resolutions = Arc::new(Mutex::new(0));
            let counter = resolutions.clone();
            let events = Arc::new(Mutex::new(Vec::new()));
            let policy: Arc<dyn MutationPolicy> = Arc::new(DenyTaskPolicy);
            let mut context = UserContext::default()
                .with_metadata(InMemoryMetadataStore::new().with_entity(descriptor))
                .with_event_sink(CaptureEvents(events.clone()))
                .with_mutation_policy_registry(move |_request_key: &str| {
                    *counter.lock().unwrap() += 1;
                    Some(policy.clone())
                });
            context.insert_resource(Ambient(state.clone()));
            let node = GraphNode::new("Task")
                .remove()
                .comment("Reject repeated deletion without invoking customer code")
                .value("id", Value::I64(1))
                .value("version", Value::I64(version))
                .value("name", Value::Text("deleted row".to_owned()));
            let root = EntityRuntimeState::default();
            let key = EntityKey::new_static("Task", 1_i64);
            root.set_original_version(key.clone(), version);
            root.mark_as_delete(key.clone());
            let saver = GraphSaverFor::<Ambient>::new();
            let result = match ledger {
                true => {
                    saver
                        .save_ledger_dyn(&context, node, root.clone(), None)
                        .await
                }
                false => saver.save_graph_dyn(&context, node).await,
            };
            let error = result.expect_err("non-live deletion must reject");
            let checks = match error {
                RuntimeError::Check(checks) => checks,
                _ => {
                    panic!(
                        "deletion must reject before customer policy: {error}; resolutions={}",
                        resolutions.lock().unwrap()
                    );
                }
            };
            assert_eq!(checks.len(), 1);
            let wire = checks[0].to_wire(crate::JsonFieldNamingProfile::CamelCase);
            assert_eq!(wire.rule_id, "invalid_deletion_state");
            assert_eq!(wire.entity_type.as_deref(), Some("Task"));
            assert_eq!(wire.instance_path, "/version");
            assert_eq!(*resolutions.lock().unwrap(), 0);
            assert!(state.lock().unwrap().calls.is_empty());
            assert!(events.lock().unwrap().is_empty());
            assert_eq!(root.get_original_version(&key), Some(version));
            assert!(root.deleted_keys().contains(&key));
        }
    }

    #[tokio::test]
    async fn tombstone_ledger_save_rejects_before_customer_policy_and_transaction() {
        assert_tombstone_rejected_before_policy(true).await;
    }

    #[tokio::test]
    async fn tombstone_graph_save_rejects_before_customer_policy_and_transaction() {
        assert_tombstone_rejected_before_policy(false).await;
    }

    async fn assert_version_lifecycle_update_rejected_before_policy(ledger: bool) {
        for version in [i64::MIN, -902, -1, 0, i64::MAX] {
            let state = Arc::new(Mutex::new(State {
                row: BTreeMap::from([
                    ("id".to_owned(), Value::I64(1)),
                    ("version".to_owned(), Value::I64(version)),
                    ("name".to_owned(), Value::from("original")),
                ]),
                ..Default::default()
            }));
            let descriptor = EntityDescriptor::new("Task")
                .property(PropertyDescriptor::new("id", DataType::I64).id())
                .property(PropertyDescriptor::new("version", DataType::I64).version())
                .property(PropertyDescriptor::new("name", DataType::Text));
            let resolutions = Arc::new(Mutex::new(0));
            let counter = resolutions.clone();
            let events = Arc::new(Mutex::new(Vec::new()));
            let policy: Arc<dyn MutationPolicy> = Arc::new(DenyTaskPolicy);
            let mut context = UserContext::default()
                .with_metadata(InMemoryMetadataStore::new().with_entity(descriptor))
                .with_event_sink(CaptureEvents(events.clone()))
                .with_mutation_policy_registry(move |_request_key: &str| {
                    *counter.lock().unwrap() += 1;
                    Some(policy.clone())
                });
            context.insert_resource(Ambient(state.clone()));
            let mut node = GraphNode::new("Task")
                .comment("Reject invalid version before customer code")
                .value("id", Value::I64(1))
                .value("version", Value::I64(version))
                .value("name", Value::from("changed"));
            // A persisted update, not an ambiguous raw Upsert of a new entity
            // which already has an ID and legitimately starts at version zero.
            node.original_values = Some(state.lock().unwrap().row.clone().into());
            node.dirty_fields = Some(std::collections::BTreeSet::from(["name".into()]));
            let root = EntityRuntimeState::default();
            let key = EntityKey::new_static("Task", 1_i64);
            root.set_original_version(key.clone(), version);
            root.set(key.clone(), "name", Value::from("changed"));
            let saver = GraphSaverFor::<Ambient>::new();
            let error = match ledger {
                true => {
                    saver
                        .save_ledger_dyn(&context, node, root.clone(), None)
                        .await
                }
                false => saver.save_graph_dyn(&context, node).await,
            }
            .expect_err("invalid/exhausted versions must reject");
            let checks = match error {
                RuntimeError::Check(checks) => checks,
                _ => {
                    panic!("expected structured lifecycle rejection, got {error}");
                }
            };
            assert_eq!(checks.len(), 1);
            let wire = checks[0].to_wire(crate::JsonFieldNamingProfile::CamelCase);
            assert_eq!(
                wire.rule_id,
                match version == i64::MAX {
                    true => "version_exhausted",
                    false => "invalid_version_state",
                }
            );
            assert_eq!(wire.entity_type.as_deref(), Some("Task"));
            assert_eq!(wire.instance_path, "/version");
            assert_eq!(*resolutions.lock().unwrap(), 0);
            assert!(state.lock().unwrap().calls.is_empty());
            assert!(events.lock().unwrap().is_empty());
            assert_eq!(root.get_original_version(&key), Some(version));
            assert!(root.current_change_set().changes().contains_key(&key));
            assert_eq!(
                state.lock().unwrap().row.get("name"),
                Some(&Value::from("original"))
            );
        }
    }

    #[tokio::test]
    async fn version_lifecycle_ledger_update_rejects_before_policy_transaction_and_audit() {
        assert_version_lifecycle_update_rejected_before_policy(true).await;
    }

    #[tokio::test]
    async fn version_lifecycle_graph_update_rejects_before_policy_transaction_and_audit() {
        assert_version_lifecycle_update_rejected_before_policy(false).await;
    }

    #[tokio::test]
    async fn mutation_policy_denial_happens_before_transaction_begin() {
        let state = Arc::new(Mutex::new(State {
            row: BTreeMap::from([
                ("id".to_owned(), Value::I64(1)),
                ("version".to_owned(), Value::I64(1)),
                ("name".to_owned(), Value::Text("before".to_owned())),
            ]),
            calls: Vec::new(),
            fail_readback: false,
            sqlite: None,
        }));
        let descriptor = EntityDescriptor::new("Task")
            .property(PropertyDescriptor::new("id", DataType::I64).id())
            .property(PropertyDescriptor::new("version", DataType::I64).version())
            .property(PropertyDescriptor::new("name", DataType::Text));
        let policy: Arc<dyn MutationPolicy> = Arc::new(DenyTaskPolicy);
        let mut context = UserContext::default()
            .with_metadata(InMemoryMetadataStore::new().with_entity(descriptor))
            .with_mutation_policy_registry(move |request_key: &str| {
                (request_key == "Task.saveGraph").then(|| policy.clone())
            });
        context.insert_resource(Ambient(state.clone()));
        let root = EntityRuntimeState::default();
        let key = EntityKey::new_static("Task", 1_i64);
        root.set_original_version(key.clone(), 1);
        root.set(key, "name", Value::Text("denied".to_owned()));
        let node = GraphNode::new("Task")
            .comment("verify customer mutation-policy denial before transaction begin")
            .value("id", Value::I64(1))
            .value("version", Value::I64(1))
            .value("name", Value::Text("before".to_owned()));

        let error = GraphSaverFor::<Ambient>::new()
            .save_ledger_dyn(&context, node, root, None)
            .await
            .expect_err("the customer policy must reject the mutation");

        assert!(error.to_string().contains("TASK-DENIED"));
        assert!(state.lock().unwrap().calls.is_empty());
    }
}

// ---------------------------------------------------------------------------
// Standalone graph-node extraction (no executor needed)
// ---------------------------------------------------------------------------

/// Convert a typed entity into a [`GraphNode`] tree.
///
/// This only requires metadata (entity descriptors) from the [`UserContext`],
/// **not** the database executor.  It is the standalone equivalent of
/// [`EntityDataService::graph_node_from_entity`].
pub fn graph_node_from_entity<T: Entity>(
    context: &UserContext,
    entity: T,
) -> Result<GraphNode, RuntimeError> {
    if entity.has_pending_dynamic_mutations() {
        return Err(RuntimeError::DynamicField(
            teaql_core::dynamic_fields::DynamicFieldError {
                code: "DYNAMIC_FIELD_TRANSACTION_BINDING_REQUIRED",
                field: T::ENTITY_NAME.to_owned(),
            },
        ));
    }
    extract_graph_node(context, entity)
}

fn extract_graph_node<T: Entity>(
    context: &UserContext,
    entity: T,
) -> Result<GraphNode, RuntimeError> {
    let descriptor = T::entity_descriptor();
    let loaded_fields = descriptor
        .properties
        .iter()
        .filter(|property| entity.is_field_loaded(&property.name))
        .map(|property| Value::Text(property.name.clone()))
        .collect::<Vec<_>>();
    let dirty_fields = entity.dirty_fields();
    let original_values = entity.original_values();
    let is_new = entity.is_new();
    let is_deleted = entity.is_marked_as_delete();
    let is_recovered = entity.is_marked_as_recover();
    let comment = entity.get_comment();
    let dynamic_fields = entity.dynamic_field_values().cloned().map(Box::new);
    let mut node = graph_node_from_values(context, &descriptor.name, entity.into_values())?;
    node.values
        .insert("_loaded_fields".to_owned(), Value::List(loaded_fields));
    node.dirty_fields = dirty_fields;
    node.original_values = original_values;
    node.dynamic_fields = dynamic_fields;
    if is_new {
        node.operation = GraphOperation::Create;
    }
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

/// Recursively convert entity mutation values into a [`GraphNode`] tree.
///
/// Relations are resolved via the entity descriptors stored in `context`.
fn graph_node_from_values(
    context: &UserContext,
    entity: &str,
    values: MutationValues,
) -> Result<GraphNode, RuntimeError> {
    let descriptor = context.require_entity(entity)?;
    let mut node = GraphNode::new(entity);

    if let Some(symbols) = values.symbols().or(descriptor.symbols) {
        node.values = MutationValues::indexed_with_capacity(symbols, values.len()).into();
    }
    for (field_id, value) in values.into_fields() {
        let field = field_id.name();
        if field == "_comment" {
            if let Value::Text(comment) = value {
                node.set_comment(comment);
            }
            continue;
        }
        if field == "_dirty_fields" {
            if let Value::List(fields) = value {
                let mut dirty = BTreeSet::new();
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
        let relation = match descriptor.relation_by_name(field) {
            Some(relation) => relation,
            _ => {
                node.values.insert_field(field_id, value);
                continue;
            }
        };

        match value {
            Value::Null => {
                node.relations.entry(field.to_owned()).or_default();
            }
            Value::Object(record) => {
                let child =
                    graph_node_from_values(context, &relation.target_entity, record.into())?;
                node.relations
                    .entry(field.to_owned())
                    .or_default()
                    .push(child);
            }
            Value::List(values) => {
                let children = node.relations.entry(field.to_owned()).or_default();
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
                    children.push(graph_node_from_values(
                        context,
                        &relation.target_entity,
                        record.into(),
                    )?);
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

fn merge_relation_mutations_into_root(
    context: &UserContext,
    root: &crate::EntityRuntimeState,
    node: &GraphNode,
) -> Result<(), RuntimeError> {
    for children in node.relations.values() {
        for child in children {
            let id = child.values.get("id").cloned().ok_or_else(|| {
                RuntimeError::Graph(format!(
                    "related mutation {} is missing its id",
                    child.entity
                ))
            })?;
            let key = crate::EntityKey::new(child.entity.clone(), id);
            let descriptor = context.require_entity(&child.entity)?;

            match child.operation {
                GraphOperation::Create => {
                    root.mark_as_new(key.clone());
                    // Validate aliases before writing any part of this child.
                    canonical_values_from_storage(descriptor, &child.values)?;
                    for (field, value) in &child.values {
                        merge_graph_value_into_ledger(root, &key, descriptor, field, value)?;
                    }
                }
                GraphOperation::Upsert | GraphOperation::Recover => {
                    if child.operation == GraphOperation::Recover {
                        root.mark_as_recover(key.clone());
                    }
                    if let Some(fields) = &child.dirty_fields {
                        for field in fields {
                            if let Some(value) = child.values.get(field) {
                                merge_graph_value_into_ledger(
                                    root, &key, descriptor, field, value,
                                )?;
                            }
                        }
                    }
                }
                GraphOperation::Remove => root.mark_as_delete(key.clone()),
                GraphOperation::Reference => {}
            }

            if let Some(version) = child
                .original_values
                .as_ref()
                .and_then(|values| values.get("version"))
                .and_then(Value::try_i64)
            {
                root.set_original_version(key, version);
            }
            merge_relation_mutations_into_root(context, root, child)?;
        }
    }
    Ok(())
}

fn merge_graph_value_into_ledger(
    root: &crate::EntityRuntimeState,
    key: &crate::EntityKey,
    descriptor: &teaql_core::EntityDescriptor,
    storage_field: &str,
    value: &Value,
) -> Result<(), RuntimeError> {
    let canonical_field = canonical_field_from_storage(descriptor, storage_field)?;
    if canonical_field != storage_field
        && let Some(existing) = root.get(key, storage_field)
    {
        // Libraries generated before canonical relation keys wrote the local
        // FK name into the Ledger. Do not add a second alias for the same value.
        // New libraries write only the canonical relation name.
        if existing == *value {
            return Ok(());
        }
        return Err(RuntimeError::Graph(format!(
            "conflicting relation ledger aliases {}.{} and {}.{}",
            descriptor.name, storage_field, descriptor.name, canonical_field
        )));
    }
    root.set(key.clone(), canonical_field, value.clone());
    Ok(())
}

#[cfg(test)]
mod relation_ledger_key_tests {
    use super::merge_relation_mutations_into_root;
    use crate::{
        EntityKey, EntityRuntimeState, GraphNode, GraphOperation, InMemoryMetadataStore,
        UserContext,
    };
    use std::collections::BTreeSet;
    use teaql_core::{DataType, EntityDescriptor, PropertyDescriptor, RelationDescriptor, Value};

    fn context() -> UserContext {
        UserContext::default().with_metadata(
            InMemoryMetadataStore::new().with_entity(
                EntityDescriptor::new("School")
                    .property(PropertyDescriptor::new("id", DataType::U64).id())
                    .property(PropertyDescriptor::new("school_type_id", DataType::U64))
                    .relation(
                        RelationDescriptor::new("school_type", "SchoolType")
                            .local_key("school_type_id"),
                    ),
            ),
        )
    }

    #[test]
    fn created_and_updated_child_graphs_merge_only_canonical_relation_keys() {
        let key = EntityKey::new("School", 8_u64);
        let root = EntityRuntimeState::default();
        let parent = GraphNode::new("Platform").relation(
            "schools",
            GraphNode::new("School")
                .operation(GraphOperation::Create)
                .value("id", 8_u64)
                .value("school_type_id", 1001_u64),
        );
        merge_relation_mutations_into_root(&context(), &root, &parent).unwrap();
        let changes = root.current_change_set();
        let values = changes.changes().get(&key).unwrap();
        assert_eq!(values.get("school_type"), Some(&Value::U64(1001)));
        assert!(!values.contains_key("school_type_id"));

        let root = EntityRuntimeState::default();
        let mut child = GraphNode::new("School")
            .value("id", 8_u64)
            .value("school_type_id", 1002_u64);
        child.dirty_fields = Some(BTreeSet::from(["school_type_id".to_owned()]));
        let parent = GraphNode::new("Platform").relation("schools", child);
        merge_relation_mutations_into_root(&context(), &root, &parent).unwrap();
        let changes = root.current_change_set();
        let values = changes.changes().get(&key).unwrap();
        assert_eq!(values.get("school_type"), Some(&Value::U64(1002)));
        assert!(!values.contains_key("school_type_id"));
    }

    #[test]
    fn old_storage_key_is_not_duplicated_when_child_graph_agrees() {
        let key = EntityKey::new("School", 8_u64);
        let root = EntityRuntimeState::default();
        root.set(key.clone(), "school_type_id", Value::U64(1001));
        let parent = GraphNode::new("Platform").relation(
            "schools",
            GraphNode::new("School")
                .operation(GraphOperation::Create)
                .value("id", 8_u64)
                .value("school_type_id", 1001_u64),
        );
        merge_relation_mutations_into_root(&context(), &root, &parent).unwrap();
        let changes = root.current_change_set();
        let values = changes.changes().get(&key).unwrap();
        assert_eq!(values.get("school_type_id"), Some(&Value::U64(1001)));
        assert!(!values.contains_key("school_type"));
    }

    #[test]
    fn old_storage_key_conflict_is_not_silently_accepted() {
        let key = EntityKey::new("School", 8_u64);
        let root = EntityRuntimeState::default();
        root.set(key, "school_type_id", Value::U64(1001));
        let parent = GraphNode::new("Platform").relation(
            "schools",
            GraphNode::new("School")
                .operation(GraphOperation::Create)
                .value("id", 8_u64)
                .value("school_type_id", 1002_u64),
        );
        assert!(
            merge_relation_mutations_into_root(&context(), &root, &parent)
                .unwrap_err()
                .to_string()
                .contains("conflicting relation ledger aliases")
        );
    }
}

/// Build real graph ancestry once before policy/execution, not on UserContext.
/// Every pending item receives its own immutable token, including deletions.
fn capture_ledger_trace_scopes(
    root: &crate::EntityRuntimeState,
    node: &GraphNode,
) -> Result<(), RuntimeError> {
    let intent = teaql_core::MutationIntent::from_optional(node.comment.as_deref())?;
    fn visit(
        node: &GraphNode,
        scope: Option<Arc<crate::TraceScopeToken>>,
        scopes: &mut BTreeMap<crate::EntityKey, Arc<crate::TraceScopeToken>>,
        unassigned: &mut BTreeMap<crate::EntityKey, Arc<crate::TraceScopeToken>>,
    ) {
        if let (Some(id), Some(scope)) = (node.id(), &scope) {
            let key = crate::EntityKey::new(node.entity.clone(), id.clone());
            if matches!(id, Value::Null | Value::U64(0) | Value::I64(0))
                && node.audit_trace_node().is_some()
            {
                unassigned
                    .entry(key.clone())
                    .or_insert_with(|| scope.clone());
            }
            // The graph/location traversal uses one deterministic first route
            // for an entity reached more than once.
            scopes.entry(key).or_insert_with(|| scope.clone());
        }
        for children in node.relations.values() {
            for child in children {
                let child_scope = child.trace_scope(scope.clone(), scopes.len() as u64);
                visit(child, child_scope, scopes, unassigned);
            }
        }
    }
    let root_scope = node.trace_scope(None, 0).expect("validated root comment");
    let mut scopes = BTreeMap::new();
    let mut unassigned = BTreeMap::new();
    visit(node, Some(root_scope.clone()), &mut scopes, &mut unassigned);

    // Explicitly composed standalone pending items can be outside a loaded
    // relation projection. They still belong to this root request, not Context.
    let mut pending = root
        .current_change_set()
        .changes()
        .keys()
        .cloned()
        .collect::<BTreeSet<_>>();
    pending.extend(root.deleted_keys());
    pending.extend(root.recovered_keys());
    pending.extend(root.new_keys());
    if let Some(dynamic) = root.current_change_set().dynamic_changes() {
        pending.extend(dynamic.keys().cloned());
    }
    for key in pending {
        scopes.entry(key.clone()).or_insert_with(|| {
            match root
                .get_entity_comment(&key)
                .filter(|text| !text.trim().is_empty())
            {
                Some(reason) => {
                    let scope = Arc::new(crate::TraceScopeToken {
                        parent: Some(root_scope.clone()),
                        track: teaql_core::TraceNode::typed(
                            teaql_core::TraceKind::AuditReason,
                            key.entity.to_string(),
                            key.id.try_u64().filter(|id| *id > 0),
                            reason,
                        ),
                        node_index: 0,
                    });
                    if matches!(key.id, Value::Null | Value::U64(0) | Value::I64(0)) {
                        unassigned.insert(key.clone(), scope.clone());
                    }
                    scope
                }
                None => root_scope.clone(),
            }
        });
    }
    root.set_comment(intent.comment());
    root.replace_trace_scopes(scopes, unassigned);
    Ok(())
}

#[cfg(test)]
mod trace_scope_capture_tests {
    use super::*;
    use crate::{EntityKey, EntityRuntimeState, InMemoryMetadataStore};
    use teaql_core::{
        DataType, EntityDescriptor, PropertyDescriptor, RelationDescriptor, TraceKind,
    };

    fn trace(
        root: &EntityRuntimeState,
        entity: &str,
        id: u64,
    ) -> Vec<(String, Option<u64>, String)> {
        root.get_trace_chain(&EntityKey::new(entity, id))
            .into_iter()
            .map(|node| {
                assert_eq!(node.kind, TraceKind::AuditReason);
                (node.entity_type, node.entity_id, node.comment)
            })
            .collect()
    }

    #[test]
    fn captures_nested_ledger_ancestry_including_deleted_child_and_same_numeric_id() {
        let root = EntityRuntimeState::default();
        let graph = GraphNode::new("Order")
            .value("id", 100_u64)
            .comment("submit order")
            .relation("items", GraphNode::new("OrderItem").value("id", 201_u64))
            .relation(
                "items",
                GraphNode::new("OrderItem")
                    .value("id", 202_u64)
                    .remove()
                    .comment("remove unavailable item"),
            )
            .relation(
                "payment",
                GraphNode::new("Payment")
                    .value("id", 100_u64)
                    .comment("authorize payment")
                    .relation(
                        "attempts",
                        GraphNode::new("PaymentAttempt").value("id", 401_u64),
                    ),
            )
            .relation(
                "shipment",
                GraphNode::new("Shipment")
                    .value("id", 501_u64)
                    .comment("dispatch shipment"),
            );
        root.mark_as_delete(EntityKey::new("OrderItem", 202_u64));
        capture_ledger_trace_scopes(&root, &graph).unwrap();
        let order = ("Order".to_owned(), Some(100), "submit order".to_owned());
        let payment = (
            "Payment".to_owned(),
            Some(100),
            "authorize payment".to_owned(),
        );
        assert_eq!(trace(&root, "Order", 100), std::slice::from_ref(&order));
        assert_eq!(trace(&root, "OrderItem", 201), std::slice::from_ref(&order));
        assert_eq!(
            trace(&root, "Payment", 100),
            [order.clone(), payment.clone()]
        );
        assert_eq!(
            trace(&root, "PaymentAttempt", 401),
            [order.clone(), payment]
        );
        assert_eq!(
            trace(&root, "Shipment", 501),
            [
                order.clone(),
                (
                    "Shipment".to_owned(),
                    Some(501),
                    "dispatch shipment".to_owned()
                )
            ]
        );
        assert_eq!(
            trace(&root, "OrderItem", 202),
            [
                order,
                (
                    "OrderItem".to_owned(),
                    Some(202),
                    "remove unavailable item".to_owned()
                )
            ]
        );
    }

    #[test]
    fn retry_rebuilds_request_scopes_instead_of_appending_or_reusing_old_root_intent() {
        let root = EntityRuntimeState::default();
        let mut graph = GraphNode::new("Order")
            .value("id", 100_u64)
            .comment("first attempt")
            .relation(
                "payment",
                GraphNode::new("Payment")
                    .value("id", 301_u64)
                    .comment("authorize payment"),
            );
        capture_ledger_trace_scopes(&root, &graph).unwrap();
        graph.set_comment("retry after review");
        capture_ledger_trace_scopes(&root, &graph).unwrap();
        assert_eq!(
            trace(&root, "Payment", 301),
            [
                (
                    "Order".to_owned(),
                    Some(100),
                    "retry after review".to_owned()
                ),
                (
                    "Payment".to_owned(),
                    Some(301),
                    "authorize payment".to_owned()
                ),
            ]
        );
        root.clear_committed();
        assert!(trace(&root, "Payment", 301).is_empty());
    }

    #[test]
    fn allocation_rebinds_owned_ancestors_without_assigning_inherited_siblings() {
        let root = EntityRuntimeState::default();
        let mut graph = GraphNode::new("Order")
            .value("id", 0_u64)
            .comment("submit late order")
            .relation("items", GraphNode::new("OrderItem").value("id", 0_u64))
            .relation(
                "payment",
                GraphNode::new("Payment")
                    .value("id", 0_u64)
                    .comment("authorize late payment")
                    .relation(
                        "attempts",
                        GraphNode::new("PaymentAttempt").value("id", 401_u64),
                    ),
            );
        // A pending item outside the loaded projection must use this exact
        // root token, not a second unowned copy of its pre-allocation reason.
        let standalone = EntityKey::new("Shipment", 501_u64);
        root.mark_as_new(standalone.clone());
        root.set_entity_comment(standalone, "dispatch standalone shipment");
        capture_ledger_trace_scopes(&root, &graph).unwrap();
        let allocated = BTreeMap::from([
            (EntityKey::new("Order", 0_u64), Value::U64(100)),
            (EntityKey::new("OrderItem", 0_u64), Value::U64(201)),
            (EntityKey::new("Payment", 0_u64), Value::U64(301)),
        ]);
        root.enrich_allocated_trace_scopes(&allocated);
        let order = (
            "Order".to_owned(),
            Some(100),
            "submit late order".to_owned(),
        );
        assert_eq!(trace(&root, "OrderItem", 0), std::slice::from_ref(&order));
        assert_eq!(
            trace(&root, "PaymentAttempt", 401),
            [
                order.clone(),
                (
                    "Payment".to_owned(),
                    Some(301),
                    "authorize late payment".to_owned()
                )
            ]
        );
        assert_eq!(
            trace(&root, "Shipment", 501),
            [
                order,
                (
                    "Shipment".to_owned(),
                    Some(501),
                    "dispatch standalone shipment".to_owned()
                )
            ]
        );

        // Failed saves retain old ledger keys. Recapture on retry must discard
        // the previous allocation rather than retaining its ID or root reason.
        graph.set_comment("retry late order");
        capture_ledger_trace_scopes(&root, &graph).unwrap();
        root.enrich_allocated_trace_scopes(&BTreeMap::from([
            (EntityKey::new("Order", 0_u64), Value::U64(102)),
            (EntityKey::new("Payment", 0_u64), Value::U64(303)),
        ]));
        assert_eq!(
            trace(&root, "PaymentAttempt", 401),
            [
                ("Order".to_owned(), Some(102), "retry late order".to_owned()),
                (
                    "Payment".to_owned(),
                    Some(303),
                    "authorize late payment".to_owned()
                )
            ]
        );
        assert_eq!(graph.id(), Some(&Value::U64(0)));
        root.clear_committed();
        assert!(trace(&root, "PaymentAttempt", 401).is_empty());
    }

    #[test]
    fn allocation_uses_scope_ownership_when_unassigned_same_type_keys_differ() {
        let root = EntityRuntimeState::default();
        let graph = GraphNode::new("Order")
            .value("id", 100_u64)
            .comment("submit order")
            .relation(
                "payments",
                GraphNode::new("Payment")
                    .value("id", Value::Null)
                    .comment("first payment"),
            )
            .relation(
                "payments",
                GraphNode::new("Payment")
                    .value("id", 0_u64)
                    .comment("second payment"),
            );
        capture_ledger_trace_scopes(&root, &graph).unwrap();
        let first = EntityKey::new("Payment", Value::Null);
        let second = EntityKey::new("Payment", 0_u64);
        root.enrich_allocated_trace_scopes(&BTreeMap::from([
            (first.clone(), Value::U64(301)),
            (second.clone(), Value::U64(302)),
        ]));
        assert_eq!(
            root.get_trace_chain(&first).last().unwrap().entity_id,
            Some(301)
        );
        assert_eq!(
            root.get_trace_chain(&second).last().unwrap().entity_id,
            Some(302)
        );
    }

    #[test]
    fn composed_deleted_child_is_discovered_from_loaded_snapshot_without_field_changes_or_io() {
        let mut child = EntityRuntimeState::default();
        let key = EntityKey::new("OrderItem", 202_u64);
        child.set_original_compact_row(
            "OrderItem",
            teaql_core::CompactRow::from_map(BTreeMap::from([
                ("id".to_owned(), Value::U64(202)),
                ("version".to_owned(), Value::I64(3)),
                ("order".to_owned(), Value::U64(100)),
            ])),
        );
        child.set_entity_comment(key.clone(), "remove unavailable item");
        child.mark_as_delete(key.clone());
        let root = EntityRuntimeState::default();
        root.adopt_mutations_from(&child);
        assert!(root.first_composition_error().is_none());
        assert!(root.current_change_set().changes().is_empty());
        let context = UserContext::default().with_metadata(
            InMemoryMetadataStore::new()
                .with_entity(
                    EntityDescriptor::new("Order")
                        .property(PropertyDescriptor::new("id", DataType::U64).id())
                        .relation(
                            RelationDescriptor::new("items", "OrderItem")
                                .local_key("id")
                                .foreign_key("order")
                                .many(),
                        ),
                )
                .with_entity(
                    EntityDescriptor::new("OrderItem")
                        .property(PropertyDescriptor::new("id", DataType::U64).id()),
                ),
        );
        let mut graph = GraphNode::new("Order")
            .value("id", 100_u64)
            .comment("submit order");
        let mut visited = BTreeSet::from([EntityKey::new("Order", 100_u64)]);
        hydrate_ledger_relations(&context, &root, &mut graph, &mut visited).unwrap();
        let deleted = &graph.relations["items"][0];
        assert_eq!(deleted.operation, GraphOperation::Remove);
        assert_eq!(deleted.comment.as_deref(), Some("remove unavailable item"));
        capture_ledger_trace_scopes(&root, &graph).unwrap();
        assert_eq!(
            trace(&root, "OrderItem", 202),
            [
                ("Order".to_owned(), Some(100), "submit order".to_owned()),
                (
                    "OrderItem".to_owned(),
                    Some(202),
                    "remove unavailable item".to_owned()
                ),
            ]
        );
    }

    #[test]
    fn mixed_signed_provider_ids_and_unsigned_generated_references_keep_grandchild_ancestry() {
        // SQLite rows use I64 while generated relationship setters use U64.
        // Relation matching must use entity identity, not Value variant equality.
        let mut payment = EntityRuntimeState::default();
        let payment_key = EntityKey::new("Payment", 301_u64);
        payment.set_original_compact_row(
            "Payment",
            teaql_core::CompactRow::from_map(BTreeMap::from([
                ("id".to_owned(), Value::I64(301)),
                ("version".to_owned(), Value::I64(1)),
                ("order".to_owned(), Value::I64(100)),
            ])),
        );
        payment.set(payment_key.clone(), "reference_code", "authorized");
        payment.set_entity_comment(payment_key, "authorize payment");
        let root = EntityRuntimeState::default();
        root.adopt_mutations_from(&payment);
        for (id, parent) in [(401_u64, 301_u64), (402_u64, 302_u64)] {
            let key = EntityKey::new("PaymentAttempt", id);
            root.mark_as_new(key.clone());
            root.set(key, "payment", Value::U64(parent));
        }
        let context = UserContext::default().with_metadata(
            InMemoryMetadataStore::new()
                .with_entity(
                    EntityDescriptor::new("Order")
                        .property(PropertyDescriptor::new("id", DataType::U64).id())
                        .relation(
                            RelationDescriptor::new("payments", "Payment")
                                .local_key("id")
                                .foreign_key("order")
                                .many(),
                        ),
                )
                .with_entity(
                    EntityDescriptor::new("Payment")
                        .property(PropertyDescriptor::new("id", DataType::U64).id())
                        .property(PropertyDescriptor::new("order", DataType::U64))
                        .property(PropertyDescriptor::new("reference_code", DataType::Text))
                        .relation(
                            RelationDescriptor::new("attempts", "PaymentAttempt")
                                .local_key("id")
                                .foreign_key("payment")
                                .many(),
                        ),
                )
                .with_entity(
                    EntityDescriptor::new("PaymentAttempt")
                        .property(PropertyDescriptor::new("id", DataType::U64).id())
                        .property(PropertyDescriptor::new("payment", DataType::U64)),
                ),
        );
        let mut graph = GraphNode::new("Order")
            .value("id", 100_u64)
            .comment("submit order");
        let mut visited = BTreeSet::from([EntityKey::new("Order", 100_u64)]);
        hydrate_ledger_relations(&context, &root, &mut graph, &mut visited).unwrap();
        let payments = &graph.relations["payments"];
        assert_eq!(
            payments.len(),
            1,
            "signed loaded Payment FK matches unsigned Order ID"
        );
        let attempts = &payments[0].relations["attempts"];
        assert_eq!(
            attempts.len(),
            1,
            "only this payment's unsigned FK matches its signed ID"
        );
        assert_eq!(attempts[0].values["id"].try_u64(), Some(401));
        capture_ledger_trace_scopes(&root, &graph).unwrap();
        assert_eq!(
            trace(&root, "PaymentAttempt", 401),
            [
                ("Order".to_owned(), Some(100), "submit order".to_owned()),
                (
                    "Payment".to_owned(),
                    Some(301),
                    "authorize payment".to_owned()
                ),
            ]
        );
        assert_eq!(
            trace(&root, "PaymentAttempt", 402),
            [("Order".to_owned(), Some(100), "submit order".to_owned()),]
        );
    }
}

fn hydrate_ledger_relations(
    context: &UserContext,
    root: &crate::EntityRuntimeState,
    node: &mut GraphNode,
    visited: &mut BTreeSet<crate::EntityKey>,
) -> Result<(), RuntimeError> {
    root.with_preflight_view(|view| hydrate_ledger_relations_borrowed(context, view, node, visited))
}

fn hydrate_ledger_relations_borrowed(
    context: &UserContext,
    view: &crate::entity_runtime::LedgerPreflightView<'_>,
    node: &mut GraphNode,
    visited: &mut BTreeSet<crate::EntityKey>,
) -> Result<(), RuntimeError> {
    let descriptor = context.require_entity(&node.entity)?;
    for relation in &descriptor.relations {
        let local_value = match node.values.get(&relation.local_key).cloned() {
            Some(local_value) => local_value,
            _ => {
                continue;
            }
        };
        let existing = node.relations.entry(relation.name.clone()).or_default();
        let existing_keys = existing
            .iter()
            .filter_map(|child| {
                child
                    .values
                    .get("id")
                    .cloned()
                    .map(|id| crate::EntityKey::new(child.entity.clone(), id))
            })
            .collect::<BTreeSet<_>>();
        let mut discovered = Vec::new();
        let pending = view.pending_keys();
        for key in &pending {
            if key.entity.as_ref() != relation.target_entity || existing_keys.contains(key) {
                continue;
            }
            let original_values = view.original_values(key);
            let target_descriptor = context.require_entity_key(key)?;
            let mut values: crate::EntityValues = original_values
                .clone()
                .map(|values| BTreeMap::from(values).into())
                .unwrap_or_default();
            if let Some(changes) = view.changes.changes().get(key) {
                values.extend(storage_values_from_ledger(target_descriptor, changes)?);
            }
            let foreign_value = match relation.foreign_key.as_str() {
                "id" => Some(&key.id),
                _ => values.get(&relation.foreign_key),
            };
            // Provider-loaded IDs can be signed while generated FK setters are
            // unsigned. Reuse the ledger's typed identity normalization rather
            // than comparing Value variants; never associate two absent refs.
            let matches_reference = !matches!(local_value, Value::Null)
                && foreign_value.is_some_and(|foreign| {
                    crate::EntityKey::new(relation.target_entity.clone(), foreign.clone())
                        == crate::EntityKey::new(
                            relation.target_entity.clone(),
                            local_value.clone(),
                        )
                });
            if !matches_reference || !visited.insert(key.clone()) {
                continue;
            }
            values
                .entry("id".to_owned())
                .or_insert_with(|| key.id.clone());
            let operation = match key {
                key if view.is_deleted(key) => GraphOperation::Remove,
                key if view.is_recovered(key) => GraphOperation::Recover,
                key if view.is_new(key) || view.original_version(key).is_none() => {
                    GraphOperation::Create
                }
                _ => GraphOperation::Upsert,
            };
            let mut child = GraphNode::new(key.entity.to_string());
            child.values = values;
            child.operation = operation;
            child.comment = view.comment(key);
            child.original_values = original_values;
            child.dirty_fields = Some(storage_fields_from_ledger(
                target_descriptor,
                &view.dirty_fields(key),
            )?);
            if operation != GraphOperation::Remove {
                hydrate_ledger_relations_borrowed(context, view, &mut child, visited)?;
            }
            discovered.push(child);
        }
        existing.extend(discovered);
    }
    Ok(())
}

fn preflight_graph(
    context: &UserContext,
    node: &mut GraphNode,
    location: &ObjectLocation,
    root: Option<&crate::EntityRuntimeState>,
) -> Result<(), RuntimeError> {
    // Validate the entire intended graph before any customizable Fix executes.
    // Removal intentionally skips ordinary Checker, but never contextual ownership.
    let origin = node.entity.clone();
    crate::checker_messages::with_origin(context, &origin, || {
        context_roots::validate(context, node, location, root)?;
        // Hydration orders sparse pending entities by identity, not by their
        // selected list positions. Capture their actual loaded locations once,
        // before customer Fix/Checker sees them. This reads immutable edges only;
        // it neither loads entities nor changes the mutation plan or its order.
        let selected = root
            .zip(node.values.get("id"))
            .map(|(root, id)| {
                let wanted = ledger_object_locations(node).into_keys().collect();
                root.loaded_object_locations(
                    &crate::EntityKey::new(origin.clone(), id.clone()),
                    &wanted,
                )
                .into_iter()
                .map(|(key, selected)| {
                    let selected =
                        selected
                            .segments()
                            .iter()
                            .fold(location.clone(), |at, segment| match segment {
                                crate::LocationSegment::Member(name) => at.member(name),
                                crate::LocationSegment::Index(index) => at.element(*index),
                            });
                    (key, selected)
                })
                .collect()
            })
            .unwrap_or_default();
        preflight_graph_inner(context, node, location, root, &selected)
    })
}

fn preflight_graph_inner(
    context: &UserContext,
    node: &mut GraphNode,
    location: &ObjectLocation,
    root: Option<&crate::EntityRuntimeState>,
    selected: &BTreeMap<crate::EntityKey, ObjectLocation>,
) -> Result<(), RuntimeError> {
    let location = node
        .values
        .get("id")
        .and_then(|id| selected.get(&crate::EntityKey::new(node.entity.clone(), id.clone())))
        .unwrap_or(location);
    if !matches!(
        node.operation,
        GraphOperation::Remove | GraphOperation::Reference
    ) {
        let before = node.values.clone();
        let status = match node.operation {
            GraphOperation::Create => crate::CheckObjectStatus::Create,
            GraphOperation::Upsert | GraphOperation::Recover => crate::CheckObjectStatus::Update,
            GraphOperation::Remove | GraphOperation::Reference => unreachable!(),
        };
        crate::mark_entity_status(&mut node.values, status);
        if let Some(fields) = &node.dirty_fields {
            node.values.insert(
                "_dirty_fields".to_owned(),
                Value::List(fields.iter().cloned().map(Value::Text).collect()),
            );
        }
        let dynamic_changed = root.zip(node.values.get("id")).is_some_and(|(root, id)| {
            root.current_change_set()
                .dynamic_changes()
                .is_some_and(|changes| {
                    changes.contains_key(&crate::EntityKey::new(node.entity.clone(), id.clone()))
                })
        });
        let result = context.check_and_fix_storage_mutation_at(
            &node.entity,
            &mut node.values,
            location,
            crate::checker::CheckMutationState {
                original: node.original_values.as_ref(),
                dirty: node.dirty_fields.as_ref(),
                dynamic_changed,
            },
        );
        crate::clear_entity_status(&mut node.values);
        node.values.remove("_dirty_fields");
        result?;

        if let Some(root) = root
            && let Some(id) = node.values.get("id").cloned()
        {
            let key = crate::EntityKey::new(node.entity.clone(), id);
            let descriptor = context.require_entity(&node.entity)?;
            for (field, value) in &node.values {
                if before.get(field) != Some(value) {
                    let name = canonical_field_from_storage(descriptor, field)?;
                    root.set(key.clone(), name, value.clone());
                }
            }
        }
    }

    for (relation, children) in &mut node.relations {
        for (index, child) in children.iter_mut().enumerate() {
            let child_location = location.clone().member(relation).element(index);
            preflight_graph_inner(context, child, &child_location, root, selected)?;
        }
    }
    Ok(())
}

fn preflight_pending_dynamic_entities(
    context: &UserContext,
    root: &crate::EntityRuntimeState,
    node: &GraphNode,
) -> Result<(), RuntimeError> {
    let changes = root.current_change_set();
    let dynamic = match changes.dynamic_changes() {
        Some(dynamic) => dynamic,
        _ => {
            return Ok(());
        }
    };
    let locations = ledger_object_locations(node);
    for key in dynamic.keys() {
        if locations.contains_key(key) || root.deleted_keys().contains(key) {
            continue;
        }
        let mut pending = GraphNode::new(key.entity.to_string());
        pending.original_values = root.original_values_for(key);
        pending.values = pending
            .original_values
            .clone()
            .map(|values| BTreeMap::from(values).into())
            .unwrap_or_default();
        if let Some(values) = changes.changes().get(key) {
            let descriptor = context.require_entity(&key.entity)?;
            pending
                .values
                .extend(storage_values_from_ledger(descriptor, values)?);
        }
        pending.values.insert("id".into(), key.id.clone());
        let loaded = pending
            .values
            .keys()
            .filter(|field| !field.starts_with('_'))
            .cloned()
            .map(Value::Text)
            .collect();
        pending
            .values
            .insert("_loaded_fields".into(), Value::List(loaded));
        let descriptor = context.require_entity(&key.entity)?;
        pending.dirty_fields = Some(storage_fields_from_ledger(
            descriptor,
            &root.changed_field_names(key),
        )?);
        pending.operation = match root.new_keys().contains(key) {
            true => GraphOperation::Create,
            false => GraphOperation::Upsert,
        };
        preflight_graph(context, &mut pending, &ObjectLocation::root(), Some(root))?;
    }
    Ok(())
}

/// Retain the model-relative path discovered during graph preflight for the
/// sparse SQL-payload gate. Multiple references to one ledger entity may
/// exist; the first path in deterministic relation order is its diagnostic
/// location, and a root entity always retains the empty root path.
fn ledger_object_locations(node: &GraphNode) -> BTreeMap<crate::EntityKey, ObjectLocation> {
    fn visit(
        node: &GraphNode,
        location: &ObjectLocation,
        locations: &mut BTreeMap<crate::EntityKey, ObjectLocation>,
    ) {
        if let Some(id) = node.values.get("id").cloned() {
            let key = crate::EntityKey::new(node.entity.clone(), id);
            locations.entry(key).or_insert_with(|| location.clone());
        }
        for (relation, children) in &node.relations {
            for (index, child) in children.iter().enumerate() {
                let child_location = location.clone().member(relation).element(index);
                visit(child, &child_location, locations);
            }
        }
    }

    let mut locations = BTreeMap::new();
    visit(node, &ObjectLocation::root(), &mut locations);
    locations
}

#[cfg(test)]
mod ledger_location_tests {
    use super::ledger_object_locations;
    use crate::{EntityKey, GraphNode};
    use teaql_core::Value;

    #[test]
    fn nested_ledger_entity_keeps_model_and_json_error_paths() {
        let mut order = GraphNode::new("Order");
        order.values.insert("id".to_owned(), Value::U64(7));
        let mut line = GraphNode::new("OrderLine");
        line.values.insert("id".to_owned(), Value::U64(9));
        order.relations.insert("line_items".to_owned(), vec![line]);

        let locations = ledger_object_locations(&order);
        assert!(locations[&EntityKey::new("Order", 7_u64)].is_root());
        let child = &locations[&EntityKey::new("OrderLine", 9_u64)];
        assert_eq!(child.model_path(), "line_items[0]");
        assert_eq!(child.instance_path(), "/lineItems/0");
    }
}

// ---------------------------------------------------------------------------
// AuditedSaveExt — the `.save(&context)` method on `Audited<T>`
// ---------------------------------------------------------------------------

/// Extension trait that provides the `.save(&context)` method on [`Audited<T>`](teaql_core::Audited).
///
/// # Example
/// ```ignore
/// use teaql_runtime::AuditedSaveExt;
///
/// school.audit_as("创建学校").save(&context).await?;
/// ```
pub trait AuditedSaveExt {
    type Entity;

    fn save<'a>(
        self,
        context: &'a UserContext,
    ) -> Pin<Box<dyn Future<Output = Result<Self::Entity, RuntimeError>> + Send + 'a>>;
}

impl<T> AuditedSaveExt for teaql_core::Audited<T>
where
    T: Entity + Send + 'static,
{
    type Entity = T;

    fn save<'a>(
        self,
        context: &'a UserContext,
    ) -> Pin<Box<dyn Future<Output = Result<Self::Entity, RuntimeError>> + Send + 'a>> {
        Box::pin(context.observe_runtime_mutation_request(
            || T::entity_descriptor().name.clone(),
            with_graph_fix_scope(context, async move {
                let entity = self.into_entity(); // applies comment onto the entity
                let root = entity
                    .__teaql_runtime_state_any()
                    .and_then(|state| state.downcast_ref::<crate::EntityRuntimeState>())
                    .cloned();
                if root.is_some()
                    || entity.has_pending_dynamic_mutations()
                    || entity.dynamic_field_values().is_some()
                {
                    if root.is_none() {
                        return Err(RuntimeError::Graph(
                            "dynamic save requires the runtime mutation ledger carrier".into(),
                        ));
                    }
                    return save_ledger_entity_body(entity, root, context).await;
                }
                let mut node = graph_node_from_entity(context, entity)?;
                preflight_graph(context, &mut node, &ObjectLocation::root(), None)?;
                let saver = context
                    .require_resource::<Arc<dyn DynGraphSaver>>()
                    .map_err(|e| {
                        RuntimeError::Graph(format!(
                            "no DynGraphSaver registered — did you call register_executor()? ({})",
                            e
                        ))
                    })?;
                let saved = saver.save_graph_dyn(context, node).await?;
                T::from_compact_row(teaql_core::CompactRow::from_map(saved.values.into()))
                    .map_err(|_| RuntimeError::CommittedStateReconciliation)
            }),
        ))
    }
}

/// Persist an audited generated entity, including pending ledger changes that
/// may span multiple related entities sharing the same [`EntityRuntimeState`](crate::EntityRuntimeState).
///
/// Generated service crates use this as the implementation behind
/// `entity.audit_as("why").save(&context)`. The audited wrapper is required by the
/// function signature; no unaudited entity write entry point is exposed.
#[doc(hidden)]
pub async fn save_audited_ledger_entity<T>(
    audited: teaql_core::Audited<T>,
    context: &UserContext,
) -> Result<T, RuntimeError>
where
    T: crate::LedgerEntity + Send + 'static,
{
    if let Some(transaction) = &context.bound_transaction {
        let executor = transaction.save_executor();
        return Box::pin(transaction.saves.save(audited, context, &executor)).await;
    }
    context
        .observe_runtime_mutation_request(
            || T::entity_descriptor().name.clone(),
            with_graph_fix_scope(context, save_audited_ledger_entity_inner(audited, context)),
        )
        .await
}

/// Persist an audited generated entity through an executor that is already
/// bound to an outer transaction.
///
/// This function never commits or rolls back the executor. The returned
/// mutation ledger must only be cleared after the owner commits the enclosing
/// transaction. A confirmed rollback leaves the intent retryable; if commit or
/// rollback cannot confirm its outcome, the owner must call
/// `EntityRuntimeState::mark_transaction_outcome_unknown` on the returned root
/// and reload before attempting another save.
#[doc(hidden)]
pub async fn save_audited_ledger_entity_with_executor<T, E>(
    audited: teaql_core::Audited<T>,
    context: &UserContext,
    executor: &E,
) -> Result<(T, Option<crate::EntityRuntimeState>), RuntimeError>
where
    T: crate::LedgerEntity + Send + 'static,
    E: teaql_data_service::QueryExecutor + teaql_data_service::MutationExecutor + Send + Sync,
{
    let (entity, graph) = save_transaction_graph(audited, context, executor).await?;
    let ledger = graph.map(|mut graph| {
        graph.automatic.accept();
        graph.ledger
    });
    Ok((entity, ledger))
}

pub(crate) struct SavedTransactionGraph {
    ledger: crate::EntityRuntimeState,
    automatic: context_undo::ContextUndo,
}

pub(crate) struct StagedTransactionGraph {
    ledger: crate::entity_runtime::LedgerSaveUndo,
    automatic: context_undo::ContextUndo,
}

impl SavedTransactionGraph {
    pub(crate) fn stage(self) -> StagedTransactionGraph {
        StagedTransactionGraph {
            ledger: self.ledger.stage_transaction_save(),
            automatic: self.automatic,
        }
    }
}

impl StagedTransactionGraph {
    pub(crate) fn restore(self) {
        self.ledger.restore();
        drop(self.automatic);
    }

    pub(crate) fn discard(mut self) {
        self.automatic.accept();
    }
}

pub(crate) async fn save_transaction_graph<T, E>(
    audited: teaql_core::Audited<T>,
    context: &UserContext,
    executor: &E,
) -> Result<(T, Option<SavedTransactionGraph>), RuntimeError>
where
    T: crate::LedgerEntity + Send + 'static,
    E: teaql_data_service::QueryExecutor + teaql_data_service::MutationExecutor + Send + Sync,
{
    context
        .observe_runtime_mutation_request(
            || T::entity_descriptor().name.clone(),
            with_graph_fix_scope(
                context,
                save_audited_ledger_entity_with_executor_inner(audited, context, executor),
            ),
        )
        .await
}

async fn save_audited_ledger_entity_with_executor_inner<T, E>(
    audited: teaql_core::Audited<T>,
    context: &UserContext,
    executor: &E,
) -> Result<(T, Option<SavedTransactionGraph>), RuntimeError>
where
    T: crate::LedgerEntity + Send + 'static,
    E: teaql_data_service::QueryExecutor + teaql_data_service::MutationExecutor + Send + Sync,
{
    let entity = audited.into_entity();
    let root = entity.entity_runtime_state();
    if let Some(root) = &root {
        root.require_known_transaction_outcome()?;
    }
    if let Some(error) = root
        .as_ref()
        .and_then(|root| root.first_composition_error())
    {
        return Err(RuntimeError::Graph(format!(
            "generated entity graph attachment failed before save: {error}"
        )));
    }
    if root
        .as_ref()
        .is_some_and(|root| root.has_pending_dynamic_mutations())
    {
        context.dynamic_graph_provider()?;
    }
    let original_state = entity.loaded_state_snapshot();
    let original_relation_fields = loaded_relation_fields(&entity);
    let mut node = extract_graph_node(context, entity)?;

    if let Some(root) = root {
        let root_id = node.values.get("id").cloned().unwrap_or(Value::I64(0));
        let root_key = crate::EntityKey::for_type::<T>(root_id);
        reject_cancelled_new_root(&root, &root_key)?;
        if let Some(changes) = root.current_change_set().changes().get(&root_key) {
            let descriptor = context.require_entity(&node.entity)?;
            node.values
                .extend(storage_values_from_ledger(descriptor, changes)?);
        }
        let mut visited = BTreeSet::from([root_key.clone()]);
        hydrate_ledger_relations(context, &root, &mut node, &mut visited)?;
        restoration::prepare(context, &root, &mut node)?;
        let mut context_undo = context_undo::ContextUndo::capture(context, &root, &node);
        preflight_graph(context, &mut node, &ObjectLocation::root(), Some(&root))?;
        merge_relation_mutations_into_root(context, &root, &node)?;
        restoration::prepare(context, &root, &mut node)?;
        preflight_pending_dynamic_entities(context, &root, &node)?;
        capture_ledger_trace_scopes(&root, &node)?;
        let changes = root.current_change_set();
        let has_ledger_changes = !changes.is_empty()
            || !root.deleted_keys().is_empty()
            || !root.recovered_keys().is_empty()
            || !root.new_keys().is_empty();
        if has_ledger_changes {
            let entity_name = node.entity.clone();
            let descriptor = context.require_entity(&entity_name)?;
            let preserve_relations = can_preserve_loaded_relations(&root, &root_key, descriptor);
            let id_property = descriptor.id_property().ok_or_else(|| {
                RuntimeError::Graph(format!("entity {entity_name} has no id property"))
            })?;
            let data_service =
                crate::EntityDataService::for_executor(context, &entity_name, executor)
                    .with_ledger_privacy_from(&root, &changes)?
                    .with_mutation_intent(teaql_core::MutationIntent::from_optional(
                        node.comment.as_deref(),
                    )?);
            let locations = ledger_object_locations(&node);
            let policy_plan =
                crate::mutation_policy::ledger_policy_plan_from(context, &node, &root, &changes)?;
            let governance = context.review_mutation_plan(&policy_plan)?;
            let mut generated_ids = crate::with_mutation_governance(
                governance,
                data_service.execute_ledger_plan_internal_with_changes(
                    root.clone(),
                    &locations,
                    &changes,
                ),
            )
            .await
            .map_err(data_service_error_into_runtime)?;

            if let Some(readbacks) = &mut generated_ids.dynamic_readbacks {
                node.dynamic_fields = readbacks
                    .remove(&root_key)
                    .map(Box::new)
                    .or(node.dynamic_fields.take());
            }
            if let Some(new_id) = generated_ids.get(&root_key) {
                node.values.insert(id_property.name.clone(), new_id.clone());
            }
            // Even a soft delete returns the authoritative tombstone, not a
            // version inferred from the prior in-memory snapshot.
            let persisted_id = node.values.get(&id_property.name).cloned().ok_or_else(|| {
                RuntimeError::Graph(format!(
                    "saved {entity_name} missing identity field {}",
                    id_property.name
                ))
            })?;
            node.values = data_service
                .fetch_graph_current_row_internal(
                    &entity_name,
                    &id_property.name,
                    &persisted_id,
                    root.get_trace_chain(&root_key),
                )
                .await
                .map_err(data_service_error_into_runtime)?
                .map(Into::into)
                .ok_or_else(|| {
                    RuntimeError::Graph(format!(
                        "persisted {entity_name} record could not be read back"
                    ))
                })?;
            let entity = decode_saved_ledger_entity::<T>(
                node,
                &root,
                preserve_relations,
                &original_relation_fields,
            )?;
            return Ok((
                entity,
                Some(SavedTransactionGraph {
                    ledger: root,
                    automatic: context_undo,
                }),
            ));
        }
        if restoration::graph_is_unchanged(&node) {
            teaql_core::MutationIntent::from_optional(node.comment.as_deref())?;
            context_undo.accept();
            return decode_unchanged_ledger_entity::<T>(
                node,
                &root,
                original_state,
                &original_relation_fields,
            )
            .map(|entity| (entity, None));
        }
    }

    preflight_graph(context, &mut node, &ObjectLocation::root(), None)?;
    let entity_name = node.entity.clone();
    let saved = crate::EntityDataService::for_executor(context, entity_name, executor)
        .save_graph_internal(node)
        .await
        .map_err(data_service_error_into_runtime)?;
    let entity = T::from_compact_row(teaql_core::CompactRow::from_map(saved.values.into()))
        .map_err(|error| RuntimeError::Graph(error.to_string()))?;
    Ok((entity, None))
}

fn data_service_error_into_runtime<E: std::error::Error>(
    error: DataServiceError<E>,
) -> RuntimeError {
    match error {
        DataServiceError::Runtime(error) => error,
        other => RuntimeError::Graph(other.to_string()),
    }
}

async fn save_audited_ledger_entity_inner<T>(
    audited: teaql_core::Audited<T>,
    context: &UserContext,
) -> Result<T, RuntimeError>
where
    T: crate::LedgerEntity + Send + 'static,
{
    let entity = audited.into_entity();
    let root = entity.entity_runtime_state();
    save_ledger_entity_body(entity, root, context).await
}

async fn save_ledger_entity_body<T: Entity + Send + 'static>(
    entity: T,
    root: Option<crate::EntityRuntimeState>,
    context: &UserContext,
) -> Result<T, RuntimeError> {
    if let Some(root) = &root {
        root.require_known_transaction_outcome()?;
    }
    if let Some(error) = root
        .as_ref()
        .and_then(|root| root.first_composition_error())
    {
        return Err(RuntimeError::Graph(format!(
            "generated entity graph attachment failed before save: {error}"
        )));
    }
    if root
        .as_ref()
        .is_some_and(|root| root.has_pending_dynamic_mutations())
    {
        context.dynamic_graph_provider()?;
    }
    let original_state = entity.loaded_state_snapshot();
    let original_relation_fields = loaded_relation_fields(&entity);
    let mut node = extract_graph_node(context, entity)?;
    let saver = context
        .require_resource::<Arc<dyn DynGraphSaver>>()
        .map_err(|e| {
            RuntimeError::Graph(format!(
                "no DynGraphSaver registered — did you call register_executor()? ({e})"
            ))
        })?;

    if let Some(root) = root {
        let root_id = node.values.get("id").cloned().unwrap_or(Value::I64(0));
        let root_key = crate::EntityKey::for_type::<T>(root_id);
        reject_cancelled_new_root(&root, &root_key)?;
        if let Some(changes) = root.current_change_set().changes().get(&root_key) {
            let descriptor = context.require_entity(&node.entity)?;
            node.values
                .extend(storage_values_from_ledger(descriptor, changes)?);
        }
        let mut visited = BTreeSet::from([root_key.clone()]);
        hydrate_ledger_relations(context, &root, &mut node, &mut visited)?;
        restoration::prepare(context, &root, &mut node)?;
        let mut context_undo = context_undo::ContextUndo::capture(context, &root, &node);
        preflight_graph(context, &mut node, &ObjectLocation::root(), Some(&root))?;
        merge_relation_mutations_into_root(context, &root, &node)?;
        restoration::prepare(context, &root, &mut node)?;
        preflight_pending_dynamic_entities(context, &root, &node)?;
        capture_ledger_trace_scopes(&root, &node)?;
        let changes = root.current_change_set();
        let has_ledger_changes = !changes.is_empty()
            || !root.deleted_keys().is_empty()
            || !root.recovered_keys().is_empty()
            || !root.new_keys().is_empty();
        if has_ledger_changes {
            let descriptor = context.require_entity(&node.entity)?;
            let preserve_relations = can_preserve_loaded_relations(&root, &root_key, descriptor);
            let saved = saver
                .save_ledger_dyn(context, node, root.clone(), Some(context_undo))
                .await?;
            return decode_saved_ledger_entity::<T>(
                saved,
                &root,
                preserve_relations,
                &original_relation_fields,
            )
            .map_err(|_| RuntimeError::CommittedStateReconciliation);
        }
        if context.committed_event_source().is_some() {
            // The ledger has no mutation to commit. Preserve the loaded
            // entity and emit no Outbox set; the legacy graph path is not a
            // valid substitute for a change-free audited save.
            let descriptor = context.require_entity(&node.entity)?;
            let preserve_relations = can_preserve_loaded_relations(&root, &root_key, descriptor);
            return decode_saved_ledger_entity::<T>(
                node,
                &root,
                preserve_relations,
                &original_relation_fields,
            );
        }
        if restoration::graph_is_unchanged(&node) {
            teaql_core::MutationIntent::from_optional(node.comment.as_deref())?;
            context_undo.accept();
            return decode_unchanged_ledger_entity::<T>(
                node,
                &root,
                original_state,
                &original_relation_fields,
            );
        }
    }

    preflight_graph(context, &mut node, &ObjectLocation::root(), None)?;
    let saved = saver.save_graph_dyn(context, node).await?;
    decode_saved_ledger_entity::<T>(saved, &crate::EntityRuntimeState::default(), false, &[])
        .map_err(|_| RuntimeError::CommittedStateReconciliation)
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    use teaql_core::{Entity, Record, TeaqlEntity, Value};
    use teaql_macros::{TeaqlEntity as DeriveTeaqlEntity, teaql_entity};

    use super::*;
    use crate::{
        CheckObjectStatus, CheckResults, InMemoryCheckerRegistry, InMemoryMetadataStore,
        TypedChecker, TypedEntityChecker,
    };

    #[teaql_entity]
    #[derive(Clone, Debug, PartialEq, DeriveTeaqlEntity)]
    #[teaql(entity = "DirtyTrackedOrder", table = "dirty_tracked_order")]
    struct DirtyTrackedOrder {
        #[teaql(id)]
        id: u64,
        #[teaql(version)]
        version: i64,
        code: String,
    }

    struct DirtyFieldProbe(Arc<AtomicBool>);

    struct IntentGateNoIo;
    impl teaql_data_service::DataServiceExecutor for IntentGateNoIo {
        type Error = std::io::Error;
        fn capabilities(&self) -> teaql_data_service::DataServiceCapabilities {
            teaql_data_service::DataServiceCapabilities::default()
        }
    }
    impl teaql_data_service::QueryExecutor for IntentGateNoIo {
        async fn query(
            &self,
            _: teaql_data_service::QueryRequest,
        ) -> Result<teaql_data_service::QueryResult, Self::Error> {
            panic!("missing root intent reached query IO")
        }
    }
    impl teaql_data_service::MutationExecutor for IntentGateNoIo {
        async fn mutate(
            &self,
            _: teaql_data_service::MutationRequest,
        ) -> Result<teaql_data_service::MutationResult, Self::Error> {
            panic!("missing root intent reached mutation IO")
        }
    }
    impl teaql_data_service::TransactionExecutor for IntentGateNoIo {
        type Tx<'a> = Self;
        async fn begin(&self) -> Result<Self, Self::Error> {
            panic!("missing root intent allocated a transaction")
        }
    }
    impl teaql_data_service::Transaction for IntentGateNoIo {
        type Error = std::io::Error;
        async fn commit(self) -> Result<(), Self::Error> {
            panic!("unexpected commit")
        }
        async fn rollback(self) -> Result<(), Self::Error> {
            panic!("unexpected rollback")
        }
    }

    #[tokio::test]
    async fn graph_and_ledger_savers_reject_missing_intent_before_policy_and_transaction() {
        for logging in [false, true] {
            let mut context = UserContext::new().with_mutation_policy_registry(
                |_: &str| -> Option<Arc<dyn crate::MutationPolicy>> {
                    panic!("missing root intent reached customer policy registry")
                },
            );
            if !logging {
                context.disable_sql_log();
            }
            context.register_executor(IntentGateNoIo);
            let saver = GraphSaverFor::<IntentGateNoIo>::new();
            for comment in [
                None,
                Some(""),
                Some(" \t\r\n"),
                Some("\u{85}"),
                Some("\u{a0}"),
                Some("\u{2003}"),
            ] {
                let mut node = GraphNode::new("DirtyTrackedOrder")
                    .value("id", 1_u64)
                    .relation(
                        "children",
                        GraphNode::new("Child").comment("valid child reason"),
                    );
                node.comment = comment.map(str::to_owned);
                for error in [
                    saver
                        .save_graph_dyn(&context, node.clone())
                        .await
                        .unwrap_err(),
                    saver
                        .save_ledger_dyn(&context, node, crate::EntityRuntimeState::default(), None)
                        .await
                        .unwrap_err(),
                ] {
                    let error = match error {
                        RuntimeError::RequestIntent(error) => error,
                        _ => panic!("unexpected diagnostic: {error:?}"),
                    };
                    assert_eq!(error.code(), "REQUEST_COMMENT_REQUIRED");
                    assert_eq!(error.field, "comment");
                    assert_eq!(error.request_kind, teaql_core::RequestKind::Mutation);
                }
            }
        }
    }

    impl TypedChecker<DirtyTrackedOrder> for DirtyFieldProbe {
        fn check_and_fix_typed(
            &self,
            _context: &UserContext,
            entity: &mut DirtyTrackedOrder,
            status: CheckObjectStatus,
            _location: &ObjectLocation,
            _results: &mut CheckResults,
        ) {
            let saw_code = status.is_update()
                && entity
                    .dirty_fields()
                    .is_some_and(|fields| fields.contains("code"));
            self.0.store(saw_code, Ordering::SeqCst);
        }
    }

    #[test]
    fn graph_preflight_preserves_dirty_fields_for_typed_checker() {
        let observed = Arc::new(AtomicBool::new(false));
        let context = UserContext::new()
            .with_metadata(
                InMemoryMetadataStore::new().with_entity(DirtyTrackedOrder::entity_descriptor()),
            )
            .with_checker_registry(InMemoryCheckerRegistry::new().with_checker(
                TypedEntityChecker::<DirtyTrackedOrder, _>::new(DirtyFieldProbe(observed.clone())),
            ));
        let row = Record::from([
            ("id".to_owned(), Value::U64(7)),
            ("version".to_owned(), Value::I64(3)),
            ("code".to_owned(), Value::Text("ORD-OLD".to_owned())),
        ]);
        let entity = DirtyTrackedOrder::from_compact_row(teaql_core::CompactRow::from_map(row))
            .expect("materialize tracked entity");
        entity.__teaql_runtime_state().set(
            crate::EntityKey::new("DirtyTrackedOrder", 7_u64),
            "code",
            Value::Text("ORD-NEW".to_owned()),
        );

        let mut node = graph_node_from_entity(&context, entity).expect("build graph node");
        preflight_graph(&context, &mut node, &ObjectLocation::root(), None)
            .expect("preflight succeeds");

        assert!(observed.load(Ordering::SeqCst));
        assert!(!node.values.contains_key("_dirty_fields"));
    }
}
