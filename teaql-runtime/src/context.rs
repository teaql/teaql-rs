use std::any::{Any, TypeId};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;

use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::SystemTime;

use crate::EntityRuntimeState;
use crate::business_id::{
    BusinessClock, BusinessDate, BusinessIdSchemaService, SystemBusinessClock,
};
use crate::document_round_trip::{
    AcceptedContextualDocument, ContextBoundDocumentService, ContextBoundDocumentServiceResource,
    ContextualDocument, DocumentAcceptRequest, DocumentOpenRequest, DocumentRoundTripError,
    DocumentSnapshot, VerifiedDocumentSnapshot,
};
use crate::entity_reference::{
    EntityReferenceClaims, EntityReferenceCodec, EntityReferenceCodecResource,
    EntityReferenceTokenError,
};
use crate::http::{HttpFailure, HttpRequestService, HttpRequestServiceResource};
use crate::round_trip_reference::{
    ContextBoundReferenceRuntime, ContextBoundReferenceRuntimeResource, ExternalEntityReference,
    ReferenceDocumentScope, ReferenceIdentity, ReferenceMode, ReferenceStartupNotice,
    ReferenceWireCodec, ResolvedEntityReference, RoundTripReferenceError,
    TrustedReferencePrincipal, TrustedReferencePrincipalResource,
};
use crate::secret::{
    SecretFailure, SecretProvider, SecretProviderResource, SecretRef, SecretValue,
};
use crate::{
    BusinessIdSchemaContributor, BusinessIdService, CheckObjectStatus, CheckResult, CheckResults,
    CheckerRegistry, ContextError, EntityDataServiceBehavior, EntityDataServiceBehaviorRegistry,
    EntityGraphBuilder, EntityRegistry, GraphNode, InMemoryEntityGraphDecoderRegistry,
    InternalIdGenerator, Language, MetadataStore, ObjectLocation, RawAuditEvent, RawAuditEventSink,
    RequestPolicy, RuntimeError, local_id_generator,
};
use teaql_core::business_id::BusinessIdAllocator;
use teaql_core::{EntityDescriptor, Value};

mod boolean_validation;
mod bound_transaction;
mod json;
mod locking;
mod logging;
mod numeric_validation;
mod pagination;
mod transaction;
pub(crate) use bound_transaction::ContextExecutor;
pub use bound_transaction::ContextTransactionExecutor;
pub use locking::RemoteLockProvider;
use locking::next_local_lock_owner;
pub use logging::{
    InfoLogEntry, LogPayload, SqlLogEntry, SqlLogOperation, SqlLogOptions, UnifiedLogBuffer,
    UnifiedLogEntry,
};
pub use pagination::{
    ContinuousPageCursor, ContinuousPageCursorStore, IdSetStore, InMemoryContinuousPageCursorStore,
    InMemoryIdSetStore, RetainedIdSet,
};
pub use transaction::TransactionScope;

tokio::task_local! {
    static GENERATED_SCHEMA_BOOTSTRAP_MODE: ();
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContextEntityRef {
    pub entity_type: String,
    pub id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContextRootError {
    pub expected_entity_type: String,
    pub actual_root: Option<ContextEntityRef>,
}

impl std::fmt::Display for ContextRootError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.actual_root {
            None => write!(
                formatter,
                "active root {} is missing from UserContext",
                self.expected_entity_type
            ),
            Some(actual) => write!(
                formatter,
                "active root type is {}, expected {}",
                actual.entity_type, self.expected_entity_type
            ),
        }
    }
}

impl std::error::Error for ContextRootError {}

#[cfg(test)]
mod active_root_tests {
    use super::UserContext;

    #[test]
    fn active_root_is_typed_and_fails_closed() {
        let context = UserContext::new().with_active_root("Tenant", 42);
        assert_eq!(context.require_active_root("Tenant").unwrap().id, 42);
        assert!(context.require_active_root("Organization").is_err());
        assert!(UserContext::new().require_active_root("Tenant").is_err());
    }
}

/// Context-owned proof required by the provider SPI. Its private field prevents
/// application crates from invoking a schema provider directly.
///
/// ```compile_fail
/// let _ = teaql_runtime::SchemaInvocation { _context_owned: () };
/// ```
pub struct SchemaInvocation {
    _context_owned: (),
}

pub trait SchemaProvider: Send + Sync {
    fn ensure_schema<'a>(
        &'a self,
        context: &'a UserContext,
        invocation: &'a SchemaInvocation,
    ) -> Pin<Box<dyn Future<Output = Result<(), RuntimeError>> + Send + 'a>>;
}

pub type GeneratedSchemaBootstrapFuture<'a> =
    Pin<Box<dyn Future<Output = Result<(), RuntimeError>> + Send + 'a>>;
pub type GeneratedSchemaBootstrap =
    for<'a> fn(&'a UserContext) -> GeneratedSchemaBootstrapFuture<'a>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FixEvidenceSource {
    Clock,
    Context,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FixEvidence {
    pub entity_type: String,
    pub model_path: String,
    pub source: FixEvidenceSource,
    pub source_label: String,
}

impl FixEvidence {
    pub fn new(
        entity_type: &str,
        model_path: &str,
        source: FixEvidenceSource,
        source_label: &str,
    ) -> Self {
        assert!(
            !entity_type.trim().is_empty(),
            "entity_type must not be blank"
        );
        assert!(
            !model_path.trim().is_empty(),
            "model_path must not be blank"
        );
        assert!(
            !source_label.trim().is_empty(),
            "source_label must not be blank"
        );
        let normalized = source_label.to_ascii_lowercase();
        assert!(
            !normalized.contains("authorization")
                && !normalized.contains("cookie")
                && !normalized.contains("token="),
            "source_label must be a safe framework label"
        );
        Self {
            entity_type: entity_type.to_owned(),
            model_path: model_path.to_owned(),
            source,
            source_label: source_label.to_owned(),
        }
    }
}

pub struct UserContext {
    active_root: OnceLock<ContextEntityRef>,
    pub(crate) bound_transaction: Option<bound_transaction::BoundTransaction>,
    pub(crate) metadata: Option<Arc<dyn MetadataStore>>,
    pub(crate) entity_registry: Option<Arc<dyn EntityRegistry>>,
    pub(crate) entity_graph_decoders: InMemoryEntityGraphDecoderRegistry,
    pub(crate) entity_data_service_behavior_registry:
        Option<Arc<dyn EntityDataServiceBehaviorRegistry>>,
    pub(crate) request_policy: Option<Arc<dyn RequestPolicy>>,
    pub(crate) mutation_policy_registry: Arc<dyn crate::MutationPolicyRegistry>,
    pub(crate) mutation_policy_approval_provider: Arc<dyn crate::MutationPolicyApprovalProvider>,
    pub(crate) mutation_governance_sink: Arc<dyn crate::MutationGovernanceSink>,
    pub(crate) emitted_mutation_governance_warnings: Arc<Mutex<BTreeSet<String>>>,
    pub(crate) checker_registry: Option<Arc<dyn CheckerRegistry>>,
    pub(crate) event_sink: Option<Arc<dyn RawAuditEventSink>>,
    pub(crate) custom_event_sink: Option<Arc<dyn crate::SafeAuditEventSink>>,
    pub(crate) internal_id_generator: Option<Arc<dyn InternalIdGenerator>>,
    business_clock: Arc<dyn BusinessClock>,
    schema_provider: Option<Arc<dyn SchemaProvider>>,
    generated_schema_bootstraps: Vec<GeneratedSchemaBootstrap>,
    language: Language,
    pub(crate) i18n_catalog: Arc<crate::I18nCatalog>,
    pub(crate) checker_message_catalog: Arc<crate::checker_messages::CheckerMessageCatalog>,
    pub(crate) checker_presentation_model: Arc<crate::checker_messages::CheckerPresentationModel>,
    pub(crate) checker_message_renderer: Arc<dyn crate::checker_messages::CheckerMessageRenderer>,
    typed_resources: HashMap<TypeId, Arc<dyn Any + Send + Sync>>,
    named_resources: BTreeMap<String, Arc<dyn Any + Send + Sync>>,
    locals: BTreeMap<String, Value>,
    pub(crate) initial_graphs: Vec<GraphNode>,
    pub(crate) root_graphs: Vec<GraphNode>,
    entity_runtime_state: EntityRuntimeState,
    sql_log_options: SqlLogOptions,
    sql_log_entries: Arc<Mutex<Vec<SqlLogEntry>>>,
    user_identifier: Option<String>,
    timezone: Option<String>,
    trace_id: String,
    continuous_page_cursor_store: std::sync::Arc<dyn ContinuousPageCursorStore>,
    continuous_page_observation: Mutex<(String, Option<String>)>,
    id_set_store: Arc<dyn IdSetStore>,
    id_set_observation: Mutex<(String, Option<u64>)>,
    local_lock_owner: u64,
    remote_lock_owner: String,
    runtime_telemetry: Arc<dyn crate::RuntimeTelemetry>,
    pub(crate) runtime_logger: Arc<crate::RuntimeLogger>,
    last_fix_evidence: Mutex<Vec<FixEvidence>>,
}

impl Default for UserContext {
    fn default() -> Self {
        Self::new_with_logger(crate::RuntimeLogger::default_logger())
    }
}

impl UserContext {
    /// Compose the application destination before creating request contexts.
    pub fn new_with_logger(runtime_logger: Arc<crate::RuntimeLogger>) -> Self {
        crate::checker_messages::prepare();
        let pid = std::process::id();
        let thread_id_str = format!("{:?}", std::thread::current().id());
        let numeric_thread_id = thread_id_str
            .strip_prefix("ThreadId(")
            .and_then(|s| s.strip_suffix(")"))
            .unwrap_or(&thread_id_str);
        let os_user = std::env::var("USER")
            .or_else(|_| std::env::var("USERNAME"))
            .unwrap_or_else(|_| "main".to_owned());
        let user_id = format!("{os_user}@pid-{pid}.tid-{numeric_thread_id}");
        let owner_sequence = next_local_lock_owner();
        Self {
            active_root: OnceLock::new(),
            bound_transaction: None,
            metadata: None,
            entity_registry: None,
            entity_graph_decoders: InMemoryEntityGraphDecoderRegistry::default(),
            entity_data_service_behavior_registry: None,
            request_policy: None,
            mutation_policy_registry: Arc::new(crate::EmptyMutationPolicyRegistry),
            mutation_policy_approval_provider: Arc::new(crate::NoMutationPolicyApprovalProvider),
            mutation_governance_sink: Arc::new(crate::DefaultMutationGovernanceSink),
            emitted_mutation_governance_warnings: Arc::default(),
            checker_registry: None,
            event_sink: None,
            custom_event_sink: None,
            internal_id_generator: None,
            business_clock: Arc::new(SystemBusinessClock),
            schema_provider: None,
            language: Language::default(),
            i18n_catalog: crate::I18nCatalog::builtin().clone(),
            checker_message_catalog: crate::checker_messages::CheckerMessageCatalog::builtin()
                .clone(),
            checker_presentation_model: crate::checker_messages::CheckerPresentationModel::empty()
                .clone(),
            checker_message_renderer: Arc::new(
                crate::checker_messages::StandardCheckerMessageRenderer,
            ),
            typed_resources: HashMap::new(),
            named_resources: BTreeMap::new(),
            locals: BTreeMap::new(),
            initial_graphs: Vec::new(),
            root_graphs: Vec::new(),
            generated_schema_bootstraps: Vec::new(),
            entity_runtime_state: EntityRuntimeState::default(),
            // Query and Mutation diagnostic SQL logging are on by default.
            // They remain independently controllable because performance and
            // retention policy may differ between the two operation families.
            sql_log_options: SqlLogOptions::default(),
            sql_log_entries: Arc::default(),
            user_identifier: Some(user_id),
            timezone: Some("UTC".to_owned()),
            trace_id: format!(
                "req-{pid}-{numeric_thread_id}-{:x}",
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_micros()
            ),
            continuous_page_cursor_store: std::sync::Arc::new(
                InMemoryContinuousPageCursorStore::default(),
            ),
            continuous_page_observation: Mutex::new(("DISABLED".to_owned(), None)),
            id_set_store: Arc::new(InMemoryIdSetStore::default()),
            id_set_observation: Mutex::new(("ID_SET_DISABLED".to_owned(), None)),
            local_lock_owner: owner_sequence,
            remote_lock_owner: format!(
                "teaql:{pid}:{owner_sequence}:{}",
                SystemTime::now()
                    .duration_since(SystemTime::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_nanos()
            ),
            runtime_telemetry: crate::telemetry_startup::standard_runtime_telemetry(),
            runtime_logger,
            last_fix_evidence: Mutex::new(Vec::new()),
        }
    }

    fn transaction_view(&self, transaction: bound_transaction::BoundTransaction) -> Self {
        let mut typed_resources = self.typed_resources.clone();
        typed_resources.remove(&transaction.owner());
        typed_resources.remove(&TypeId::of::<crate::InMemoryAggregationCache>());
        typed_resources.remove(&TypeId::of::<Arc<dyn crate::AggregationCacheBackend>>());
        Self {
            active_root: self.active_root.clone(),
            bound_transaction: Some(transaction),
            metadata: self.metadata.clone(),
            entity_registry: self.entity_registry.clone(),
            entity_graph_decoders: self.entity_graph_decoders.clone(),
            entity_data_service_behavior_registry: self
                .entity_data_service_behavior_registry
                .clone(),
            request_policy: self.request_policy.clone(),
            mutation_policy_registry: self.mutation_policy_registry.clone(),
            mutation_policy_approval_provider: self.mutation_policy_approval_provider.clone(),
            mutation_governance_sink: self.mutation_governance_sink.clone(),
            emitted_mutation_governance_warnings: self.emitted_mutation_governance_warnings.clone(),
            checker_registry: self.checker_registry.clone(),
            event_sink: self.event_sink.clone(),
            custom_event_sink: self.custom_event_sink.clone(),
            internal_id_generator: self.internal_id_generator.clone(),
            business_clock: self.business_clock.clone(),
            schema_provider: None,
            generated_schema_bootstraps: Vec::new(),
            language: self.language,
            i18n_catalog: self.i18n_catalog.clone(),
            checker_message_catalog: self.checker_message_catalog.clone(),
            checker_presentation_model: self.checker_presentation_model.clone(),
            checker_message_renderer: self.checker_message_renderer.clone(),
            typed_resources,
            named_resources: self.named_resources.clone(),
            locals: self.locals.clone(),
            initial_graphs: self.initial_graphs.clone(),
            root_graphs: self.root_graphs.clone(),
            entity_runtime_state: EntityRuntimeState::default(),
            sql_log_options: self.sql_log_options,
            sql_log_entries: self.sql_log_entries.clone(),
            user_identifier: self.user_identifier.clone(),
            timezone: self.timezone.clone(),
            trace_id: self.trace_id.clone(),
            continuous_page_cursor_store: Arc::new(InMemoryContinuousPageCursorStore::default()),
            continuous_page_observation: Mutex::new(("DISABLED".to_owned(), None)),
            id_set_store: Arc::new(InMemoryIdSetStore::default()),
            id_set_observation: Mutex::new(("ID_SET_DISABLED".to_owned(), None)),
            local_lock_owner: self.local_lock_owner,
            remote_lock_owner: self.remote_lock_owner.clone(),
            runtime_telemetry: self.runtime_telemetry.clone(),
            runtime_logger: self.runtime_logger.clone(),
            last_fix_evidence: Mutex::default(),
        }
    }
}

#[async_trait::async_trait]
pub trait DataStore: Send + Sync + 'static {
    async fn get(&self, key: &str) -> Option<Value>;
    async fn put(&self, key: &str, value: Value, timeout_seconds: Option<u64>);
    async fn remove(&self, key: &str);
}

#[derive(Default)]
pub struct InMemoryDataStore {
    cache: std::sync::RwLock<HashMap<String, (Value, Option<std::time::Instant>)>>,
}

#[async_trait::async_trait]
impl DataStore for InMemoryDataStore {
    async fn get(&self, key: &str) -> Option<Value> {
        let lock = self.cache.read().unwrap();
        if let Some((val, expires_at)) = lock.get(key) {
            if let Some(exp) = expires_at
                && std::time::Instant::now() > *exp
            {
                return None;
            }
            return Some(val.clone());
        }
        None
    }

    async fn put(&self, key: &str, value: Value, timeout_seconds: Option<u64>) {
        let mut lock = self.cache.write().unwrap();
        let expires_at = timeout_seconds
            .map(|secs| std::time::Instant::now() + std::time::Duration::from_secs(secs));
        lock.insert(key.to_string(), (value, expires_at));
    }

    async fn remove(&self, key: &str) {
        let mut lock = self.cache.write().unwrap();
        lock.remove(key);
    }
}

impl UserContext {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_active_root(self, entity_type: impl Into<String>, id: u64) -> Self {
        let entity_type = crate::canonical_id_space_entity(&entity_type.into());
        assert!(
            !entity_type.trim().is_empty(),
            "active root entity type is required"
        );
        assert!(id > 0, "active root id must be positive");
        self.active_root
            .set(ContextEntityRef { entity_type, id })
            .expect("active root may only be assigned once");
        self
    }

    #[doc(hidden)]
    pub fn set_generated_bootstrap_active_root(
        &self,
        entity_type: impl Into<String>,
        id: u64,
    ) -> Result<(), RuntimeError> {
        let entity_type = crate::canonical_id_space_entity(&entity_type.into());
        if entity_type.trim().is_empty() || id == 0 {
            return Err(RuntimeError::Schema(
                "invalid generated active root".to_owned(),
            ));
        }
        match self.active_root.get() {
            Some(existing) if existing.entity_type == entity_type && existing.id == id => Ok(()),
            Some(existing) => Err(RuntimeError::Schema(format!(
                "active root already set to {}:{}",
                existing.entity_type, existing.id
            ))),
            None => self
                .active_root
                .set(ContextEntityRef { entity_type, id })
                .map_err(|_| RuntimeError::Schema("active root initialization raced".to_owned())),
        }
    }

    pub fn require_active_root(
        &self,
        expected_entity_type: &str,
    ) -> Result<&ContextEntityRef, ContextRootError> {
        let canonical_expected = crate::canonical_id_space_entity(expected_entity_type);
        match self.active_root.get() {
            Some(root) if root.entity_type == canonical_expected => Ok(root),
            actual_root => Err(ContextRootError {
                expected_entity_type: canonical_expected,
                actual_root: actual_root.cloned(),
            }),
        }
    }

    pub(crate) fn active_root_ref(&self) -> Option<&ContextEntityRef> {
        self.active_root.get()
    }

    pub fn with_runtime_telemetry(mut self, telemetry: Arc<dyn crate::RuntimeTelemetry>) -> Self {
        self.runtime_telemetry = telemetry;
        self
    }

    pub fn set_runtime_telemetry(&mut self, telemetry: Arc<dyn crate::RuntimeTelemetry>) {
        self.runtime_telemetry = telemetry;
    }

    pub fn runtime_telemetry(&self) -> &Arc<dyn crate::RuntimeTelemetry> {
        &self.runtime_telemetry
    }

    pub fn runtime_propagation_carrier(&self) -> BTreeMap<String, String> {
        let mut carrier = BTreeMap::new();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.runtime_telemetry.inject_context(&mut carrier);
        }));
        if result.is_err() {
            carrier.clear();
        }
        carrier
    }

    pub(crate) fn runtime_telemetry_is_noop(&self) -> bool {
        // This describes only the SDK adapter. Local operation logging is
        // independent; stream wrappers retain their existing identity rules.
        self.runtime_telemetry.is_noop()
    }

    pub fn start_runtime_operation(
        &self,
        operation: crate::RuntimeOperation,
    ) -> crate::FailOpenRuntimeTelemetryScope {
        let telemetry: Arc<dyn crate::RuntimeTelemetry> =
            Arc::new(crate::runtime_logging::LocalLogTelemetry {
                delegate: self.runtime_telemetry.clone(),
                logger: self.runtime_logger.clone(),
                error_category: None,
            });
        crate::start_runtime_operation(&telemetry, operation)
    }

    pub fn user_identifier(&self) -> Option<&str> {
        self.user_identifier.as_deref()
    }

    pub fn set_user_identifier(&mut self, user_identifier: impl Into<String>) {
        self.user_identifier = Some(user_identifier.into());
    }

    pub fn with_user_identifier(mut self, user_identifier: impl Into<String>) -> Self {
        self.user_identifier = Some(user_identifier.into());
        self
    }

    pub fn set_user_identifier_option(&mut self, user_identifier: Option<String>) {
        self.user_identifier = user_identifier;
    }

    pub fn with_user_identifier_option(mut self, user_identifier: Option<String>) -> Self {
        self.user_identifier = user_identifier;
        self
    }

    pub fn timezone(&self) -> Option<&str> {
        self.timezone.as_deref()
    }

    pub fn set_timezone(&mut self, timezone: impl Into<String>) {
        self.timezone = Some(timezone.into());
    }

    pub fn with_timezone(mut self, timezone: impl Into<String>) -> Self {
        self.timezone = Some(timezone.into());
        self
    }

    pub fn trace_id(&self) -> &str {
        &self.trace_id
    }

    pub fn set_trace_id(&mut self, trace_id: impl Into<String>) {
        self.trace_id = trace_id.into();
    }

    pub fn with_trace_id(mut self, trace_id: impl Into<String>) -> Self {
        self.trace_id = trace_id.into();
        self
    }

    pub fn with_module(mut self, module: crate::RuntimeModule) -> Self {
        module.apply_to(&mut self);
        self
    }

    pub fn entity_runtime_state(&self) -> EntityRuntimeState {
        // UserContext owns only the immutable identity-graph anchor. Every query/new-entity
        // operation receives fresh mutation state, even when the same context is reused.
        EntityRuntimeState::fresh_with_shared_graph(&self.entity_runtime_state)
    }

    pub fn initial_graphs(&self) -> &[GraphNode] {
        &self.initial_graphs
    }

    pub fn set_initial_graphs(&mut self, graphs: Vec<GraphNode>) {
        self.initial_graphs = graphs;
    }

    pub fn root_graphs(&self) -> &[GraphNode] {
        &self.root_graphs
    }

    pub fn set_root_graphs(&mut self, graphs: Vec<GraphNode>) {
        self.root_graphs = graphs;
    }

    pub fn with_metadata(mut self, metadata: impl MetadataStore + 'static) -> Self {
        self.metadata = Some(Arc::new(metadata));
        self
    }

    pub fn set_metadata(&mut self, metadata: impl MetadataStore + 'static) {
        self.metadata = Some(Arc::new(metadata));
    }

    pub fn with_entity_registry(mut self, registry: impl EntityRegistry + 'static) -> Self {
        self.entity_registry = Some(Arc::new(registry));
        self
    }

    pub fn set_entity_registry(&mut self, registry: impl EntityRegistry + 'static) {
        self.entity_registry = Some(Arc::new(registry));
    }

    pub fn set_entity_graph_decoder_registry(
        &mut self,
        registry: InMemoryEntityGraphDecoderRegistry,
    ) {
        self.entity_graph_decoders = registry;
    }

    pub(crate) fn has_entity_graph_decoder(&self, entity: &str) -> bool {
        self.entity_graph_decoders.contains(entity)
    }

    pub(crate) fn json_graph_capability(
        &self,
        descriptor: &EntityDescriptor,
    ) -> Result<bool, teaql_core::EntityError> {
        self.entity_graph_decoders.json_capability(descriptor)
    }

    pub(crate) fn decode_compact_entity_into_graph(
        &self,
        entity: &str,
        row: teaql_core::CompactRow,
        root: &EntityRuntimeState,
        graph: &mut EntityGraphBuilder,
    ) -> Result<(), teaql_core::EntityError> {
        self.entity_graph_decoders
            .decode_compact(entity, row, root, graph)
    }

    #[allow(clippy::too_many_arguments)] // Mirrors the generated decoder contract.
    pub(crate) fn decode_compact_entity_list_into_graph(
        &self,
        entity: &str,
        rows: Vec<teaql_core::CompactRow>,
        root: &EntityRuntimeState,
        graph: &mut EntityGraphBuilder,
        owner_entity: &str,
        owner_id: u64,
        relation: &str,
    ) -> Result<(), teaql_core::EntityError> {
        self.entity_graph_decoders.decode_compact_list(
            entity,
            rows,
            root,
            graph,
            owner_entity,
            owner_id,
            relation,
        )
    }

    pub(crate) fn decode_compact_entity_batch_into_graph(
        &self,
        entity: &str,
        rows: Vec<teaql_core::CompactRow>,
        root: &EntityRuntimeState,
        graph: &mut EntityGraphBuilder,
    ) -> Result<(), teaql_core::EntityError> {
        self.entity_graph_decoders
            .decode_compact_batch(entity, rows, root, graph)
    }

    #[allow(clippy::too_many_arguments)] // Same native decoder boundary, retaining list metadata.
    pub(crate) fn decode_compact_smart_list_into_graph(
        &self,
        entity: &str,
        rows: teaql_core::SmartList<teaql_core::CompactRow>,
        root: &EntityRuntimeState,
        graph: &mut EntityGraphBuilder,
        owner_entity: &str,
        owner_id: u64,
        relation: &str,
    ) -> Result<(), teaql_core::EntityError> {
        self.entity_graph_decoders.decode_compact_smart_list(
            entity,
            rows,
            root,
            graph,
            owner_entity,
            owner_id,
            relation,
        )
    }

    #[allow(clippy::too_many_arguments)] // Mirrors the generated decoder contract.
    pub(crate) fn decode_compact_entity_option_into_graph(
        &self,
        entity: &str,
        rows: Vec<teaql_core::CompactRow>,
        root: &EntityRuntimeState,
        graph: &mut EntityGraphBuilder,
        owner_entity: &str,
        owner_id: u64,
        relation: &str,
    ) -> Result<(), teaql_core::EntityError> {
        self.entity_graph_decoders.decode_compact_option(
            entity,
            rows,
            root,
            graph,
            owner_entity,
            owner_id,
            relation,
        )
    }

    pub fn with_entity_data_service_behavior_registry(
        mut self,
        registry: impl EntityDataServiceBehaviorRegistry + 'static,
    ) -> Self {
        self.entity_data_service_behavior_registry = Some(Arc::new(registry));
        self
    }

    pub fn set_entity_data_service_behavior_registry(
        &mut self,
        registry: impl EntityDataServiceBehaviorRegistry + 'static,
    ) {
        self.entity_data_service_behavior_registry = Some(Arc::new(registry));
    }

    pub fn with_request_policy(mut self, policy: impl RequestPolicy + 'static) -> Self {
        self.request_policy = Some(Arc::new(policy));
        self
    }

    pub fn set_request_policy(&mut self, policy: impl RequestPolicy + 'static) {
        self.request_policy = Some(Arc::new(policy));
    }

    pub fn clear_request_policy(&mut self) {
        self.request_policy = None;
    }

    pub fn with_checker_registry(mut self, registry: impl CheckerRegistry + 'static) -> Self {
        self.checker_registry = Some(Arc::new(registry));
        self
    }

    pub fn set_checker_registry(&mut self, registry: impl CheckerRegistry + 'static) {
        self.checker_registry = Some(Arc::new(registry));
    }

    #[cfg(test)]
    pub(crate) fn with_event_sink(mut self, sink: impl RawAuditEventSink + 'static) -> Self {
        self.event_sink = Some(Arc::new(sink));
        self
    }

    pub(crate) fn set_event_sink(&mut self, sink: impl RawAuditEventSink + 'static) {
        self.event_sink = Some(Arc::new(sink));
    }

    pub fn with_custom_event_sink(
        mut self,
        sink: impl crate::SafeAuditEventSink + 'static,
    ) -> Self {
        self.custom_event_sink = Some(Arc::new(sink));
        self
    }

    pub fn set_custom_event_sink(&mut self, sink: impl crate::SafeAuditEventSink + 'static) {
        self.custom_event_sink = Some(Arc::new(sink));
    }

    pub fn with_internal_id_generator(
        mut self,
        generator: impl InternalIdGenerator + 'static,
    ) -> Self {
        self.internal_id_generator = Some(Arc::new(generator));
        self
    }

    pub fn set_internal_id_generator(&mut self, generator: impl InternalIdGenerator + 'static) {
        self.internal_id_generator = Some(Arc::new(generator));
    }

    pub fn with_business_clock(mut self, clock: impl BusinessClock + 'static) -> Self {
        self.business_clock = Arc::new(clock);
        self
    }

    pub fn set_business_clock(&mut self, clock: impl BusinessClock + 'static) {
        self.business_clock = Arc::new(clock);
    }

    pub fn business_time(&self) -> chrono::DateTime<chrono::Utc> {
        self.business_clock.business_time()
    }

    pub fn business_date(&self) -> chrono::NaiveDate {
        self.get_resource::<BusinessDate>()
            .copied()
            .map(|date| date.0)
            .unwrap_or_else(|| self.business_clock.business_date())
    }

    pub fn with_schema_provider(mut self, provider: impl SchemaProvider + 'static) -> Self {
        self.schema_provider = Some(Arc::new(provider));
        self
    }

    /// Enable trusted source-side committed-event capture for graph saves.
    /// A provider must also install its Outbox schema through ensure_schema().
    pub fn with_committed_event_source(mut self, source: crate::CommittedEventSource) -> Self {
        self.insert_resource(source);
        self
    }

    pub fn committed_event_source(&self) -> Option<&crate::CommittedEventSource> {
        self.get_resource::<crate::CommittedEventSource>()
    }

    pub fn set_schema_provider(&mut self, provider: impl SchemaProvider + 'static) {
        self.schema_provider = Some(Arc::new(provider));
    }

    pub async fn ensure_schema(&self) -> Result<(), RuntimeError> {
        let provider = self
            .schema_provider
            .as_ref()
            .ok_or_else(|| RuntimeError::Schema("missing schema provider".to_owned()))?;
        let invocation = SchemaInvocation { _context_owned: () };
        provider.ensure_schema(self, &invocation).await?;
        self.ensure_dynamic_fields_schema()
            .await
            .map_err(RuntimeError::DynamicField)?;
        if let Some(business_ids) = self.get_resource::<BusinessIdSchemaService>() {
            business_ids
                .ensure_schema(self)
                .map_err(|error| RuntimeError::Schema(error.to_string()))?;
        }
        GENERATED_SCHEMA_BOOTSTRAP_MODE
            .scope((), async {
                for bootstrap in &self.generated_schema_bootstraps {
                    bootstrap(self).await?;
                }
                Ok::<(), RuntimeError>(())
            })
            .await?;
        Ok(())
    }

    pub(crate) fn is_generated_schema_bootstrap(&self) -> bool {
        GENERATED_SCHEMA_BOOTSTRAP_MODE
            .try_with(|_| true)
            .unwrap_or(false)
    }

    pub(crate) fn set_generated_schema_bootstraps(
        &mut self,
        bootstraps: Vec<GeneratedSchemaBootstrap>,
    ) {
        self.generated_schema_bootstraps = bootstraps;
    }

    #[doc(hidden)]
    pub fn initialize_generated_bootstrap_entity<E: teaql_core::Entity>(
        &self,
        entity: &mut E,
        entity_name: &str,
        fixed_id: u64,
    ) -> Result<(), RuntimeError> {
        let generator = self.internal_id_generator.as_ref().ok_or_else(|| {
            RuntimeError::IdGeneration("missing internal ID generator".to_owned())
        })?;
        let id_space = self.id_space_entity(entity_name);
        generator.ensure_floor(&id_space, fixed_id)?;
        entity.mark_as_new();
        Ok(())
    }

    pub fn with_language(mut self, language: Language) -> Self {
        self.language = language;
        self
    }

    pub fn set_language(&mut self, language: Language) {
        self.language = language;
    }

    pub fn with_i18n_catalog(mut self, catalog: Arc<crate::I18nCatalog>) -> Self {
        self.i18n_catalog = catalog;
        self
    }

    pub fn set_i18n_catalog(&mut self, catalog: Arc<crate::I18nCatalog>) {
        self.i18n_catalog = catalog;
    }

    pub fn set_checker_message_catalog(
        &mut self,
        catalog: Arc<crate::checker_messages::CheckerMessageCatalog>,
    ) {
        self.checker_message_catalog = catalog;
    }

    /// Validation and compilation precede replacement; a bad resource cannot
    /// leave a partially installed catalog in this Context.
    pub fn install_checker_message_catalog(&mut self, source: &str) -> Result<(), RuntimeError> {
        let catalog = crate::checker_messages::CheckerMessageCatalog::from_json(source)?;
        self.checker_message_catalog = Arc::new(catalog);
        Ok(())
    }

    pub fn set_checker_presentation_model(
        &mut self,
        model: Arc<crate::checker_messages::CheckerPresentationModel>,
    ) {
        self.checker_presentation_model = model;
    }

    pub fn set_checker_message_renderer(
        &mut self,
        renderer: Arc<dyn crate::checker_messages::CheckerMessageRenderer>,
    ) {
        self.checker_message_renderer = renderer;
    }

    pub fn language(&self) -> Language {
        self.language
    }

    pub fn set_language_code(&mut self, code: &str) -> Result<(), RuntimeError> {
        let language = match Language::from_code(code) {
            Some(language) => language,
            _ => {
                return Err(RuntimeError::UnsupportedLocale(code.to_owned()));
            }
        };
        self.language = language;
        Ok(())
    }

    pub fn set_locale_code(&mut self, code: &str) -> Result<(), RuntimeError> {
        self.set_language_code(code)
    }

    fn id_space_entity<'a>(&'a self, entity: &'a str) -> Cow<'a, str> {
        if let Some(descriptor) = self.entity(entity) {
            return Cow::Borrowed(&descriptor.inheritance_root().name);
        }
        // Generated constructors pass the model spelling. Preserve that
        // spelling at the allocator boundary, including when routing a
        // generated subtype to its family's model name.
        let type_name: String = entity
            .split('_')
            .flat_map(|word| {
                let mut chars = word.chars();
                chars
                    .next()
                    .map(|first| first.to_ascii_uppercase())
                    .into_iter()
                    .chain(chars)
            })
            .collect();
        if let Some(descriptor) = self.entity(&type_name)
            && descriptor.joined_parent.is_some()
            && crate::canonical_id_space_entity(&descriptor.name) == entity
        {
            return Cow::Owned(crate::canonical_id_space_entity(
                &descriptor.inheritance_root().name,
            ));
        }
        Cow::Borrowed(entity)
    }

    pub fn generate_id(&self, entity: &str) -> Result<Option<u64>, RuntimeError> {
        self.internal_id_generator
            .as_ref()
            .map(|generator| generator.generate_id(&self.id_space_entity(entity)))
            .transpose()
    }

    pub fn next_id(&self, entity: &str) -> Result<u64, RuntimeError> {
        let id = match self.generate_id(entity)? {
            Some(id) => id,
            None => local_id_generator().generate_id(entity)?,
        };
        if id == 0 {
            return Err(RuntimeError::IdGeneration(format!(
                "ID generator returned reserved zero ID for {entity}"
            )));
        }
        Ok(id)
    }

    pub fn entity(&self, name: &str) -> Option<&EntityDescriptor> {
        self.metadata
            .as_ref()
            .and_then(|metadata| metadata.entity(name))
    }

    pub fn all_entities(&self) -> Vec<&EntityDescriptor> {
        self.metadata
            .as_ref()
            .map(|metadata| metadata.all_entities())
            .unwrap_or_default()
    }

    pub fn require_entity_symbols(
        &self,
        symbols: &'static teaql_core::EntitySymbols,
    ) -> Result<&EntityDescriptor, RuntimeError> {
        self.metadata
            .as_ref()
            .and_then(|metadata| metadata.entity_by_symbols(symbols))
            .ok_or_else(|| {
                RuntimeError::Graph(format!(
                    "generated symbol model is not registered for {}",
                    symbols.name().unwrap_or("<invalid entity ID>")
                ))
            })
    }

    pub(crate) fn require_entity_key(
        &self,
        key: &crate::EntityKey,
    ) -> Result<&EntityDescriptor, RuntimeError> {
        match key.symbols() {
            Some(symbols) => self.require_entity_symbols(symbols),
            None => self.require_entity(&key.entity),
        }
    }

    pub fn require_entity(&self, name: &str) -> Result<&EntityDescriptor, RuntimeError> {
        self.entity(name)
            .ok_or_else(|| RuntimeError::MissingEntity(name.to_owned()))
    }

    pub fn insert_resource<T>(&mut self, resource: T)
    where
        T: Send + Sync + 'static,
    {
        self.typed_resources
            .insert(TypeId::of::<T>(), Arc::new(resource));
    }

    pub fn with_http_request_service(mut self, service: Arc<dyn HttpRequestService>) -> Self {
        self.set_http_request_service(service);
        self
    }

    /// Replaces the service for later calls. The exclusive Context borrow keeps
    /// replacement from racing with an in-flight call on this same Context;
    /// independent Contexts still require coordinated profile rollout.
    pub fn set_http_request_service(&mut self, service: Arc<dyn HttpRequestService>) {
        self.insert_resource(HttpRequestServiceResource(service));
    }

    pub fn http_requests(&self) -> Result<&Arc<dyn HttpRequestService>, HttpFailure> {
        self.get_resource::<HttpRequestServiceResource>()
            .map(|resource| &resource.0)
            .ok_or(HttpFailure::ProfileNotConfigured)
    }

    pub fn with_secret_provider(mut self, provider: Arc<dyn SecretProvider>) -> Self {
        self.set_secret_provider(provider);
        self
    }

    pub fn set_secret_provider(&mut self, provider: Arc<dyn SecretProvider>) {
        self.insert_resource(SecretProviderResource(provider));
    }

    pub async fn resolve_secret(
        &self,
        reference: &SecretRef,
        comment: &str,
    ) -> Result<SecretValue, SecretFailure> {
        if comment.trim().is_empty() {
            return Err(SecretFailure::InvalidInput);
        }
        let provider = self
            .get_resource::<SecretProviderResource>()
            .ok_or(SecretFailure::ProviderNotConfigured)?;
        provider.0.resolve(self, reference).await
    }

    pub fn with_entity_reference_codec(mut self, codec: Arc<dyn EntityReferenceCodec>) -> Self {
        self.set_entity_reference_codec(codec);
        self
    }

    pub fn set_entity_reference_codec(&mut self, codec: Arc<dyn EntityReferenceCodec>) {
        self.insert_resource(EntityReferenceCodecResource(codec));
    }

    pub fn encode_entity_reference(
        &self,
        entity_type: &str,
        id: u64,
        version: i64,
        purpose: &str,
        lifetime: std::time::Duration,
    ) -> Result<String, EntityReferenceTokenError> {
        if let Some(codec) = self.get_resource::<EntityReferenceCodecResource>() {
            return codec.0.encode(entity_type, id, version, purpose, lifetime);
        }
        Err(EntityReferenceTokenError::codec_required())
    }

    pub fn decode_entity_reference(
        &self,
        token: &str,
        expected_entity_type: &str,
        purpose: &str,
    ) -> Result<EntityReferenceClaims, EntityReferenceTokenError> {
        if let Some(codec) = self.get_resource::<EntityReferenceCodecResource>() {
            return codec.0.decode(token, expected_entity_type, purpose);
        }
        Err(EntityReferenceTokenError::codec_required())
    }

    pub fn with_round_trip_reference_runtime(
        mut self,
        runtime: Arc<ContextBoundReferenceRuntime>,
    ) -> Self {
        self.set_round_trip_reference_runtime(runtime);
        self
    }

    pub fn set_round_trip_reference_runtime(&mut self, runtime: Arc<ContextBoundReferenceRuntime>) {
        self.insert_resource(ContextBoundReferenceRuntimeResource(runtime));
    }

    pub fn with_trusted_reference_principal(
        mut self,
        principal: TrustedReferencePrincipal,
    ) -> Self {
        self.set_trusted_reference_principal(principal);
        self
    }

    pub fn set_trusted_reference_principal(&mut self, principal: TrustedReferencePrincipal) {
        self.insert_resource(TrustedReferencePrincipalResource(principal));
    }

    pub fn with_context_bound_document_service(
        mut self,
        service: Arc<dyn ContextBoundDocumentService>,
    ) -> Self {
        self.set_context_bound_document_service(service);
        self
    }

    pub fn set_context_bound_document_service(
        &mut self,
        service: Arc<dyn ContextBoundDocumentService>,
    ) {
        self.insert_resource(ContextBoundDocumentServiceResource(service));
    }

    pub async fn open_document(
        &self,
        request: DocumentOpenRequest,
    ) -> Result<ContextualDocument, DocumentRoundTripError> {
        self.context_bound_document_service()?
            .open_document(self, self.trusted_reference_principal()?, request)
            .await
    }

    pub async fn accept_document(
        &self,
        request: DocumentAcceptRequest,
    ) -> Result<AcceptedContextualDocument, DocumentRoundTripError> {
        self.context_bound_document_service()?
            .accept_document(self, self.trusted_reference_principal()?, request)
            .await
    }

    pub fn issue_document_snapshot(
        &self,
        snapshot: DocumentSnapshot,
        lifetime: std::time::Duration,
    ) -> Result<String, DocumentRoundTripError> {
        self.round_trip_reference_runtime()?
            .issue_document_snapshot(self.trusted_reference_principal()?, snapshot, lifetime)
    }

    pub fn consume_document_snapshot(
        &self,
        token: &str,
        expected_aggregate_type: &str,
        expected_purpose: &str,
    ) -> Result<VerifiedDocumentSnapshot, DocumentRoundTripError> {
        self.round_trip_reference_runtime()?
            .consume_document_snapshot(
                self.trusted_reference_principal()?,
                token,
                expected_aggregate_type,
                expected_purpose,
            )
    }

    pub fn reference_mode(&self) -> Result<ReferenceMode, RoundTripReferenceError> {
        Ok(self.round_trip_reference_runtime()?.mode())
    }

    pub fn reference_startup_notice(
        &self,
    ) -> Result<Option<ReferenceStartupNotice>, RoundTripReferenceError> {
        Ok(self.round_trip_reference_runtime()?.startup_notice())
    }

    pub fn reference_for(
        &self,
        identity: ReferenceIdentity,
        document_scope: &ReferenceDocumentScope,
        lifetime: std::time::Duration,
    ) -> Result<ExternalEntityReference, RoundTripReferenceError> {
        self.round_trip_reference_runtime()?.issue(
            self.trusted_reference_principal()?,
            document_scope,
            identity,
            lifetime,
        )
    }

    pub fn resolve_reference(
        &self,
        reference: &ExternalEntityReference,
        expected_entity_type: &str,
        document_scope: &ReferenceDocumentScope,
    ) -> Result<ResolvedEntityReference, RoundTripReferenceError> {
        self.round_trip_reference_runtime()?.consume(
            self.trusted_reference_principal()?,
            document_scope,
            reference,
            expected_entity_type,
        )
    }

    pub fn serialize_reference(
        &self,
        reference: &ExternalEntityReference,
    ) -> Result<serde_json::Value, RoundTripReferenceError> {
        // Requiring the installed runtime prevents a caller from serializing
        // a raw reference under a governed process assembly.
        let mode = self.reference_mode()?;
        match (mode, reference) {
            (ReferenceMode::Governed, ExternalEntityReference::Governed(_))
            | (ReferenceMode::Raw, ExternalEntityReference::Raw { .. }) => {
                Ok(ReferenceWireCodec::serialize(reference))
            }
            _ => Err(RoundTripReferenceError::invalid()),
        }
    }

    pub fn deserialize_reference(
        &self,
        value: &serde_json::Value,
    ) -> Result<ExternalEntityReference, RoundTripReferenceError> {
        ReferenceWireCodec::deserialize(value, self.reference_mode()?)
    }

    fn round_trip_reference_runtime(
        &self,
    ) -> Result<&ContextBoundReferenceRuntime, RoundTripReferenceError> {
        self.get_resource::<ContextBoundReferenceRuntimeResource>()
            .map(|resource| resource.0.as_ref())
            .ok_or_else(RoundTripReferenceError::configuration)
    }

    fn trusted_reference_principal(
        &self,
    ) -> Result<&TrustedReferencePrincipal, RoundTripReferenceError> {
        self.get_resource::<TrustedReferencePrincipalResource>()
            .map(|resource| &resource.0)
            .ok_or_else(RoundTripReferenceError::authorization_required)
    }

    fn context_bound_document_service(
        &self,
    ) -> Result<&dyn ContextBoundDocumentService, DocumentRoundTripError> {
        self.get_resource::<ContextBoundDocumentServiceResource>()
            .map(|resource| resource.0.as_ref())
            .ok_or_else(DocumentRoundTripError::configuration)
    }

    pub fn with_business_id_service(mut self, service: BusinessIdService) -> Self {
        self.insert_resource(service);
        self
    }

    pub fn set_business_id_service(&mut self, service: BusinessIdService) {
        self.insert_resource(service);
    }

    pub fn set_business_id_key_provider<K>(&mut self, key_provider: K) -> Result<(), ContextError>
    where
        K: crate::BusinessIdKeyProvider + 'static,
    {
        let service = self.business_ids()?.clone().with_key_provider(key_provider);
        self.insert_resource(service);
        Ok(())
    }

    /// Installs one provider-backed allocator as both the generated Fix service
    /// and an explicit `ensure_schema` infrastructure contributor.
    pub fn set_business_id_infrastructure<A>(&mut self, allocator: A)
    where
        A: BusinessIdAllocator + BusinessIdSchemaContributor + 'static,
    {
        let allocator = Arc::new(allocator);
        let allocation_service: Arc<dyn BusinessIdAllocator> = allocator.clone();
        let schema_contributor: Arc<dyn BusinessIdSchemaContributor> = allocator;
        self.insert_resource(BusinessIdService::from_shared(allocation_service));
        self.insert_resource(BusinessIdSchemaService::from_shared(schema_contributor));
    }

    pub fn business_ids(&self) -> Result<&BusinessIdService, ContextError> {
        self.require_resource::<BusinessIdService>()
    }

    pub fn get_resource<T>(&self) -> Option<&T>
    where
        T: Send + Sync + 'static,
    {
        self.typed_resources
            .get(&TypeId::of::<T>())
            .and_then(|value| value.downcast_ref::<T>())
    }

    pub fn require_resource<T>(&self) -> Result<&T, ContextError>
    where
        T: Send + Sync + 'static,
    {
        self.get_resource::<T>()
            .ok_or(ContextError::MissingTypedResource(
                std::any::type_name::<T>(),
            ))
    }

    pub fn insert_named_resource<T>(&mut self, name: impl Into<String>, resource: T)
    where
        T: Send + Sync + 'static,
    {
        self.named_resources.insert(name.into(), Arc::new(resource));
    }

    pub fn get_named_resource<T>(&self, name: &str) -> Option<&T>
    where
        T: Send + Sync + 'static,
    {
        self.named_resources
            .get(name)
            .and_then(|value| value.downcast_ref::<T>())
    }

    pub fn require_named_resource<T>(&self, name: &str) -> Result<&T, ContextError>
    where
        T: Send + Sync + 'static,
    {
        self.get_named_resource::<T>(name)
            .ok_or_else(|| ContextError::MissingResource(name.to_owned()))
    }

    pub fn put_local(&mut self, key: impl Into<String>, value: impl Into<Value>) {
        self.locals.insert(key.into(), value.into());
    }

    pub fn local(&self, key: &str) -> Option<&Value> {
        self.locals.get(key)
    }

    pub fn remove_local(&mut self, key: &str) -> Option<Value> {
        self.locals.remove(key)
    }

    pub fn has_entity_data_service(&self, entity: &str) -> bool {
        let in_registry = self
            .entity_registry
            .as_ref()
            .map(|registry| registry.contains(entity))
            .unwrap_or(false);
        in_registry || self.entity(entity).is_some()
    }

    pub fn entity_data_service_behavior(
        &self,
        entity: &str,
    ) -> Option<std::sync::Arc<dyn EntityDataServiceBehavior>> {
        self.entity_data_service_behavior_registry
            .as_ref()
            .and_then(|registry| registry.behavior(entity))
    }

    pub fn has_checker(&self, entity: &str) -> bool {
        self.checker_registry
            .as_ref()
            .and_then(|registry| registry.checker(entity))
            .is_some()
    }

    /// One deterministic clock value for every Fix executed by the current
    /// graph save. The task-local scope keeps concurrent saves on one context
    /// isolated; standalone checker calls receive their own current value.
    pub fn fix_time(&self) -> teaql_core::time::Timestamp {
        crate::entity_save::current_graph_fix_time(self)
            .unwrap_or_else(|| teaql_core::time::Timestamp(self.business_time().timestamp_millis()))
    }

    pub fn record_fix_evidence(&self, evidence: FixEvidence) {
        crate::entity_save::record_graph_fix_evidence(self, evidence);
    }

    pub(crate) fn replace_last_fix_evidence(&self, evidence: Vec<FixEvidence>) {
        *self.last_fix_evidence.lock().unwrap() = evidence;
    }

    pub fn last_fix_evidence(&self) -> Vec<FixEvidence> {
        self.last_fix_evidence.lock().unwrap().clone()
    }

    pub fn check_and_fix_values(
        &self,
        entity: &str,
        values: &mut crate::EntityValues,
    ) -> Result<(), RuntimeError> {
        self.check_and_fix_values_at(entity, values, &ObjectLocation::root())
    }

    pub fn check_and_fix_values_at(
        &self,
        entity: &str,
        values: &mut crate::EntityValues,
        location: &ObjectLocation,
    ) -> Result<(), RuntimeError> {
        self.check_and_fix_values_scoped(entity, values, location, None)
    }

    fn check_and_fix_values_scoped(
        &self,
        entity: &str,
        values: &mut crate::EntityValues,
        location: &ObjectLocation,
        changed: Option<bool>,
    ) -> Result<(), RuntimeError> {
        if let Some(descriptor) = self.entity(entity) {
            crate::ledger_keys::map_checker_values(descriptor, values, true)?;
        }
        let checker = self
            .checker_registry
            .as_ref()
            .and_then(|registry| registry.checker(entity));
        let fields: std::collections::BTreeSet<_> = checker
            .as_ref()
            .map(|checker| {
                checker
                    .managed_context_fields()
                    .iter()
                    .chain(checker.custom_context_fields())
                    .copied()
                    .collect()
            })
            .unwrap_or_default();
        let before: BTreeMap<_, _> = fields
            .iter()
            .filter_map(|field| {
                values
                    .get(field)
                    .cloned()
                    .map(|value| ((*field).to_owned(), value))
            })
            .collect();
        let result = crate::checker_messages::with_check_origin(self, entity, location, || {
            self.check_and_fix_values_inner(entity, values, location, changed)
        });
        if result.is_err() {
            for field in fields {
                if let Some(value) = before.get(field) {
                    values.insert(field.to_owned(), value.clone());
                    continue;
                }
                values.remove(field);
            }
        }
        result
    }

    fn check_and_fix_values_inner(
        &self,
        entity: &str,
        values: &mut crate::EntityValues,
        location: &ObjectLocation,
        changed: Option<bool>,
    ) -> Result<(), RuntimeError> {
        if let Some(descriptor) = self.entity(entity) {
            crate::ledger_keys::map_checker_values(descriptor, values, true)?;
        }
        let status = CheckObjectStatus::from_values(values);
        let checker = self
            .checker_registry
            .as_ref()
            .and_then(|registry| registry.checker(entity));
        let mut results = CheckResults::new();
        if let Some(checker) = checker {
            crate::entity_save::with_fix_time(self, || match changed {
                Some(changed) => {
                    checker.check_and_fix_for_mutation(
                        self,
                        values,
                        location,
                        &mut results,
                        changed,
                    );
                }
                _ => {
                    checker.check_and_fix(self, values, location, &mut results);
                }
            });
            // Bind rule ownership before localization. Nested/custom checkers
            // may already provide a more specific type; never replace it with
            // the current graph root or infer identity from a rendered path.
            for result in &mut results {
                if result
                    .entity_type
                    .as_deref()
                    .is_none_or(|name| name.trim().is_empty())
                {
                    result.entity_type = Some(checker.entity().to_owned());
                }
            }
        }
        if let Some(descriptor) = self.entity(entity) {
            crate::ledger_keys::map_checker_values(descriptor, values, true)?;
        }

        // Custom checkers get the first chance to supply or fix a value.
        self.collect_required_property_results(entity, values, status, location, &mut results);
        self.collect_boolean_property_results(entity, values, location, &mut results);
        self.collect_numeric_property_results(entity, values, location, &mut results);
        if results.is_empty() {
            return Ok(());
        }
        self.translate_check_results_with_values(&mut results, Some((entity, values)));
        Err(RuntimeError::Check(results))
    }

    /// Native graph/provider bridge. Public Checker callbacks remain canonical;
    /// only this explicit boundary returns values to native storage vocabulary.
    pub(crate) fn check_and_fix_storage_values_at(
        &self,
        entity: &str,
        values: &mut crate::EntityValues,
        location: &ObjectLocation,
    ) -> Result<(), RuntimeError> {
        let result = self.check_and_fix_values_at(entity, values, location);
        if let Some(descriptor) = self.entity(entity) {
            crate::ledger_keys::map_checker_values(descriptor, values, false)?;
        }
        result
    }

    pub(crate) fn check_and_fix_storage_mutation_at(
        &self,
        entity: &str,
        values: &mut crate::EntityValues,
        location: &ObjectLocation,
        intent: crate::checker::CheckMutationState<'_>,
    ) -> Result<(), RuntimeError> {
        let descriptor = self.require_entity(entity)?;
        let checker = self
            .checker_registry
            .as_ref()
            .and_then(|registry| registry.checker(entity));
        let fields = checker
            .as_ref()
            .map(|checker| checker.managed_context_fields())
            .unwrap_or(&[]);
        let custom = checker
            .as_ref()
            .map(|checker| checker.custom_context_fields())
            .unwrap_or(&[]);
        let changed = intent.has_effective_change(values, descriptor, fields, custom);
        let automatic = crate::ledger_keys::storage_fields_from_ledger(
            descriptor,
            &fields
                .iter()
                .chain(custom)
                .map(|field| (*field).to_owned())
                .collect(),
        )?;
        let before: Vec<_> = automatic
            .into_iter()
            .map(|field| {
                let value = values.get(&field).cloned();
                (field, value)
            })
            .collect();
        let create = crate::CheckObjectStatus::from_values(values).is_create();
        let result = self.check_and_fix_values_scoped(entity, values, location, Some(changed));
        crate::ledger_keys::map_checker_values(descriptor, values, false)?;
        // Inspect final persisted business values, not only the caller's dirty
        // names: Fix can both repair an edit and introduce another valid edit.
        // No original snapshot means no proof for cancelling unknown input.
        if result.is_ok() && !create && intent.original.is_some() {
            let final_intent = crate::checker::CheckMutationState {
                original: intent.original,
                dirty: None,
                dynamic_changed: intent.dynamic_changed,
            };
            if !final_intent.has_effective_change(values, descriptor, fields, custom) {
                for (field, old) in before {
                    if let Some(old) = old {
                        values.insert(field, old);
                        continue;
                    }
                    values.remove(&field);
                }
            }
        }
        result
    }

    /// Recheck intrinsic carriers in an already prepared sparse policy plan.
    /// Never repeat customer Fix or apply full-object requiredness to changes.
    pub(crate) fn validate_final_plan_scalars(
        &self,
        entity: &str,
        values: &BTreeMap<String, Value>,
    ) -> Result<(), RuntimeError> {
        // A typed SQL null is still null. Normalize only this uncommon case,
        // borrowing the ordinary plan map without copying its strings/values.
        let normalized;
        let values = match values
            .values()
            .any(|value| matches!(value, Value::TypedNull(_)))
        {
            true => {
                normalized = values
                    .iter()
                    .map(|(field, value)| {
                        (
                            field.clone(),
                            match value {
                                Value::TypedNull(_) => Value::Null,
                                _ => value.clone(),
                            },
                        )
                    })
                    .collect::<BTreeMap<_, _>>();
                &normalized
            }
            false => values,
        };
        let mut results = CheckResults::new();
        let location = ObjectLocation::root();
        self.collect_boolean_property_results(entity, values, &location, &mut results);
        self.collect_numeric_property_results(entity, values, &location, &mut results);
        if results.is_empty() {
            return Ok(());
        }
        // Intrinsic messages describe the expected type, never the input value.
        self.translate_check_results(&mut results);
        Err(RuntimeError::Check(results))
    }

    /// Validate required/portable scalar values a ledger CREATE actually inserts.
    /// This is intentionally metadata-only: the complete typed graph already
    /// ran Checker/Fix once, and running it again on sparse changes would
    /// misclassify unchanged loaded fields and repeat Fix side effects.
    pub(crate) fn validate_required_create_payload(
        &self,
        entity: &str,
        values: &crate::EntityValues,
        location: &ObjectLocation,
    ) -> Result<(), RuntimeError> {
        let mut results = CheckResults::new();
        self.collect_required_property_results(
            entity,
            values,
            CheckObjectStatus::Create,
            location,
            &mut results,
        );
        self.collect_boolean_property_results(entity, values, location, &mut results);
        self.collect_numeric_property_results(entity, values, location, &mut results);
        if results.is_empty() {
            return Ok(());
        }
        self.translate_check_results_with_values(&mut results, Some((entity, values)));
        Err(RuntimeError::Check(results))
    }

    fn collect_required_property_results(
        &self,
        entity: &str,
        values: &crate::EntityValues,
        status: CheckObjectStatus,
        location: &ObjectLocation,
        results: &mut CheckResults,
    ) {
        // Keep runtime validation aligned with the schema generated from the
        // same metadata. Every NOT NULL property must be present on a create,
        // and an update must not explicitly clear one.
        if let Some(descriptor) = self
            .metadata
            .as_ref()
            .and_then(|metadata| metadata.entity(entity))
        {
            for property in descriptor
                .properties
                .iter()
                // The optimistic-lock version is runtime-managed. Insert
                // preparation assigns its initial value after check/fix, so a
                // create caller must never be required to provide it.
                .filter(|property| !property.nullable && !property.is_version)
            {
                let canonical =
                    crate::ledger_keys::canonical_field_from_storage(descriptor, &property.name)
                        .unwrap_or_else(|_| property.name.clone());
                let value = values
                    .get(&canonical)
                    .or_else(|| values.get(&property.name));
                let missing = value.is_none();
                let null = matches!(value, Some(Value::Null));
                let property_location = location.clone().member(&canonical);
                let already_reported = results.iter().any(|result| {
                    result.rule == crate::CheckRule::Required
                        && result.location == property_location
                });
                if ((status.is_create() && missing) || null) && !already_reported {
                    results.push(CheckResult::required(property_location).with_entity_type(entity));
                }
            }
        }
    }

    pub fn translate_check_results(&self, results: &mut CheckResults) {
        self.translate_check_results_with_values(results, None);
    }

    /// For callers that already own a structured graph validation origin.
    /// This argument is not the violation's declaring entity type.
    pub fn translate_check_results_from(&self, origin: &str, results: &mut CheckResults) {
        crate::checker_messages::with_origin(self, origin, || {
            self.translate_check_results(results)
        });
    }

    fn translate_check_results_with_values(
        &self,
        results: &mut CheckResults,
        source_values: Option<(&str, &crate::EntityValues)>,
    ) {
        let warnings = std::cell::RefCell::new(BTreeSet::new());
        crate::checker_privacy::translate(self, results, source_values, &warnings);
    }

    pub fn send_event(&self, mut event: RawAuditEvent) -> Result<(), RuntimeError> {
        event.mutation_governance = crate::current_mutation_governance();
        if self.is_generated_schema_bootstrap()
            && matches!(
                event.kind,
                crate::RawAuditEventKind::Created | crate::RawAuditEventKind::Updated
            )
        {
            let reason = event
                .trace_chain
                .last()
                .map(|node| node.comment.clone())
                .unwrap_or_else(|| "generated runtime bootstrap".to_owned());
            let resulting_version = event
                .new_values
                .as_ref()
                .and_then(|values| values.get("version"))
                .or_else(|| event.values.get("version"))
                .and_then(teaql_core::Value::try_i64);
            let occurred_at_millis = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            event.bootstrap_audit = Some(crate::BootstrapAuditIdentity {
                actor: "teaql-generated-bootstrap".to_owned(),
                category: "runtime-bootstrap".to_owned(),
                reason,
                resulting_version,
                occurred_at_millis,
            });
        }
        match crate::commit_audit::try_enqueue(self, event) {
            None => Ok(()),
            Some(event) => self.deliver_audit_event(event),
        }
    }

    pub(crate) fn deliver_audit_event(&self, event: RawAuditEvent) -> Result<(), RuntimeError> {
        let scope = self.start_runtime_operation(
            crate::RuntimeOperation::new("audit", format!("{}.event", event.entity))
                .attribute("teaql.entity.type", event.entity.clone()),
        );
        let result = self.send_event_inner(event);
        match &result {
            Ok(()) => scope.success(std::collections::BTreeMap::new()),
            Err(_) => scope.failure("audit_error"),
        }
        result
    }

    fn send_event_inner(&self, event: RawAuditEvent) -> Result<(), RuntimeError> {
        if let Some(sink) = self.event_sink.as_ref() {
            sink.on_event(self, &event)?;
        }
        let (mask_fields, max_len) = self
            .metadata
            .as_ref()
            .and_then(|metadata| metadata.entity(&event.entity))
            .map(|desc| (desc.audit_mask_fields.clone(), desc.audit_value_max_len))
            .unwrap_or_else(|| (vec![], None));

        if let Some(sink) = self.custom_event_sink.as_ref() {
            let safe_event = event.build_safe_event(&mask_fields, max_len);
            sink.on_safe_event(self, &safe_event)?;
        }

        // The plaintext acknowledgement applies to explicitly selected debug
        // sinks. Ordinary runtime files always use the model's safe projection.
        self.runtime_logger
            .audit(&event.build_runtime_log_event(&mask_fields, max_len));
        crate::log_formatter::LogManager::write_sensitive_audit_log(&event);

        Ok(())
    }

    pub async fn get_in_store(&self, key: &str) -> Option<Value> {
        let store = self.get_resource::<Box<dyn DataStore>>()?;
        store.get(key).await
    }

    pub async fn put_in_store(
        &self,
        key: &str,
        value: impl Into<Value>,
        timeout_seconds: Option<u64>,
    ) {
        if let Some(store) = self.get_resource::<Box<dyn DataStore>>() {
            store.put(key, value.into(), timeout_seconds).await;
        }
    }

    pub async fn clear_in_store(&self, key: &str) {
        if let Some(store) = self.get_resource::<Box<dyn DataStore>>() {
            store.remove(key).await;
        }
    }
}

#[cfg(test)]
mod sql_log_option_tests {
    use super::*;

    #[test]
    fn diagnostic_sql_log_is_enabled_by_default_with_independent_switches() {
        let mut context = UserContext::default();
        assert_eq!(context.sql_log_options(), SqlLogOptions::all());
        assert!(context.sql_logs().is_empty());

        context.disable_select_sql_log();
        assert_eq!(context.sql_log_options(), SqlLogOptions::mutation_only());

        context.enable_select_sql_log();
        context.disable_mutation_sql_log();
        assert_eq!(context.sql_log_options(), SqlLogOptions::select_only());

        context.disable_sql_log();
        assert_eq!(context.sql_log_options(), SqlLogOptions::disabled());
    }

    #[test]
    fn disabled_sql_log_rejects_executor_metadata_before_recording() {
        let mut context = UserContext::default();
        context.disable_sql_log();
        let now = SystemTime::now();
        context.record_metadata_log(&teaql_data_service::ExecutionMetadata {
            statements: Vec::new(),
            sql_log: Default::default(),
            backend: "sql".to_owned(),
            operation: teaql_data_service::DataServiceOperation::Query,
            started_at: now,
            ended_at: now,
            affected_rows: None,
            result_count: Some(1),
            trace_chain: Vec::new(),
            comment: Some("disabled log test".to_owned()),
            backend_request_id: None,
            parameterized_query: Some("SELECT id FROM sample WHERE id = $1".to_owned()),
            params: vec![Value::I64(1)],
            debug_query: Some("SELECT id FROM sample WHERE id = 1".to_owned()),
        });
        assert!(context.sql_logs().is_empty());
    }

    #[test]
    fn default_sql_telemetry_retains_expanded_masked_sql_not_raw_values() {
        let mut context = UserContext::default();
        let buffer = UnifiedLogBuffer::default();
        context.insert_resource(buffer.clone());
        let now = SystemTime::now();
        context.record_metadata_log(&teaql_data_service::ExecutionMetadata {
            statements: Vec::new(),
            sql_log: Default::default(),
            backend: "sqlite".to_owned(),
            operation: teaql_data_service::DataServiceOperation::Query,
            started_at: now,
            ended_at: now,
            affected_rows: None,
            result_count: Some(1),
            trace_chain: Vec::new(),
            comment: Some("what: load an account".to_owned()),
            backend_request_id: None,
            parameterized_query: Some("SELECT id FROM account WHERE secret = ?".to_owned()),
            params: vec![Value::from("private-value-0123")],
            debug_query: Some(
                "SELECT id FROM account WHERE secret = 'private-value-0123'".to_owned(),
            ),
        });
        let entry = context.sql_logs().pop().expect("safe SQL log");
        assert_eq!(entry.sql, "SELECT id FROM account WHERE secret = ?");
        assert_eq!(entry.result_count, Some(1));
        assert_eq!(entry.parameter_count(), 1);
        assert_eq!(entry.params, vec![Value::from("[REDACTED]")]);
        assert!(
            entry
                .debug_sql
                .contains("secret = '[REDACTED]' /* masked */")
        );
        assert_eq!(entry.pretty_sql, entry.debug_sql);
        let buffered = buffer.entries.lock().unwrap();
        let buffered_sql = match &buffered[0].payload {
            LogPayload::Sql(buffered_sql) => buffered_sql,
            _ => {
                panic!("expected SQL log");
            }
        };
        assert_eq!(buffered_sql, &entry);
        let ordinary_text = crate::log_formatter::LogFormatter::format_sql_log(
            &crate::log_formatter::HumanReaderFormatter,
            &entry.trace_path,
            &entry,
        );
        assert!(!ordinary_text.contains("private-value-0123"));
        assert!(!ordinary_text.contains("Debug SQL:"));
        assert!(!ordinary_text.contains("secret = ?"));
        assert!(ordinary_text.contains("/* masked */"));
        assert!(ordinary_text.contains("NOT REPLAYABLE"));
    }

    #[test]
    fn metadata_log_retains_structured_intent_sql_forms_and_multilevel_trace() {
        let context = UserContext::default();
        let now = SystemTime::now();
        let query_trace = vec![
            teaql_core::TraceNode::typed(
                teaql_core::TraceKind::Comment,
                "School",
                None,
                "what: load school graph",
            ),
            teaql_core::TraceNode::typed(
                teaql_core::TraceKind::Purpose,
                "School",
                None,
                "why: render school details",
            ),
            teaql_core::TraceNode::typed(
                teaql_core::TraceKind::Relation,
                "platform",
                None,
                "School.platform",
            ),
            teaql_core::TraceNode::typed(
                teaql_core::TraceKind::Relation,
                "organization",
                None,
                "Platform.organization",
            ),
            teaql_core::TraceNode::typed(
                teaql_core::TraceKind::Relation,
                "region",
                None,
                "Organization.region",
            ),
        ];
        context.record_metadata_log(&teaql_data_service::ExecutionMetadata {
            statements: Vec::new(),
            sql_log: Default::default(),
            backend: "sqlite".to_owned(),
            operation: teaql_data_service::DataServiceOperation::Query,
            started_at: now,
            ended_at: now,
            affected_rows: None,
            result_count: Some(2),
            trace_chain: query_trace.clone(),
            comment: None,
            backend_request_id: None,
            parameterized_query: Some("SELECT name FROM school_data WHERE id = ?".to_owned()),
            params: vec![Value::I64(7)],
            debug_query: Some("SELECT name FROM school_data WHERE id = 7".to_owned()),
        });

        let query = context.sql_logs().pop().expect("query log");
        assert_eq!(query.comment.as_deref(), Some("what: load school graph"));
        assert_eq!(query.purpose.as_deref(), Some("why: render school details"));
        assert_eq!(query.audit_reason, None);
        assert_eq!(
            query
                .trace_path
                .iter()
                .map(|node| node.kind)
                .collect::<Vec<_>>(),
            vec![
                teaql_core::TraceKind::Operation,
                teaql_core::TraceKind::Request,
                teaql_core::TraceKind::Relation,
                teaql_core::TraceKind::Relation,
                teaql_core::TraceKind::Relation,
                teaql_core::TraceKind::Provider,
                teaql_core::TraceKind::Sql,
            ]
        );
        assert_eq!(query.trace_path[0].entity_type, "School");
        assert_eq!(query.trace_path[5].entity_type, "sqlite");
        assert_eq!(query.trace_path[6].entity_type, "select");
        assert_eq!(query.sql, "SELECT name FROM school_data WHERE id = ?");
        assert_eq!(query.parameter_count(), 1);
        assert_eq!(query.params, vec![Value::from("[REDACTED]")]);
        assert!(query.debug_sql.contains("id = '[REDACTED]' /* masked */"));
        assert_eq!(query.result_count, Some(2));

        let mutation_trace = vec![teaql_core::TraceNode::typed(
            teaql_core::TraceKind::AuditReason,
            "School",
            Some(7),
            "correct school name",
        )];
        context.record_metadata_log(&teaql_data_service::ExecutionMetadata {
            statements: Vec::new(),
            sql_log: Default::default(),
            backend: "sqlite".to_owned(),
            operation: teaql_data_service::DataServiceOperation::Update,
            started_at: now,
            ended_at: now,
            affected_rows: Some(1),
            result_count: None,
            trace_chain: mutation_trace.clone(),
            comment: None,
            backend_request_id: None,
            parameterized_query: Some("UPDATE school_data SET name = ? WHERE id = ?".to_owned()),
            params: vec![Value::from("Academy"), Value::I64(7)],
            debug_query: Some("UPDATE school_data SET name = 'Academy' WHERE id = 7".to_owned()),
        });
        let mutation = context.sql_logs().pop().expect("mutation log");
        assert_eq!(mutation.parameter_count(), 2);
        assert_eq!(
            mutation.params,
            vec![Value::from("[REDACTED]"), Value::from("[REDACTED]")]
        );
        assert_eq!(mutation.comment, None);
        assert_eq!(mutation.purpose, None);
        assert_eq!(
            mutation.audit_reason.as_deref(),
            Some("correct school name")
        );
        assert_eq!(
            mutation
                .trace_path
                .iter()
                .map(|node| node.kind)
                .collect::<Vec<_>>(),
            vec![
                teaql_core::TraceKind::Operation,
                teaql_core::TraceKind::Entity,
                teaql_core::TraceKind::Provider,
                teaql_core::TraceKind::Sql,
            ]
        );
        assert_eq!(mutation.affected_rows, Some(1));
        assert!(
            mutation
                .debug_sql
                .contains("name = '[REDACTED]' /* masked */ WHERE id = '[REDACTED]' /* masked */")
        );
        assert!(!mutation.debug_sql.contains("Academy"));
    }
}

#[cfg(test)]
mod entity_runtime_state_tests {
    use super::*;
    use crate::EntityKey;

    #[test]
    fn reused_user_context_returns_independent_mutation_ledgers() {
        let context = UserContext::default();
        let first = context.entity_runtime_state();
        let key = EntityKey::new("School", 1_u64);
        first.set(key.clone(), "name", "First");

        let second = context.entity_runtime_state();

        assert_eq!(first.changed_field_names(&key).len(), 1);
        assert!(second.changed_field_names(&key).is_empty());
    }
}
