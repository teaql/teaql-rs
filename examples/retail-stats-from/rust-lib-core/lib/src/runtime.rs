
use crate::*;
use teaql_core::TeaqlEntity;

use teaql_provider_sqlite::SqliteProviderExt as _;

pub type DataServiceDialect = teaql_provider_sqlite::SqliteDialect;
pub type DataServiceMutationExecutor = teaql_provider_sqlite::SqliteMutationExecutor;
pub type DataServiceMutationError = teaql_provider_sqlite::MutationExecutorError;
pub type DataServiceIdGenerator = teaql_provider_sqlite::SqliteIdSpaceGenerator;
pub type DataServicePool = std::sync::Arc<std::sync::Mutex<rusqlite::Connection>>;
pub type DataServiceExecutor = ServiceRuntimeExecutor;
pub type ServiceRuntime = teaql_runtime::UserContext;

pub const DATABASE_URL_ENV: &str = "RETAIL_INSIGHT_SERVICE_CORE_DATABASE_URL";
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServiceRuntimeConfig {
    pub database_url: String,
}

impl ServiceRuntimeConfig {
    pub fn from_env() -> Result<Self, ServiceRuntimeError> {
        Ok(Self {
            database_url: env_value(DATABASE_URL_ENV)?,
        })
    }
}

#[derive(Debug)]
pub enum ServiceRuntimeError {
    MissingEnv {
        name: &'static str,
        source: std::env::VarError,
    },
    ConnectionError(String),
    Configuration(String),
    Rusqlite(rusqlite::Error),
    Runtime(teaql_runtime::RuntimeError),
}

impl std::fmt::Display for ServiceRuntimeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ServiceRuntimeError::MissingEnv { name, source } => {
                write!(f, "missing environment variable {name}: {source}")
            }
            ServiceRuntimeError::ConnectionError(err) => write!(f, "connection error: {err}"),
            ServiceRuntimeError::Configuration(err) => write!(f, "configuration error: {err}"),
            ServiceRuntimeError::Rusqlite(err) => write!(f, "rusqlite error: {err}"),
            ServiceRuntimeError::Runtime(err) => write!(f, "runtime error: {err}"),
        }
    }
}

impl std::error::Error for ServiceRuntimeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ServiceRuntimeError::MissingEnv { source, .. } => Some(source),
            ServiceRuntimeError::ConnectionError(_) => None,
            ServiceRuntimeError::Configuration(_) => None,
            ServiceRuntimeError::Rusqlite(err) => Some(err),
            ServiceRuntimeError::Runtime(err) => Some(err),
        }
    }
}

impl From<rusqlite::Error> for ServiceRuntimeError {
    fn from(err: rusqlite::Error) -> Self {
        ServiceRuntimeError::Rusqlite(err)
    }
}
impl From<teaql_runtime::RuntimeError> for ServiceRuntimeError {
    fn from(err: teaql_runtime::RuntimeError) -> Self {
        ServiceRuntimeError::Runtime(err)
    }
}

#[derive(Clone)]
pub struct LocalSchemaProvider;

impl teaql_data_service::SchemaProvider for LocalSchemaProvider {
    fn get_entity(&self, name: &str) -> Option<std::sync::Arc<teaql_core::EntityDescriptor>> {
        match name {
            "RetailGroup" => Some(std::sync::Arc::new(crate::RetailGroup::entity_descriptor())),
            "SalesRegion" => Some(std::sync::Arc::new(crate::SalesRegion::entity_descriptor())),
            "RetailStore" => Some(std::sync::Arc::new(crate::RetailStore::entity_descriptor())),
            "MemberAccount" => Some(std::sync::Arc::new(crate::MemberAccount::entity_descriptor())),
            "ProductCategory" => Some(std::sync::Arc::new(crate::ProductCategory::entity_descriptor())),
            "StockItem" => Some(std::sync::Arc::new(crate::StockItem::entity_descriptor())),
            "SalesChannel" => Some(std::sync::Arc::new(crate::SalesChannel::entity_descriptor())),
            "OrderStatus" => Some(std::sync::Arc::new(crate::OrderStatus::entity_descriptor())),
            "SalesOrder" => Some(std::sync::Arc::new(crate::SalesOrder::entity_descriptor())),
            "SalesLine" => Some(std::sync::Arc::new(crate::SalesLine::entity_descriptor())),
            "RefundStatus" => Some(std::sync::Arc::new(crate::RefundStatus::entity_descriptor())),
            "ReturnCredit" => Some(std::sync::Arc::new(crate::ReturnCredit::entity_descriptor())),
            _ => None,
        }
    }
}

#[derive(Clone)]
pub struct ServiceRuntimeExecutor {
    inner: teaql_sql::SqlDataServiceExecutor<
        DataServiceDialect,
        DataServiceMutationExecutor,
        LocalSchemaProvider
    >,
    query_metadata_observer: Option<std::sync::Arc<dyn Fn(&teaql_data_service::ExecutionMetadata) + Send + Sync>>,
}

impl ServiceRuntimeExecutor {
    pub fn new(inner: DataServiceMutationExecutor) -> Self {
        Self {
            inner: teaql_sql::SqlDataServiceExecutor::new(
                DataServiceDialect::default(),
                inner,
                LocalSchemaProvider
            ),
            query_metadata_observer: None,
        }
    }

    /// Trusted provider/test SPI, disabled by default. Metadata can contain raw
    /// binds: never send it to operator logs or an untrusted transport. Normal
    /// SQL/audit sinks retain their runtime-owned safe projections.
    #[doc(hidden)]
    pub fn with_query_metadata_observer(mut self, observer: std::sync::Arc<dyn Fn(&teaql_data_service::ExecutionMetadata) + Send + Sync>) -> Self {
        self.query_metadata_observer = Some(observer);
        self
    }

    fn notify_query_metadata(&self, metadata: &teaql_data_service::ExecutionMetadata) {
        if let Some(observer) = &self.query_metadata_observer {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| observer(metadata)));
        }
    }

    fn query_metadata_observer<'a>(
        &self, upstream: Option<teaql_data_service::ExecutionObserver<'a>>,
    ) -> Option<teaql_data_service::ExecutionObserver<'a>> {
        match &self.query_metadata_observer {
            Some(callback) => {
                let callback = callback.clone();
                Some(std::sync::Arc::new(move |metadata| {
                    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| callback(&metadata)));
                    if let Some(upstream) = &upstream { upstream(metadata); }
                }))
            }
            None => upstream,
        }
    }

}

impl teaql_data_service::DataServiceExecutor for ServiceRuntimeExecutor {
    type Error = teaql_sql::SqlExecutorError<DataServiceMutationError>;
    fn capabilities(&self) -> teaql_data_service::DataServiceCapabilities {
        teaql_data_service::DataServiceExecutor::capabilities(&self.inner)
    }
}

impl teaql_data_service::QueryExecutor for ServiceRuntimeExecutor {
    fn query_log_intent(&self, query: &teaql_core::SelectQuery) -> teaql_data_service::SqlIntentRedactions {
        teaql_data_service::QueryExecutor::query_log_intent(&self.inner, query)
    }

    fn dynamic_field_store(&self) -> Option<&dyn teaql_data_service::dynamic_fields::DynamicFieldStore> {
        teaql_data_service::QueryExecutor::dynamic_field_store(&self.inner)
    }

    async fn query(&self, request: teaql_data_service::QueryRequest) -> Result<teaql_data_service::QueryResult, Self::Error> {
        teaql_data_service::QueryExecutor::query_observed(self, request, None).await
    }

    fn query_observed<'a>(
        &'a self,
        request: teaql_data_service::QueryRequest,
        observer: Option<teaql_data_service::ExecutionObserver<'a>>,
    ) -> impl std::future::Future<Output = Result<teaql_data_service::QueryResult, Self::Error>> + Send + 'a {
        async move {
        let observer = self.query_metadata_observer(observer);
        let result = teaql_data_service::QueryExecutor::query_observed(&self.inner, request, observer).await?;
        self.notify_query_metadata(&result.metadata);
        Ok(result)
        }
    }
}

impl teaql_data_service::StreamQueryExecutor for ServiceRuntimeExecutor {
    fn query_stream_with_dynamic_fields<'a>(
        &'a self,
        request: teaql_data_service::QueryRequest,
        chunk_size: usize,
        plan: teaql_data_service::dynamic_fields::DynamicFieldStreamPlan,
        observer: Option<teaql_data_service::ExecutionObserver<'a>>,
    ) -> Result<teaql_data_service::QueryStream<'a, Self::Error>, teaql_core::dynamic_fields::DynamicFieldError> {
        let observer = self.query_metadata_observer(observer);
        teaql_data_service::StreamQueryExecutor::query_stream_with_dynamic_fields(
            &self.inner, request, chunk_size, plan, observer,
        )
    }

    fn query_stream_observed<'a>(
        &'a self,
        request: teaql_data_service::QueryRequest,
        chunk_size: usize,
        observer: teaql_data_service::ExecutionObserver<'a>,
    ) -> teaql_data_service::QueryStream<'a, Self::Error> {
        let observer = self.query_metadata_observer(Some(observer)).expect("caller supplied stream observer");
        teaql_data_service::StreamQueryExecutor::query_stream_observed(&self.inner, request, chunk_size, observer)
    }

    fn query_stream(&self, request: teaql_data_service::QueryRequest, chunk_size: usize) -> teaql_data_service::QueryStream<'_, Self::Error> {
        if let Some(observer) = self.query_metadata_observer(None) {
            teaql_data_service::StreamQueryExecutor::query_stream_observed(&self.inner, request, chunk_size, observer)
        } else {
            teaql_data_service::StreamQueryExecutor::query_stream(&self.inner, request, chunk_size)
        }
    }
}

impl teaql_data_service::MutationExecutor for ServiceRuntimeExecutor {
    async fn mutate(&self, request: teaql_data_service::MutationRequest) -> Result<teaql_data_service::MutationResult, Self::Error> {
        teaql_data_service::MutationExecutor::mutate(&self.inner, request).await
    }
}

impl teaql_data_service::TransactionExecutor for ServiceRuntimeExecutor {
    type Tx<'a> = teaql_sql::SqlDataServiceTransaction<'a, DataServiceDialect, <DataServiceMutationExecutor as teaql_sql::SqlTransactionTransport>::Tx<'a>, LocalSchemaProvider> where Self: 'a;

    async fn begin(&self) -> Result<Self::Tx<'_ >, Self::Error> {
        teaql_data_service::TransactionExecutor::begin(&self.inner).await
    }
}

impl teaql_runtime::ContextTransactionExecutor for ServiceRuntimeExecutor {
    type OwnedTransaction = teaql_sql::SqlDataServiceTransaction<'static, DataServiceDialect,
        <DataServiceMutationExecutor as teaql_sql::SqlTransactionTransport>::Tx<'static>,
        LocalSchemaProvider>;

    async fn begin_context_transaction(&self) -> Result<Self::OwnedTransaction, Self::Error> {
        static DIALECT: std::sync::OnceLock<DataServiceDialect> = std::sync::OnceLock::new();
        static SCHEMA: LocalSchemaProvider = LocalSchemaProvider;
        let lease = teaql_data_service::TransactionExecutor::begin(&self.inner).await?;
        Ok(lease.with_compile_metadata(DIALECT.get_or_init(DataServiceDialect::default), &SCHEMA))
    }
}
pub async fn service_runtime_from_env() -> Result<ServiceRuntime, ServiceRuntimeError> {
    service_runtime(ServiceRuntimeConfig::from_env()?).await
}

pub async fn service_runtime(config: ServiceRuntimeConfig) -> Result<ServiceRuntime, ServiceRuntimeError> {
    let pool = connect_data_service_pool(&config).await?;
    service_runtime_from_pool(pool).await
}

pub async fn service_runtime_from_pool(pool: DataServicePool) -> Result<ServiceRuntime, ServiceRuntimeError> {
    let mutation_executor = DataServiceMutationExecutor::new(pool);
    let id_generator = DataServiceIdGenerator::from_executor(mutation_executor.clone());let mut context = module_with_behaviors_and_checkers().into_context();
    context.set_internal_id_generator(id_generator);
    context.use_sqlite_provider(mutation_executor.clone());
    let executor = ServiceRuntimeExecutor::new(mutation_executor);
    context.register_executor(executor);
    context.register_context_transactions::<DataServiceExecutor>();
    // SQL logging is owned by teaql-runtime. The legacy teaql-tool-core
    // environment whitelist rejects runtime logging variables and must not
    // gate generated application startup. Schema remains explicit.

    Ok(context)
}



fn env_value(name: &'static str) -> Result<String, ServiceRuntimeError> {
    std::env::var(name).map_err(|source| ServiceRuntimeError::MissingEnv { name, source })
}

async fn connect_data_service_pool(config: &ServiceRuntimeConfig) -> Result<DataServicePool, ServiceRuntimeError> {
    let url = &config.database_url;
    let sanitized_url = if url.starts_with("sqlite:") { url.strip_prefix("sqlite:").unwrap().trim_start_matches("//") } else { url };
    let pure_file_path = sanitized_url.split('?').next().unwrap_or(sanitized_url);
    let path = std::path::Path::new(pure_file_path);
    if let Some(parent) = path.parent() { if !parent.as_os_str().is_empty() { std::fs::create_dir_all(parent).map_err(|e| ServiceRuntimeError::ConnectionError(e.to_string()))?; } }
    Ok(std::sync::Arc::new(std::sync::Mutex::new(rusqlite::Connection::open(pure_file_path).map_err(|e| ServiceRuntimeError::ConnectionError(e.to_string()))?)))
}

pub fn repository_registry() -> teaql_runtime::InMemoryEntityRegistry {
    teaql_runtime::InMemoryEntityRegistry::new()
        .with_entity("RetailGroup")
        .with_entity("SalesRegion")
        .with_entity("RetailStore")
        .with_entity("MemberAccount")
        .with_entity("ProductCategory")
        .with_entity("StockItem")
        .with_entity("SalesChannel")
        .with_entity("OrderStatus")
        .with_entity("SalesOrder")
        .with_entity("SalesLine")
        .with_entity("RefundStatus")
        .with_entity("ReturnCredit")
}

pub fn behavior_registry() -> teaql_runtime::InMemoryEntityDataServiceBehaviorRegistry {
    teaql_runtime::InMemoryEntityDataServiceBehaviorRegistry::new()
        .with_behavior("RetailGroup", RetailGroupBehavior::default())
        .with_behavior("SalesRegion", SalesRegionBehavior::default())
        .with_behavior("RetailStore", RetailStoreBehavior::default())
        .with_behavior("MemberAccount", MemberAccountBehavior::default())
        .with_behavior("ProductCategory", ProductCategoryBehavior::default())
        .with_behavior("StockItem", StockItemBehavior::default())
        .with_behavior("SalesChannel", SalesChannelBehavior::default())
        .with_behavior("OrderStatus", OrderStatusBehavior::default())
        .with_behavior("SalesOrder", SalesOrderBehavior::default())
        .with_behavior("SalesLine", SalesLineBehavior::default())
        .with_behavior("RefundStatus", RefundStatusBehavior::default())
        .with_behavior("ReturnCredit", ReturnCreditBehavior::default())
}

pub fn checker_registry() -> teaql_runtime::InMemoryCheckerRegistry {
    teaql_runtime::InMemoryCheckerRegistry::new()
        .with_checker(teaql_runtime::TypedEntityChecker::<RetailGroup, _>::new(RetailGroupChecker::default()))
        .with_checker(teaql_runtime::TypedEntityChecker::<SalesRegion, _>::new(SalesRegionChecker::default()))
        .with_checker(teaql_runtime::TypedEntityChecker::<RetailStore, _>::new(RetailStoreChecker::default()))
        .with_checker(teaql_runtime::TypedEntityChecker::<MemberAccount, _>::new(MemberAccountChecker::default()))
        .with_checker(teaql_runtime::TypedEntityChecker::<ProductCategory, _>::new(ProductCategoryChecker::default()))
        .with_checker(teaql_runtime::TypedEntityChecker::<StockItem, _>::new(StockItemChecker::default()))
        .with_checker(teaql_runtime::TypedEntityChecker::<SalesChannel, _>::new(SalesChannelChecker::default()))
        .with_checker(teaql_runtime::TypedEntityChecker::<OrderStatus, _>::new(OrderStatusChecker::default()))
        .with_checker(teaql_runtime::TypedEntityChecker::<SalesOrder, _>::new(SalesOrderChecker::default()))
        .with_checker(teaql_runtime::TypedEntityChecker::<SalesLine, _>::new(SalesLineChecker::default()))
        .with_checker(teaql_runtime::TypedEntityChecker::<RefundStatus, _>::new(RefundStatusChecker::default()))
        .with_checker(teaql_runtime::TypedEntityChecker::<ReturnCredit, _>::new(ReturnCreditChecker::default()))
}

fn is_generated_bootstrap_retryable_conflict(error: &teaql_runtime::RuntimeError) -> bool {
    if matches!(error, teaql_runtime::RuntimeError::OptimisticLockConflict { .. }) { return true }
    let teaql_runtime::RuntimeError::Graph(message) = error else { return false };
    (message.contains("UNIQUE constraint failed:") && message.contains("_data.id"))
        || (message.contains("duplicate key value violates unique constraint") && message.contains("_data_pkey"))
        || (message.contains("Duplicate entry") && message.contains("PRIMARY"))
}

fn ensure_generated_bootstrap<'a>(context: &'a teaql_runtime::UserContext) -> teaql_runtime::GeneratedSchemaBootstrapFuture<'a> {
    Box::pin(async move {
        for attempt in 0..5 {
            match ensure_generated_bootstrap_once(context).await {
                Ok(()) => return Ok(()),
                Err(error) if attempt < 4 && is_generated_bootstrap_retryable_conflict(&error) => tokio::task::yield_now().await,
                Err(error) => return Err(error),
            }
        }
        unreachable!("bootstrap attempts always return or fail")
    })
}

async fn ensure_generated_bootstrap_once(context: &teaql_runtime::UserContext) -> Result<(), teaql_runtime::RuntimeError> {
        use teaql_core::Entity as _;
        let root_rows = crate::Q::retail_groups().select_self_fields().with_id_is(1_u64).comment("what: locate generated Domain Root").purpose("why: idempotent runtime bootstrap").execute_for_list(context).await.map_err(|e| teaql_runtime::RuntimeError::Graph(e.to_string()))?;
        let domain_root = if let Some(entity) = root_rows.data.into_iter().next() { entity } else {
            let mut entity = RetailGroup::runtime_new(context.entity_runtime_state());
            entity.update_id(1_u64);
            context.initialize_generated_bootstrap_entity(&mut entity, RetailGroup::ENTITY_NAME, 1_u64)?;
            entity.update_name("Summit Retail");
            teaql_runtime::AuditedSaveExt::save(entity.audit_as("create generated Domain Root RetailGroup"), context).await?
        };
        context.set_generated_bootstrap_active_root(RetailGroup::ENTITY_NAME, domain_root.id())?;
        let rows_constant_sales_channel_1001 = crate::Q::sales_channels().select_self_fields().with_id_is(1001_u64).comment("what: locate generated constant").purpose("why: idempotent runtime bootstrap").execute_for_list(context).await.map_err(|e| teaql_runtime::RuntimeError::Graph(e.to_string()))?;
        if let Some(mut constant_sales_channel_1001) = rows_constant_sales_channel_1001.data.into_iter().next() {
            let mut changed = false;
            if constant_sales_channel_1001.retail_group_id() != 1_u64 { constant_sales_channel_1001.update_retail_group_id(1_u64); changed = true; }
            if constant_sales_channel_1001.name() != "Online" { constant_sales_channel_1001.update_name("Online"); changed = true; }
            if constant_sales_channel_1001.code() != "ONLINE" { constant_sales_channel_1001.update_code("ONLINE"); changed = true; }
            if constant_sales_channel_1001.color() != "#156A78" { constant_sales_channel_1001.update_color("#156A78"); changed = true; }
            if constant_sales_channel_1001.display_order() != rust_decimal::Decimal::from_str_exact("1").unwrap() { constant_sales_channel_1001.update_display_order(rust_decimal::Decimal::from_str_exact("1").unwrap()); changed = true; }
            if constant_sales_channel_1001.progress() != rust_decimal::Decimal::from_str_exact("0").unwrap() { constant_sales_channel_1001.update_progress(rust_decimal::Decimal::from_str_exact("0").unwrap()); changed = true; }
            if changed { let _ = teaql_runtime::AuditedSaveExt::save(constant_sales_channel_1001.audit_as("reconcile model constant SalesChannel(1001)"), context).await?; }
        } else {
            let mut constant_sales_channel_1001 = SalesChannel::runtime_new(context.entity_runtime_state());
            constant_sales_channel_1001.update_id(1001_u64);
            context.initialize_generated_bootstrap_entity(&mut constant_sales_channel_1001, SalesChannel::ENTITY_NAME, 1001_u64)?;
            constant_sales_channel_1001.update_retail_group_id(1_u64);
            constant_sales_channel_1001.update_name("Online");
            constant_sales_channel_1001.update_code("ONLINE");
            constant_sales_channel_1001.update_color("#156A78");
            constant_sales_channel_1001.update_display_order(rust_decimal::Decimal::from_str_exact("1").unwrap());
            constant_sales_channel_1001.update_progress(rust_decimal::Decimal::from_str_exact("0").unwrap());
            let _ = teaql_runtime::AuditedSaveExt::save(constant_sales_channel_1001.audit_as("create model constant SalesChannel(1001)"), context).await?;
        }
        let rows_constant_sales_channel_1002 = crate::Q::sales_channels().select_self_fields().with_id_is(1002_u64).comment("what: locate generated constant").purpose("why: idempotent runtime bootstrap").execute_for_list(context).await.map_err(|e| teaql_runtime::RuntimeError::Graph(e.to_string()))?;
        if let Some(mut constant_sales_channel_1002) = rows_constant_sales_channel_1002.data.into_iter().next() {
            let mut changed = false;
            if constant_sales_channel_1002.retail_group_id() != 1_u64 { constant_sales_channel_1002.update_retail_group_id(1_u64); changed = true; }
            if constant_sales_channel_1002.name() != "Counter" { constant_sales_channel_1002.update_name("Counter"); changed = true; }
            if constant_sales_channel_1002.code() != "COUNTER" { constant_sales_channel_1002.update_code("COUNTER"); changed = true; }
            if constant_sales_channel_1002.color() != "#B75F28" { constant_sales_channel_1002.update_color("#B75F28"); changed = true; }
            if constant_sales_channel_1002.display_order() != rust_decimal::Decimal::from_str_exact("2").unwrap() { constant_sales_channel_1002.update_display_order(rust_decimal::Decimal::from_str_exact("2").unwrap()); changed = true; }
            if constant_sales_channel_1002.progress() != rust_decimal::Decimal::from_str_exact("0").unwrap() { constant_sales_channel_1002.update_progress(rust_decimal::Decimal::from_str_exact("0").unwrap()); changed = true; }
            if changed { let _ = teaql_runtime::AuditedSaveExt::save(constant_sales_channel_1002.audit_as("reconcile model constant SalesChannel(1002)"), context).await?; }
        } else {
            let mut constant_sales_channel_1002 = SalesChannel::runtime_new(context.entity_runtime_state());
            constant_sales_channel_1002.update_id(1002_u64);
            context.initialize_generated_bootstrap_entity(&mut constant_sales_channel_1002, SalesChannel::ENTITY_NAME, 1002_u64)?;
            constant_sales_channel_1002.update_retail_group_id(1_u64);
            constant_sales_channel_1002.update_name("Counter");
            constant_sales_channel_1002.update_code("COUNTER");
            constant_sales_channel_1002.update_color("#B75F28");
            constant_sales_channel_1002.update_display_order(rust_decimal::Decimal::from_str_exact("2").unwrap());
            constant_sales_channel_1002.update_progress(rust_decimal::Decimal::from_str_exact("0").unwrap());
            let _ = teaql_runtime::AuditedSaveExt::save(constant_sales_channel_1002.audit_as("create model constant SalesChannel(1002)"), context).await?;
        }
        let rows_constant_order_status_1001 = crate::Q::order_statuses().select_self_fields().with_id_is(1001_u64).comment("what: locate generated constant").purpose("why: idempotent runtime bootstrap").execute_for_list(context).await.map_err(|e| teaql_runtime::RuntimeError::Graph(e.to_string()))?;
        if let Some(mut constant_order_status_1001) = rows_constant_order_status_1001.data.into_iter().next() {
            let mut changed = false;
            if constant_order_status_1001.retail_group_id() != 1_u64 { constant_order_status_1001.update_retail_group_id(1_u64); changed = true; }
            if constant_order_status_1001.name() != "Draft" { constant_order_status_1001.update_name("Draft"); changed = true; }
            if constant_order_status_1001.code() != "DRAFT" { constant_order_status_1001.update_code("DRAFT"); changed = true; }
            if constant_order_status_1001.color() != "#687386" { constant_order_status_1001.update_color("#687386"); changed = true; }
            if constant_order_status_1001.display_order() != rust_decimal::Decimal::from_str_exact("1").unwrap() { constant_order_status_1001.update_display_order(rust_decimal::Decimal::from_str_exact("1").unwrap()); changed = true; }
            if constant_order_status_1001.progress() != rust_decimal::Decimal::from_str_exact("0").unwrap() { constant_order_status_1001.update_progress(rust_decimal::Decimal::from_str_exact("0").unwrap()); changed = true; }
            if changed { let _ = teaql_runtime::AuditedSaveExt::save(constant_order_status_1001.audit_as("reconcile model constant OrderStatus(1001)"), context).await?; }
        } else {
            let mut constant_order_status_1001 = OrderStatus::runtime_new(context.entity_runtime_state());
            constant_order_status_1001.update_id(1001_u64);
            context.initialize_generated_bootstrap_entity(&mut constant_order_status_1001, OrderStatus::ENTITY_NAME, 1001_u64)?;
            constant_order_status_1001.update_retail_group_id(1_u64);
            constant_order_status_1001.update_name("Draft");
            constant_order_status_1001.update_code("DRAFT");
            constant_order_status_1001.update_color("#687386");
            constant_order_status_1001.update_display_order(rust_decimal::Decimal::from_str_exact("1").unwrap());
            constant_order_status_1001.update_progress(rust_decimal::Decimal::from_str_exact("0").unwrap());
            let _ = teaql_runtime::AuditedSaveExt::save(constant_order_status_1001.audit_as("create model constant OrderStatus(1001)"), context).await?;
        }
        let rows_constant_order_status_1002 = crate::Q::order_statuses().select_self_fields().with_id_is(1002_u64).comment("what: locate generated constant").purpose("why: idempotent runtime bootstrap").execute_for_list(context).await.map_err(|e| teaql_runtime::RuntimeError::Graph(e.to_string()))?;
        if let Some(mut constant_order_status_1002) = rows_constant_order_status_1002.data.into_iter().next() {
            let mut changed = false;
            if constant_order_status_1002.retail_group_id() != 1_u64 { constant_order_status_1002.update_retail_group_id(1_u64); changed = true; }
            if constant_order_status_1002.name() != "Confirmed" { constant_order_status_1002.update_name("Confirmed"); changed = true; }
            if constant_order_status_1002.code() != "CONFIRMED" { constant_order_status_1002.update_code("CONFIRMED"); changed = true; }
            if constant_order_status_1002.color() != "#415DC5" { constant_order_status_1002.update_color("#415DC5"); changed = true; }
            if constant_order_status_1002.display_order() != rust_decimal::Decimal::from_str_exact("2").unwrap() { constant_order_status_1002.update_display_order(rust_decimal::Decimal::from_str_exact("2").unwrap()); changed = true; }
            if constant_order_status_1002.progress() != rust_decimal::Decimal::from_str_exact("50").unwrap() { constant_order_status_1002.update_progress(rust_decimal::Decimal::from_str_exact("50").unwrap()); changed = true; }
            if changed { let _ = teaql_runtime::AuditedSaveExt::save(constant_order_status_1002.audit_as("reconcile model constant OrderStatus(1002)"), context).await?; }
        } else {
            let mut constant_order_status_1002 = OrderStatus::runtime_new(context.entity_runtime_state());
            constant_order_status_1002.update_id(1002_u64);
            context.initialize_generated_bootstrap_entity(&mut constant_order_status_1002, OrderStatus::ENTITY_NAME, 1002_u64)?;
            constant_order_status_1002.update_retail_group_id(1_u64);
            constant_order_status_1002.update_name("Confirmed");
            constant_order_status_1002.update_code("CONFIRMED");
            constant_order_status_1002.update_color("#415DC5");
            constant_order_status_1002.update_display_order(rust_decimal::Decimal::from_str_exact("2").unwrap());
            constant_order_status_1002.update_progress(rust_decimal::Decimal::from_str_exact("50").unwrap());
            let _ = teaql_runtime::AuditedSaveExt::save(constant_order_status_1002.audit_as("create model constant OrderStatus(1002)"), context).await?;
        }
        let rows_constant_order_status_1003 = crate::Q::order_statuses().select_self_fields().with_id_is(1003_u64).comment("what: locate generated constant").purpose("why: idempotent runtime bootstrap").execute_for_list(context).await.map_err(|e| teaql_runtime::RuntimeError::Graph(e.to_string()))?;
        if let Some(mut constant_order_status_1003) = rows_constant_order_status_1003.data.into_iter().next() {
            let mut changed = false;
            if constant_order_status_1003.retail_group_id() != 1_u64 { constant_order_status_1003.update_retail_group_id(1_u64); changed = true; }
            if constant_order_status_1003.name() != "Paid" { constant_order_status_1003.update_name("Paid"); changed = true; }
            if constant_order_status_1003.code() != "PAID" { constant_order_status_1003.update_code("PAID"); changed = true; }
            if constant_order_status_1003.color() != "#11744E" { constant_order_status_1003.update_color("#11744E"); changed = true; }
            if constant_order_status_1003.display_order() != rust_decimal::Decimal::from_str_exact("3").unwrap() { constant_order_status_1003.update_display_order(rust_decimal::Decimal::from_str_exact("3").unwrap()); changed = true; }
            if constant_order_status_1003.progress() != rust_decimal::Decimal::from_str_exact("100").unwrap() { constant_order_status_1003.update_progress(rust_decimal::Decimal::from_str_exact("100").unwrap()); changed = true; }
            if changed { let _ = teaql_runtime::AuditedSaveExt::save(constant_order_status_1003.audit_as("reconcile model constant OrderStatus(1003)"), context).await?; }
        } else {
            let mut constant_order_status_1003 = OrderStatus::runtime_new(context.entity_runtime_state());
            constant_order_status_1003.update_id(1003_u64);
            context.initialize_generated_bootstrap_entity(&mut constant_order_status_1003, OrderStatus::ENTITY_NAME, 1003_u64)?;
            constant_order_status_1003.update_retail_group_id(1_u64);
            constant_order_status_1003.update_name("Paid");
            constant_order_status_1003.update_code("PAID");
            constant_order_status_1003.update_color("#11744E");
            constant_order_status_1003.update_display_order(rust_decimal::Decimal::from_str_exact("3").unwrap());
            constant_order_status_1003.update_progress(rust_decimal::Decimal::from_str_exact("100").unwrap());
            let _ = teaql_runtime::AuditedSaveExt::save(constant_order_status_1003.audit_as("create model constant OrderStatus(1003)"), context).await?;
        }
        let rows_constant_order_status_1004 = crate::Q::order_statuses().select_self_fields().with_id_is(1004_u64).comment("what: locate generated constant").purpose("why: idempotent runtime bootstrap").execute_for_list(context).await.map_err(|e| teaql_runtime::RuntimeError::Graph(e.to_string()))?;
        if let Some(mut constant_order_status_1004) = rows_constant_order_status_1004.data.into_iter().next() {
            let mut changed = false;
            if constant_order_status_1004.retail_group_id() != 1_u64 { constant_order_status_1004.update_retail_group_id(1_u64); changed = true; }
            if constant_order_status_1004.name() != "Cancelled" { constant_order_status_1004.update_name("Cancelled"); changed = true; }
            if constant_order_status_1004.code() != "CANCELLED" { constant_order_status_1004.update_code("CANCELLED"); changed = true; }
            if constant_order_status_1004.color() != "#A04B36" { constant_order_status_1004.update_color("#A04B36"); changed = true; }
            if constant_order_status_1004.display_order() != rust_decimal::Decimal::from_str_exact("4").unwrap() { constant_order_status_1004.update_display_order(rust_decimal::Decimal::from_str_exact("4").unwrap()); changed = true; }
            if constant_order_status_1004.progress() != rust_decimal::Decimal::from_str_exact("0").unwrap() { constant_order_status_1004.update_progress(rust_decimal::Decimal::from_str_exact("0").unwrap()); changed = true; }
            if changed { let _ = teaql_runtime::AuditedSaveExt::save(constant_order_status_1004.audit_as("reconcile model constant OrderStatus(1004)"), context).await?; }
        } else {
            let mut constant_order_status_1004 = OrderStatus::runtime_new(context.entity_runtime_state());
            constant_order_status_1004.update_id(1004_u64);
            context.initialize_generated_bootstrap_entity(&mut constant_order_status_1004, OrderStatus::ENTITY_NAME, 1004_u64)?;
            constant_order_status_1004.update_retail_group_id(1_u64);
            constant_order_status_1004.update_name("Cancelled");
            constant_order_status_1004.update_code("CANCELLED");
            constant_order_status_1004.update_color("#A04B36");
            constant_order_status_1004.update_display_order(rust_decimal::Decimal::from_str_exact("4").unwrap());
            constant_order_status_1004.update_progress(rust_decimal::Decimal::from_str_exact("0").unwrap());
            let _ = teaql_runtime::AuditedSaveExt::save(constant_order_status_1004.audit_as("create model constant OrderStatus(1004)"), context).await?;
        }
        let rows_constant_refund_status_1001 = crate::Q::refund_statuses().select_self_fields().with_id_is(1001_u64).comment("what: locate generated constant").purpose("why: idempotent runtime bootstrap").execute_for_list(context).await.map_err(|e| teaql_runtime::RuntimeError::Graph(e.to_string()))?;
        if let Some(mut constant_refund_status_1001) = rows_constant_refund_status_1001.data.into_iter().next() {
            let mut changed = false;
            if constant_refund_status_1001.retail_group_id() != 1_u64 { constant_refund_status_1001.update_retail_group_id(1_u64); changed = true; }
            if constant_refund_status_1001.name() != "Requested" { constant_refund_status_1001.update_name("Requested"); changed = true; }
            if constant_refund_status_1001.code() != "REQUESTED" { constant_refund_status_1001.update_code("REQUESTED"); changed = true; }
            if constant_refund_status_1001.color() != "#687386" { constant_refund_status_1001.update_color("#687386"); changed = true; }
            if constant_refund_status_1001.display_order() != rust_decimal::Decimal::from_str_exact("1").unwrap() { constant_refund_status_1001.update_display_order(rust_decimal::Decimal::from_str_exact("1").unwrap()); changed = true; }
            if constant_refund_status_1001.progress() != rust_decimal::Decimal::from_str_exact("0").unwrap() { constant_refund_status_1001.update_progress(rust_decimal::Decimal::from_str_exact("0").unwrap()); changed = true; }
            if changed { let _ = teaql_runtime::AuditedSaveExt::save(constant_refund_status_1001.audit_as("reconcile model constant RefundStatus(1001)"), context).await?; }
        } else {
            let mut constant_refund_status_1001 = RefundStatus::runtime_new(context.entity_runtime_state());
            constant_refund_status_1001.update_id(1001_u64);
            context.initialize_generated_bootstrap_entity(&mut constant_refund_status_1001, RefundStatus::ENTITY_NAME, 1001_u64)?;
            constant_refund_status_1001.update_retail_group_id(1_u64);
            constant_refund_status_1001.update_name("Requested");
            constant_refund_status_1001.update_code("REQUESTED");
            constant_refund_status_1001.update_color("#687386");
            constant_refund_status_1001.update_display_order(rust_decimal::Decimal::from_str_exact("1").unwrap());
            constant_refund_status_1001.update_progress(rust_decimal::Decimal::from_str_exact("0").unwrap());
            let _ = teaql_runtime::AuditedSaveExt::save(constant_refund_status_1001.audit_as("create model constant RefundStatus(1001)"), context).await?;
        }
        let rows_constant_refund_status_1002 = crate::Q::refund_statuses().select_self_fields().with_id_is(1002_u64).comment("what: locate generated constant").purpose("why: idempotent runtime bootstrap").execute_for_list(context).await.map_err(|e| teaql_runtime::RuntimeError::Graph(e.to_string()))?;
        if let Some(mut constant_refund_status_1002) = rows_constant_refund_status_1002.data.into_iter().next() {
            let mut changed = false;
            if constant_refund_status_1002.retail_group_id() != 1_u64 { constant_refund_status_1002.update_retail_group_id(1_u64); changed = true; }
            if constant_refund_status_1002.name() != "Settled" { constant_refund_status_1002.update_name("Settled"); changed = true; }
            if constant_refund_status_1002.code() != "SETTLED" { constant_refund_status_1002.update_code("SETTLED"); changed = true; }
            if constant_refund_status_1002.color() != "#11744E" { constant_refund_status_1002.update_color("#11744E"); changed = true; }
            if constant_refund_status_1002.display_order() != rust_decimal::Decimal::from_str_exact("2").unwrap() { constant_refund_status_1002.update_display_order(rust_decimal::Decimal::from_str_exact("2").unwrap()); changed = true; }
            if constant_refund_status_1002.progress() != rust_decimal::Decimal::from_str_exact("100").unwrap() { constant_refund_status_1002.update_progress(rust_decimal::Decimal::from_str_exact("100").unwrap()); changed = true; }
            if changed { let _ = teaql_runtime::AuditedSaveExt::save(constant_refund_status_1002.audit_as("reconcile model constant RefundStatus(1002)"), context).await?; }
        } else {
            let mut constant_refund_status_1002 = RefundStatus::runtime_new(context.entity_runtime_state());
            constant_refund_status_1002.update_id(1002_u64);
            context.initialize_generated_bootstrap_entity(&mut constant_refund_status_1002, RefundStatus::ENTITY_NAME, 1002_u64)?;
            constant_refund_status_1002.update_retail_group_id(1_u64);
            constant_refund_status_1002.update_name("Settled");
            constant_refund_status_1002.update_code("SETTLED");
            constant_refund_status_1002.update_color("#11744E");
            constant_refund_status_1002.update_display_order(rust_decimal::Decimal::from_str_exact("2").unwrap());
            constant_refund_status_1002.update_progress(rust_decimal::Decimal::from_str_exact("100").unwrap());
            let _ = teaql_runtime::AuditedSaveExt::save(constant_refund_status_1002.audit_as("create model constant RefundStatus(1002)"), context).await?;
        }
        let rows_constant_refund_status_1003 = crate::Q::refund_statuses().select_self_fields().with_id_is(1003_u64).comment("what: locate generated constant").purpose("why: idempotent runtime bootstrap").execute_for_list(context).await.map_err(|e| teaql_runtime::RuntimeError::Graph(e.to_string()))?;
        if let Some(mut constant_refund_status_1003) = rows_constant_refund_status_1003.data.into_iter().next() {
            let mut changed = false;
            if constant_refund_status_1003.retail_group_id() != 1_u64 { constant_refund_status_1003.update_retail_group_id(1_u64); changed = true; }
            if constant_refund_status_1003.name() != "Rejected" { constant_refund_status_1003.update_name("Rejected"); changed = true; }
            if constant_refund_status_1003.code() != "REJECTED" { constant_refund_status_1003.update_code("REJECTED"); changed = true; }
            if constant_refund_status_1003.color() != "#A04B36" { constant_refund_status_1003.update_color("#A04B36"); changed = true; }
            if constant_refund_status_1003.display_order() != rust_decimal::Decimal::from_str_exact("3").unwrap() { constant_refund_status_1003.update_display_order(rust_decimal::Decimal::from_str_exact("3").unwrap()); changed = true; }
            if constant_refund_status_1003.progress() != rust_decimal::Decimal::from_str_exact("0").unwrap() { constant_refund_status_1003.update_progress(rust_decimal::Decimal::from_str_exact("0").unwrap()); changed = true; }
            if changed { let _ = teaql_runtime::AuditedSaveExt::save(constant_refund_status_1003.audit_as("reconcile model constant RefundStatus(1003)"), context).await?; }
        } else {
            let mut constant_refund_status_1003 = RefundStatus::runtime_new(context.entity_runtime_state());
            constant_refund_status_1003.update_id(1003_u64);
            context.initialize_generated_bootstrap_entity(&mut constant_refund_status_1003, RefundStatus::ENTITY_NAME, 1003_u64)?;
            constant_refund_status_1003.update_retail_group_id(1_u64);
            constant_refund_status_1003.update_name("Rejected");
            constant_refund_status_1003.update_code("REJECTED");
            constant_refund_status_1003.update_color("#A04B36");
            constant_refund_status_1003.update_display_order(rust_decimal::Decimal::from_str_exact("3").unwrap());
            constant_refund_status_1003.update_progress(rust_decimal::Decimal::from_str_exact("0").unwrap());
            let _ = teaql_runtime::AuditedSaveExt::save(constant_refund_status_1003.audit_as("create model constant RefundStatus(1003)"), context).await?;
        }
        Ok(())
}


/// Canonical KSML field to selected JSON wire name, consumed by HTTP/TFP adapters.
pub fn generated_wire_field_mappings() -> std::collections::BTreeMap<String, std::collections::BTreeMap<String, String>> {
    std::collections::BTreeMap::from([
        ("RetailGroup".to_owned(), std::collections::BTreeMap::from([
            ("id".to_owned(), "id".to_owned()),
            ("name".to_owned(), "name".to_owned()),
            ("create_time".to_owned(), "createTime".to_owned()),
            ("update_time".to_owned(), "updateTime".to_owned()),
            ("version".to_owned(), "version".to_owned())
        ])),
        ("SalesRegion".to_owned(), std::collections::BTreeMap::from([
            ("id".to_owned(), "id".to_owned()),
            ("retail_group".to_owned(), "retailGroup".to_owned()),
            ("region_code".to_owned(), "regionCode".to_owned()),
            ("name".to_owned(), "name".to_owned()),
            ("create_time".to_owned(), "createTime".to_owned()),
            ("update_time".to_owned(), "updateTime".to_owned()),
            ("version".to_owned(), "version".to_owned())
        ])),
        ("RetailStore".to_owned(), std::collections::BTreeMap::from([
            ("id".to_owned(), "id".to_owned()),
            ("sales_region".to_owned(), "salesRegion".to_owned()),
            ("store_code".to_owned(), "storeCode".to_owned()),
            ("name".to_owned(), "name".to_owned()),
            ("floor_sqm".to_owned(), "floorSqm".to_owned()),
            ("create_time".to_owned(), "createTime".to_owned()),
            ("update_time".to_owned(), "updateTime".to_owned()),
            ("version".to_owned(), "version".to_owned())
        ])),
        ("MemberAccount".to_owned(), std::collections::BTreeMap::from([
            ("id".to_owned(), "id".to_owned()),
            ("retail_group".to_owned(), "retailGroup".to_owned()),
            ("member_code".to_owned(), "memberCode".to_owned()),
            ("create_time".to_owned(), "createTime".to_owned()),
            ("update_time".to_owned(), "updateTime".to_owned()),
            ("version".to_owned(), "version".to_owned())
        ])),
        ("ProductCategory".to_owned(), std::collections::BTreeMap::from([
            ("id".to_owned(), "id".to_owned()),
            ("retail_group".to_owned(), "retailGroup".to_owned()),
            ("name".to_owned(), "name".to_owned()),
            ("category_code".to_owned(), "categoryCode".to_owned()),
            ("create_time".to_owned(), "createTime".to_owned()),
            ("update_time".to_owned(), "updateTime".to_owned()),
            ("version".to_owned(), "version".to_owned())
        ])),
        ("StockItem".to_owned(), std::collections::BTreeMap::from([
            ("id".to_owned(), "id".to_owned()),
            ("product_category".to_owned(), "productCategory".to_owned()),
            ("sku_code".to_owned(), "skuCode".to_owned()),
            ("name".to_owned(), "name".to_owned()),
            ("create_time".to_owned(), "createTime".to_owned()),
            ("update_time".to_owned(), "updateTime".to_owned()),
            ("version".to_owned(), "version".to_owned())
        ])),
        ("SalesChannel".to_owned(), std::collections::BTreeMap::from([
            ("retail_group".to_owned(), "retailGroup".to_owned()),
            ("id".to_owned(), "id".to_owned()),
            ("name".to_owned(), "name".to_owned()),
            ("code".to_owned(), "code".to_owned()),
            ("color".to_owned(), "color".to_owned()),
            ("display_order".to_owned(), "displayOrder".to_owned()),
            ("progress".to_owned(), "progress".to_owned()),
            ("version".to_owned(), "version".to_owned())
        ])),
        ("OrderStatus".to_owned(), std::collections::BTreeMap::from([
            ("retail_group".to_owned(), "retailGroup".to_owned()),
            ("id".to_owned(), "id".to_owned()),
            ("name".to_owned(), "name".to_owned()),
            ("code".to_owned(), "code".to_owned()),
            ("color".to_owned(), "color".to_owned()),
            ("display_order".to_owned(), "displayOrder".to_owned()),
            ("progress".to_owned(), "progress".to_owned()),
            ("version".to_owned(), "version".to_owned())
        ])),
        ("SalesOrder".to_owned(), std::collections::BTreeMap::from([
            ("id".to_owned(), "id".to_owned()),
            ("retail_store".to_owned(), "retailStore".to_owned()),
            ("member_account".to_owned(), "memberAccount".to_owned()),
            ("sales_channel".to_owned(), "salesChannel".to_owned()),
            ("order_status".to_owned(), "orderStatus".to_owned()),
            ("order_number".to_owned(), "orderNumber".to_owned()),
            ("business_date".to_owned(), "businessDate".to_owned()),
            ("currency_code".to_owned(), "currencyCode".to_owned()),
            ("total_minor".to_owned(), "totalMinor".to_owned()),
            ("cost_minor".to_owned(), "costMinor".to_owned()),
            ("create_time".to_owned(), "createTime".to_owned()),
            ("update_time".to_owned(), "updateTime".to_owned()),
            ("version".to_owned(), "version".to_owned())
        ])),
        ("SalesLine".to_owned(), std::collections::BTreeMap::from([
            ("id".to_owned(), "id".to_owned()),
            ("sales_order".to_owned(), "salesOrder".to_owned()),
            ("stock_item".to_owned(), "stockItem".to_owned()),
            ("quantity".to_owned(), "quantity".to_owned()),
            ("unit_price_minor".to_owned(), "unitPriceMinor".to_owned()),
            ("discount_minor".to_owned(), "discountMinor".to_owned()),
            ("line_amount_minor".to_owned(), "lineAmountMinor".to_owned()),
            ("unit_cost_minor".to_owned(), "unitCostMinor".to_owned()),
            ("create_time".to_owned(), "createTime".to_owned()),
            ("update_time".to_owned(), "updateTime".to_owned()),
            ("version".to_owned(), "version".to_owned())
        ])),
        ("RefundStatus".to_owned(), std::collections::BTreeMap::from([
            ("retail_group".to_owned(), "retailGroup".to_owned()),
            ("id".to_owned(), "id".to_owned()),
            ("name".to_owned(), "name".to_owned()),
            ("code".to_owned(), "code".to_owned()),
            ("color".to_owned(), "color".to_owned()),
            ("display_order".to_owned(), "displayOrder".to_owned()),
            ("progress".to_owned(), "progress".to_owned()),
            ("version".to_owned(), "version".to_owned())
        ])),
        ("ReturnCredit".to_owned(), std::collections::BTreeMap::from([
            ("id".to_owned(), "id".to_owned()),
            ("sales_line".to_owned(), "salesLine".to_owned()),
            ("refund_status".to_owned(), "refundStatus".to_owned()),
            ("credit_number".to_owned(), "creditNumber".to_owned()),
            ("credit_date".to_owned(), "creditDate".to_owned()),
            ("returned_units".to_owned(), "returnedUnits".to_owned()),
            ("refund_minor".to_owned(), "refundMinor".to_owned()),
            ("recovered_cost_minor".to_owned(), "recoveredCostMinor".to_owned()),
            ("create_time".to_owned(), "createTime".to_owned()),
            ("update_time".to_owned(), "updateTime".to_owned()),
            ("version".to_owned(), "version".to_owned())
        ]))
    ])
}

/// Accepted legacy aliases; empty until explicitly declared by the model.
pub fn generated_wire_field_aliases() -> std::collections::BTreeMap<String, std::collections::BTreeMap<String, String>> {
    std::collections::BTreeMap::new()
}

/// One immutable model schema shared across contexts, never across row values.
pub fn generated_entity_json_model() -> &'static teaql_runtime::entity_json::Model {
    use teaql_runtime::entity_json::{Definition, Field, Kind};
    static MODEL: std::sync::OnceLock<teaql_runtime::entity_json::Model> = std::sync::OnceLock::new();
    MODEL.get_or_init(|| teaql_runtime::entity_json::Model::new(vec![
        Definition::new("RetailGroup", vec![
            Field::new("id", "id", Kind::Id).nullable(false),
            Field::new("name", "name", Kind::Text).nullable(false),
            Field::new("create_time", "create_time", Kind::DateTime).nullable(false),
            Field::new("update_time", "update_time", Kind::DateTime).nullable(false),
            Field::new("version", "version", Kind::Version).nullable(false),
            Field::new("sales_region_list", "sales_region_list", Kind::Many { target: "SalesRegion".to_owned() }),
            Field::new("member_account_list", "member_account_list", Kind::Many { target: "MemberAccount".to_owned() }),
            Field::new("product_category_list", "product_category_list", Kind::Many { target: "ProductCategory".to_owned() }),
            Field::new("sales_channel_list", "sales_channel_list", Kind::Many { target: "SalesChannel".to_owned() }),
            Field::new("order_status_list", "order_status_list", Kind::Many { target: "OrderStatus".to_owned() }),
            Field::new("refund_status_list", "refund_status_list", Kind::Many { target: "RefundStatus".to_owned() }),
        ]),
        Definition::new("SalesRegion", vec![
            Field::new("id", "id", Kind::Id).nullable(false),
            Field::new("retail_group", "retail_group_id", Kind::Reference { target: "RetailGroup".to_owned(), detail_key: "retail_group".to_owned() }).nullable(false),
            Field::new("region_code", "region_code", Kind::Text).nullable(false),
            Field::new("name", "name", Kind::Text).nullable(false),
            Field::new("create_time", "create_time", Kind::DateTime).nullable(false),
            Field::new("update_time", "update_time", Kind::DateTime).nullable(false),
            Field::new("version", "version", Kind::Version).nullable(false),
            Field::new("retail_store_list", "retail_store_list", Kind::Many { target: "RetailStore".to_owned() }),
        ]),
        Definition::new("RetailStore", vec![
            Field::new("id", "id", Kind::Id).nullable(false),
            Field::new("sales_region", "sales_region_id", Kind::Reference { target: "SalesRegion".to_owned(), detail_key: "sales_region".to_owned() }).nullable(false),
            Field::new("store_code", "store_code", Kind::Text).nullable(false),
            Field::new("name", "name", Kind::Text).nullable(false),
            Field::new("floor_sqm", "floor_sqm", Kind::Integer).nullable(false),
            Field::new("create_time", "create_time", Kind::DateTime).nullable(false),
            Field::new("update_time", "update_time", Kind::DateTime).nullable(false),
            Field::new("version", "version", Kind::Version).nullable(false),
            Field::new("sales_order_list", "sales_order_list", Kind::Many { target: "SalesOrder".to_owned() }),
        ]),
        Definition::new("MemberAccount", vec![
            Field::new("id", "id", Kind::Id).nullable(false),
            Field::new("retail_group", "retail_group_id", Kind::Reference { target: "RetailGroup".to_owned(), detail_key: "retail_group".to_owned() }).nullable(false),
            Field::new("member_code", "member_code", Kind::Text).nullable(false),
            Field::new("create_time", "create_time", Kind::DateTime).nullable(false),
            Field::new("update_time", "update_time", Kind::DateTime).nullable(false),
            Field::new("version", "version", Kind::Version).nullable(false),
            Field::new("sales_order_list", "sales_order_list", Kind::Many { target: "SalesOrder".to_owned() }),
        ]),
        Definition::new("ProductCategory", vec![
            Field::new("id", "id", Kind::Id).nullable(false),
            Field::new("retail_group", "retail_group_id", Kind::Reference { target: "RetailGroup".to_owned(), detail_key: "retail_group".to_owned() }).nullable(false),
            Field::new("name", "name", Kind::Text).nullable(false),
            Field::new("category_code", "category_code", Kind::Text).nullable(false),
            Field::new("create_time", "create_time", Kind::DateTime).nullable(false),
            Field::new("update_time", "update_time", Kind::DateTime).nullable(false),
            Field::new("version", "version", Kind::Version).nullable(false),
            Field::new("stock_item_list", "stock_item_list", Kind::Many { target: "StockItem".to_owned() }),
        ]),
        Definition::new("StockItem", vec![
            Field::new("id", "id", Kind::Id).nullable(false),
            Field::new("product_category", "product_category_id", Kind::Reference { target: "ProductCategory".to_owned(), detail_key: "product_category".to_owned() }).nullable(false),
            Field::new("sku_code", "sku_code", Kind::Text).nullable(false),
            Field::new("name", "name", Kind::Text).nullable(false),
            Field::new("create_time", "create_time", Kind::DateTime).nullable(false),
            Field::new("update_time", "update_time", Kind::DateTime).nullable(false),
            Field::new("version", "version", Kind::Version).nullable(false),
            Field::new("sales_line_list", "sales_line_list", Kind::Many { target: "SalesLine".to_owned() }),
        ]),
        Definition::new("SalesChannel", vec![
            Field::new("retail_group", "retail_group_id", Kind::Reference { target: "RetailGroup".to_owned(), detail_key: "retail_group".to_owned() }).nullable(false),
            Field::new("id", "id", Kind::Id).nullable(false),
            Field::new("name", "name", Kind::Text).nullable(false),
            Field::new("code", "code", Kind::Text).nullable(false),
            Field::new("color", "color", Kind::Text).nullable(false),
            Field::new("display_order", "display_order", Kind::Decimal).nullable(false),
            Field::new("progress", "progress", Kind::Decimal).nullable(false),
            Field::new("version", "version", Kind::Version).nullable(false),
            Field::new("sales_order_list", "sales_order_list", Kind::Many { target: "SalesOrder".to_owned() }),
        ]),
        Definition::new("OrderStatus", vec![
            Field::new("retail_group", "retail_group_id", Kind::Reference { target: "RetailGroup".to_owned(), detail_key: "retail_group".to_owned() }).nullable(false),
            Field::new("id", "id", Kind::Id).nullable(false),
            Field::new("name", "name", Kind::Text).nullable(false),
            Field::new("code", "code", Kind::Text).nullable(false),
            Field::new("color", "color", Kind::Text).nullable(false),
            Field::new("display_order", "display_order", Kind::Decimal).nullable(false),
            Field::new("progress", "progress", Kind::Decimal).nullable(false),
            Field::new("version", "version", Kind::Version).nullable(false),
            Field::new("sales_order_list", "sales_order_list", Kind::Many { target: "SalesOrder".to_owned() }),
        ]),
        Definition::new("SalesOrder", vec![
            Field::new("id", "id", Kind::Id).nullable(false),
            Field::new("retail_store", "retail_store_id", Kind::Reference { target: "RetailStore".to_owned(), detail_key: "retail_store".to_owned() }).nullable(false),
            Field::new("member_account", "member_account_id", Kind::Reference { target: "MemberAccount".to_owned(), detail_key: "member_account".to_owned() }).nullable(false),
            Field::new("sales_channel", "sales_channel_id", Kind::Reference { target: "SalesChannel".to_owned(), detail_key: "sales_channel".to_owned() }).nullable(false),
            Field::new("order_status", "order_status_id", Kind::Reference { target: "OrderStatus".to_owned(), detail_key: "order_status".to_owned() }).nullable(false),
            Field::new("order_number", "order_number", Kind::Text).nullable(false),
            Field::new("business_date", "business_date", Kind::Date).nullable(false),
            Field::new("currency_code", "currency_code", Kind::Text).nullable(false),
            Field::new("total_minor", "total_minor", Kind::Integer).nullable(false),
            Field::new("cost_minor", "cost_minor", Kind::Integer).nullable(false),
            Field::new("create_time", "create_time", Kind::DateTime).nullable(false),
            Field::new("update_time", "update_time", Kind::DateTime).nullable(false),
            Field::new("version", "version", Kind::Version).nullable(false),
            Field::new("sales_line_list", "sales_line_list", Kind::Many { target: "SalesLine".to_owned() }),
        ]),
        Definition::new("SalesLine", vec![
            Field::new("id", "id", Kind::Id).nullable(false),
            Field::new("sales_order", "sales_order_id", Kind::Reference { target: "SalesOrder".to_owned(), detail_key: "sales_order".to_owned() }).nullable(false),
            Field::new("stock_item", "stock_item_id", Kind::Reference { target: "StockItem".to_owned(), detail_key: "stock_item".to_owned() }).nullable(false),
            Field::new("quantity", "quantity", Kind::Integer).nullable(false),
            Field::new("unit_price_minor", "unit_price_minor", Kind::Integer).nullable(false),
            Field::new("discount_minor", "discount_minor", Kind::Integer).nullable(false),
            Field::new("line_amount_minor", "line_amount_minor", Kind::Integer).nullable(false),
            Field::new("unit_cost_minor", "unit_cost_minor", Kind::Integer).nullable(false),
            Field::new("create_time", "create_time", Kind::DateTime).nullable(false),
            Field::new("update_time", "update_time", Kind::DateTime).nullable(false),
            Field::new("version", "version", Kind::Version).nullable(false),
            Field::new("return_credit_list", "return_credit_list", Kind::Many { target: "ReturnCredit".to_owned() }),
        ]),
        Definition::new("RefundStatus", vec![
            Field::new("retail_group", "retail_group_id", Kind::Reference { target: "RetailGroup".to_owned(), detail_key: "retail_group".to_owned() }).nullable(false),
            Field::new("id", "id", Kind::Id).nullable(false),
            Field::new("name", "name", Kind::Text).nullable(false),
            Field::new("code", "code", Kind::Text).nullable(false),
            Field::new("color", "color", Kind::Text).nullable(false),
            Field::new("display_order", "display_order", Kind::Decimal).nullable(false),
            Field::new("progress", "progress", Kind::Decimal).nullable(false),
            Field::new("version", "version", Kind::Version).nullable(false),
            Field::new("return_credit_list", "return_credit_list", Kind::Many { target: "ReturnCredit".to_owned() }),
        ]),
        Definition::new("ReturnCredit", vec![
            Field::new("id", "id", Kind::Id).nullable(false),
            Field::new("sales_line", "sales_line_id", Kind::Reference { target: "SalesLine".to_owned(), detail_key: "sales_line".to_owned() }).nullable(false),
            Field::new("refund_status", "refund_status_id", Kind::Reference { target: "RefundStatus".to_owned(), detail_key: "refund_status".to_owned() }).nullable(false),
            Field::new("credit_number", "credit_number", Kind::Text).nullable(false),
            Field::new("credit_date", "credit_date", Kind::Date).nullable(false),
            Field::new("returned_units", "returned_units", Kind::Integer).nullable(false),
            Field::new("refund_minor", "refund_minor", Kind::Integer).nullable(false),
            Field::new("recovered_cost_minor", "recovered_cost_minor", Kind::Integer).nullable(false),
            Field::new("create_time", "create_time", Kind::DateTime).nullable(false),
            Field::new("update_time", "update_time", Kind::DateTime).nullable(false),
            Field::new("version", "version", Kind::Version).nullable(false),
        ])
    ]).expect("invalid generated entity JSON metadata"))
}

pub fn generated_json_field_naming_profile() -> teaql_runtime::JsonFieldNamingProfile {
    teaql_runtime::JsonFieldNamingProfile::CamelCase
}

fn generated_checker_presentation() -> std::sync::Arc<teaql_runtime::checker_messages::CheckerPresentationModel> {
    static MODEL: std::sync::OnceLock<std::sync::Arc<teaql_runtime::checker_messages::CheckerPresentationModel>> = std::sync::OnceLock::new();
    MODEL.get_or_init(|| std::sync::Arc::new(
        teaql_runtime::checker_messages::CheckerPresentationModel::from_json("{\"schema\":\"teaql.checker-model/v1\",\"revision\":\"sha256:6b0a3c5861f021904a5f426b0fc5ddc65ca7b5c2ad340b452a03f9500211aab9\",\"entities\":{\"MemberAccount\":{\"labels\":{\"en\":\"Member Account\"},\"fields\":[{\"name\":\"create_time\",\"labels\":{\"en\":\"create time\"},\"aliases\":[\"CreateTime\",\"createTime\"]},{\"name\":\"id\",\"labels\":{\"en\":\"id\"},\"aliases\":[\"Id\"]},{\"name\":\"member_code\",\"labels\":{\"en\":\"member code\"},\"aliases\":[\"MemberCode\",\"memberCode\"]},{\"name\":\"retail_group\",\"targetType\":\"RetailGroup\",\"labels\":{\"en\":\"Retail Group\"},\"aliases\":[\"RetailGroup\",\"retailGroup\"]},{\"name\":\"sales_order_list\",\"targetType\":\"SalesOrder\",\"labels\":{\"en\":\"Sales Order\"},\"aliases\":[\"SalesOrderList\",\"salesOrderList\"]},{\"name\":\"update_time\",\"labels\":{\"en\":\"update time\"},\"aliases\":[\"UpdateTime\",\"updateTime\"]},{\"name\":\"version\",\"labels\":{\"en\":\"version\"},\"aliases\":[\"Version\"]}]},\"OrderStatus\":{\"labels\":{\"en\":\"Order Status\"},\"fields\":[{\"name\":\"code\",\"labels\":{\"en\":\"code\"},\"aliases\":[\"Code\"]},{\"name\":\"color\",\"labels\":{\"en\":\"color\"},\"aliases\":[\"Color\"]},{\"name\":\"display_order\",\"labels\":{\"en\":\"display order\"},\"aliases\":[\"DisplayOrder\",\"displayOrder\"]},{\"name\":\"id\",\"labels\":{\"en\":\"id\"},\"aliases\":[\"Id\"]},{\"name\":\"name\",\"labels\":{\"en\":\"name\"},\"aliases\":[\"Name\"]},{\"name\":\"progress\",\"labels\":{\"en\":\"progress\"},\"aliases\":[\"Progress\"]},{\"name\":\"retail_group\",\"targetType\":\"RetailGroup\",\"labels\":{\"en\":\"Retail Group\"},\"aliases\":[\"RetailGroup\",\"retailGroup\"]},{\"name\":\"sales_order_list\",\"targetType\":\"SalesOrder\",\"labels\":{\"en\":\"Sales Order\"},\"aliases\":[\"SalesOrderList\",\"salesOrderList\"]},{\"name\":\"version\",\"labels\":{\"en\":\"version\"},\"aliases\":[\"Version\"]}]},\"ProductCategory\":{\"labels\":{\"en\":\"Product Category\"},\"fields\":[{\"name\":\"category_code\",\"labels\":{\"en\":\"category code\"},\"aliases\":[\"CategoryCode\",\"categoryCode\"]},{\"name\":\"create_time\",\"labels\":{\"en\":\"create time\"},\"aliases\":[\"CreateTime\",\"createTime\"]},{\"name\":\"id\",\"labels\":{\"en\":\"id\"},\"aliases\":[\"Id\"]},{\"name\":\"name\",\"labels\":{\"en\":\"name\"},\"aliases\":[\"Name\"]},{\"name\":\"retail_group\",\"targetType\":\"RetailGroup\",\"labels\":{\"en\":\"Retail Group\"},\"aliases\":[\"RetailGroup\",\"retailGroup\"]},{\"name\":\"stock_item_list\",\"targetType\":\"StockItem\",\"labels\":{\"en\":\"Stock Item\"},\"aliases\":[\"StockItemList\",\"stockItemList\"]},{\"name\":\"update_time\",\"labels\":{\"en\":\"update time\"},\"aliases\":[\"UpdateTime\",\"updateTime\"]},{\"name\":\"version\",\"labels\":{\"en\":\"version\"},\"aliases\":[\"Version\"]}]},\"RefundStatus\":{\"labels\":{\"en\":\"Refund Status\"},\"fields\":[{\"name\":\"code\",\"labels\":{\"en\":\"code\"},\"aliases\":[\"Code\"]},{\"name\":\"color\",\"labels\":{\"en\":\"color\"},\"aliases\":[\"Color\"]},{\"name\":\"display_order\",\"labels\":{\"en\":\"display order\"},\"aliases\":[\"DisplayOrder\",\"displayOrder\"]},{\"name\":\"id\",\"labels\":{\"en\":\"id\"},\"aliases\":[\"Id\"]},{\"name\":\"name\",\"labels\":{\"en\":\"name\"},\"aliases\":[\"Name\"]},{\"name\":\"progress\",\"labels\":{\"en\":\"progress\"},\"aliases\":[\"Progress\"]},{\"name\":\"retail_group\",\"targetType\":\"RetailGroup\",\"labels\":{\"en\":\"Retail Group\"},\"aliases\":[\"RetailGroup\",\"retailGroup\"]},{\"name\":\"return_credit_list\",\"targetType\":\"ReturnCredit\",\"labels\":{\"en\":\"Return Credit\"},\"aliases\":[\"ReturnCreditList\",\"returnCreditList\"]},{\"name\":\"version\",\"labels\":{\"en\":\"version\"},\"aliases\":[\"Version\"]}]},\"RetailGroup\":{\"labels\":{\"en\":\"Retail Group\"},\"fields\":[{\"name\":\"create_time\",\"labels\":{\"en\":\"create time\"},\"aliases\":[\"CreateTime\",\"createTime\"]},{\"name\":\"id\",\"labels\":{\"en\":\"id\"},\"aliases\":[\"Id\"]},{\"name\":\"member_account_list\",\"targetType\":\"MemberAccount\",\"labels\":{\"en\":\"Member Account\"},\"aliases\":[\"MemberAccountList\",\"memberAccountList\"]},{\"name\":\"name\",\"labels\":{\"en\":\"name\"},\"aliases\":[\"Name\"]},{\"name\":\"order_status_list\",\"targetType\":\"OrderStatus\",\"labels\":{\"en\":\"Order Status\"},\"aliases\":[\"OrderStatusList\",\"orderStatusList\"]},{\"name\":\"product_category_list\",\"targetType\":\"ProductCategory\",\"labels\":{\"en\":\"Product Category\"},\"aliases\":[\"ProductCategoryList\",\"productCategoryList\"]},{\"name\":\"refund_status_list\",\"targetType\":\"RefundStatus\",\"labels\":{\"en\":\"Refund Status\"},\"aliases\":[\"RefundStatusList\",\"refundStatusList\"]},{\"name\":\"sales_channel_list\",\"targetType\":\"SalesChannel\",\"labels\":{\"en\":\"Sales Channel\"},\"aliases\":[\"SalesChannelList\",\"salesChannelList\"]},{\"name\":\"sales_region_list\",\"targetType\":\"SalesRegion\",\"labels\":{\"en\":\"Sales Region\"},\"aliases\":[\"SalesRegionList\",\"salesRegionList\"]},{\"name\":\"update_time\",\"labels\":{\"en\":\"update time\"},\"aliases\":[\"UpdateTime\",\"updateTime\"]},{\"name\":\"version\",\"labels\":{\"en\":\"version\"},\"aliases\":[\"Version\"]}]},\"RetailStore\":{\"labels\":{\"en\":\"Retail Store\"},\"fields\":[{\"name\":\"create_time\",\"labels\":{\"en\":\"create time\"},\"aliases\":[\"CreateTime\",\"createTime\"]},{\"name\":\"floor_sqm\",\"labels\":{\"en\":\"floor sqm\"},\"aliases\":[\"FloorSqm\",\"floorSqm\"]},{\"name\":\"id\",\"labels\":{\"en\":\"id\"},\"aliases\":[\"Id\"]},{\"name\":\"name\",\"labels\":{\"en\":\"name\"},\"aliases\":[\"Name\"]},{\"name\":\"sales_order_list\",\"targetType\":\"SalesOrder\",\"labels\":{\"en\":\"Sales Order\"},\"aliases\":[\"SalesOrderList\",\"salesOrderList\"]},{\"name\":\"sales_region\",\"targetType\":\"SalesRegion\",\"labels\":{\"en\":\"Sales Region\"},\"aliases\":[\"SalesRegion\",\"salesRegion\"]},{\"name\":\"store_code\",\"labels\":{\"en\":\"store code\"},\"aliases\":[\"StoreCode\",\"storeCode\"]},{\"name\":\"update_time\",\"labels\":{\"en\":\"update time\"},\"aliases\":[\"UpdateTime\",\"updateTime\"]},{\"name\":\"version\",\"labels\":{\"en\":\"version\"},\"aliases\":[\"Version\"]}]},\"ReturnCredit\":{\"labels\":{\"en\":\"Return Credit\"},\"fields\":[{\"name\":\"create_time\",\"labels\":{\"en\":\"create time\"},\"aliases\":[\"CreateTime\",\"createTime\"]},{\"name\":\"credit_date\",\"labels\":{\"en\":\"credit date\"},\"aliases\":[\"CreditDate\",\"creditDate\"]},{\"name\":\"credit_number\",\"labels\":{\"en\":\"credit number\"},\"aliases\":[\"CreditNumber\",\"creditNumber\"]},{\"name\":\"id\",\"labels\":{\"en\":\"id\"},\"aliases\":[\"Id\"]},{\"name\":\"recovered_cost_minor\",\"labels\":{\"en\":\"recovered cost minor\"},\"aliases\":[\"RecoveredCostMinor\",\"recoveredCostMinor\"]},{\"name\":\"refund_minor\",\"labels\":{\"en\":\"refund minor\"},\"aliases\":[\"RefundMinor\",\"refundMinor\"]},{\"name\":\"refund_status\",\"targetType\":\"RefundStatus\",\"labels\":{\"en\":\"Refund Status\"},\"aliases\":[\"RefundStatus\",\"refundStatus\"]},{\"name\":\"returned_units\",\"labels\":{\"en\":\"returned units\"},\"aliases\":[\"ReturnedUnits\",\"returnedUnits\"]},{\"name\":\"sales_line\",\"targetType\":\"SalesLine\",\"labels\":{\"en\":\"Sales Line\"},\"aliases\":[\"SalesLine\",\"salesLine\"]},{\"name\":\"update_time\",\"labels\":{\"en\":\"update time\"},\"aliases\":[\"UpdateTime\",\"updateTime\"]},{\"name\":\"version\",\"labels\":{\"en\":\"version\"},\"aliases\":[\"Version\"]}]},\"SalesChannel\":{\"labels\":{\"en\":\"Sales Channel\"},\"fields\":[{\"name\":\"code\",\"labels\":{\"en\":\"code\"},\"aliases\":[\"Code\"]},{\"name\":\"color\",\"labels\":{\"en\":\"color\"},\"aliases\":[\"Color\"]},{\"name\":\"display_order\",\"labels\":{\"en\":\"display order\"},\"aliases\":[\"DisplayOrder\",\"displayOrder\"]},{\"name\":\"id\",\"labels\":{\"en\":\"id\"},\"aliases\":[\"Id\"]},{\"name\":\"name\",\"labels\":{\"en\":\"name\"},\"aliases\":[\"Name\"]},{\"name\":\"progress\",\"labels\":{\"en\":\"progress\"},\"aliases\":[\"Progress\"]},{\"name\":\"retail_group\",\"targetType\":\"RetailGroup\",\"labels\":{\"en\":\"Retail Group\"},\"aliases\":[\"RetailGroup\",\"retailGroup\"]},{\"name\":\"sales_order_list\",\"targetType\":\"SalesOrder\",\"labels\":{\"en\":\"Sales Order\"},\"aliases\":[\"SalesOrderList\",\"salesOrderList\"]},{\"name\":\"version\",\"labels\":{\"en\":\"version\"},\"aliases\":[\"Version\"]}]},\"SalesLine\":{\"labels\":{\"en\":\"Sales Line\"},\"fields\":[{\"name\":\"create_time\",\"labels\":{\"en\":\"create time\"},\"aliases\":[\"CreateTime\",\"createTime\"]},{\"name\":\"discount_minor\",\"labels\":{\"en\":\"discount minor\"},\"aliases\":[\"DiscountMinor\",\"discountMinor\"]},{\"name\":\"id\",\"labels\":{\"en\":\"id\"},\"aliases\":[\"Id\"]},{\"name\":\"line_amount_minor\",\"labels\":{\"en\":\"line amount minor\"},\"aliases\":[\"LineAmountMinor\",\"lineAmountMinor\"]},{\"name\":\"quantity\",\"labels\":{\"en\":\"quantity\"},\"aliases\":[\"Quantity\"]},{\"name\":\"return_credit_list\",\"targetType\":\"ReturnCredit\",\"labels\":{\"en\":\"Return Credit\"},\"aliases\":[\"ReturnCreditList\",\"returnCreditList\"]},{\"name\":\"sales_order\",\"targetType\":\"SalesOrder\",\"labels\":{\"en\":\"Sales Order\"},\"aliases\":[\"SalesOrder\",\"salesOrder\"]},{\"name\":\"stock_item\",\"targetType\":\"StockItem\",\"labels\":{\"en\":\"Stock Item\"},\"aliases\":[\"StockItem\",\"stockItem\"]},{\"name\":\"unit_cost_minor\",\"labels\":{\"en\":\"unit cost minor\"},\"aliases\":[\"UnitCostMinor\",\"unitCostMinor\"]},{\"name\":\"unit_price_minor\",\"labels\":{\"en\":\"unit price minor\"},\"aliases\":[\"UnitPriceMinor\",\"unitPriceMinor\"]},{\"name\":\"update_time\",\"labels\":{\"en\":\"update time\"},\"aliases\":[\"UpdateTime\",\"updateTime\"]},{\"name\":\"version\",\"labels\":{\"en\":\"version\"},\"aliases\":[\"Version\"]}]},\"SalesOrder\":{\"labels\":{\"en\":\"Sales Order\"},\"fields\":[{\"name\":\"business_date\",\"labels\":{\"en\":\"business date\"},\"aliases\":[\"BusinessDate\",\"businessDate\"]},{\"name\":\"cost_minor\",\"labels\":{\"en\":\"cost minor\"},\"aliases\":[\"CostMinor\",\"costMinor\"]},{\"name\":\"create_time\",\"labels\":{\"en\":\"create time\"},\"aliases\":[\"CreateTime\",\"createTime\"]},{\"name\":\"currency_code\",\"labels\":{\"en\":\"currency code\"},\"aliases\":[\"CurrencyCode\",\"currencyCode\"]},{\"name\":\"id\",\"labels\":{\"en\":\"id\"},\"aliases\":[\"Id\"]},{\"name\":\"member_account\",\"targetType\":\"MemberAccount\",\"labels\":{\"en\":\"Member Account\"},\"aliases\":[\"MemberAccount\",\"memberAccount\"]},{\"name\":\"order_number\",\"labels\":{\"en\":\"order number\"},\"aliases\":[\"OrderNumber\",\"orderNumber\"]},{\"name\":\"order_status\",\"targetType\":\"OrderStatus\",\"labels\":{\"en\":\"Order Status\"},\"aliases\":[\"OrderStatus\",\"orderStatus\"]},{\"name\":\"retail_store\",\"targetType\":\"RetailStore\",\"labels\":{\"en\":\"Retail Store\"},\"aliases\":[\"RetailStore\",\"retailStore\"]},{\"name\":\"sales_channel\",\"targetType\":\"SalesChannel\",\"labels\":{\"en\":\"Sales Channel\"},\"aliases\":[\"SalesChannel\",\"salesChannel\"]},{\"name\":\"sales_line_list\",\"targetType\":\"SalesLine\",\"labels\":{\"en\":\"Sales Line\"},\"aliases\":[\"SalesLineList\",\"salesLineList\"]},{\"name\":\"total_minor\",\"labels\":{\"en\":\"total minor\"},\"aliases\":[\"TotalMinor\",\"totalMinor\"]},{\"name\":\"update_time\",\"labels\":{\"en\":\"update time\"},\"aliases\":[\"UpdateTime\",\"updateTime\"]},{\"name\":\"version\",\"labels\":{\"en\":\"version\"},\"aliases\":[\"Version\"]}]},\"SalesRegion\":{\"labels\":{\"en\":\"Sales Region\"},\"fields\":[{\"name\":\"create_time\",\"labels\":{\"en\":\"create time\"},\"aliases\":[\"CreateTime\",\"createTime\"]},{\"name\":\"id\",\"labels\":{\"en\":\"id\"},\"aliases\":[\"Id\"]},{\"name\":\"name\",\"labels\":{\"en\":\"name\"},\"aliases\":[\"Name\"]},{\"name\":\"region_code\",\"labels\":{\"en\":\"region code\"},\"aliases\":[\"RegionCode\",\"regionCode\"]},{\"name\":\"retail_group\",\"targetType\":\"RetailGroup\",\"labels\":{\"en\":\"Retail Group\"},\"aliases\":[\"RetailGroup\",\"retailGroup\"]},{\"name\":\"retail_store_list\",\"targetType\":\"RetailStore\",\"labels\":{\"en\":\"Retail Store\"},\"aliases\":[\"RetailStoreList\",\"retailStoreList\"]},{\"name\":\"update_time\",\"labels\":{\"en\":\"update time\"},\"aliases\":[\"UpdateTime\",\"updateTime\"]},{\"name\":\"version\",\"labels\":{\"en\":\"version\"},\"aliases\":[\"Version\"]}]},\"StockItem\":{\"labels\":{\"en\":\"Stock Item\"},\"fields\":[{\"name\":\"create_time\",\"labels\":{\"en\":\"create time\"},\"aliases\":[\"CreateTime\",\"createTime\"]},{\"name\":\"id\",\"labels\":{\"en\":\"id\"},\"aliases\":[\"Id\"]},{\"name\":\"name\",\"labels\":{\"en\":\"name\"},\"aliases\":[\"Name\"]},{\"name\":\"product_category\",\"targetType\":\"ProductCategory\",\"labels\":{\"en\":\"Product Category\"},\"aliases\":[\"ProductCategory\",\"productCategory\"]},{\"name\":\"sales_line_list\",\"targetType\":\"SalesLine\",\"labels\":{\"en\":\"Sales Line\"},\"aliases\":[\"SalesLineList\",\"salesLineList\"]},{\"name\":\"sku_code\",\"labels\":{\"en\":\"sku code\"},\"aliases\":[\"SkuCode\",\"skuCode\"]},{\"name\":\"update_time\",\"labels\":{\"en\":\"update time\"},\"aliases\":[\"UpdateTime\",\"updateTime\"]},{\"name\":\"version\",\"labels\":{\"en\":\"version\"},\"aliases\":[\"Version\"]}]}}}")
            .expect("Invalid generated Checker presentation metadata")
    )).clone()
}

pub fn module() -> teaql_runtime::RuntimeModule {
    teaql_runtime::RuntimeModule::new()
        .entity_json_model(generated_entity_json_model().clone())
        .checker_presentation_model(generated_checker_presentation())        .entity::<RetailGroup>()
        .entity::<SalesRegion>()
        .entity::<RetailStore>()
        .entity::<MemberAccount>()
        .entity::<ProductCategory>()
        .entity::<StockItem>()
        .entity::<SalesChannel>()
        .entity::<OrderStatus>()
        .entity::<SalesOrder>()
        .entity::<SalesLine>()
        .entity::<RefundStatus>()
        .entity::<ReturnCredit>()
        .generated_schema_bootstrap(ensure_generated_bootstrap)
}

pub fn module_with_checkers() -> teaql_runtime::RuntimeModule {
    let mut module = teaql_runtime::RuntimeModule::new()
        .entity_json_model(generated_entity_json_model().clone())
        .checker_presentation_model(generated_checker_presentation());
    module = module.entity::<RetailGroup>();
    module = module.checker(teaql_runtime::TypedEntityChecker::<RetailGroup, _>::new(RetailGroupChecker::default()));
    module = module.entity::<SalesRegion>();
    module = module.checker(teaql_runtime::TypedEntityChecker::<SalesRegion, _>::new(SalesRegionChecker::default()));
    module = module.entity::<RetailStore>();
    module = module.checker(teaql_runtime::TypedEntityChecker::<RetailStore, _>::new(RetailStoreChecker::default()));
    module = module.entity::<MemberAccount>();
    module = module.checker(teaql_runtime::TypedEntityChecker::<MemberAccount, _>::new(MemberAccountChecker::default()));
    module = module.entity::<ProductCategory>();
    module = module.checker(teaql_runtime::TypedEntityChecker::<ProductCategory, _>::new(ProductCategoryChecker::default()));
    module = module.entity::<StockItem>();
    module = module.checker(teaql_runtime::TypedEntityChecker::<StockItem, _>::new(StockItemChecker::default()));
    module = module.entity::<SalesChannel>();
    module = module.checker(teaql_runtime::TypedEntityChecker::<SalesChannel, _>::new(SalesChannelChecker::default()));
    module = module.entity::<OrderStatus>();
    module = module.checker(teaql_runtime::TypedEntityChecker::<OrderStatus, _>::new(OrderStatusChecker::default()));
    module = module.entity::<SalesOrder>();
    module = module.checker(teaql_runtime::TypedEntityChecker::<SalesOrder, _>::new(SalesOrderChecker::default()));
    module = module.entity::<SalesLine>();
    module = module.checker(teaql_runtime::TypedEntityChecker::<SalesLine, _>::new(SalesLineChecker::default()));
    module = module.entity::<RefundStatus>();
    module = module.checker(teaql_runtime::TypedEntityChecker::<RefundStatus, _>::new(RefundStatusChecker::default()));
    module = module.entity::<ReturnCredit>();
    module = module.checker(teaql_runtime::TypedEntityChecker::<ReturnCredit, _>::new(ReturnCreditChecker::default()));
    module = module.generated_schema_bootstrap(ensure_generated_bootstrap);
    module
}

pub fn module_with_behaviors() -> teaql_runtime::RuntimeModule {
    let mut module = teaql_runtime::RuntimeModule::new()
        .entity_json_model(generated_entity_json_model().clone())
        .checker_presentation_model(generated_checker_presentation());
    module = module.entity_with_behavior::<RetailGroup, _>(RetailGroupBehavior::default());
    module = module.entity_with_behavior::<SalesRegion, _>(SalesRegionBehavior::default());
    module = module.entity_with_behavior::<RetailStore, _>(RetailStoreBehavior::default());
    module = module.entity_with_behavior::<MemberAccount, _>(MemberAccountBehavior::default());
    module = module.entity_with_behavior::<ProductCategory, _>(ProductCategoryBehavior::default());
    module = module.entity_with_behavior::<StockItem, _>(StockItemBehavior::default());
    module = module.entity_with_behavior::<SalesChannel, _>(SalesChannelBehavior::default());
    module = module.entity_with_behavior::<OrderStatus, _>(OrderStatusBehavior::default());
    module = module.entity_with_behavior::<SalesOrder, _>(SalesOrderBehavior::default());
    module = module.entity_with_behavior::<SalesLine, _>(SalesLineBehavior::default());
    module = module.entity_with_behavior::<RefundStatus, _>(RefundStatusBehavior::default());
    module = module.entity_with_behavior::<ReturnCredit, _>(ReturnCreditBehavior::default());
    module = module.generated_schema_bootstrap(ensure_generated_bootstrap);
    module
}

pub fn module_with_behaviors_and_checkers() -> teaql_runtime::RuntimeModule {
    let mut module = teaql_runtime::RuntimeModule::new()
        .entity_json_model(generated_entity_json_model().clone())
        .checker_presentation_model(generated_checker_presentation());
    module = module.entity_with_behavior::<RetailGroup, _>(RetailGroupBehavior::default());
    module = module.checker(teaql_runtime::TypedEntityChecker::<RetailGroup, _>::new(RetailGroupChecker::default()));
    module = module.entity_with_behavior::<SalesRegion, _>(SalesRegionBehavior::default());
    module = module.checker(teaql_runtime::TypedEntityChecker::<SalesRegion, _>::new(SalesRegionChecker::default()));
    module = module.entity_with_behavior::<RetailStore, _>(RetailStoreBehavior::default());
    module = module.checker(teaql_runtime::TypedEntityChecker::<RetailStore, _>::new(RetailStoreChecker::default()));
    module = module.entity_with_behavior::<MemberAccount, _>(MemberAccountBehavior::default());
    module = module.checker(teaql_runtime::TypedEntityChecker::<MemberAccount, _>::new(MemberAccountChecker::default()));
    module = module.entity_with_behavior::<ProductCategory, _>(ProductCategoryBehavior::default());
    module = module.checker(teaql_runtime::TypedEntityChecker::<ProductCategory, _>::new(ProductCategoryChecker::default()));
    module = module.entity_with_behavior::<StockItem, _>(StockItemBehavior::default());
    module = module.checker(teaql_runtime::TypedEntityChecker::<StockItem, _>::new(StockItemChecker::default()));
    module = module.entity_with_behavior::<SalesChannel, _>(SalesChannelBehavior::default());
    module = module.checker(teaql_runtime::TypedEntityChecker::<SalesChannel, _>::new(SalesChannelChecker::default()));
    module = module.entity_with_behavior::<OrderStatus, _>(OrderStatusBehavior::default());
    module = module.checker(teaql_runtime::TypedEntityChecker::<OrderStatus, _>::new(OrderStatusChecker::default()));
    module = module.entity_with_behavior::<SalesOrder, _>(SalesOrderBehavior::default());
    module = module.checker(teaql_runtime::TypedEntityChecker::<SalesOrder, _>::new(SalesOrderChecker::default()));
    module = module.entity_with_behavior::<SalesLine, _>(SalesLineBehavior::default());
    module = module.checker(teaql_runtime::TypedEntityChecker::<SalesLine, _>::new(SalesLineChecker::default()));
    module = module.entity_with_behavior::<RefundStatus, _>(RefundStatusBehavior::default());
    module = module.checker(teaql_runtime::TypedEntityChecker::<RefundStatus, _>::new(RefundStatusChecker::default()));
    module = module.entity_with_behavior::<ReturnCredit, _>(ReturnCreditBehavior::default());
    module = module.checker(teaql_runtime::TypedEntityChecker::<ReturnCredit, _>::new(ReturnCreditChecker::default()));
    module = module.generated_schema_bootstrap(ensure_generated_bootstrap);
    module
}