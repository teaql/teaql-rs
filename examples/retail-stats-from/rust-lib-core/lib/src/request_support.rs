
#![allow(unused_imports)]
#![allow(async_fn_in_trait)]
use std::{collections::BTreeMap, future::Future, marker::PhantomData};

use serde_json::Value as JsonValue;
use teaql_core::{
    BinaryOp, CompactRow, Expr,
    RelationAggregate as RuntimeRelationAggregate, SelectQuery, SmartList,
};
pub use teaql_core::{QueryOperation, QueryOperationKind};
use teaql_runtime::{ContextError, GraphNode, EntityDataServiceBehavior, DataServiceError, PurposedSelectQuery, RuntimeError, UserContext};
pub(crate) use crate::rollup_support::{RollupLink, RollupState, RollupTarget, resolve_rollup_links};

pub type TeaqlEntityStream<'a, T, E> = std::pin::Pin<Box<dyn futures_util::Stream<Item = Result<T, E>> + 'a>>;

// Re-export query builder types from teaql_core::request
pub use teaql_core::request::{
    COUNT_ALIAS, TYPE_FIELD, TYPE_GROUP_FIELD,
    FieldOperator, DateRange, EntityReference,
    QuerySelection, RelationSelection, RelationFilter, QueryOptions,
    UnsafeRawSqlSegment, RawDynamicProperty, RawProjection,
    RelationAggregate, FacetRequest, ObjectGroupBy,
    apply_relation_selections, apply_runtime_metadata,
    field_operator_expr, field_operator_column_expr,
    required_value, required_text,
    remove_default_live_filter, remove_filter_expr,
    dynamic_json_value_to_teaql_value, dynamic_json_values,
    dynamic_json_operator, dynamic_json_filter_expr,
    dynamic_json_u64_field,
    runtime_relation_aggregates,
    merge_outer_filter_into_facet_aggregates, attach_facets,
};


pub(crate) use teaql_core::request::criteria_alternatives_excluding_version;
pub trait TeaqlQueryRepository {
    type Error: std::error::Error + Send + Sync + 'static;

    async fn fetch_all(&self, query: &PurposedSelectQuery) -> Result<Vec<CompactRow>, DataServiceError<Self::Error>>;

    async fn fetch_smart_list(&self, query: &PurposedSelectQuery) -> Result<SmartList<CompactRow>, DataServiceError<Self::Error>>;

    async fn fetch_smart_list_with_relation_aggregates(
        &self,
        query: &PurposedSelectQuery,
        relation_aggregates: &[RuntimeRelationAggregate],
    ) -> Result<SmartList<CompactRow>, DataServiceError<Self::Error>>;

    async fn fetch_stream<'a>(&'a self, query: &PurposedSelectQuery) -> Result<teaql_data_service::QueryStream<'a, DataServiceError<Self::Error>>, DataServiceError<Self::Error>>;
}

pub trait TeaqlEntityRepository: TeaqlQueryRepository {
    async fn fetch_enhanced_entities<T>(&self, query: &PurposedSelectQuery) -> Result<SmartList<T>, DataServiceError<Self::Error>>
    where
        T: teaql_core::Entity;

    async fn fetch_enhanced_entities_with_relation_aggregates<T>(
        &self,
        query: &PurposedSelectQuery,
        relation_aggregates: &[RuntimeRelationAggregate],
    ) -> Result<SmartList<T>, DataServiceError<Self::Error>>
    where
        T: teaql_core::Entity;

    async fn fetch_enhanced_entities_with_relation_aggregates_owned<T>(
        &self,
        query: PurposedSelectQuery,
        relation_aggregates: &[RuntimeRelationAggregate],
    ) -> Result<SmartList<T>, DataServiceError<Self::Error>>
    where
        T: teaql_core::Entity;

}

impl<'a, E> TeaqlQueryRepository for teaql_runtime::EntityDataService<'a, E>
where
    E: teaql_data_service::QueryExecutor + teaql_data_service::MutationExecutor + teaql_data_service::StreamQueryExecutor + Send + Sync,
{
    type Error = E::Error;

    async fn fetch_all(&self, query: &PurposedSelectQuery) -> Result<Vec<CompactRow>, DataServiceError<Self::Error>> {
        teaql_runtime::EntityDataService::fetch_all(self, query).await
    }

    async fn fetch_smart_list(&self, query: &PurposedSelectQuery) -> Result<SmartList<CompactRow>, DataServiceError<Self::Error>> {
        teaql_runtime::EntityDataService::fetch_smart_list(self, query).await
    }

    async fn fetch_smart_list_with_relation_aggregates(
        &self,
        query: &PurposedSelectQuery,
        relation_aggregates: &[RuntimeRelationAggregate],
    ) -> Result<SmartList<CompactRow>, DataServiceError<Self::Error>> {
        teaql_runtime::EntityDataService::fetch_smart_list_with_relation_aggregates(
            self,
            query,
            relation_aggregates,
        ).await
    }

    async fn fetch_stream<'b>(&'b self, query: &PurposedSelectQuery) -> Result<teaql_data_service::QueryStream<'b, DataServiceError<Self::Error>>, DataServiceError<Self::Error>> {
        teaql_runtime::EntityDataService::fetch_stream(self, query).await
    }
}

impl<'a, E> TeaqlEntityRepository for teaql_runtime::EntityDataService<'a, E>
where
    E: teaql_data_service::QueryExecutor + teaql_data_service::MutationExecutor + teaql_data_service::StreamQueryExecutor + Send + Sync,
{
    async fn fetch_enhanced_entities<T>(&self, query: &PurposedSelectQuery) -> Result<SmartList<T>, DataServiceError<Self::Error>>
    where
        T: teaql_core::Entity,
    {
        teaql_runtime::EntityDataService::fetch_enhanced_entities(self, query).await
    }

    async fn fetch_enhanced_entities_with_relation_aggregates<T>(
        &self,
        query: &PurposedSelectQuery,
        relation_aggregates: &[RuntimeRelationAggregate],
    ) -> Result<SmartList<T>, DataServiceError<Self::Error>>
    where
        T: teaql_core::Entity,
    {
        teaql_runtime::EntityDataService::fetch_enhanced_entities_with_relation_aggregates(
            self,
            query,
            relation_aggregates,
        ).await
    }

    async fn fetch_enhanced_entities_with_relation_aggregates_owned<T>(
        &self,
        query: PurposedSelectQuery,
        relation_aggregates: &[RuntimeRelationAggregate],
    ) -> Result<SmartList<T>, DataServiceError<Self::Error>>
    where
        T: teaql_core::Entity,
    {
        teaql_runtime::EntityDataService::fetch_enhanced_entities_with_relation_aggregates_owned(
            self,
            query,
            relation_aggregates,
        ).await
    }

}

pub type TeaqlDataServiceError<R> = DataServiceError<<R as TeaqlQueryRepository>::Error>;

pub(crate) fn authorize_query(mut query: SelectQuery) -> Result<PurposedSelectQuery, RuntimeError> {
    if query.comment.as_deref().map(str::trim).filter(|value| !value.is_empty()).is_none() {
        return Err(teaql_core::RequestIntentError {
            request_kind: teaql_core::RequestKind::Query,
            field: "comment",
        }.into());
    }
    let purpose_index = query
        .trace_chain
        .iter()
        .rposition(|node| node.kind == teaql_core::TraceKind::Purpose)
        .ok_or_else(|| teaql_core::RequestIntentError {
            request_kind: teaql_core::RequestKind::Query,
            field: "purpose",
        })?;
    let purpose = query.trace_chain.remove(purpose_index).comment;
    if purpose.trim().is_empty() {
        return Err(teaql_core::RequestIntentError {
            request_kind: teaql_core::RequestKind::Query,
            field: "purpose",
        }.into());
    }
    Ok(PurposedSelectQuery::new(query, purpose))
}

// A precise list count is neither a rounded decimal nor a multi-row projection.
pub(crate) fn exact_list_count(rows: &[CompactRow], alias: &str) -> Result<u64, RuntimeError> {
    let value = if rows.len() == 1 { rows[0].get(alias) } else { None };
    value.filter(|value| match value {
        teaql_core::Value::Decimal(number) => number.fract().is_zero(),
        _ => true,
    }).and_then(teaql_core::Value::try_u64)
        .ok_or_else(|| RuntimeError::Graph("list count must be one exact non-negative integer".into()))
}

pub trait TeaqlRuntime: Sync {
    fn user_context(&self) -> &UserContext;

    fn save_audited_entity<'a, T>(
        &'a self,
        audited: teaql_core::Audited<T>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<T, RuntimeError>> + Send + 'a>>
    where
        T: teaql_runtime::LedgerEntity + Send + 'static;

    fn fetch_entity_smart_list<'a, T>(
        &'a self,
        entity: &'static str,
        query: PurposedSelectQuery,
        relation_aggregates: Vec<RuntimeRelationAggregate>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<SmartList<T>, RuntimeError>> + Send + 'a>>
    where
        T: teaql_core::Entity + Send + 'a;

    fn fetch_compact_smart_list<'a>(
        &'a self,
        entity: &'static str,
        query: &'a PurposedSelectQuery,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<SmartList<CompactRow>, RuntimeError>> + Send + 'a>>;

    fn fetch_compact_rows<'a>(
        &'a self,
        entity: &'static str,
        query: &'a PurposedSelectQuery,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<CompactRow>, RuntimeError>> + Send + 'a>>;

    fn fetch_entity_stream<'a, T>(
        &'a self,
        entity: &'static str,
        query: PurposedSelectQuery,
    ) -> TeaqlEntityStream<'a, T, RuntimeError>
    where
        T: teaql_core::Entity + Send + 'a;

    fn fetch_facet_smart_list<'a>(
        &'a self,
        entity: &'a str,
        query: &'a PurposedSelectQuery,
        relation_aggregates: &'a [RuntimeRelationAggregate],
        trace_context: Vec<teaql_core::TraceNode>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<SmartList<CompactRow>, RuntimeError>> + Send + 'a>>;
}

/// Internal trait for repository access. Application code should not use this trait directly.
#[doc(hidden)]
pub trait AuditedSave<'a, C>
where
    C: TeaqlRuntime + ?Sized + 'a,
{
    type Error;
    type Entity;
    fn save(self, context: &'a C) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Self::Entity, Self::Error>> + Send + '_>>;
}



pub trait TeaqlRepositoryProvider: TeaqlRuntime {
    type RetailGroupRepository<'a>: TeaqlEntityRepository + 'a
    where
        Self: 'a;

    fn retail_group_repository(&self) -> Result<Self::RetailGroupRepository<'_>, ContextError>;
    type SalesRegionRepository<'a>: TeaqlEntityRepository + 'a
    where
        Self: 'a;

    fn sales_region_repository(&self) -> Result<Self::SalesRegionRepository<'_>, ContextError>;
    type RetailStoreRepository<'a>: TeaqlEntityRepository + 'a
    where
        Self: 'a;

    fn retail_store_repository(&self) -> Result<Self::RetailStoreRepository<'_>, ContextError>;
    type MemberAccountRepository<'a>: TeaqlEntityRepository + 'a
    where
        Self: 'a;

    fn member_account_repository(&self) -> Result<Self::MemberAccountRepository<'_>, ContextError>;
    type ProductCategoryRepository<'a>: TeaqlEntityRepository + 'a
    where
        Self: 'a;

    fn product_category_repository(&self) -> Result<Self::ProductCategoryRepository<'_>, ContextError>;
    type StockItemRepository<'a>: TeaqlEntityRepository + 'a
    where
        Self: 'a;

    fn stock_item_repository(&self) -> Result<Self::StockItemRepository<'_>, ContextError>;
    type SalesChannelRepository<'a>: TeaqlEntityRepository + 'a
    where
        Self: 'a;

    fn sales_channel_repository(&self) -> Result<Self::SalesChannelRepository<'_>, ContextError>;
    type OrderStatusRepository<'a>: TeaqlEntityRepository + 'a
    where
        Self: 'a;

    fn order_status_repository(&self) -> Result<Self::OrderStatusRepository<'_>, ContextError>;
    type SalesOrderRepository<'a>: TeaqlEntityRepository + 'a
    where
        Self: 'a;

    fn sales_order_repository(&self) -> Result<Self::SalesOrderRepository<'_>, ContextError>;
    type SalesLineRepository<'a>: TeaqlEntityRepository + 'a
    where
        Self: 'a;

    fn sales_line_repository(&self) -> Result<Self::SalesLineRepository<'_>, ContextError>;
    type RefundStatusRepository<'a>: TeaqlEntityRepository + 'a
    where
        Self: 'a;

    fn refund_status_repository(&self) -> Result<Self::RefundStatusRepository<'_>, ContextError>;
    type ReturnCreditRepository<'a>: TeaqlEntityRepository + 'a
    where
        Self: 'a;

    fn return_credit_repository(&self) -> Result<Self::ReturnCreditRepository<'_>, ContextError>;
}

impl TeaqlRuntime for teaql_runtime::UserContext {
    fn user_context(&self) -> &UserContext {
        self
    }

    fn save_audited_entity<'a, T>(
        &'a self,
        audited: teaql_core::Audited<T>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<T, RuntimeError>> + Send + 'a>>
    where
        T: teaql_runtime::LedgerEntity + Send + 'static,
    {
        Box::pin(teaql_runtime::save_audited_ledger_entity(audited, self))
    }

    fn fetch_entity_smart_list<'a, T>(
        &'a self,
        entity: &'static str,
        query: PurposedSelectQuery,
        relation_aggregates: Vec<RuntimeRelationAggregate>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<SmartList<T>, RuntimeError>> + Send + 'a>>
    where
        T: teaql_core::Entity + Send + 'a,
    {
        Box::pin(async move {
            self.entity_data_service::<crate::runtime::DataServiceExecutor>(entity)
                .map_err(|error| RuntimeError::Graph(error.to_string()))?
                .fetch_enhanced_entities_with_relation_aggregates_owned(
                    query,
                    &relation_aggregates,
                )
                .await
                .map_err(|error| RuntimeError::Graph(error.to_string()))
        })
    }

    fn fetch_compact_smart_list<'a>(
        &'a self,
        entity: &'static str,
        query: &'a PurposedSelectQuery,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<SmartList<CompactRow>, RuntimeError>> + Send + 'a>> {
        Box::pin(async move {
            self.entity_data_service::<crate::runtime::DataServiceExecutor>(entity)
                .map_err(|error| RuntimeError::Graph(error.to_string()))?
                .fetch_smart_list(query)
                .await
                .map_err(|error| RuntimeError::Graph(error.to_string()))
        })
    }

    fn fetch_compact_rows<'a>(
        &'a self,
        entity: &'static str,
        query: &'a PurposedSelectQuery,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<CompactRow>, RuntimeError>> + Send + 'a>> {
        Box::pin(async move {
            self.entity_data_service::<crate::runtime::DataServiceExecutor>(entity)
                .map_err(|error| RuntimeError::Graph(error.to_string()))?
                .fetch_all(query)
                .await
                .map_err(|error| RuntimeError::Graph(error.to_string()))
        })
    }

    fn fetch_entity_stream<'a, T>(
        &'a self,
        entity: &'static str,
        query: PurposedSelectQuery,
    ) -> TeaqlEntityStream<'a, T, RuntimeError>
    where
        T: teaql_core::Entity + Send + 'a,
    {
        Box::pin(async_stream::try_stream! {
            use futures_util::StreamExt;
            let repository = self.entity_data_service::<crate::runtime::DataServiceExecutor>(entity)
                .map_err(|error| RuntimeError::Graph(error.to_string()))?;
            let mut chunks = repository.fetch_stream(&query).await
                .map_err(|error| RuntimeError::Graph(error.to_string()))?;
            let root = teaql_runtime::EntityRuntimeState::default();
            while let Some(chunk) = chunks.next().await {
                let rows = chunk.map_err(|error| RuntimeError::Graph(error.to_string()))?.rows;
                for entity in teaql_runtime::decode_compact_rows_with_read_metadata::<T>(rows, &root)
                    .map_err(|error| RuntimeError::Graph(error.to_string()))? {
                    yield entity;
                }
            }
        })
    }

    fn fetch_facet_smart_list<'a>(
        &'a self,
        entity: &'a str,
        query: &'a PurposedSelectQuery,
        relation_aggregates: &'a [RuntimeRelationAggregate],
        trace_context: Vec<teaql_core::TraceNode>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<SmartList<CompactRow>, RuntimeError>> + Send + 'a>> {
        Box::pin(async move {
            self.entity_data_service::<crate::runtime::DataServiceExecutor>(entity)
                .map_err(|err| RuntimeError::Graph(err.to_string()))?
                .with_trace_context(trace_context)
                .fetch_smart_list_with_relation_aggregates(query, relation_aggregates)
                .await
                .map_err(|err| RuntimeError::Graph(err.to_string()))
        })
    }
}

impl TeaqlRepositoryProvider for teaql_runtime::UserContext {
    type RetailGroupRepository<'a> = teaql_runtime::EntityDataService<'a, crate::runtime::DataServiceExecutor>
    where
        Self: 'a;

    fn retail_group_repository(&self) -> Result<Self::RetailGroupRepository<'_>, ContextError> {
        self.entity_data_service::<crate::runtime::DataServiceExecutor>("RetailGroup")
    }

    type SalesRegionRepository<'a> = teaql_runtime::EntityDataService<'a, crate::runtime::DataServiceExecutor>
    where
        Self: 'a;

    fn sales_region_repository(&self) -> Result<Self::SalesRegionRepository<'_>, ContextError> {
        self.entity_data_service::<crate::runtime::DataServiceExecutor>("SalesRegion")
    }

    type RetailStoreRepository<'a> = teaql_runtime::EntityDataService<'a, crate::runtime::DataServiceExecutor>
    where
        Self: 'a;

    fn retail_store_repository(&self) -> Result<Self::RetailStoreRepository<'_>, ContextError> {
        self.entity_data_service::<crate::runtime::DataServiceExecutor>("RetailStore")
    }

    type MemberAccountRepository<'a> = teaql_runtime::EntityDataService<'a, crate::runtime::DataServiceExecutor>
    where
        Self: 'a;

    fn member_account_repository(&self) -> Result<Self::MemberAccountRepository<'_>, ContextError> {
        self.entity_data_service::<crate::runtime::DataServiceExecutor>("MemberAccount")
    }

    type ProductCategoryRepository<'a> = teaql_runtime::EntityDataService<'a, crate::runtime::DataServiceExecutor>
    where
        Self: 'a;

    fn product_category_repository(&self) -> Result<Self::ProductCategoryRepository<'_>, ContextError> {
        self.entity_data_service::<crate::runtime::DataServiceExecutor>("ProductCategory")
    }

    type StockItemRepository<'a> = teaql_runtime::EntityDataService<'a, crate::runtime::DataServiceExecutor>
    where
        Self: 'a;

    fn stock_item_repository(&self) -> Result<Self::StockItemRepository<'_>, ContextError> {
        self.entity_data_service::<crate::runtime::DataServiceExecutor>("StockItem")
    }

    type SalesChannelRepository<'a> = teaql_runtime::EntityDataService<'a, crate::runtime::DataServiceExecutor>
    where
        Self: 'a;

    fn sales_channel_repository(&self) -> Result<Self::SalesChannelRepository<'_>, ContextError> {
        self.entity_data_service::<crate::runtime::DataServiceExecutor>("SalesChannel")
    }

    type OrderStatusRepository<'a> = teaql_runtime::EntityDataService<'a, crate::runtime::DataServiceExecutor>
    where
        Self: 'a;

    fn order_status_repository(&self) -> Result<Self::OrderStatusRepository<'_>, ContextError> {
        self.entity_data_service::<crate::runtime::DataServiceExecutor>("OrderStatus")
    }

    type SalesOrderRepository<'a> = teaql_runtime::EntityDataService<'a, crate::runtime::DataServiceExecutor>
    where
        Self: 'a;

    fn sales_order_repository(&self) -> Result<Self::SalesOrderRepository<'_>, ContextError> {
        self.entity_data_service::<crate::runtime::DataServiceExecutor>("SalesOrder")
    }

    type SalesLineRepository<'a> = teaql_runtime::EntityDataService<'a, crate::runtime::DataServiceExecutor>
    where
        Self: 'a;

    fn sales_line_repository(&self) -> Result<Self::SalesLineRepository<'_>, ContextError> {
        self.entity_data_service::<crate::runtime::DataServiceExecutor>("SalesLine")
    }

    type RefundStatusRepository<'a> = teaql_runtime::EntityDataService<'a, crate::runtime::DataServiceExecutor>
    where
        Self: 'a;

    fn refund_status_repository(&self) -> Result<Self::RefundStatusRepository<'_>, ContextError> {
        self.entity_data_service::<crate::runtime::DataServiceExecutor>("RefundStatus")
    }

    type ReturnCreditRepository<'a> = teaql_runtime::EntityDataService<'a, crate::runtime::DataServiceExecutor>
    where
        Self: 'a;

    fn return_credit_repository(&self) -> Result<Self::ReturnCreditRepository<'_>, ContextError> {
        self.entity_data_service::<crate::runtime::DataServiceExecutor>("ReturnCredit")
    }
}

impl<'transaction> TeaqlRuntime
    for teaql_runtime::TransactionScope<'transaction, crate::runtime::DataServiceExecutor>
where
    for<'scope> <crate::runtime::DataServiceExecutor as teaql_data_service::TransactionExecutor>::Tx<'scope>:
        teaql_data_service::QueryExecutor
        + teaql_data_service::MutationExecutor
        + teaql_data_service::StreamQueryExecutor
        + Send
        + Sync,
{
    fn user_context(&self) -> &UserContext {
        self.context()
    }

    fn save_audited_entity<'a, T>(
        &'a self,
        audited: teaql_core::Audited<T>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<T, RuntimeError>> + Send + 'a>>
    where
        T: teaql_runtime::LedgerEntity + Send + 'static,
    {
        Box::pin(self.save_audited(audited))
    }

    fn fetch_entity_smart_list<'a, T>(
        &'a self,
        entity: &'static str,
        query: PurposedSelectQuery,
        relation_aggregates: Vec<RuntimeRelationAggregate>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<SmartList<T>, RuntimeError>> + Send + 'a>>
    where
        T: teaql_core::Entity + Send + 'a,
    {
        Box::pin(async move {
            self.entity_data_service(entity)
                .map_err(|error| RuntimeError::Graph(error.to_string()))?
                .fetch_enhanced_entities_with_relation_aggregates_owned(
                    query,
                    &relation_aggregates,
                )
                .await
                .map_err(|error| RuntimeError::Graph(error.to_string()))
        })
    }

    fn fetch_compact_smart_list<'a>(
        &'a self,
        entity: &'static str,
        query: &'a PurposedSelectQuery,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<SmartList<CompactRow>, RuntimeError>> + Send + 'a>> {
        Box::pin(async move {
            self.entity_data_service(entity)
                .map_err(|error| RuntimeError::Graph(error.to_string()))?
                .fetch_smart_list(query)
                .await
                .map_err(|error| RuntimeError::Graph(error.to_string()))
        })
    }

    fn fetch_compact_rows<'a>(
        &'a self,
        entity: &'static str,
        query: &'a PurposedSelectQuery,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<CompactRow>, RuntimeError>> + Send + 'a>> {
        Box::pin(async move {
            self.entity_data_service(entity)
                .map_err(|error| RuntimeError::Graph(error.to_string()))?
                .fetch_all(query)
                .await
                .map_err(|error| RuntimeError::Graph(error.to_string()))
        })
    }

    fn fetch_entity_stream<'a, T>(
        &'a self,
        entity: &'static str,
        query: PurposedSelectQuery,
    ) -> TeaqlEntityStream<'a, T, RuntimeError>
    where
        T: teaql_core::Entity + Send + 'a,
    {
        Box::pin(async_stream::try_stream! {
            use futures_util::StreamExt;
            let repository = self.entity_data_service(entity)
                .map_err(|error| RuntimeError::Graph(error.to_string()))?;
            let mut chunks = repository.fetch_stream(&query).await
                .map_err(|error| RuntimeError::Graph(error.to_string()))?;
            let root = teaql_runtime::EntityRuntimeState::default();
            while let Some(chunk) = chunks.next().await {
                let rows = chunk.map_err(|error| RuntimeError::Graph(error.to_string()))?.rows;
                for entity in teaql_runtime::decode_compact_rows_with_read_metadata::<T>(rows, &root)
                    .map_err(|error| RuntimeError::Graph(error.to_string()))? {
                    yield entity;
                }
            }
        })
    }

    fn fetch_facet_smart_list<'a>(
        &'a self,
        entity: &'a str,
        query: &'a PurposedSelectQuery,
        relation_aggregates: &'a [RuntimeRelationAggregate],
        trace_context: Vec<teaql_core::TraceNode>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<SmartList<CompactRow>, RuntimeError>> + Send + 'a>> {
        Box::pin(async move {
            self.entity_data_service(entity)
                .map_err(|err| RuntimeError::Graph(err.to_string()))?
                .with_trace_context(trace_context)
                .fetch_smart_list_with_relation_aggregates(query, relation_aggregates)
                .await
                .map_err(|err| RuntimeError::Graph(err.to_string()))
        })
    }
}

// Provider wiring only: ownership, defaults, facet recursion and evidence are
// implemented once by teaql-runtime, not copied into a generated library.
struct GeneratedFacetAdapter<'a, C: ?Sized>(&'a C);

impl<C: TeaqlRuntime + ?Sized> teaql_runtime::TeaqlRuntime for GeneratedFacetAdapter<'_, C> {
    fn user_context(&self) -> &UserContext { self.0.user_context() }

    async fn fetch_facet_smart_list(&self, entity: &str, query: &PurposedSelectQuery,
        relation_aggregates: &[RuntimeRelationAggregate], trace_context: Vec<teaql_core::TraceNode>)
        -> Result<SmartList<CompactRow>, RuntimeError> {
        self.0.fetch_facet_smart_list(entity, query, relation_aggregates, trace_context).await
    }
}

pub(crate) async fn execute_facets<C>(
    context: &C,
    outer_query: &SelectQuery,
    options: &QueryOptions,
) -> Result<BTreeMap<String, SmartList<CompactRow>>, RuntimeError>
where
    C: TeaqlRuntime + ?Sized,
{
    teaql_runtime::execute_facets(&GeneratedFacetAdapter(context), outer_query, options).await
}

pub(crate) fn restrict_facet_to_outer_query<C>(
    context: &C,
    mut selection: QuerySelection,
    outer_query: &SelectQuery,
    relation_name: &str,
) -> Result<QuerySelection, RuntimeError>
where
    C: TeaqlRuntime + ?Sized,
{
    teaql_runtime::restrict_facet_to_outer_query(&GeneratedFacetAdapter(context), selection, outer_query, relation_name)
}
