use teaql_core::Expr;

use crate::*;

pub struct PurposedQuery<T> {
    pub inner: T,
    pub purpose: String,
}

impl<T> PurposedQuery<T> {
    pub fn new(inner: T, purpose: impl Into<String>) -> Self {
        let purpose = purpose.into();
        assert!(!purpose.trim().is_empty(), "{}", teaql_core::RequestIntentError {
            request_kind: teaql_core::RequestKind::Query,
            field: "purpose",
        });
        Self { inner, purpose }
    }
}

pub struct Q;

impl Q {
    pub fn retail_groups() -> RetailGroupRequest {
        RetailGroupRequest::new()
            .select_self()
            .and_filter(Expr::gt("version", 0_i64))
    }

    pub fn retail_groups_minimal() -> RetailGroupRequest {
        RetailGroupRequest::new()
            .and_filter(Expr::gt("version", 0_i64))
    }

    pub fn retail_groups_with_children() -> RetailGroupRequest {
        RetailGroupRequest::new()
            .unlimited()
            .select_self_fields()
            .enhance_children_if_needed()
    }



    pub fn sales_regions() -> SalesRegionRequest {
        SalesRegionRequest::new()
            .select_self()
            .and_filter(Expr::gt("version", 0_i64))
    }

    pub fn sales_regions_minimal() -> SalesRegionRequest {
        SalesRegionRequest::new()
            .and_filter(Expr::gt("version", 0_i64))
    }

    pub fn sales_regions_with_children() -> SalesRegionRequest {
        SalesRegionRequest::new()
            .unlimited()
            .select_self_fields()
            .enhance_children_if_needed()
    }



    pub fn retail_stores() -> RetailStoreRequest {
        RetailStoreRequest::new()
            .select_self()
            .and_filter(Expr::gt("version", 0_i64))
    }

    pub fn retail_stores_minimal() -> RetailStoreRequest {
        RetailStoreRequest::new()
            .and_filter(Expr::gt("version", 0_i64))
    }

    pub fn retail_stores_with_children() -> RetailStoreRequest {
        RetailStoreRequest::new()
            .unlimited()
            .select_self_fields()
            .enhance_children_if_needed()
    }



    pub fn member_accounts() -> MemberAccountRequest {
        MemberAccountRequest::new()
            .select_self()
            .and_filter(Expr::gt("version", 0_i64))
    }

    pub fn member_accounts_minimal() -> MemberAccountRequest {
        MemberAccountRequest::new()
            .and_filter(Expr::gt("version", 0_i64))
    }

    pub fn member_accounts_with_children() -> MemberAccountRequest {
        MemberAccountRequest::new()
            .unlimited()
            .select_self_fields()
            .enhance_children_if_needed()
    }



    pub fn product_categories() -> ProductCategoryRequest {
        ProductCategoryRequest::new()
            .select_self()
            .and_filter(Expr::gt("version", 0_i64))
    }

    pub fn product_categories_minimal() -> ProductCategoryRequest {
        ProductCategoryRequest::new()
            .and_filter(Expr::gt("version", 0_i64))
    }

    pub fn product_categories_with_children() -> ProductCategoryRequest {
        ProductCategoryRequest::new()
            .unlimited()
            .select_self_fields()
            .enhance_children_if_needed()
    }



    pub fn stock_items() -> StockItemRequest {
        StockItemRequest::new()
            .select_self()
            .and_filter(Expr::gt("version", 0_i64))
    }

    pub fn stock_items_minimal() -> StockItemRequest {
        StockItemRequest::new()
            .and_filter(Expr::gt("version", 0_i64))
    }

    pub fn stock_items_with_children() -> StockItemRequest {
        StockItemRequest::new()
            .unlimited()
            .select_self_fields()
            .enhance_children_if_needed()
    }



    pub fn sales_channels() -> SalesChannelRequest {
        SalesChannelRequest::new()
            .select_self()
            .and_filter(Expr::gt("version", 0_i64))
    }

    pub fn sales_channels_minimal() -> SalesChannelRequest {
        SalesChannelRequest::new()
            .and_filter(Expr::gt("version", 0_i64))
    }

    pub fn sales_channels_with_children() -> SalesChannelRequest {
        SalesChannelRequest::new()
            .unlimited()
            .select_self_fields()
            .enhance_children_if_needed()
    }



    pub fn order_statuses() -> OrderStatusRequest {
        OrderStatusRequest::new()
            .select_self()
            .and_filter(Expr::gt("version", 0_i64))
    }

    pub fn order_statuses_minimal() -> OrderStatusRequest {
        OrderStatusRequest::new()
            .and_filter(Expr::gt("version", 0_i64))
    }

    pub fn order_statuses_with_children() -> OrderStatusRequest {
        OrderStatusRequest::new()
            .unlimited()
            .select_self_fields()
            .enhance_children_if_needed()
    }



    pub fn sales_orders() -> SalesOrderRequest {
        SalesOrderRequest::new()
            .select_self()
            .and_filter(Expr::gt("version", 0_i64))
    }

    pub fn sales_orders_minimal() -> SalesOrderRequest {
        SalesOrderRequest::new()
            .and_filter(Expr::gt("version", 0_i64))
    }

    pub fn sales_orders_with_children() -> SalesOrderRequest {
        SalesOrderRequest::new()
            .unlimited()
            .select_self_fields()
            .enhance_children_if_needed()
    }



    pub fn sales_lines() -> SalesLineRequest {
        SalesLineRequest::new()
            .select_self()
            .and_filter(Expr::gt("version", 0_i64))
    }

    pub fn sales_lines_minimal() -> SalesLineRequest {
        SalesLineRequest::new()
            .and_filter(Expr::gt("version", 0_i64))
    }

    pub fn sales_lines_with_children() -> SalesLineRequest {
        SalesLineRequest::new()
            .unlimited()
            .select_self_fields()
            .enhance_children_if_needed()
    }



    pub fn refund_statuses() -> RefundStatusRequest {
        RefundStatusRequest::new()
            .select_self()
            .and_filter(Expr::gt("version", 0_i64))
    }

    pub fn refund_statuses_minimal() -> RefundStatusRequest {
        RefundStatusRequest::new()
            .and_filter(Expr::gt("version", 0_i64))
    }

    pub fn refund_statuses_with_children() -> RefundStatusRequest {
        RefundStatusRequest::new()
            .unlimited()
            .select_self_fields()
            .enhance_children_if_needed()
    }



    pub fn return_credits() -> ReturnCreditRequest {
        ReturnCreditRequest::new()
            .select_self()
            .and_filter(Expr::gt("version", 0_i64))
    }

    pub fn return_credits_minimal() -> ReturnCreditRequest {
        ReturnCreditRequest::new()
            .and_filter(Expr::gt("version", 0_i64))
    }

    pub fn return_credits_with_children() -> ReturnCreditRequest {
        ReturnCreditRequest::new()
            .unlimited()
            .select_self_fields()
            .enhance_children_if_needed()
    }


}