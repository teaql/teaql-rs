use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use teaql_core::{
    Aggregate, AggregateFunction, BinaryOp, CompactRow, DeleteCommand, Entity, Expr, ExprFunction,
    InsertCommand, RecoverCommand, RelationAggregate, SelectQuery, SmartList, SortDirection,
    UpdateCommand, Value,
};

use crate::data_service::default_aggregate_value;
use crate::{DataServiceError, InMemoryMetadataStore, MetadataStore, RuntimeError};

#[derive(Debug)]
pub enum MemoryDataServiceError {
    Poisoned,
    UnsupportedExpression(String),
    UnsupportedAggregate(String),
}

impl std::fmt::Display for MemoryDataServiceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Poisoned => write!(f, "memory data service lock poisoned"),
            Self::UnsupportedExpression(message) => {
                write!(f, "unsupported memory expression: {message}")
            }
            Self::UnsupportedAggregate(message) => {
                write!(f, "unsupported memory aggregate: {message}")
            }
        }
    }
}

impl std::error::Error for MemoryDataServiceError {}

#[derive(Debug, Clone)]
pub struct MemoryDataService<M = InMemoryMetadataStore> {
    metadata: M,
    data: Arc<Mutex<BTreeMap<String, Vec<CompactRow>>>>,
}

impl<M> MemoryDataService<M>
where
    M: MetadataStore,
{
    pub fn new(metadata: M) -> Self {
        Self {
            metadata,
            data: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    pub fn with_rows<R>(mut self, entity: impl Into<String>, rows: Vec<R>) -> Self
    where
        R: Into<CompactRow>,
    {
        self.seed(entity, rows);
        self
    }

    pub fn seed<R>(&mut self, entity: impl Into<String>, rows: Vec<R>)
    where
        R: Into<CompactRow>,
    {
        if let Ok(mut data) = self.data.lock() {
            data.insert(entity.into(), rows.into_iter().map(Into::into).collect());
        }
    }

    pub fn fetch_all(
        &self,
        query: &SelectQuery,
    ) -> Result<Vec<CompactRow>, DataServiceError<MemoryDataServiceError>> {
        self.require_entity(&query.entity)?;
        let data = self
            .data
            .lock()
            .map_err(|_| DataServiceError::Executor(MemoryDataServiceError::Poisoned))?;
        let mut rows = data.get(&query.entity).cloned().unwrap_or_default();
        drop(data);

        if let Some(filter) = &query.filter {
            rows = rows
                .into_iter()
                .filter_map(|row| match eval_filter(filter, &row) {
                    Ok(true) => Some(Ok(row)),
                    Ok(false) => None,
                    Err(err) => Some(Err(err)),
                })
                .collect::<Result<Vec<_>, _>>()
                .map_err(DataServiceError::Executor)?;
        }

        if !query.aggregates.is_empty() {
            return aggregate_rows(query, &rows).map_err(DataServiceError::Executor);
        }

        apply_ordering(&mut rows, query);
        rows = apply_slice(rows, query);
        if !query.projection.is_empty() || !query.expr_projection.is_empty() {
            rows = rows
                .into_iter()
                .map(|row| project_row(row, query))
                .collect::<Result<Vec<_>, _>>()
                .map_err(DataServiceError::Executor)?;
        }
        Ok(rows)
    }

    pub fn fetch_smart_list(
        &self,
        query: &SelectQuery,
    ) -> Result<SmartList<CompactRow>, DataServiceError<MemoryDataServiceError>> {
        self.fetch_all(query).map(SmartList::from)
    }

    pub fn fetch_entities<T>(
        &self,
        query: &SelectQuery,
    ) -> Result<SmartList<T>, DataServiceError<MemoryDataServiceError>>
    where
        T: Entity,
    {
        self.fetch_all(query)?
            .into_iter()
            .map(T::from_compact_row)
            .collect::<Result<Vec<_>, _>>()
            .map(SmartList::from)
            .map_err(DataServiceError::Entity)
    }

    pub fn fetch_all_with_relation_aggregates(
        &self,
        query: &SelectQuery,
        relation_aggregates: &[RelationAggregate],
    ) -> Result<Vec<CompactRow>, DataServiceError<MemoryDataServiceError>> {
        let mut rows = self.fetch_all(query)?;
        self.enhance_relation_aggregates(&query.entity, &mut rows, relation_aggregates)?;
        Ok(rows)
    }

    pub fn fetch_smart_list_with_relation_aggregates(
        &self,
        query: &SelectQuery,
        relation_aggregates: &[RelationAggregate],
    ) -> Result<SmartList<CompactRow>, DataServiceError<MemoryDataServiceError>> {
        self.fetch_all_with_relation_aggregates(query, relation_aggregates)
            .map(SmartList::from)
    }

    pub fn fetch_entities_with_relation_aggregates<T>(
        &self,
        query: &SelectQuery,
        relation_aggregates: &[RelationAggregate],
    ) -> Result<SmartList<T>, DataServiceError<MemoryDataServiceError>>
    where
        T: Entity,
    {
        self.fetch_all_with_relation_aggregates(query, relation_aggregates)?
            .into_iter()
            .map(T::from_compact_row)
            .collect::<Result<Vec<_>, _>>()
            .map(SmartList::from)
            .map_err(DataServiceError::Entity)
    }

    pub fn enhance_relation_aggregates(
        &self,
        parent_entity: &str,
        parent_rows: &mut [CompactRow],
        relation_aggregates: &[RelationAggregate],
    ) -> Result<(), DataServiceError<MemoryDataServiceError>> {
        for aggregate in relation_aggregates {
            self.enhance_relation_aggregate(parent_entity, parent_rows, aggregate)?;
        }
        Ok(())
    }

    fn enhance_relation_aggregate(
        &self,
        parent_entity: &str,
        parent_rows: &mut [CompactRow],
        aggregate: &RelationAggregate,
    ) -> Result<(), DataServiceError<MemoryDataServiceError>> {
        let descriptor = self.metadata.entity(parent_entity).ok_or_else(|| {
            DataServiceError::Runtime(RuntimeError::MissingEntity(parent_entity.to_owned()))
        })?;

        let relation = descriptor
            .relation_by_name(&aggregate.relation_name)
            .ok_or_else(|| {
                DataServiceError::Runtime(RuntimeError::MissingRelation {
                    entity: parent_entity.to_owned(),
                    relation: aggregate.relation_name.clone(),
                })
            })?;

        let ids = parent_rows
            .iter()
            .filter_map(|row| row.get(&relation.local_key).cloned())
            .collect::<Vec<_>>();

        if ids.is_empty() {
            let value = default_aggregate_value(aggregate);
            for parent in parent_rows.iter_mut() {
                parent.insert(aggregate.alias.clone(), value.clone());
            }
            return Ok(());
        }

        let mut query = aggregate.query.clone();
        query.entity = relation.target_entity.clone();
        query.projection.clear();
        query.expr_projection.clear();
        query.order_by.clear();
        query.slice = None;
        query.relations.clear();
        if query.aggregates.is_empty() {
            let alias = aggregate_alias(aggregate.single_result, &aggregate.alias);
            query = query.aggregate(Aggregate::count(alias));
        }
        if !query
            .group_by
            .iter()
            .any(|field| field == &relation.foreign_key)
        {
            query = query.group_by(relation.foreign_key.clone());
        }
        query = query.and_filter(Expr::in_list(relation.foreign_key.clone(), ids));

        let aggregate_rows = self.fetch_all(&query)?;

        let mut buckets: BTreeMap<String, Vec<CompactRow>> = BTreeMap::new();
        for mut row in aggregate_rows {
            if let Some(key) = row.remove(&relation.foreign_key) {
                let bucket_key = local_graph_identity_key(&key);
                buckets.entry(bucket_key).or_default().push(row);
            }
        }

        for parent in parent_rows {
            let value = parent
                .get(&relation.local_key)
                .and_then(|local_value| buckets.get(&local_graph_identity_key(local_value)))
                .map(|rows| local_relation_aggregate_value(rows, aggregate))
                .unwrap_or_else(|| default_aggregate_value(aggregate));
            parent.insert(aggregate.alias.clone(), value);
        }

        Ok(())
    }

    pub fn insert(
        &self,
        command: &InsertCommand,
    ) -> Result<u64, DataServiceError<MemoryDataServiceError>> {
        self.require_entity(&command.entity)?;
        let mut data = self
            .data
            .lock()
            .map_err(|_| DataServiceError::Executor(MemoryDataServiceError::Poisoned))?;
        data.entry(command.entity.clone())
            .or_default()
            .push(CompactRow::from_map(command.values.clone().into()));
        Ok(1)
    }

    pub fn update(
        &self,
        command: &UpdateCommand,
    ) -> Result<u64, DataServiceError<MemoryDataServiceError>> {
        let (id_property, version_property) = self.id_and_version_properties(&command.entity)?;
        let next_version =
            crate::mutation_version::updated(&command.entity, command.expected_version)
                .map_err(DataServiceError::Runtime)?;
        let mut data = self
            .data
            .lock()
            .map_err(|_| DataServiceError::Executor(MemoryDataServiceError::Poisoned))?;
        let rows = data.entry(command.entity.clone()).or_default();
        let row = match rows
            .iter_mut()
            .find(|row| row.get(id_property) == Some(&command.id))
        {
            Some(row) => row,
            _ => {
                return self.maybe_optimistic_conflict(
                    command.expected_version,
                    &command.entity,
                    &command.id,
                );
            }
        };

        if let Some(expected) = command.expected_version {
            if row.get(version_property) != Some(&Value::I64(expected)) {
                return Err(DataServiceError::Runtime(
                    RuntimeError::OptimisticLockConflict {
                        entity: command.entity.clone(),
                        id: format!("{:?}", command.id),
                    },
                ));
            }
            row.insert(
                version_property.to_owned(),
                Value::I64(next_version.unwrap()),
            );
        }

        for (key, value) in &command.values {
            if next_version.is_some() && key == version_property {
                continue;
            }
            row.insert(key.clone(), value.clone());
        }
        Ok(1)
    }

    pub fn delete(
        &self,
        command: &DeleteCommand,
    ) -> Result<u64, DataServiceError<MemoryDataServiceError>> {
        let (id_property, version_property) = self.id_and_version_properties(&command.entity)?;
        let next_version = match command.soft_delete {
            true => crate::mutation_version::deleted(&command.entity, command.expected_version)
                .map_err(DataServiceError::Runtime)?,
            false => None,
        };
        let mut data = self
            .data
            .lock()
            .map_err(|_| DataServiceError::Executor(MemoryDataServiceError::Poisoned))?;
        let rows = data.entry(command.entity.clone()).or_default();
        let index = match rows
            .iter()
            .position(|row| row.get(id_property) == Some(&command.id))
        {
            Some(index) => index,
            _ => {
                return self.maybe_optimistic_conflict(
                    command.expected_version,
                    &command.entity,
                    &command.id,
                );
            }
        };

        if let Some(expected_version) = command.expected_version
            && rows[index].get(version_property) != Some(&Value::I64(expected_version))
        {
            return Err(DataServiceError::Runtime(
                RuntimeError::OptimisticLockConflict {
                    entity: command.entity.clone(),
                    id: format!("{:?}", command.id),
                },
            ));
        }

        match command.soft_delete {
            true => {
                if command.expected_version.is_none()
                    && !read_i64(rows[index].get(version_property))
                        .is_some_and(|version| version > 0)
                {
                    return Ok(0);
                }
                rows[index].insert(
                    version_property.to_owned(),
                    Value::I64(next_version.unwrap_or(-1)),
                );
            }
            false => {
                rows.remove(index);
            }
        }
        Ok(1)
    }

    pub fn recover(
        &self,
        command: &RecoverCommand,
    ) -> Result<u64, DataServiceError<MemoryDataServiceError>> {
        let (id_property, version_property) = self.id_and_version_properties(&command.entity)?;
        let next_version =
            crate::mutation_version::recovered(&command.entity, command.expected_version)
                .map_err(DataServiceError::Runtime)?;
        let mut data = self
            .data
            .lock()
            .map_err(|_| DataServiceError::Executor(MemoryDataServiceError::Poisoned))?;
        let rows = data.entry(command.entity.clone()).or_default();
        let row = match rows
            .iter_mut()
            .find(|row| row.get(id_property) == Some(&command.id))
        {
            Some(row) => row,
            _ => {
                return Err(DataServiceError::Runtime(
                    RuntimeError::OptimisticLockConflict {
                        entity: command.entity.clone(),
                        id: format!("{:?}", command.id),
                    },
                ));
            }
        };

        if row.get(version_property) != Some(&Value::I64(command.expected_version)) {
            return Err(DataServiceError::Runtime(
                RuntimeError::OptimisticLockConflict {
                    entity: command.entity.clone(),
                    id: format!("{:?}", command.id),
                },
            ));
        }

        for field in command.values.keys() {
            if field == id_property || field == version_property {
                return Err(DataServiceError::Runtime(RuntimeError::Graph(
                    "recovery cannot change identity or supply its successor version".into(),
                )));
            }
        }
        row.extend(CompactRow::from_map(command.values.clone().into()));
        row.insert(version_property.to_owned(), Value::I64(next_version));
        Ok(1)
    }

    fn require_entity(&self, entity: &str) -> Result<(), DataServiceError<MemoryDataServiceError>> {
        self.metadata.entity(entity).map(|_| ()).ok_or_else(|| {
            DataServiceError::Runtime(RuntimeError::MissingEntity(entity.to_owned()))
        })
    }

    fn id_and_version_properties(
        &self,
        entity: &str,
    ) -> Result<(&str, &str), DataServiceError<MemoryDataServiceError>> {
        let descriptor = self.metadata.entity(entity).ok_or_else(|| {
            DataServiceError::Runtime(RuntimeError::MissingEntity(entity.to_owned()))
        })?;
        let id = descriptor
            .id_property()
            .map(|property| property.name.as_str())
            .unwrap_or("id");
        let version = descriptor
            .version_property()
            .map(|property| property.name.as_str())
            .unwrap_or("version");
        Ok((id, version))
    }

    fn maybe_optimistic_conflict(
        &self,
        expected_version: Option<i64>,
        entity: &str,
        id: &Value,
    ) -> Result<u64, DataServiceError<MemoryDataServiceError>> {
        if expected_version.is_none() {
            return Ok(0);
        }
        Err(DataServiceError::Runtime(
            RuntimeError::OptimisticLockConflict {
                entity: entity.to_owned(),
                id: format!("{id:?}"),
            },
        ))
    }
}

fn aggregate_alias(single_result: bool, alias: &str) -> String {
    if single_result {
        return alias.to_owned();
    }
    "count".to_owned()
}

fn local_relation_aggregate_value(rows: &[CompactRow], aggregate: &RelationAggregate) -> Value {
    if aggregate.single_result {
        return rows
            .first()
            .map(local_single_relation_aggregate_value)
            .unwrap_or_else(|| default_aggregate_value(aggregate));
    }
    Value::List(
        rows.iter()
            .cloned()
            .map(|row| Value::object(row.into_map()))
            .collect(),
    )
}

fn local_single_relation_aggregate_value(row: &CompactRow) -> Value {
    match row.len() {
        1 => row.values().next().cloned().unwrap_or(Value::Null),
        _ => Value::object(row.clone().into_map()),
    }
}

fn eval_filter(expr: &Expr, row: &CompactRow) -> Result<bool, MemoryDataServiceError> {
    match expr {
        Expr::Column(_) | Expr::Value(_) | Expr::LikePattern { .. } | Expr::Function { .. } => {
            value_truthy(&eval_value(expr, row)?)
        }
        Expr::Binary { left, op, right } => {
            let left = eval_value(left, row)?;
            let right = eval_value(right, row)?;
            eval_binary(&left, *op, &right)
        }
        Expr::SubQuery { .. } => Err(MemoryDataServiceError::UnsupportedExpression(
            "subquery filters require a SQL executor".to_owned(),
        )),
        Expr::Between { expr, lower, upper } => {
            let value = eval_value(expr, row)?;
            let lower = eval_value(lower, row)?;
            let upper = eval_value(upper, row)?;
            Ok(compare_values(&value, &lower) != Some(Ordering::Less)
                && compare_values(&value, &upper) != Some(Ordering::Greater))
        }
        Expr::IsNull(expr) => Ok(matches!(eval_value(expr, row)?, Value::Null)),
        Expr::IsNotNull(expr) => Ok(!matches!(eval_value(expr, row)?, Value::Null)),
        Expr::And(parts) => {
            for part in parts {
                if !eval_filter(part, row)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        Expr::Or(parts) => {
            for part in parts {
                if eval_filter(part, row)? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        Expr::Not(expr) => Ok(!eval_filter(expr, row)?),
    }
}

fn eval_value(expr: &Expr, row: &CompactRow) -> Result<Value, MemoryDataServiceError> {
    match expr {
        Expr::Column(column) => Ok(row.get(column).cloned().unwrap_or(Value::Null)),
        Expr::Value(value) => Ok(value.clone()),
        Expr::LikePattern { pattern, .. } => Ok(Value::from(pattern.clone())),
        Expr::Function { function, args } => eval_function(*function, args, row),
        other => Err(MemoryDataServiceError::UnsupportedExpression(format!(
            "cannot evaluate {other:?} as a scalar value"
        ))),
    }
}

fn eval_function(
    function: ExprFunction,
    args: &[Expr],
    row: &CompactRow,
) -> Result<Value, MemoryDataServiceError> {
    match function {
        ExprFunction::Identity => {
            let argument = match args {
                [argument] => argument,
                _ => {
                    return Err(MemoryDataServiceError::UnsupportedExpression(
                        "IDENTITY expects exactly one argument".into(),
                    ));
                }
            };
            eval_value(argument, row)
        }
        ExprFunction::Soundex => {
            let arg = match args {
                [arg] => arg,
                _ => {
                    return Err(MemoryDataServiceError::UnsupportedExpression(
                        "SOUNDEX expects exactly one argument".to_owned(),
                    ));
                }
            };
            match eval_value(arg, row)? {
                Value::Text(value) => Ok(Value::Text(soundex(&value))),
                Value::Null => Ok(Value::Null),
                other => Err(MemoryDataServiceError::UnsupportedExpression(format!(
                    "SOUNDEX expects text, got {other:?}"
                ))),
            }
        }
        ExprFunction::Gbk => {
            let arg = match args {
                [arg] => arg,
                _ => {
                    return Err(MemoryDataServiceError::UnsupportedExpression(
                        "GBK expects exactly one argument".to_owned(),
                    ));
                }
            };
            eval_value(arg, row)
        }
        other => Err(MemoryDataServiceError::UnsupportedExpression(format!(
            "function {other:?} is only supported by SQL execution"
        ))),
    }
}

fn eval_binary(left: &Value, op: BinaryOp, right: &Value) -> Result<bool, MemoryDataServiceError> {
    match op {
        BinaryOp::Eq => Ok(values_equal(left, right)),
        BinaryOp::Ne => Ok(!values_equal(left, right)),
        BinaryOp::Gt => Ok(compare_values(left, right) == Some(Ordering::Greater)),
        BinaryOp::Gte => Ok(matches!(
            compare_values(left, right),
            Some(Ordering::Greater | Ordering::Equal)
        )),
        BinaryOp::Lt => Ok(compare_values(left, right) == Some(Ordering::Less)),
        BinaryOp::Lte => Ok(matches!(
            compare_values(left, right),
            Some(Ordering::Less | Ordering::Equal)
        )),
        BinaryOp::Like => match (left, right) {
            (Value::Text(value), Value::Text(pattern)) => Ok(like_matches(value, pattern)),
            _ => Ok(false),
        },
        BinaryOp::NotLike => match (left, right) {
            (Value::Text(value), Value::Text(pattern)) => Ok(!like_matches(value, pattern)),
            _ => Ok(true),
        },
        BinaryOp::In | BinaryOp::InLarge => match right {
            Value::List(values) => Ok(values.iter().any(|value| values_equal(left, value))),
            _ => Err(MemoryDataServiceError::UnsupportedExpression(
                "IN expects a list value".to_owned(),
            )),
        },
        BinaryOp::NotIn | BinaryOp::NotInLarge => match right {
            Value::List(values) => Ok(!values.iter().any(|value| values_equal(left, value))),
            _ => Err(MemoryDataServiceError::UnsupportedExpression(
                "NOT IN expects a list value".to_owned(),
            )),
        },
    }
}

fn value_truthy(value: &Value) -> Result<bool, MemoryDataServiceError> {
    match value {
        Value::Bool(value) => Ok(*value),
        Value::Null => Ok(false),
        other => Err(MemoryDataServiceError::UnsupportedExpression(format!(
            "non-boolean expression result: {other:?}"
        ))),
    }
}

fn values_equal(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::I64(left), Value::U64(right)) if *left >= 0 => *left as u64 == *right,
        (Value::U64(left), Value::I64(right)) if *right >= 0 => *left == *right as u64,
        _ => left == right,
    }
}

fn compare_values(left: &Value, right: &Value) -> Option<Ordering> {
    match (left, right) {
        (Value::I64(left), Value::I64(right)) => Some(left.cmp(right)),
        (Value::U64(left), Value::U64(right)) => Some(left.cmp(right)),
        (Value::I64(left), Value::U64(right)) if *left >= 0 => Some((*left as u64).cmp(right)),
        (Value::U64(left), Value::I64(right)) if *right >= 0 => Some(left.cmp(&(*right as u64))),
        (Value::F64(left), Value::F64(right)) => left.partial_cmp(right),
        (Value::Decimal(left), Value::Decimal(right)) => Some(left.cmp(right)),
        (Value::Text(left), Value::Text(right)) => Some(left.cmp(right)),
        (Value::Date(left), Value::Date(right)) => Some(left.cmp(right)),
        (Value::Timestamp(left), Value::Timestamp(right)) => Some(left.cmp(right)),
        _ => None,
    }
}

fn like_matches(value: &str, pattern: &str) -> bool {
    if pattern == "%" {
        return true;
    }
    match (pattern.strip_prefix('%'), pattern.strip_suffix('%')) {
        (Some(inner), Some(_)) if pattern.len() >= 2 => value.contains(&inner[..inner.len() - 1]),
        (Some(suffix), None) => value.ends_with(suffix),
        (None, Some(prefix)) => value.starts_with(prefix),
        _ => value == pattern,
    }
}

fn soundex(value: &str) -> String {
    let mut letters = value
        .chars()
        .filter(|ch| ch.is_ascii_alphabetic())
        .map(|ch| ch.to_ascii_uppercase());
    let first = match letters.next() {
        Some(first) => first,
        _ => {
            return "0000".to_owned();
        }
    };

    let mut output = String::with_capacity(4);
    output.push(first);
    let mut previous_code = soundex_code(first);

    for ch in letters {
        let code = soundex_code(ch);
        if code != '0' && code != previous_code {
            output.push(code);
            if output.len() == 4 {
                return output;
            }
        }
        previous_code = code;
    }

    while output.len() < 4 {
        output.push('0');
    }
    output
}

fn soundex_code(ch: char) -> char {
    match ch {
        'B' | 'F' | 'P' | 'V' => '1',
        'C' | 'G' | 'J' | 'K' | 'Q' | 'S' | 'X' | 'Z' => '2',
        'D' | 'T' => '3',
        'L' => '4',
        'M' | 'N' => '5',
        'R' => '6',
        _ => '0',
    }
}

fn apply_ordering(rows: &mut [CompactRow], query: &SelectQuery) {
    for order in query.order_by.iter().rev() {
        rows.sort_by(|left, right| {
            let resolve = |row: &CompactRow| -> Option<Value> {
                match &order.expr {
                    Some(expr) => eval_value(expr, row).ok(),
                    None => row.get(&order.field).cloned(),
                }
            };
            let left_value = resolve(left);
            let right_value = resolve(right);
            let ordering = match (left_value.as_ref(), right_value.as_ref()) {
                (Some(left), Some(right)) => compare_values(left, right).unwrap_or(Ordering::Equal),
                (None, Some(_)) => Ordering::Less,
                (Some(_), None) => Ordering::Greater,
                (None, None) => Ordering::Equal,
            };
            match order.direction {
                SortDirection::Asc => ordering,
                SortDirection::Desc => ordering.reverse(),
            }
        });
    }
}

fn apply_slice(rows: Vec<CompactRow>, query: &SelectQuery) -> Vec<CompactRow> {
    let slice = match query.slice {
        Some(slice) => slice,
        _ => {
            return rows;
        }
    };
    let offset = usize::try_from(slice.offset).unwrap_or(usize::MAX);
    let limit = slice
        .limit
        .and_then(|limit| usize::try_from(limit).ok())
        .unwrap_or(usize::MAX);
    rows.into_iter().skip(offset).take(limit).collect()
}

fn project_row(row: CompactRow, query: &SelectQuery) -> Result<CompactRow, MemoryDataServiceError> {
    let mut output: BTreeMap<String, Value> = query
        .projection
        .iter()
        .filter_map(|field| row.get(field).cloned().map(|value| (field.clone(), value)))
        .collect();
    for projection in &query.expr_projection {
        output.insert(
            projection.alias.clone(),
            eval_value(&projection.expr, &row)?,
        );
    }
    Ok(CompactRow::from_map(output))
}

fn aggregate_rows(
    query: &SelectQuery,
    rows: &[CompactRow],
) -> Result<Vec<CompactRow>, MemoryDataServiceError> {
    let mut groups: BTreeMap<Vec<String>, Vec<&CompactRow>> = BTreeMap::new();
    match query.group_by.is_empty() {
        true => {
            groups.insert(Vec::new(), rows.iter().collect());
        }
        false => {
            for row in rows {
                let key = query
                    .group_by
                    .iter()
                    .map(|field| row.get(field).map(value_key).unwrap_or_default())
                    .collect::<Vec<_>>();
                groups.entry(key).or_default().push(row);
            }
        }
    }

    let rows = groups
        .into_values()
        .map(|rows| {
            let mut output = BTreeMap::new();
            if let Some(first) = rows.first() {
                for field in &query.group_by {
                    if let Some(value) = first.get(field) {
                        output.insert(field.clone(), value.clone());
                    }
                }
            }
            for aggregate in &query.aggregates {
                let value = match aggregate.function {
                    AggregateFunction::Count => count_rows(&rows, &aggregate.field),
                    AggregateFunction::CountDistinct => {
                        crate::inmemory_engine::count_distinct_values(
                            rows.iter().filter_map(|row| row.get(&aggregate.field)),
                        )
                    }
                    AggregateFunction::Sum => numeric_sum(&rows, &aggregate.field)?,
                    AggregateFunction::Avg => numeric_avg(&rows, &aggregate.field)?,
                    AggregateFunction::Min => min_max(&rows, &aggregate.field, false)?,
                    AggregateFunction::Max => min_max(&rows, &aggregate.field, true)?,
                    AggregateFunction::Stddev => numeric_stddev(&rows, &aggregate.field, true)?,
                    AggregateFunction::StddevPop => numeric_stddev(&rows, &aggregate.field, false)?,
                    AggregateFunction::VarSamp => numeric_variance(&rows, &aggregate.field, true)?,
                    AggregateFunction::VarPop => numeric_variance(&rows, &aggregate.field, false)?,
                    AggregateFunction::BitAnd => {
                        bit_aggregate(&rows, &aggregate.field, BitOp::And)?
                    }
                    AggregateFunction::BitOr => bit_aggregate(&rows, &aggregate.field, BitOp::Or)?,
                    AggregateFunction::BitXor => {
                        bit_aggregate(&rows, &aggregate.field, BitOp::Xor)?
                    }
                };
                output.insert(aggregate.alias.clone(), value);
            }
            let mut output = CompactRow::from_map(output);
            for projection in &query.expr_projection {
                let value = eval_value(&projection.expr, &output)?;
                output.insert(projection.alias.clone(), value);
            }
            Ok(output)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let having = match &query.having {
        Some(having) => having,
        _ => {
            return Ok(rows);
        }
    };
    rows.into_iter()
        .filter_map(|row| match eval_filter(having, &row) {
            Ok(true) => Some(Ok(row)),
            Ok(false) => None,
            Err(err) => Some(Err(err)),
        })
        .collect()
}

/// Count rows, treating `"*"` as counting all rows and other fields as counting non-null values.
fn count_rows(rows: &[&CompactRow], field: &str) -> Value {
    let count = match field {
        "*" => rows.len(),
        _ => rows
            .iter()
            .filter(|row| !matches!(row.get(field), None | Some(Value::Null)))
            .count(),
    };
    Value::U64(count as u64)
}

fn numeric_sum(rows: &[&CompactRow], field: &str) -> Result<Value, MemoryDataServiceError> {
    let mut decimal_sum = Decimal::ZERO;
    let mut integer_sum: i128 = 0;
    let mut saw_decimal = false;
    let mut saw_value = false;
    for value in rows.iter().filter_map(|row| row.get(field)) {
        if matches!(value, Value::Null) {
            continue;
        }
        saw_value = true;
        match value {
            Value::I64(value) => {
                integer_sum += i128::from(*value);
                decimal_sum += Decimal::from(*value);
            }
            Value::U64(value) => {
                integer_sum += i128::from(*value);
                decimal_sum += Decimal::from(*value);
            }
            Value::F64(value) => {
                saw_decimal = true;
                decimal_sum += decimal_from_f64(*value);
            }
            Value::Decimal(value) => {
                saw_decimal = true;
                decimal_sum += *value;
            }
            Value::Null => {}
            other => {
                return Err(MemoryDataServiceError::UnsupportedAggregate(format!(
                    "SUM does not support {other:?}"
                )));
            }
        }
    }
    if !saw_value {
        return Ok(Value::Null);
    }
    match (saw_decimal, integer_sum >= 0) {
        (true, _) => Ok(Value::Decimal(decimal_sum)),
        (_, true) => Ok(Value::U64(integer_sum as u64)),
        _ => Ok(Value::I64(integer_sum as i64)),
    }
}

fn numeric_avg(rows: &[&CompactRow], field: &str) -> Result<Value, MemoryDataServiceError> {
    let mut sum = Decimal::ZERO;
    let mut count: u64 = 0;
    for value in rows.iter().filter_map(|row| row.get(field)) {
        match value {
            Value::I64(value) => {
                sum += Decimal::from(*value);
                count += 1;
            }
            Value::U64(value) => {
                sum += Decimal::from(*value);
                count += 1;
            }
            Value::F64(value) => {
                sum += decimal_from_f64(*value);
                count += 1;
            }
            Value::Decimal(value) => {
                sum += *value;
                count += 1;
            }
            Value::Null => {}
            other => {
                return Err(MemoryDataServiceError::UnsupportedAggregate(format!(
                    "AVG does not support {other:?}"
                )));
            }
        }
    }
    if count == 0 {
        return Ok(Value::Null);
    }
    Ok(Value::Decimal(sum / Decimal::from(count)))
}

fn decimal_from_f64(value: f64) -> Decimal {
    Decimal::from_f64_retain(value).unwrap_or(Decimal::ZERO)
}

fn numeric_values(rows: &[&CompactRow], field: &str) -> Result<Vec<f64>, MemoryDataServiceError> {
    rows.iter()
        .filter_map(|row| row.get(field))
        .filter(|value| !matches!(value, Value::Null))
        .map(|value| match value {
            Value::I64(value) => Ok(*value as f64),
            Value::U64(value) => Ok(*value as f64),
            Value::F64(value) => Ok(*value),
            Value::Decimal(value) => value.to_f64().ok_or_else(|| {
                MemoryDataServiceError::UnsupportedAggregate(format!(
                    "cannot convert decimal {value} to f64 for statistical aggregate"
                ))
            }),
            other => Err(MemoryDataServiceError::UnsupportedAggregate(format!(
                "numeric aggregate does not support {other:?}"
            ))),
        })
        .collect()
}

fn numeric_variance(
    rows: &[&CompactRow],
    field: &str,
    sample: bool,
) -> Result<Value, MemoryDataServiceError> {
    let values = numeric_values(rows, field)?;
    let count = values.len();
    if count == 0 || (sample && count < 2) {
        return Ok(Value::Null);
    }
    let mean = values.iter().sum::<f64>() / count as f64;
    let sum = values
        .iter()
        .map(|value| {
            let diff = value - mean;
            diff * diff
        })
        .sum::<f64>();
    let denominator = (count - usize::from(sample)) as f64;
    Ok(Value::Decimal(decimal_from_f64(sum / denominator)))
}

fn numeric_stddev(
    rows: &[&CompactRow],
    field: &str,
    sample: bool,
) -> Result<Value, MemoryDataServiceError> {
    Ok(match numeric_variance(rows, field, sample)? {
        Value::Decimal(value) => {
            Value::Decimal(decimal_from_f64(value.to_f64().unwrap_or(0.0).sqrt()))
        }
        Value::Null => Value::Null,
        other => other,
    })
}

#[derive(Debug, Clone, Copy)]
enum BitOp {
    And,
    Or,
    Xor,
}

fn bit_aggregate(
    rows: &[&CompactRow],
    field: &str,
    op: BitOp,
) -> Result<Value, MemoryDataServiceError> {
    let mut selected: Option<i64> = None;
    for value in rows.iter().filter_map(|row| row.get(field)) {
        let value = match value {
            Value::I64(value) => *value,
            Value::U64(value) => i64::try_from(*value).map_err(|_| {
                MemoryDataServiceError::UnsupportedAggregate(format!(
                    "BIT aggregate u64 {value} exceeds i64 range"
                ))
            })?,
            Value::Null => continue,
            other => {
                return Err(MemoryDataServiceError::UnsupportedAggregate(format!(
                    "BIT aggregate does not support {other:?}"
                )));
            }
        };
        selected = Some(match (selected, op) {
            (None, _) => value,
            (Some(current), BitOp::And) => current & value,
            (Some(current), BitOp::Or) => current | value,
            (Some(current), BitOp::Xor) => current ^ value,
        });
    }
    Ok(selected.map(Value::I64).unwrap_or(Value::Null))
}

fn min_max(rows: &[&CompactRow], field: &str, max: bool) -> Result<Value, MemoryDataServiceError> {
    let mut selected: Option<Value> = None;
    for value in rows.iter().filter_map(|row| row.get(field)) {
        if matches!(value, Value::Null) {
            continue;
        }
        match &selected {
            None => selected = Some(value.clone()),
            Some(current) => {
                let ordering = match compare_values(value, current) {
                    Some(ordering) => ordering,
                    _ => {
                        return Err(MemoryDataServiceError::UnsupportedAggregate(format!(
                            "MIN/MAX does not support {value:?}"
                        )));
                    }
                };
                if (max && ordering == Ordering::Greater) || (!max && ordering == Ordering::Less) {
                    selected = Some(value.clone());
                }
            }
        }
    }
    Ok(selected.unwrap_or(Value::Null))
}

fn value_key(value: &Value) -> String {
    match value {
        Value::Null => "null".to_owned(),
        Value::Bool(value) => format!("b:{value}"),
        Value::I64(value) => format!("i:{value}"),
        Value::U64(value) => format!("u:{value}"),
        Value::F64(value) => format!("f:{value}"),
        Value::Decimal(value) => format!("d:{value}"),
        Value::Text(value) => format!("t:{value}"),
        Value::Binary(value) => format!("binary:{value:02x?}"),
        Value::Json(value) => format!("j:{value}"),
        Value::Date(value) => format!("d:{value}"),
        Value::Timestamp(value) => format!("ts:{}", value.0),
        Value::Object(_) => "object".to_owned(),
        Value::List(_) => "list".to_owned(),
        Value::TypedNull(_) => "null".to_owned(),
    }
}

fn read_i64(value: Option<&Value>) -> Option<i64> {
    match value {
        Some(Value::I64(value)) => Some(*value),
        _ => None,
    }
}

fn local_graph_identity_key(value: &Value) -> String {
    match value {
        Value::I64(val) if *val >= 0 => format!("u:{}", *val as u64),
        Value::U64(val) => format!("u:{val}"),
        Value::Null => "null".to_owned(),
        Value::Bool(v) => format!("b:{v}"),
        Value::I64(v) => format!("i:{v}"),
        Value::F64(v) => format!("f:{v}"),
        Value::Decimal(v) => format!("d:{v}"),
        Value::Text(v) => format!("t:{v}"),
        Value::Binary(v) => format!("binary:{v:02x?}"),
        Value::Json(v) => format!("j:{v}"),
        Value::Date(v) => format!("d:{v}"),
        Value::Timestamp(v) => format!("ts:{}", v.0),
        Value::Object(_) => "o".to_owned(),
        Value::List(_) => "l".to_owned(),
        Value::TypedNull(_) => "null".to_owned(),
    }
}

#[cfg(test)]
mod version_lifecycle_tests {
    use super::*;
    use teaql_core::{DataType, EntityDescriptor, PropertyDescriptor};

    fn service(version: i64) -> MemoryDataService {
        let metadata = InMemoryMetadataStore::new().with_entity(
            EntityDescriptor::new("LifecycleProbe")
                .property(PropertyDescriptor::new("id", DataType::U64).id())
                .property(PropertyDescriptor::new("version", DataType::I64).version())
                .property(PropertyDescriptor::new("name", DataType::Text)),
        );
        MemoryDataService::new(metadata).with_rows(
            "LifecycleProbe",
            vec![CompactRow::from_map(BTreeMap::from([
                ("id".into(), Value::U64(1)),
                ("version".into(), Value::I64(version)),
                ("name".into(), Value::from("original")),
            ]))],
        )
    }

    fn original(service: &MemoryDataService, version: i64) {
        let rows = service
            .fetch_all(
                &SelectQuery::new("LifecycleProbe")
                    .limit(1)
                    .comment("Inspect rejected lifecycle state")
                    .purpose("Assert no in-memory mutation"),
            )
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get("version"), Some(&Value::I64(version)));
        assert_eq!(rows[0].get("name"), Some(&Value::from("original")));
    }

    #[test]
    fn version_lifecycle_memory_update_exhaustion_does_not_poison_or_mutate() {
        let service = service(i64::MAX);
        assert!(
            service
                .update(
                    &UpdateCommand::new("LifecycleProbe", 1_u64)
                        .expected_version(i64::MAX)
                        .value("name", "changed")
                )
                .is_err()
        );
        original(&service, i64::MAX);
    }

    #[test]
    fn version_lifecycle_memory_update_rejects_non_live_versions() {
        for version in [i64::MIN, -902, -1, 0] {
            let service = service(version);
            assert!(
                service
                    .update(
                        &UpdateCommand::new("LifecycleProbe", 1_u64)
                            .expected_version(version)
                            .value("name", "changed")
                    )
                    .is_err()
            );
            original(&service, version);
        }
    }

    #[test]
    fn version_lifecycle_memory_recovery_exhaustion_does_not_poison_or_mutate() {
        for version in [i64::MIN, i64::MIN + 1] {
            let service = service(version);
            assert!(
                service
                    .recover(&RecoverCommand::new("LifecycleProbe", 1_u64, version))
                    .is_err()
            );
            original(&service, version);
        }
    }

    #[test]
    fn version_lifecycle_memory_recovery_rejects_non_tombstones() {
        for version in [0, 1, i64::MAX] {
            let service = service(version);
            assert!(
                service
                    .recover(&RecoverCommand::new("LifecycleProbe", 1_u64, version))
                    .is_err()
            );
            original(&service, version);
        }
    }

    #[test]
    fn version_lifecycle_memory_repeated_deletion_rejects_before_mutation() {
        let service = service(-902);
        assert!(
            service
                .delete(&DeleteCommand::new("LifecycleProbe", 1_u64).expected_version(-902))
                .is_err()
        );
        original(&service, -902);
        assert_eq!(
            service
                .delete(&DeleteCommand::new("LifecycleProbe", 1_u64))
                .unwrap(),
            0
        );
        original(&service, -902);
    }

    #[test]
    fn version_lifecycle_memory_maximum_live_version_deletes_exactly() {
        let service = service(i64::MAX);
        assert_eq!(
            service
                .delete(&DeleteCommand::new("LifecycleProbe", 1_u64).expected_version(i64::MAX))
                .unwrap(),
            1
        );
        original(&service, i64::MIN);
        assert_eq!(
            service
                .delete(
                    &DeleteCommand::new("LifecycleProbe", 1_u64)
                        .expected_version(i64::MIN)
                        .hard_delete()
                )
                .unwrap(),
            1
        );
    }

    #[test]
    fn version_lifecycle_memory_legal_update_ignores_payload_version_override() {
        let service = service(i64::MAX - 1);
        assert_eq!(
            service
                .update(
                    &UpdateCommand::new("LifecycleProbe", 1_u64)
                        .expected_version(i64::MAX - 1)
                        .value("version", -999_i64)
                )
                .unwrap(),
            1
        );
        original(&service, i64::MAX);
    }

    #[test]
    fn version_lifecycle_memory_representable_recovery_keeps_the_last_live_version() {
        let service = service(i64::MIN + 2);
        assert_eq!(
            service
                .recover(&RecoverCommand::new("LifecycleProbe", 1_u64, i64::MIN + 2))
                .unwrap(),
            1
        );
        original(&service, i64::MAX);
    }
}

#[cfg(test)]
mod empty_aggregate_tests {
    use super::*;

    fn row(value: Value) -> CompactRow {
        CompactRow::from_map(BTreeMap::from([("amount".into(), value)]))
    }

    #[test]
    fn empty_aggregate_scalar_null_and_zero_are_distinct() {
        for (values, count, sum) in [
            (vec![], 0, Value::Null),
            (vec![Value::Null, Value::Null], 0, Value::Null),
            (
                vec![Value::Null, Value::I64(2), Value::I64(-1)],
                2,
                Value::U64(1),
            ),
            (vec![Value::I64(4), Value::I64(-4)], 2, Value::U64(0)),
        ] {
            let rows: Vec<_> = values.into_iter().map(row).collect();
            let query = SelectQuery::new("Line")
                .aggregate(Aggregate::count("count"))
                .aggregate(Aggregate::count_field("amount", "countValue"))
                .aggregate(Aggregate::sum("amount", "sum"));
            let result = aggregate_rows(&query, &rows).unwrap();
            assert_eq!(result.len(), 1);
            assert_eq!(result[0].get("count"), Some(&Value::U64(rows.len() as u64)));
            assert_eq!(result[0].get("countValue"), Some(&Value::U64(count)));
            assert_eq!(result[0].get("sum"), Some(&sum));
            let json = Value::object(result[0].clone().into_map()).to_json_value();
            assert!(json.as_object().unwrap().contains_key("sum"));
            assert_eq!(json["sum"].is_null(), sum == Value::Null);
            if sum == Value::Null {
                let fallback = result[0].get("sum").and_then(Value::try_i64).unwrap_or(0);
                assert_eq!(fallback, 0);
                assert_eq!(result[0].get("sum"), Some(&Value::Null));
            }
        }
        let grouped = SelectQuery::new("Line")
            .group_by("amount")
            .aggregate(Aggregate::sum("amount", "sum"));
        assert!(aggregate_rows(&grouped, &[]).unwrap().is_empty());
    }

    #[test]
    fn empty_aggregate_memory_relation_bucket_preserves_present_null() {
        use teaql_core::{DataType, EntityDescriptor, PropertyDescriptor, RelationDescriptor};
        let metadata = InMemoryMetadataStore::new()
            .with_entity(
                EntityDescriptor::new("Owner")
                    .property(PropertyDescriptor::new("id", DataType::U64).id())
                    .relation(
                        RelationDescriptor::new("lines", "Line")
                            .local_key("id")
                            .foreign_key("owner")
                            .many(),
                    ),
            )
            .with_entity(
                EntityDescriptor::new("Line")
                    .property(PropertyDescriptor::new("owner", DataType::U64))
                    .property(PropertyDescriptor::new("amount", DataType::I64)),
            );
        let service = MemoryDataService::new(metadata)
            .with_rows(
                "Owner",
                (1..=3)
                    .map(|id| CompactRow::from_map(BTreeMap::from([("id".into(), Value::U64(id))])))
                    .collect(),
            )
            .with_rows(
                "Line",
                vec![
                    CompactRow::from_map(BTreeMap::from([
                        ("owner".into(), Value::U64(1)),
                        ("amount".into(), Value::Null),
                    ])),
                    CompactRow::from_map(BTreeMap::from([
                        ("owner".into(), Value::U64(2)),
                        ("amount".into(), Value::I64(0)),
                    ])),
                ],
            );
        let rows = service
            .fetch_all_with_relation_aggregates(
                &SelectQuery::new("Owner"),
                &[
                    RelationAggregate::new(
                        "lines",
                        "total",
                        SelectQuery::new("Line").aggregate(Aggregate::sum("amount", "sum")),
                        true,
                    ),
                    RelationAggregate::new("lines", "count", SelectQuery::new("Line"), true),
                ],
            )
            .unwrap();
        assert_eq!(rows[0].get("total"), Some(&Value::Null));
        assert_eq!(rows[1].get("total"), Some(&Value::U64(0)));
        assert_eq!(rows[2].get("total"), Some(&Value::Null));
        assert_eq!(rows[2].get("count"), Some(&Value::U64(0)));
    }
}

#[cfg(test)]
mod like_provenance_tests {
    use super::*;

    #[test]
    fn identity_keeps_exact_values_in_both_memory_evaluators() {
        let decimal: teaql_core::Decimal = "12345678901234567890.12345678".parse().unwrap();
        for value in [
            Value::I64(9_007_199_254_740_993),
            Value::U64(u64::MAX),
            Value::Decimal(decimal),
            Value::Bool(true),
            Value::from("unmodified"),
            Value::Null,
            Value::TypedNull(teaql_core::DataType::Text),
        ] {
            let row = CompactRow::from_map(BTreeMap::from([("value".into(), value.clone())]));
            let expression = Expr::identity(Expr::column("value"));
            assert_eq!(eval_value(&expression, &row).unwrap(), value);
            assert_eq!(
                crate::inmemory_engine::ExprEvaluator::resolve(&expression, &row),
                value
            );
        }
        let empty = CompactRow::from_map(BTreeMap::new());
        for value in [false, true] {
            let expression = Expr::identity(Expr::value(value));
            assert_eq!(eval_filter(&expression, &empty).unwrap(), value);
            assert_eq!(
                crate::inmemory_engine::ExprEvaluator::eval(&expression, &empty),
                value
            );
        }
    }

    #[test]
    fn identity_rejects_wrong_arity_without_echoing_values() {
        let row = CompactRow::from_map(BTreeMap::new());
        for args in [
            vec![],
            vec![Expr::value("secret-a"), Expr::value("secret-b")],
        ] {
            let error = eval_value(&Expr::function(ExprFunction::Identity, args), &row)
                .unwrap_err()
                .to_string();
            assert!(error.contains("IDENTITY expects exactly one argument"));
            assert!(!error.contains("secret"));
        }
    }

    #[test]
    fn both_memory_evaluators_use_unchanged_typed_like_patterns() {
        let row = CompactRow::from_map(BTreeMap::from([("name".into(), Value::from("teaql"))]));
        for (typed, raw) in [
            (Expr::contain("name", "ea"), Expr::like("name", "%ea%")),
            (
                Expr::not_contain("name", "ea"),
                Expr::not_like("name", "%ea%"),
            ),
            (Expr::begin_with("name", "tea"), Expr::like("name", "tea%")),
            (
                Expr::not_begin_with("name", "tea"),
                Expr::not_like("name", "tea%"),
            ),
            (Expr::end_with("name", "ql"), Expr::like("name", "%ql")),
            (
                Expr::not_end_with("name", "ql"),
                Expr::not_like("name", "%ql"),
            ),
        ] {
            assert_eq!(
                eval_filter(&typed, &row).unwrap(),
                eval_filter(&raw, &row).unwrap()
            );
            assert_eq!(
                crate::inmemory_engine::ExprEvaluator::eval(&typed, &row),
                crate::inmemory_engine::ExprEvaluator::eval(&raw, &row)
            );
        }
    }
}
