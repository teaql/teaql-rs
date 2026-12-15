//! SQL lowering for metadata-bound layered statistics. Each measure owner is
//! deduplicated at entity identity + final dimensions before aggregation. In
//! particular AVG is computed from source observations, never group averages.

use std::collections::{BTreeMap, BTreeSet};
use teaql_core::aggregation_plan::StatisticalPlan;
use teaql_core::{
    AggregateFunction, CompactRow, DataType, EntityDescriptor, Expr, PropertyDescriptor,
    SelectQuery, Value,
};

use crate::{CompiledQuery, SqlBindings, SqlCompileError, SqlDialect};

/// Compile a complete population join, then one aggregate CTE per measure
/// owner. Result columns use stable internal labels (`__teaql_dN`,
/// `__teaql_mN`); the plan supplies their logical, possibly nested paths.
///
/// Unsupported post-aggregation layer shapes fail explicitly rather than
/// silently applying pre-aggregation pagination or dropping predicates.
pub fn compile_statistical_plan(
    dialect: &(impl SqlDialect + ?Sized),
    plan: &StatisticalPlan,
) -> Result<CompiledQuery, SqlCompileError> {
    let metadata = plan
        .layers
        .iter()
        .map(|layer| {
            (
                layer.descriptor.name.clone(),
                std::sync::Arc::new(layer.descriptor.clone()),
            )
        })
        .collect();
    compile_statistical_plan_with_metadata(dialect, plan, std::sync::Arc::new(metadata))
}

pub(crate) fn compile_statistical_plan_with_metadata(
    dialect: &(impl SqlDialect + ?Sized),
    plan: &StatisticalPlan,
    metadata: std::sync::Arc<crate::bindings::CompilationMetadata>,
) -> Result<CompiledQuery, SqlCompileError> {
    let mut params = SqlBindings::new();
    params.metadata = Some(metadata);
    let sql = compile_statistical_plan_sql(dialect, plan, &mut params)?;
    Ok(CompiledQuery {
        sql,
        log_context: params.log_context(dialect.kind()),
        params: params.into_values(),
        comment: plan.layers[0].request.comment.clone(),
    })
}

/// Reuse the enclosing statement's parameter numbering and masking provenance.
pub(crate) fn compile_statistical_plan_sql(
    dialect: &(impl SqlDialect + ?Sized),
    plan: &StatisticalPlan,
    params: &mut SqlBindings,
) -> Result<String, SqlCompileError> {
    let invalid = |message: &str| SqlCompileError::InvalidFunctionArguments(message.to_owned());
    let root = match plan.layers.first() {
        Some(root) => root,
        _ => {
            return Err(invalid("empty statistical plan"));
        }
    };
    if plan.dimensions.is_empty() && plan.measures.is_empty() {
        return Err(invalid(
            "statistical plan has neither dimensions nor measures",
        ));
    }
    let q = |name: &str| dialect.quote_ident(name);
    let mut ctes = Vec::new();
    for (index, layer) in plan.layers.iter().enumerate() {
        let request = &layer.request;
        if request.partition_by.is_some()
            || request.raw_sql.is_some()
            || !request.raw_projections.is_empty()
            || !request.dynamic_properties.is_empty()
            || request.dynamic_field_selection.is_some()
        {
            return Err(invalid(
                "layered statistics expression projections or entity extensions require further lowering",
            ));
        }
        for projection in &request.expr_projection {
            let mut path = layer.output_path.clone();
            path.push(projection.alias.clone());
            let dimension = plan.dimensions.iter().any(|dimension| {
                dimension.owner_layer == index
                    && dimension.output_path == path
                    && dimension
                        .expression
                        .clone()
                        .unwrap_or_else(|| Expr::column(&dimension.field))
                        == projection.expr
            });
            let measure = plan
                .measures
                .iter()
                .any(|measure| measure.owner_layer == index && measure.output_path == path);
            if !dimension && !measure {
                return Err(invalid(
                    "statistical alias is not bound to a final grouping dimension",
                ));
            }
        }
        let mut population = request.clone();
        population.expr_projection.clear();
        population.group_by.clear();
        population.aggregates.clear();
        population.object_group_bys.clear();
        population.having = None;
        population.order_by.clear();
        population.slice = None;
        let mut fields = BTreeSet::from([layer.identity_field.clone()]);
        fields.extend(
            plan.dimensions
                .iter()
                .filter(|dimension| dimension.owner_layer == index)
                .map(|dimension| dimension.field.clone()),
        );
        fields.extend(
            plan.measures
                .iter()
                .filter(|measure| measure.owner_layer == index)
                .filter_map(|measure| measure.input_field.clone()),
        );
        for child in &plan.layers {
            if let Some(edge) = &child.incoming
                && edge.source_layer == index
            {
                fields.insert(edge.source_field.clone());
            }
        }
        if let Some(edge) = &layer.incoming {
            fields.insert(edge.target_field.clone());
        }
        population.projection = fields.into_iter().collect();
        for (dimension_index, dimension) in plan.dimensions.iter().enumerate() {
            if dimension.owner_layer == index
                && let Some(expression) = &dimension.expression
            {
                population = population
                    .project_expr(computed_input(plan, dimension_index), expression.clone());
            }
        }
        let sql = dialect.compile_select_sql(&layer.descriptor, &population, params)?;
        let expressions = plan
            .measures
            .iter()
            .enumerate()
            .filter(|(_, measure)| measure.owner_layer == index && measure.operand.is_some())
            .collect::<Vec<_>>();
        if expressions.is_empty() {
            ctes.push(format!("{} AS ({sql})", q(&format!("__teaql_q{index}"))));
            continue;
        }
        let raw = format!("__teaql_raw{index}");
        ctes.push(format!("{} AS ({sql})", q(&raw)));
        let mut logical = layer.descriptor.clone();
        logical.table_name = raw.clone();
        for property in &mut logical.properties {
            property.column_name = property.name.clone();
        }
        let mut selected = vec!["*".to_owned()];
        for (measure_index, measure) in expressions {
            let operand = dialect.compile_statistical_operand(
                &logical,
                measure.operand.as_ref().unwrap(),
                measure.input_type,
                params,
            )?;
            selected.push(format!(
                "{operand} AS {}",
                q(&measure_input(plan, measure_index))
            ));
        }
        ctes.push(format!(
            "{} AS (SELECT {} FROM {})",
            q(&format!("__teaql_q{index}")),
            selected.join(", "),
            q(&raw)
        ));
    }
    let field = |layer: usize, name: &str| -> Result<String, SqlCompileError> {
        let descriptor = &plan
            .layers
            .get(layer)
            .ok_or_else(|| invalid("invalid statistics owner index"))?
            .descriptor;
        if descriptor.property_by_name(name).is_none() {
            return Err(SqlCompileError::UnknownField(name.into()));
        }
        Ok(format!("{}.{}", q(&format!("l{layer}")), q(name)))
    };
    let mut joins = format!("{} AS {}", q("__teaql_q0"), q("l0"));
    for (index, layer) in plan.layers.iter().enumerate().skip(1) {
        let edge = layer
            .incoming
            .as_ref()
            .ok_or_else(|| invalid("non-source statistics layer requires an incoming edge"))?;
        if edge.source_layer >= index {
            return Err(invalid("statistics layer edges must be acyclic"));
        }
        // Eligibility is represented by each filtered population, not by a
        // second grouped request misused as an entity-ID membership query.
        joins.push_str(&format!(
            " JOIN {} AS {} ON {} = {}",
            q(&format!("__teaql_q{index}")),
            q(&format!("l{index}")),
            field(edge.source_layer, &edge.source_field)?,
            field(index, &edge.target_field)?
        ));
    }
    let dimension_names = (0..plan.dimensions.len())
        .map(|index| q(&format!("__teaql_d{index}")))
        .collect::<Vec<_>>();
    let mut selected = Vec::new();
    for (index, dimension) in plan.dimensions.iter().enumerate() {
        let input = match dimension.expression.as_ref() {
            Some(_) => format!(
                "{}.{}",
                q(&format!("l{}", dimension.owner_layer)),
                q(&computed_input(plan, index))
            ),
            None => field(dimension.owner_layer, &dimension.field)?,
        };
        selected.push(format!("{} AS {}", input, dimension_names[index]));
    }
    for (index, layer) in plan.layers.iter().enumerate() {
        selected.push(format!(
            "{} AS {}",
            field(index, &layer.identity_field)?,
            q(&format!("__teaql_id{index}"))
        ));
    }
    for (index, measure) in plan.measures.iter().enumerate() {
        if !measure.all_rows() {
            let input = match measure.operand.as_ref() {
                Some(_) => format!(
                    "{}.{}",
                    q(&format!("l{}", measure.owner_layer)),
                    q(&measure_input(plan, index))
                ),
                None => field(measure.owner_layer, measure.input_field.as_deref().unwrap())?,
            };
            selected.push(format!("{} AS {}", input, q(&format!("__teaql_v{index}"))));
        }
    }
    ctes.push(format!(
        "{} AS (SELECT {} FROM {joins})",
        q("__teaql_base"),
        selected.join(", ")
    ));
    let mut eligibility = Vec::new();
    for (owner, layer) in plan.layers.iter().enumerate().skip(1) {
        if layer.request.having.is_none()
            && layer.request.order_by.is_empty()
            && layer.request.slice.is_none()
        {
            continue;
        }
        let (eligible, labels) = compile_parent_cells(dialect, plan, owner, &mut ctes, params)?;
        eligibility.push(format!(
            "EXISTS (SELECT 1 FROM {} AS {} WHERE {})",
            q(&eligible),
            q("e"),
            match_dimensions(dialect, &labels, "p", "e")
        ));
    }
    ctes.push(format!(
        "{} AS (SELECT * FROM {} AS {}{})",
        q("__teaql_population"),
        q("__teaql_base"),
        q("p"),
        match eligibility.as_slice() {
            [] => String::new(),
            predicates => format!(" WHERE {}", predicates.join(" AND ")),
        }
    ));
    let dimensions = dimension_names.join(", ");
    // A scalar aggregate still returns one row for an empty population.
    let (dimension_prefix, cells_sql) = match dimensions.as_str() {
        "" => (String::new(), "SELECT 1 AS __teaql_unit".to_owned()),
        _ => (
            format!("{dimensions}, "),
            format!(
                "SELECT DISTINCT {dimensions} FROM {}",
                q("__teaql_population")
            ),
        ),
    };
    let group_clause = group_by_dimensions(&dimensions);
    ctes.push(format!("{} AS ({cells_sql})", q("__teaql_cells")));
    let mut result = dimension_names
        .iter()
        .map(|name| format!("{}.{} AS {name}", q("c"), name))
        .collect::<Vec<_>>();
    let mut result_joins = format!("{} AS {}", q("__teaql_cells"), q("c"));
    for (owner, layer) in plan.layers.iter().enumerate() {
        let measures = plan
            .measures
            .iter()
            .enumerate()
            .filter(|(_, measure)| measure.owner_layer == owner)
            .collect::<Vec<_>>();
        if measures.is_empty() {
            continue;
        }
        let grain_name = q(&format!("__teaql_grain{owner}"));
        let id = q(&format!("__teaql_id{owner}"));
        let mut grain_fields = dimension_names.clone();
        grain_fields.push(id.clone());
        grain_fields.extend(
            measures
                .iter()
                .filter(|(_, measure)| !measure.all_rows())
                .map(|(index, _)| q(&format!("__teaql_v{index}"))),
        );
        ctes.push(format!(
            "{grain_name} AS (SELECT DISTINCT {} FROM {} WHERE {id} IS NOT NULL)",
            grain_fields.join(", "),
            q("__teaql_population")
        ));
        let mut calls = Vec::new();
        for (index, measure) in measures {
            let operand = measure_operand(dialect, measure, index);
            let call = measure_call(dialect, &layer.descriptor, measure, &operand)?;
            let label = q(&format!("__teaql_m{index}"));
            calls.push(format!("{call} AS {label}"));
            let value = format!("{}.{}", q(&format!("m{owner}")), label);
            let value = match measure.aggregate.function {
                AggregateFunction::Count | AggregateFunction::CountDistinct => {
                    format!("COALESCE({value}, 0)")
                }
                _ => value,
            };
            result.push(format!("{value} AS {label}"));
        }
        let aggregate_name = q(&format!("__teaql_measure{owner}"));
        ctes.push(format!(
            "{aggregate_name} AS (SELECT {dimension_prefix}{} FROM {grain_name}{group_clause})",
            calls.join(", ")
        ));
        let alias = q(&format!("m{owner}"));
        let on = match_dimensions(dialect, &dimension_names, "c", &format!("m{owner}"));
        result_joins.push_str(&format!(" LEFT JOIN {aggregate_name} AS {alias} ON {on}"));
    }
    let mut sql = format!(
        "WITH {} SELECT {} FROM {result_joins}",
        ctes.join(", "),
        result.join(", ")
    );
    if root.request.having.is_some()
        || !root.request.order_by.is_empty()
        || root.request.slice.is_some()
    {
        // Filter and page final cells, never the source population. Aliases
        // bind through a result descriptor, not a second raw SQL substitution.
        let descriptor = result_descriptor(plan)?;
        let mut outer = SelectQuery::new("__teaql_statistical_result");
        for property in &descriptor.properties {
            outer = outer.project_expr(&property.column_name, Expr::column(&property.name));
        }
        outer.filter = root.request.having.clone();
        outer.order_by = result_orders(plan, 0, &descriptor)?;
        outer.slice = root.request.slice;
        let outer_sql = dialect.compile_select_sql(&descriptor, &outer, params)?;
        sql = format!(
            "WITH {} , {} AS (SELECT {} FROM {result_joins}) {outer_sql}",
            ctes.join(", "),
            q("__teaql_statistical_result"),
            result.join(", ")
        );
    }
    Ok(sql)
}

/// Evaluate each parent's bounds at its own descendant dimension grain, using
/// the source-filtered population. Picking parent IDs before grouping would
/// discard other IDs that belong to the same eligible business dimension.
fn compile_parent_cells(
    dialect: &(impl SqlDialect + ?Sized),
    plan: &StatisticalPlan,
    owner: usize,
    ctes: &mut Vec<String>,
    params: &mut SqlBindings,
) -> Result<(String, Vec<String>), SqlCompileError> {
    let q = |name: &str| dialect.quote_ident(name);
    let layer = &plan.layers[owner];
    let dimensions = plan
        .dimensions
        .iter()
        .enumerate()
        .filter(|(_, binding)| binding.output_path.starts_with(&layer.output_path))
        .collect::<Vec<_>>();
    let measures = plan
        .measures
        .iter()
        .enumerate()
        .filter(|(_, binding)| binding.owner_layer == owner)
        .collect::<Vec<_>>();
    let labels = dimensions
        .iter()
        .map(|(index, _)| q(&format!("__teaql_d{index}")))
        .collect::<Vec<_>>();
    let dimension_sql = labels.join(", ");
    let body = match (measures.as_slice(), dimensions.as_slice()) {
        ([], []) => format!("SELECT 1 AS {}", q("__teaql_unit")),
        ([], _) => format!("SELECT DISTINCT {dimension_sql} FROM {}", q("__teaql_base")),
        _ => {
            let id = q(&format!("__teaql_id{owner}"));
            let grain = q(&format!("__teaql_parent_grain{owner}"));
            let mut fields = labels.clone();
            fields.push(id.clone());
            fields.extend(
                measures
                    .iter()
                    .filter(|(_, binding)| !binding.all_rows())
                    .map(|(index, _)| q(&format!("__teaql_v{index}"))),
            );
            ctes.push(format!(
                "{grain} AS (SELECT DISTINCT {} FROM {} WHERE {id} IS NOT NULL)",
                fields.join(", "),
                q("__teaql_base")
            ));
            let mut selections = labels.clone();
            for (index, binding) in &measures {
                let operand = measure_operand(dialect, binding, *index);
                let call = measure_call(dialect, &layer.descriptor, binding, &operand)?;
                selections.push(format!("{call} AS {}", q(&format!("__teaql_m{index}"))));
            }
            format!(
                "SELECT {} FROM {grain}{}",
                selections.join(", "),
                group_by_dimensions(&dimension_sql)
            )
        }
    };
    let raw_name = format!("__teaql_parent_cells{owner}");
    ctes.push(format!("{} AS ({body})", q(&raw_name)));
    let mut descriptor = EntityDescriptor::new(&raw_name).table_name(&raw_name);
    let mut query = SelectQuery::new(&raw_name);
    let complete = result_descriptor(plan)?;
    for (index, binding) in &dimensions {
        let label = format!("__teaql_d{index}");
        let property = complete
            .properties
            .iter()
            .find(|property| property.column_name == label)
            .unwrap();
        let name = binding.output_path[layer.output_path.len()..].join(".");
        descriptor = descriptor
            .property(PropertyDescriptor::new(&name, property.data_type).column_name(&label));
        query = query.project_expr(label, Expr::column(name));
    }
    for (index, binding) in &measures {
        let label = format!("__teaql_m{index}");
        let property = complete
            .properties
            .iter()
            .find(|property| property.column_name == label)
            .unwrap();
        descriptor = descriptor.property(
            PropertyDescriptor::new(&binding.aggregate.alias, property.data_type)
                .column_name(&label),
        );
        query = query.project_expr(label, Expr::column(&binding.aggregate.alias));
    }
    if dimensions.is_empty() && measures.is_empty() {
        descriptor = descriptor.property(PropertyDescriptor::new("__teaql_unit", DataType::I64));
        query = query.project("__teaql_unit");
    }
    query.filter = layer.request.having.clone();
    query.order_by = result_orders(plan, owner, &descriptor)?;
    query.slice = layer.request.slice;
    let sql = dialect.compile_select_sql(&descriptor, &query, params)?;
    let eligible = format!("__teaql_eligible{owner}");
    ctes.push(format!("{} AS ({sql})", q(&eligible)));
    Ok((eligible, labels))
}

// Java also accepts an exact selected expression in ORDER BY, not only its
// output alias. Resolve against this layer's completed cells, never raw rows.
fn result_orders(
    plan: &StatisticalPlan,
    owner: usize,
    descriptor: &EntityDescriptor,
) -> Result<Vec<teaql_core::OrderBy>, SqlCompileError> {
    fn identity_operand(mut expr: &Expr) -> &Expr {
        while let Expr::Function {
            function: teaql_core::ExprFunction::Identity,
            args,
        } = expr
        {
            if let [arg] = args.as_slice() {
                expr = arg;
                continue;
            }
            break;
        }
        expr
    }
    let layer = &plan.layers[owner];
    layer
        .request
        .order_by
        .iter()
        .map(|order| {
            let expression = order
                .expr
                .clone()
                .unwrap_or_else(|| Expr::column(&order.field));
            let key = identity_operand(&expression);
            let gbk_key = match key {
                Expr::Function {
                    function: teaql_core::ExprFunction::Gbk,
                    args,
                } => {
                    let arg = match args.as_slice() {
                        [arg] => arg,
                        _ => {
                            return Err(SqlCompileError::InvalidFunctionArguments(
                                "GBK expects exactly one argument".into(),
                            ));
                        }
                    };
                    Some(identity_operand(arg))
                }
                _ => None,
            };
            let mut matches = Vec::new();
            let mut consider = |binding_owner: usize, path: &[String], selected: Expr| {
                if !path.starts_with(&layer.output_path) {
                    return;
                }
                let relative = path[layer.output_path.len()..].join(".");
                let direct = *key == Expr::column(&relative)
                    || binding_owner == owner && key == identity_operand(&selected);
                let modifier = gbk_key.is_some_and(|key| {
                    *key == Expr::column(&relative)
                        || binding_owner == owner && key == identity_operand(&selected)
                });
                if descriptor.property_by_name(&relative).is_some() && (direct || modifier) {
                    matches.push((relative, !direct && modifier));
                }
            };
            for binding in &plan.dimensions {
                consider(
                    binding.owner_layer,
                    &binding.output_path,
                    binding
                        .expression
                        .clone()
                        .unwrap_or_else(|| Expr::column(&binding.field)),
                );
            }
            for binding in &plan.measures {
                // Expression measures retain their exact selected AST. Rebuilding
                // SUM from the discovered field loses SELF/scalar operands (and
                // invents SUM(*) for a literal), so it cannot identify a result.
                let selected = plan.layers[binding.owner_layer]
                    .request
                    .expr_projection
                    .iter()
                    .find(|projection| {
                        projection.alias == binding.aggregate.alias && projection.is_aggregate()
                    })
                    .map(|projection| projection.expr.clone())
                    .unwrap_or_else(|| crate::having::aggregate_expr(&binding.aggregate));
                consider(binding.owner_layer, &binding.output_path, selected);
            }
            let (field, modifier) = match matches.as_slice() {
                [] => {
                    return Err(SqlCompileError::InvalidFunctionArguments(
                        "order expression is not a selected statistical result".into(),
                    ));
                }
                [_] => matches.pop().unwrap(),
                _ => {
                    return Err(SqlCompileError::InvalidFunctionArguments(
                        "ambiguous statistical order expression".into(),
                    ));
                }
            };
            let mut bound = order.clone();
            bound.expr = modifier.then(|| Expr::gbk(Expr::column(&field)));
            bound.field = field;
            Ok(bound)
        })
        .collect()
}

fn group_by_dimensions(dimensions: &str) -> String {
    if dimensions.is_empty() {
        return String::new();
    }
    format!(" GROUP BY {dimensions}")
}

fn measure_operand(
    dialect: &(impl SqlDialect + ?Sized),
    binding: &teaql_core::aggregation_plan::MeasureBinding,
    index: usize,
) -> String {
    if binding.all_rows() {
        return "*".to_owned();
    }
    dialect.quote_ident(&format!("__teaql_v{index}"))
}

fn match_dimensions(
    dialect: &(impl SqlDialect + ?Sized),
    labels: &[String],
    left: &str,
    right: &str,
) -> String {
    if labels.is_empty() {
        return "1 = 1".into();
    }
    labels
        .iter()
        .map(|label| {
            let a = format!("{}.{label}", dialect.quote_ident(left));
            let b = format!("{}.{label}", dialect.quote_ident(right));
            format!("({a} = {b} OR ({a} IS NULL AND {b} IS NULL))")
        })
        .collect::<Vec<_>>()
        .join(" AND ")
}

fn result_descriptor(plan: &StatisticalPlan) -> Result<EntityDescriptor, SqlCompileError> {
    let mut descriptor = EntityDescriptor::new("__teaql_statistical_result")
        .table_name("__teaql_statistical_result");
    for (index, dimension) in plan.dimensions.iter().enumerate() {
        descriptor = descriptor.property(
            PropertyDescriptor::new(dimension.output_path.join("."), dimension.result_type)
                .column_name(format!("__teaql_d{index}")),
        );
    }
    for (index, measure) in plan.measures.iter().enumerate() {
        let data_type = match measure.aggregate.function {
            AggregateFunction::Count | AggregateFunction::CountDistinct => DataType::I64,
            _ => measure.input_type,
        };
        descriptor = descriptor.property(
            PropertyDescriptor::new(measure.output_path.join("."), data_type)
                .column_name(format!("__teaql_m{index}")),
        );
    }
    Ok(descriptor)
}

fn computed_input(plan: &StatisticalPlan, index: usize) -> String {
    let dimension = &plan.dimensions[index];
    let descriptor = &plan.layers[dimension.owner_layer].descriptor;
    let mut name = format!("__teaql_group_expr{index}");
    while descriptor.property_by_name(&name).is_some() {
        name.push('_');
    }
    name
}

fn measure_input(plan: &StatisticalPlan, index: usize) -> String {
    let descriptor = &plan.layers[plan.measures[index].owner_layer].descriptor;
    let mut name = format!("__teaql_measure_expr{index}");
    while descriptor.property_by_name(&name).is_some() {
        name.push('_');
    }
    name
}

fn measure_call(
    dialect: &(impl SqlDialect + ?Sized),
    descriptor: &EntityDescriptor,
    measure: &teaql_core::aggregation_plan::MeasureBinding,
    operand: &str,
) -> Result<String, SqlCompileError> {
    if measure.operand.is_none() {
        return dialect.aggregate_call_sql_for(descriptor, &measure.aggregate, operand);
    }
    let input = EntityDescriptor::new("__teaql_scalar_operand")
        .property(PropertyDescriptor::new("value", measure.input_type));
    let aggregate = teaql_core::Aggregate::new(
        measure.aggregate.function,
        "value",
        &measure.aggregate.alias,
    );
    dialect.aggregate_call_sql_for(&input, &aggregate, operand)
}

/// Restore logical result paths after a driver returns the compiler's neutral
/// column labels. Statistical rows are DTOs, never invented entity identities.
pub fn decode_statistical_rows(
    plan: &StatisticalPlan,
    rows: Vec<CompactRow>,
) -> Result<Vec<CompactRow>, String> {
    fn insert(
        row: &mut BTreeMap<String, Value>,
        path: &[String],
        value: Value,
    ) -> Result<(), String> {
        let (name, rest) = match path.split_first() {
            Some((name, rest)) => (name, rest),
            _ => {
                return Err("empty statistical result path".into());
            }
        };
        if rest.is_empty() {
            if row.insert(name.clone(), value).is_some() {
                return Err(format!("conflicting statistical result path: {path:?}"));
            }
            return Ok(());
        }
        let entry = row
            .entry(name.clone())
            .or_insert_with(|| Value::Object(BTreeMap::new()));
        let object = match entry {
            Value::Object(object) => object,
            _ => {
                return Err(format!("conflicting statistical result path: {path:?}"));
            }
        };
        insert(object, rest, value)
    }
    let descriptor = result_descriptor(plan).map_err(|error| error.to_string())?;
    rows.into_iter()
        .map(|row| {
            let mut result = BTreeMap::new();
            for property in &descriptor.properties {
                let mut value = row
                    .get(&property.column_name)
                    .or_else(|| row.get(&property.name))
                    .cloned()
                    .ok_or_else(|| {
                        format!("missing statistical result column {}", property.column_name)
                    })?;
                if property.data_type == DataType::Decimal
                    && !matches!(value, Value::Null | Value::TypedNull(_))
                {
                    if matches!(value, Value::F64(_)) {
                        return Err(
                            "exact Decimal statistical result arrived as floating point".into()
                        );
                    }
                    value =
                        Value::Decimal(value.try_decimal().ok_or_else(|| {
                            "invalid exact Decimal statistical result".to_owned()
                        })?);
                }
                let path = match property.column_name.strip_prefix("__teaql_d") {
                    Some(index) => {
                        &plan.dimensions[index
                            .parse::<usize>()
                            .map_err(|_| "invalid dimension column")?]
                        .output_path
                    }
                    _ => {
                        let index = property
                            .column_name
                            .strip_prefix("__teaql_m")
                            .ok_or("invalid measure column")?;
                        &plan.measures[index
                            .parse::<usize>()
                            .map_err(|_| "invalid measure column")?]
                        .output_path
                    }
                };
                insert(&mut result, path, value)?;
            }
            Ok(CompactRow::from(result))
        })
        .collect()
}
