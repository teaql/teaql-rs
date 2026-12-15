use quote::quote;
use syn::{Expr, Lit};

pub struct ContainerAttrs {
    pub entity_name: String,
    pub table_name: String,
    pub data_service: Option<String>,
    pub audit_mask_fields: Vec<String>,
    pub audit_mask_fields_declared: bool,
    pub audit_value_max_len: Option<usize>,
    pub reverse_relations: Vec<ParsedContainerRelation>,
    pub indexed_layout: bool,
    pub symbol_model: Option<syn::Path>,
    pub symbol_entity: Option<u32>,
    pub symbol_fields: Vec<String>,
    pub joined_parent: Option<syn::Path>,
    pub inheritance_children: Vec<(String, String, String)>,
    pub parse_errors: Vec<syn::Error>,
}

#[derive(Default)]
pub struct ParsedContainerRelation {
    pub name: String,
    pub target: String,
    pub local_key: Option<String>,
    pub foreign_key: Option<String>,
    pub many: bool,
    pub json_type: Option<syn::Type>,
}

pub fn parse_container_attrs(attrs: &[syn::Attribute], default_name: &str) -> ContainerAttrs {
    let mut attrs_out = ContainerAttrs {
        entity_name: default_name.to_owned(),
        table_name: default_table_name(default_name),
        data_service: None,
        audit_mask_fields: Vec::new(),
        audit_mask_fields_declared: false,
        audit_value_max_len: None,
        reverse_relations: Vec::new(),
        indexed_layout: false,
        symbol_model: None,
        symbol_entity: None,
        symbol_fields: Vec::new(),
        joined_parent: None,
        inheritance_children: Vec::new(),
        parse_errors: Vec::new(),
    };

    for attr in attrs {
        if !attr.path().is_ident("teaql") {
            continue;
        }
        let result = attr.parse_nested_meta(|meta| {
            match &meta.path {
                path if path.is_ident("symbol_model") => {
                    attrs_out.symbol_model = Some(syn::parse_str(&parse_string_expr(
                        &meta.value()?.parse::<Expr>()?,
                    ))?);
                }
                path if path.is_ident("symbol_fields") => {
                    attrs_out.symbol_fields = parse_string_expr(&meta.value()?.parse::<Expr>()?)
                        .split(',')
                        .map(str::trim)
                        .filter(|name| !name.is_empty())
                        .map(str::to_owned)
                        .collect();
                }
                path if path.is_ident("symbol_entity") => {
                    attrs_out.symbol_entity =
                        Some(meta.value()?.parse::<syn::LitInt>()?.base10_parse()?);
                }
                path if path.is_ident("indexed_layout") => {
                    attrs_out.indexed_layout = true;
                }
                path if path.is_ident("entity") => {
                    let value = meta.value()?;
                    attrs_out.entity_name = parse_string_expr(&value.parse::<Expr>()?);
                }
                path if path.is_ident("parent") => {
                    attrs_out.joined_parent = Some(meta.value()?.parse::<syn::Path>()?);
                }
                path if path.is_ident("subtype") => {
                    let (mut name, mut table, mut id_column) = (None, None, None);
                    meta.parse_nested_meta(|entry| {
                        match &entry.path {
                            path if path.is_ident("name") => {
                                name = Some(parse_string_expr(&entry.value()?.parse::<Expr>()?));
                            }
                            path if path.is_ident("table") => {
                                table = Some(parse_string_expr(&entry.value()?.parse::<Expr>()?));
                            }
                            path if path.is_ident("id_column") => {
                                id_column =
                                    Some(parse_string_expr(&entry.value()?.parse::<Expr>()?));
                            }
                            _ => {
                                return Err(entry.error("unknown subtype metadata"));
                            }
                        }
                        Ok(())
                    })?;
                    match (name, table, id_column) {
                        (Some(name), Some(table), Some(id_column)) => attrs_out
                            .inheritance_children
                            .push((name, table, id_column)),
                        _ => return Err(meta.error("subtype requires name, table and id_column")),
                    }
                }
                path if path.is_ident("table") => {
                    let value = meta.value()?;
                    attrs_out.table_name = parse_string_expr(&value.parse::<Expr>()?);
                }
                path if path.is_ident("data_service") => {
                    let value = meta.value()?;
                    attrs_out.data_service = Some(parse_string_expr(&value.parse::<Expr>()?));
                }
                path if path.is_ident("audit_mask_fields") => {
                    let value = meta.value()?;
                    let fields_str = parse_string_expr(&value.parse::<Expr>()?);
                    attrs_out.audit_mask_fields_declared = true;
                    attrs_out.audit_mask_fields = fields_str
                        .split(',')
                        .map(|s| s.trim().to_owned())
                        .filter(|s| !s.is_empty())
                        .collect();
                }
                path if path.is_ident("audit_value_max_len") => {
                    let value = meta.value()?;
                    let expr = value.parse::<Expr>()?;
                    match &expr {
                        Expr::Lit(syn::ExprLit {
                            lit: Lit::Int(lit_int),
                            ..
                        }) => {
                            attrs_out.audit_value_max_len = lit_int.base10_parse().ok();
                        }
                        _ => {
                            if let Expr::Lit(syn::ExprLit {
                                lit: Lit::Str(lit_str),
                                ..
                            }) = &expr
                            {
                                attrs_out.audit_value_max_len = lit_str.value().parse().ok();
                            }
                        }
                    }
                }
                path if path.is_ident("audit_value_max_len_int") => {
                    // In case it's passed as an integer literal instead of string
                    let value = meta.value()?;
                    if let Expr::Lit(syn::ExprLit {
                        lit: Lit::Int(lit_int),
                        ..
                    }) = value.parse::<Expr>()?
                    {
                        attrs_out.audit_value_max_len = lit_int.base10_parse().ok();
                    }
                }
                path if path.is_ident("reverse_relation") => {
                    let mut relation = ParsedContainerRelation::default();
                    meta.parse_nested_meta(|nested| {
                        match &nested.path {
                            path if path.is_ident("name") => {
                                relation.name =
                                    parse_string_expr(&nested.value()?.parse::<Expr>()?);
                            }
                            path if path.is_ident("target") => {
                                relation.target =
                                    parse_string_expr(&nested.value()?.parse::<Expr>()?);
                            }
                            path if path.is_ident("local_key") => {
                                relation.local_key =
                                    Some(parse_string_expr(&nested.value()?.parse::<Expr>()?));
                            }
                            path if path.is_ident("foreign_key") => {
                                relation.foreign_key =
                                    Some(parse_string_expr(&nested.value()?.parse::<Expr>()?));
                            }
                            path if path.is_ident("many") => {
                                relation.many = true;
                            }
                            path if path.is_ident("json_type") => {
                                relation.json_type = Some(syn::parse_str(&parse_string_expr(
                                    &nested.value()?.parse::<Expr>()?,
                                ))?);
                            }
                            _ => (),
                        }
                        Ok(())
                    })?;
                    attrs_out.reverse_relations.push(relation);
                }
                _ => (),
            }
            Ok(())
        });
        if let Err(error) = result {
            attrs_out.parse_errors.push(error);
        }
    }

    attrs_out
}

fn default_table_name(entity_name: &str) -> String {
    let mut out = String::with_capacity(entity_name.len() + 5);
    for (index, ch) in entity_name.chars().enumerate() {
        if index > 0 && ch.is_ascii_uppercase() {
            out.push('_');
        }
        out.push(ch.to_ascii_lowercase());
    }
    out.push_str("_data");
    out
}

#[derive(Default)]
pub struct ParsedFieldAttrs {
    pub id: bool,
    pub version: bool,
    pub integer32: bool,
    pub large_text: bool,
    pub dynamic: bool,
    pub skip: bool,
    pub boxed_relations: bool,
    pub column: Option<String>,
    pub max_length: Option<u32>,
    pub numeric_precision: Option<u32>,
    pub numeric_scale: Option<u32>,
    pub context_root: Option<String>,
    pub relation: Option<ParsedRelation>,
}

#[derive(Default)]
pub struct ParsedRelation {
    pub target: String,
    pub local_key: Option<String>,
    pub foreign_key: Option<String>,
    pub many: proc_macro2::TokenStream,
    pub attach: proc_macro2::TokenStream,
    pub delete_missing: proc_macro2::TokenStream,
}

pub fn parse_field_attrs(attrs: &[syn::Attribute]) -> ParsedFieldAttrs {
    let mut parsed = ParsedFieldAttrs::default();

    for attr in attrs {
        if !attr.path().is_ident("teaql") {
            continue;
        }

        let _ = attr.parse_nested_meta(|meta| {
            match &meta.path {
                path if path.is_ident("id") => {
                    parsed.id = true;
                }
                path if path.is_ident("version") => {
                    parsed.version = true;
                }
                path if path.is_ident("integer32") => {
                    parsed.integer32 = true;
                }
                path if path.is_ident("large_text") => {
                    parsed.large_text = true;
                }
                path if path.is_ident("dynamic") => {
                    parsed.dynamic = true;
                }
                path if path.is_ident("skip") => {
                    parsed.skip = true;
                }
                path if path.is_ident("boxed_relations") => {
                    parsed.boxed_relations = true;
                }
                path if path.is_ident("column") => {
                    let value = meta.value()?;
                    parsed.column = Some(parse_string_expr(&value.parse::<Expr>()?));
                }
                path if path.is_ident("max_length") => {
                    parsed.max_length = parse_u32_expr(&meta.value()?.parse::<Expr>()?);
                }
                path if path.is_ident("numeric_precision") => {
                    parsed.numeric_precision = parse_u32_expr(&meta.value()?.parse::<Expr>()?);
                }
                path if path.is_ident("numeric_scale") => {
                    parsed.numeric_scale = parse_u32_expr(&meta.value()?.parse::<Expr>()?);
                }
                path if path.is_ident("context_root") => {
                    parsed.context_root = Some(parse_string_expr(&meta.value()?.parse::<Expr>()?));
                }
                path if path.is_ident("relation") => {
                    let mut relation = ParsedRelation::default();
                    meta.parse_nested_meta(|nested| {
                        match &nested.path {
                            path if path.is_ident("target") => {
                                let value = nested.value()?;
                                relation.target = parse_string_expr(&value.parse::<Expr>()?);
                            }
                            path if path.is_ident("local_key") => {
                                let value = nested.value()?;
                                relation.local_key =
                                    Some(parse_string_expr(&value.parse::<Expr>()?));
                            }
                            path if path.is_ident("foreign_key") => {
                                let value = nested.value()?;
                                relation.foreign_key =
                                    Some(parse_string_expr(&value.parse::<Expr>()?));
                            }
                            path if path.is_ident("many") => {
                                relation.many = quote! { .many() };
                            }
                            path if path.is_ident("attach") => {
                                let value = nested.value()?;
                                if !parse_bool_expr(&value.parse::<Expr>()?) {
                                    relation.attach = quote! { .detached() };
                                }
                            }
                            path if path.is_ident("delete_missing") => {
                                let value = nested.value()?;
                                if !parse_bool_expr(&value.parse::<Expr>()?) {
                                    relation.delete_missing = quote! { .keep_missing() };
                                }
                            }
                            _ => (),
                        }
                        Ok(())
                    })?;
                    parsed.relation = Some(relation);
                }
                _ => (),
            }
            Ok(())
        });
    }

    parsed
}

fn parse_string_expr(expr: &Expr) -> String {
    match expr {
        Expr::Lit(expr_lit) => match &expr_lit.lit {
            Lit::Str(value) => value.value(),
            _ => panic!("expected string literal"),
        },
        _ => panic!("expected string literal"),
    }
}

fn parse_bool_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Lit(expr_lit) => match &expr_lit.lit {
            Lit::Bool(value) => value.value,
            _ => panic!("expected bool literal"),
        },
        _ => panic!("expected bool literal"),
    }
}

fn parse_u32_expr(expr: &Expr) -> Option<u32> {
    match expr {
        Expr::Lit(expr_lit) => match &expr_lit.lit {
            Lit::Int(value) => value.base10_parse().ok(),
            Lit::Str(value) => value.value().parse().ok(),
            _ => None,
        },
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::parse_container_attrs;

    #[test]
    fn subtype_storage_hints_are_shallow_and_incomplete_hints_fail() {
        let valid = syn::parse_quote!(#[teaql(subtype(name = "Academy", table = "Legacy Academy", id_column = "Legacy ID"))]);
        let valid = parse_container_attrs(&[valid], "School");
        assert!(valid.parse_errors.is_empty());
        assert_eq!(
            valid.inheritance_children,
            [(
                "Academy".into(),
                "Legacy Academy".into(),
                "Legacy ID".into()
            )]
        );
        let invalid = syn::parse_quote!(#[teaql(subtype(name = "Academy"))]);
        assert!(
            !parse_container_attrs(&[invalid], "School")
                .parse_errors
                .is_empty()
        );
    }

    #[test]
    fn empty_mask_attribute_is_distinct_from_absent_attribute() {
        let absent: syn::Attribute = syn::parse_quote!(#[teaql(entity = "Customer")]);
        let empty: syn::Attribute =
            syn::parse_quote!(#[teaql(entity = "Customer", audit_mask_fields = "")]);
        let absent = parse_container_attrs(&[absent], "Customer");
        let empty = parse_container_attrs(&[empty], "Customer");
        assert!(!absent.audit_mask_fields_declared);
        assert!(empty.audit_mask_fields_declared);
        assert!(empty.audit_mask_fields.is_empty());
    }
}
