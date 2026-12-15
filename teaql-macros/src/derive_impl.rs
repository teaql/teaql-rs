use quote::{format_ident, quote};
use syn::{Data, DeriveInput, Fields, ItemStruct, parse_quote};

use crate::attr::{parse_container_attrs, parse_field_attrs};
use crate::mapping::{
    from_record_value_tokens_with_lookup, from_relation_value_tokens, identifiable_value_tokens,
    into_record_value_tokens, into_relation_json_value_tokens, into_relation_value_tokens,
};
use crate::types::{
    base_type_name, box_inner_type, is_option, option_inner_type, rust_type_to_data_type,
};

pub fn expand_teaql_entity_attribute(mut input: ItemStruct) -> proc_macro2::TokenStream {
    let struct_name = input.ident.clone();
    let attrs = parse_container_attrs(&input.attrs, &struct_name.to_string());
    if !attrs.parse_errors.is_empty() {
        let errors = attrs
            .parse_errors
            .into_iter()
            .map(|error| error.to_compile_error());
        return quote! { #(#errors)* };
    }
    let _entity_name = attrs.entity_name;
    let fields = match &mut input.fields {
        Fields::Named(fields) => fields,
        _ => {
            return syn::Error::new(
                struct_name.span(),
                "teaql_entity only supports structs with named fields",
            )
            .to_compile_error();
        }
    };
    if fields.named.iter().any(|field| {
        field
            .ident
            .as_ref()
            .is_some_and(|ident| ident == "__teaql_runtime_state")
    }) {
        return syn::Error::new(
            struct_name.span(),
            "__teaql_runtime_state is reserved for TeaQL runtime state",
        )
        .to_compile_error();
    }
    let id_field = fields.named.iter().find_map(|field| {
        parse_field_attrs(&field.attrs)
            .id
            .then(|| field.ident.clone())
            .flatten()
    });
    let id_field = match id_field {
        Some(id_field) => id_field,
        _ => {
            return syn::Error::new(
                struct_name.span(),
                "teaql_entity requires one #[teaql(id)] field",
            )
            .to_compile_error();
        }
    };
    fields.named.push(parse_quote! {
        #[teaql(skip)]
        #[doc(hidden)]
        __teaql_runtime_state: ::teaql_runtime::EntityRuntimeState
    });

    quote! {
        #input

        impl #struct_name {
            #[doc(hidden)]
            pub(crate) fn __teaql_runtime_state(&self) -> &::teaql_runtime::EntityRuntimeState {
                &self.__teaql_runtime_state
            }

            #[doc(hidden)]
            pub(crate) fn __teaql_replace_runtime_state(
                &mut self,
                state: ::teaql_runtime::EntityRuntimeState,
            ) {
                self.__teaql_runtime_state = state.with_loaded_view_from(&self.__teaql_runtime_state);
            }

            pub fn entity_key(&self) -> ::teaql_runtime::EntityKey {
                ::teaql_runtime::EntityKey::for_type::<Self>( self.#id_field)
            }

            pub fn mark_for_deletion(&mut self) -> &mut Self {
                self.__teaql_runtime_state.mark_as_delete(self.entity_key());
                self
            }

            pub fn mark_to_recover(&mut self) -> &mut Self {
                self.__teaql_runtime_state.mark_as_recover(self.entity_key());
                self
            }

            pub fn set_comment(&mut self, comment: impl Into<String>) -> &mut Self {
                self.__teaql_runtime_state.set_entity_comment(self.entity_key(), comment);
                self
            }
        }
    }
}

pub fn expand_teaql_entity(input: DeriveInput) -> proc_macro2::TokenStream {
    let struct_name = input.ident.clone();
    let attrs = parse_container_attrs(&input.attrs, &struct_name.to_string());
    let entity_name = attrs.entity_name;
    let table_name = attrs.table_name;
    let data_service = attrs.data_service;
    let indexed_layout = attrs.indexed_layout;
    let joined_inheritance_revision = u32::from(attrs.joined_parent.is_some());
    let inheritance_view_tokens = attrs.inheritance_children.iter().map(|(name, table, id)| {
        quote! {
            descriptor = descriptor.inheritance_child(#name, #table, #id);
        }
    });
    let subtype_names: Vec<_> = attrs
        .inheritance_children
        .iter()
        .map(|(name, _, _)| name)
        .collect();
    let joined_parent_token = attrs.joined_parent.map(|parent| quote! {
        descriptor = descriptor.inherits(<#parent as ::teaql_core::TeaqlEntity>::entity_descriptor());
    });
    let mut materialized_relation_names: Vec<String> = attrs
        .reverse_relations
        .iter()
        .map(|relation| relation.name.clone())
        .collect();
    let container_relation_tokens = attrs.reverse_relations.iter().map(|relation| {
        let name = &relation.name;
        let target = &relation.target;
        let local_key = relation
            .local_key
            .clone()
            .unwrap_or_else(|| "id".to_owned());
        let foreign_key = relation
            .foreign_key
            .clone()
            .unwrap_or_else(|| "id".to_owned());
        let many = relation.many.then(|| quote! { .many() });
        quote! {
            descriptor = descriptor.relation(
                ::teaql_core::RelationDescriptor::new(#name, #target)
                    .local_key(#local_key)
                    .foreign_key(#foreign_key)
                    #many
            );
        }
    });

    let data_service_token = data_service
        .map(|ds| {
            quote! {
                descriptor = descriptor.data_service(#ds);
            }
        })
        .unwrap_or_default();

    let audit_mask_fields = attrs.audit_mask_fields;
    let audit_mask_fields_token = match attrs.audit_mask_fields_declared {
        true => {
            let fields = audit_mask_fields.iter().map(|f| quote! { #f.to_owned() });
            quote! {
                descriptor = descriptor.audit_mask_fields(vec![#(#fields),*]);
            }
        }
        false => Default::default(),
    };

    let audit_value_max_len = attrs.audit_value_max_len;
    let audit_value_max_len_token = audit_value_max_len
        .map(|len| {
            quote! {
                descriptor = descriptor.audit_value_max_len(Some(#len));
            }
        })
        .unwrap_or_default();

    let fields = match input.data {
        Data::Struct(data) => data.fields,
        _ => {
            return syn::Error::new(input.ident.span(), "TeaqlEntity only supports structs")
                .to_compile_error();
        }
    };

    let named_fields: Vec<_> = match fields {
        Fields::Named(fields) => fields.named.into_iter().collect(),
        _ => {
            return syn::Error::new(
                struct_name.span(),
                "TeaqlEntity only supports structs with named fields",
            )
            .to_compile_error();
        }
    };

    let has_load_state_field = named_fields.iter().any(|field| {
        field
            .ident
            .as_ref()
            .map(|ident| ident == "__load_state")
            .unwrap_or(false)
    });

    let mut property_tokens = Vec::new();
    let mut context_root_metadata_revision = 0u32;
    let mut into_json_fields = Vec::new();
    let mut property_member_names = Vec::new();
    let forward_relation_names: std::collections::HashSet<String> = named_fields
        .iter()
        .filter(|field| parse_field_attrs(&field.attrs).relation.is_some())
        .filter_map(|field| field.ident.as_ref().map(ToString::to_string))
        .collect();
    let mut alias_state_tokens = Vec::new();
    let mut relation_tokens = Vec::new();
    let mut from_record_fields = Vec::new();
    let mut record_value_slots = Vec::new();
    let mut record_value_match_arms = Vec::new();
    let mut record_value_validations = Vec::new();
    let mut record_member_fallback_arms = Vec::new();
    let mut into_record_fields = Vec::new();
    let mut mutation_capacity = Vec::new();
    let mut id_impl = None;
    let mut version_impl = None;
    let mut runtime_state_field_ident: Option<syn::Ident> = None;
    let mut id_field_ident: Option<syn::Ident> = None;
    let mut unknown_record_field_arm = quote! { _ => {} };
    let mut has_dynamic_properties = false;
    let runtime_view_carrier = named_fields.iter().any(|field| {
        parse_field_attrs(&field.attrs).skip
            && field
                .ident
                .as_ref()
                .is_some_and(|name| name == "__teaql_runtime_state" || name == "root")
    });
    let mut dynamic_property_impl = quote! {};

    for field in named_fields.iter().cloned() {
        let field_ident = field.ident.expect("named field");
        let field_name = field_ident.to_string();
        let parsed = parse_field_attrs(&field.attrs);

        if parsed.skip {
            if field_name == "__teaql_runtime_state" || field_name == "root" {
                runtime_state_field_ident = Some(field_ident.clone());
                from_record_fields.push(quote! {
                    #field_ident: load_context
                        .and_then(|context| context.downcast_ref::<::teaql_runtime::EntityRuntimeState>())
                        .map(::teaql_runtime::EntityRuntimeState::fresh_with_shared_graph)
                        .unwrap_or_default()
                });
                continue;
            }
            from_record_fields.push(quote! {
                #field_ident: Default::default()
            });
            continue;
        }

        if parsed.dynamic {
            has_dynamic_properties = true;
            dynamic_property_impl = quote! {
                fn dynamic_property(&self, key: &str) -> Option<&::teaql_core::Value> {
                    if !key.starts_with('_') { return None; }
                    self.#field_ident.get(key).filter(|value| match value {
                        ::teaql_core::Value::Null | ::teaql_core::Value::TypedNull(_) => false,
                        ::teaql_core::Value::Json(value) => !value.is_null(),
                        _ => true,
                    })
                }

                fn has_dynamic_property(&self, key: &str) -> bool {
                    key.starts_with('_') && self.#field_ident.contains_key(key)
                }
            };
            record_value_slots.push(quote! {
                let mut __teaql_dynamic_values = ::std::collections::BTreeMap::new();
            });
            unknown_record_field_arm = quote! {
                _ => {
                    if !#runtime_view_carrier || key != "_type_" {
                        __teaql_dynamic_values.insert(key.clone(), value.clone());
                    }
                }
            };
            from_record_fields.push(quote! {
                #field_ident: __teaql_dynamic_values
            });
            into_record_fields.push(quote! {
                for (key, value) in self.#field_ident {
                    if key != "_type_" { record.insert(key, value); }
                }
            });
            into_json_fields.push(quote! {
                for (key, value) in self.#field_ident { record.insert(key, value); }
            });
            continue;
        }

        if let Some(relation) = parsed.relation {
            // Relation payloads are not readonly dynamic properties. In a flat
            // view this may be only the selected-edge marker.
            if !named_fields.iter().any(|candidate| {
                let attrs = parse_field_attrs(&candidate.attrs);
                attrs.relation.is_none() && attrs.column.as_deref() == Some(&field_name)
            }) {
                record_value_match_arms.push(quote! { #field_name => {}, });
            }
            materialized_relation_names.push(field_name.clone());
            let local_key = relation.local_key.unwrap_or_else(|| "id".to_owned());
            let foreign_key = relation.foreign_key.unwrap_or_else(|| "id".to_owned());
            let target = relation.target;
            let many = relation.many;
            let attach = relation.attach;
            let delete_missing = relation.delete_missing;
            relation_tokens.push(quote! {
                descriptor = descriptor.relation(
                    ::teaql_core::RelationDescriptor::new(#field_name, #target)
                        .local_key(#local_key)
                        .foreign_key(#foreign_key)
                        #many
                        #attach
                        #delete_missing
                );
            });
            let from_relation = from_relation_value_tokens(&field.ty, &field_name, &entity_name);
            let into_relation = into_relation_value_tokens(&field.ty, quote! { self.#field_ident });
            let loaded = match has_load_state_field {
                true => quote! { self.__load_state.is_loaded(#field_name) },
                false => quote! { false },
            };
            let json_relation =
                into_relation_json_value_tokens(&field.ty, quote! { self.#field_ident }, loaded);
            from_record_fields.push(quote! {
                #field_ident: #from_relation
            });
            into_record_fields.push(quote! {
                if let Some(val) = #into_relation {
                    record.insert(#field_name.to_owned(), val);
                }
            });
            into_json_fields.push(quote! {
                if let Some(val) = #json_relation { record.insert(#field_name.to_owned(), val); }
            });
            continue;
        }

        let mut data_type = rust_type_to_data_type(&field.ty);
        let native_type = base_type_name(&field.ty);
        if parsed.integer32
            && (!matches!(native_type.as_deref(), Some("i64" | "i32"))
                || parsed.id
                || parsed.version)
        {
            return syn::Error::new_spanned(
                &field.ty,
                "integer32 requires a non-identity i64/i32 property",
            )
            .to_compile_error();
        }
        let integer32 = parsed.integer32
            || (native_type.as_deref() == Some("i32") && !parsed.id && !parsed.version);
        let integer32_tokens = integer32.then(|| quote! { .int32() });
        if parsed.large_text {
            data_type = quote! { ::teaql_core::DataType::LargeText };
        }
        let column_name = parsed.column.unwrap_or_else(|| field_name.clone());
        let nullable = is_option(&field.ty);
        let id = parsed.id;
        let version = parsed.version;
        let max_length = parsed
            .max_length
            .map(|value| quote! { .max_length(#value) });
        let numeric_precision = parsed
            .numeric_precision
            .map(|value| quote! { .numeric_precision(#value) });
        let numeric_scale = parsed
            .numeric_scale
            .map(|value| quote! { .numeric_scale(#value) });
        let context_root = parsed
            .context_root
            .map(|value| quote! { .context_root(#value) });

        let nullable_tokens = (!nullable).then(|| quote! { .not_null() });
        let id_tokens = match id {
            true => {
                id_field_ident = Some(field_ident.clone());
                id_impl = Some(identifiable_value_tokens(
                    &field.ty,
                    quote! { &self.#field_ident },
                ));
                quote! { .id() }
            }
            false => Default::default(),
        };
        let version_tokens = match version {
            true => {
                version_impl = Some(quote! { self.#field_ident });
                quote! { .version() }
            }
            false => Default::default(),
        };

        if parsed.boxed_relations {
            let boxed_type = &field.ty;
            relation_tokens.push(quote! {
                <#boxed_type as ::teaql_core::TeaqlBoxedRelations>::extend_descriptor(&mut descriptor);
            });
            from_record_fields.push(quote! {
                #field_ident: <#boxed_type as ::teaql_core::TeaqlBoxedRelations>::extract_from_values(&record)?
            });
            into_record_fields.push(quote! {
                ::teaql_core::TeaqlBoxedRelations::inject_into_values(self.#field_ident, &mut record);
            });
            let loaded = match has_load_state_field {
                true => quote! { Some(&self.__load_state) },
                false => quote! { None },
            };
            into_json_fields.push(quote! {
                ::teaql_core::TeaqlBoxedRelations::inject_into_json_values(self.#field_ident, &mut record, #loaded);
            });
            continue;
        }

        mutation_capacity.push(match indexed_layout && has_load_state_field {
            true => quote! { usize::from(self.__load_state.is_loaded(#field_name)) },
            false => quote! { 1usize },
        });
        property_member_names.push(field_name.clone());
        if context_root.is_some() {
            context_root_metadata_revision = 1;
        }
        property_tokens.push(quote! {
            descriptor = descriptor.property(
                ::teaql_core::PropertyDescriptor::new(#field_name, #data_type)
                    .column_name(#column_name)
                    #nullable_tokens
                    #id_tokens
                    #version_tokens
                    #integer32_tokens
                    #max_length
                    #numeric_precision
                    #numeric_scale
                    #context_root
            );
        });

        let value_slot = format_ident!("__teaql_value_{}", field_ident);
        if integer32 {
            record_value_validations.push(quote! {
                if let Some(value) = #value_slot {
                    if !matches!(value, ::teaql_core::Value::Null) && value.try_i32().is_none() {
                        return Err(::teaql_core::EntityError::new(#entity_name,
                            format!("invalid field {}: expected a signed 32-bit Integer", #field_name)));
                    }
                }
            });
        }
        record_member_fallback_arms.push(quote! {
            #field_name => { #value_slot = Some(value); true },
        });
        record_value_slots.push(quote! {
            let mut #value_slot: Option<&::teaql_core::Value> = None;
        });
        record_value_match_arms.push(quote! {
            #field_name => #value_slot = Some(value),
        });
        if indexed_layout && column_name != field_name {
            match forward_relation_names.contains(&column_name) {
                true => {
                    let alias_kind = format_ident!("__teaql_alias_kind_{}", field_ident);
                    record_value_slots.push(quote! { let mut #alias_kind: Option<bool> = None; });
                    record_value_match_arms.push(quote! {
                    #column_name => {
                        match value {
                            ::teaql_core::Value::Object(object) => {
                                #value_slot = object.get("id");
                                if #value_slot.is_none() {
                                    return Err(::teaql_core::EntityError::new(#entity_name, concat!("missing reference id: ", #column_name)));
                                }
                                #alias_kind = Some(true);
                            }
                            _ => {
                                #value_slot = Some(value);
                                #alias_kind = Some(false);
                            }
                        }
                    },
                });
                    alias_state_tokens.push(quote! {
                    if let Some(details) = #alias_kind {
                        if !details && !record.is_loaded_relation(#column_name) { entity.__load_state.mark_unloaded(#column_name).expect("known relation alias"); }
                        entity.__load_state.mark_loaded(#field_name).expect("known native FK field");
                    }
                });
                }
                false => {
                    record_value_match_arms
                        .push(quote! { #column_name => #value_slot = Some(value), });
                }
            }
        }
        let from_value = from_record_value_tokens_with_lookup(
            &field.ty,
            quote! { #value_slot },
            &field_name,
            &entity_name,
        );
        let into_value = into_record_value_tokens(&field.ty, quote! { self.#field_ident });
        from_record_fields.push(quote! {
            #field_ident: #from_value
        });
        into_record_fields.push(match indexed_layout && has_load_state_field {
            true => {
                quote! {
                    if self.__load_state.is_loaded(#field_name) {
                        record.insert(#field_name.to_owned(), #into_value);
                    }
                }
            }
            false => {
                quote! { record.insert(#field_name.to_owned(), #into_value); }
            }
        });
        // Presentation obeys every supported availability carrier, including
        // older SharedColumns/Partial entities. Save-value compatibility is a
        // separate contract and must not decide which fields appear in JSON.
        into_json_fields.push(match has_load_state_field {
            true => {
                quote! {
                    if self.__load_state.is_loaded(#field_name) {
                        record.insert(#field_name.to_owned(), #into_value);
                    }
                }
            }
            false => into_record_fields.last().unwrap().clone(),
        });
        let slot_const = format_ident!("__TEAQL_SLOT_{}", field_ident);
        *into_record_fields.last_mut().unwrap() = match indexed_layout && has_load_state_field {
            true => {
                quote! { if self.__load_state.is_loaded(#field_name) {
                    record.insert_slot(<Self as ::teaql_core::TeaqlEntity>::symbols().unwrap(), Self::#slot_const, #into_value);
                } }
            }
            false => {
                quote! { record.insert_slot(<Self as ::teaql_core::TeaqlEntity>::symbols().unwrap(), Self::#slot_const, #into_value); }
            }
        };
    }
    let mut symbol_fields = property_member_names.clone();
    // Ledger slots use canonical model names; typed rows keep storage slots.
    symbol_fields.extend(forward_relation_names.iter().cloned());
    symbol_fields.extend(attrs.symbol_fields);
    symbol_fields.sort();
    symbol_fields.dedup();
    if u32::try_from(symbol_fields.len()).is_err() {
        return syn::Error::new(struct_name.span(), "too many generated field symbols")
            .to_compile_error();
    }
    let field_constants: Vec<_> = symbol_fields
        .iter()
        .enumerate()
        .map(|(i, name)| {
            let ident = format_ident!("__TEAQL_SLOT_{}", name);
            let index = i as u32;
            quote! { pub const #ident: ::teaql_core::FieldSlot = ::teaql_core::FieldSlot(#index); }
        })
        .collect();
    let (symbol_model, default_model) = match attrs.symbol_model {
        Some(model) => (quote! { &#model }, quote! {}),
        _ => (
            quote! { &MODEL },
            quote! { static MODEL: ::teaql_core::ModelSymbols = ::teaql_core::ModelSymbols { entities: &[#entity_name] }; },
        ),
    };
    let mut symbol_relations = materialized_relation_names.clone();
    symbol_relations.sort();
    symbol_relations.dedup();
    if u32::try_from(symbol_relations.len()).is_err() {
        return syn::Error::new(struct_name.span(), "too many generated relation symbols")
            .to_compile_error();
    }
    let relation_constants: Vec<_> = symbol_relations.iter().enumerate().map(|(i, name)| {
        let ident = format_ident!("__TEAQL_RELATION_{}", name);
        let index = i as u32;
        quote! { pub const #ident: ::teaql_core::RelationSlot = ::teaql_core::RelationSlot(#index); }
    }).collect();
    let symbol_entity = attrs.symbol_entity.unwrap_or(0);
    let symbols_impl = quote! {
        fn symbols() -> Option<&'static ::teaql_core::EntitySymbols> {
            #default_model
            static SYMBOLS: ::teaql_core::EntitySymbols = ::teaql_core::EntitySymbols {
                model: #symbol_model, entity: ::teaql_core::EntityTypeId(#symbol_entity), fields: &[#(#symbol_fields),*], relations: &[#(#symbol_relations),*],
            };
            Some(&SYMBOLS)
        }
    };

    let identifiable_impl_tokens = id_impl.map(|id_value| {
        quote! {
            impl ::teaql_core::IdentifiableEntity for #struct_name {
                fn id_value(&self) -> ::teaql_core::Value {
                    #id_value
                }
            }
        }
    });

    // Only runtime-owned indexed carriers can borrow the immutable identity graph.
    // No Clone bound on entities and no per-row serialization sidecar are needed.
    let borrowed_json_impl = match (
        indexed_layout && has_load_state_field,
        &runtime_state_field_ident,
    ) {
        (true, Some(state_ident)) => {
            let mut values = Vec::new();
            let mut relations = Vec::new();
            for field in &named_fields {
                let ident = field.ident.as_ref().expect("named field");
                let parsed = parse_field_attrs(&field.attrs);
                let name = ident.to_string();
                if parsed.skip {
                    continue;
                }
                if parsed.boxed_relations {
                    // Preserve the consuming SPI until this carrier supports borrowing.
                    values.push(quote! { return None; });
                    continue;
                }
                if parsed.dynamic {
                    values.push(quote! {
                    if expand {
                        for (key, value) in &self.#ident {
                            let name = match key {
                                key if traversal.is_strict_wire() && !key.starts_with(['_', '#']) => {
                                    let name = format!("_{key}");
                                    if self.#ident.contains_key(&name)
                                        || matches!(name.as_str(), "_comment" | "_dirty_fields" | "_original_values" | "_is_new" | "_is_deleted")
                                    {
                                        traversal.reject_dynamic_property_collision();
                                        return None;
                                    }
                                    name
                                }
                                _ => key.clone(),
                            };
                            record.insert(name, value.clone());
                        }
                    }
                });
                    continue;
                }
                if let Some(relation) = parsed.relation {
                    let inner = match option_inner_type(&field.ty) {
                        Some(inner) => inner,
                        _ => {
                            values.push(quote! { return None; });
                            continue;
                        }
                    };
                    let target = box_inner_type(inner).unwrap_or(inner);
                    let local_key = relation.local_key.unwrap_or_else(|| "id".to_owned());
                    let local = named_fields.iter().find(|candidate| {
                        candidate
                            .ident
                            .as_ref()
                            .is_some_and(|key| key == local_key.as_str())
                            || parse_field_attrs(&candidate.attrs).column.as_deref()
                                == Some(&local_key)
                    });
                    let null_value = match local {
                        Some(local) => {
                            let local_ident = local.ident.as_ref().unwrap();
                            let value = into_record_value_tokens(
                                &local.ty,
                                quote! { self.#local_ident.clone() },
                            );
                            quote! {{ let value: ::teaql_core::Value = #value; matches!(value, ::teaql_core::Value::Null) }}
                        }
                        _ => quote! { false },
                    };
                    let resolve = match local {
                        Some(local) => {
                            let local_ident = local.ident.as_ref().unwrap();
                            let id = into_record_value_tokens(
                                &local.ty,
                                quote! { self.#local_ident.clone() },
                            );
                            quote! {{
                                let id: ::teaql_core::Value = #id;
                                id.try_u64().and_then(|id| self.#state_ident.resolve_entity::<#target>(id))
                            }}
                        }
                        _ => quote! { None::<&#target> },
                    };
                    let resolve = match &id_field_ident {
                        Some(id_ident) => quote! {
                            match self.#state_ident.resolve_relation_option::<#target>(#entity_name, self.#id_ident, #name) {
                                Some(edge) => edge.as_ref(),
                                None => #resolve,
                            }
                        },
                        _ => resolve,
                    };
                    let embedded = match &box_inner_type(inner) {
                        Some(_) => quote! { self.#ident.as_deref() },
                        _ => quote! { self.#ident.as_ref() },
                    };
                    relations.push(quote! {
                    match #embedded {
                        Some(entity) => {
                            record.insert(#name.to_owned(), ::teaql_core::Value::Object(traversal.child_values(#name, None, entity)?));
                        }
                        None if self.__load_state.is_loaded(#name) => {
                            match #resolve {
                                Some(entity) => {
                                    record.insert(#name.to_owned(), ::teaql_core::Value::Object(traversal.child_values(#name, None, entity)?));
                                }
                                None if #null_value => {
                                    record.insert(#name.to_owned(), ::teaql_core::Value::Null);
                                }
                                // A filtered target remains NotLoaded.
                                _ => {}
                            }
                        }
                        _ => {}
                    }
                });
                    continue;
                }
                let value = into_record_value_tokens(&field.ty, quote! { self.#ident.clone() });
                let identity = parsed.id || parsed.version;
                values.push(quote! {
                if (expand || #identity) && self.__load_state.is_loaded(#name) { record.insert(#name.to_owned(), #value); }
            });
            }
            if let Some(id_ident) = &id_field_ident {
                for relation in &attrs.reverse_relations {
                    let target = match &relation.json_type {
                        Some(target) => target,
                        _ => {
                            continue;
                        }
                    };
                    let name = &relation.name;
                    if relation.many {
                        relations.push(quote! {
                        if self.__load_state.is_loaded(#name) && let Some(list) = self.#state_ident.resolve_relation_list::<#target>(#entity_name, self.#id_ident, #name) {
                            let mut items = Vec::with_capacity(list.len());
                            for (index, entity) in list.data.iter().enumerate() { items.push(::teaql_core::Value::Object(traversal.child_values(#name, Some(index), entity)?)); }
                            record.insert(#name.to_owned(), ::teaql_core::Value::List(items));
                        }
                    });
                        continue;
                    }
                    relations.push(quote! {
                        if self.__load_state.is_loaded(#name) && let Some(edge) = self.#state_ident.resolve_relation_option::<#target>(#entity_name, self.#id_ident, #name) {
                            let value = match edge {
                                Some(entity) => ::teaql_core::Value::Object(traversal.child_values(#name, None, entity)?),
                                None => ::teaql_core::Value::Null,
                            };
                            record.insert(#name.to_owned(), value);
                        }
                    });
                }
            }
            quote! {
                fn borrowed_json(&self, traversal: &mut ::teaql_core::EntityJsonTraversal) -> Option<::teaql_core::serde_json::Value> {
                    <Self as ::teaql_core::Entity>::borrowed_json_values(self, traversal)
                        .map(|record| ::teaql_core::record_to_json_value(&record))
                }

                fn borrowed_json_values(&self, traversal: &mut ::teaql_core::EntityJsonTraversal) -> Option<::std::collections::BTreeMap<String, ::teaql_core::Value>> {
                    let expand = traversal.enter(#entity_name, self as *const Self as usize);
                    let result = (|| {
                        if traversal.failure().is_some() { return None; }
                        let mut record = ::std::collections::BTreeMap::new();
                        #(#values)*
                        if expand && let Some(name) = self.#state_ident.loaded_runtime_type(#entity_name) {
                            record.insert("_type_".into(), ::teaql_core::Value::from(name));
                        }
                        if expand { #(#relations)* }
                        for key in ["_comment", "_dirty_fields", "_original_values", "_is_new", "_is_deleted"] { record.remove(key); }
                        if expand && let Some(fields) = ::teaql_core::Entity::dynamic_field_values(self) {
                            record.extend(fields.values().iter().map(|(code, value)| (format!("#{code}"), value.clone())));
                        }
                        Some(record)
                    })();
                    traversal.leave();
                    result
                }
            }
        }
        _ => Default::default(),
    };

    let versioned_impl_tokens = version_impl.map(|version| {
        quote! {
            impl ::teaql_core::VersionedEntity for #struct_name {
                fn version(&self) -> i64 {
                    #version
                }
            }
        }
    });

    let ledger_entity_impl_tokens = match &runtime_state_field_ident {
        Some(state_ident) => {
            quote! {
                impl ::teaql_runtime::LedgerEntity for #struct_name {
                    fn entity_runtime_state(&self) -> Option<::teaql_runtime::EntityRuntimeState> {
                        Some(self.#state_ident.clone())
                    }
                }
            }
        }
        _ => Default::default(),
    };

    // Generate dirty_fields() when the attribute macro injected EntityRuntimeState.
    // This is the Rust equivalent of Java's entity.getUpdatedProperties().
    let (dirty_fields_impl, is_marked_as_delete_impl) =
        match (&runtime_state_field_ident, &id_field_ident) {
            (Some(state_ident), Some(id_ident)) => (
                quote! {
                    fn dirty_fields(&self) -> Option<std::collections::BTreeSet<String>> {
                        let key = teaql_runtime::EntityKey::for_type::<Self>( self.#id_ident);
                        let fields = self.#state_ident.changed_field_names(&key);
                        (!fields.is_empty()).then_some(fields)
                    }
                },
                quote! {
                    fn is_marked_as_delete(&self) -> bool {
                        let key = teaql_runtime::EntityKey::for_type::<Self>( self.#id_ident);
                        self.#state_ident.is_marked_as_delete(&key)
                    }

                    fn is_marked_as_recover(&self) -> bool {
                        let key = teaql_runtime::EntityKey::new(#entity_name, self.#id_ident);
                        self.#state_ident.is_marked_as_recover(&key)
                    }

                    fn is_new(&self) -> bool {
                        let key = teaql_runtime::EntityKey::for_type::<Self>( self.#id_ident);
                        self.#state_ident.is_new(&key)
                    }

                    fn mark_as_new(&mut self) {
                        let key = teaql_runtime::EntityKey::for_type::<Self>( self.#id_ident);
                        self.#state_ident.mark_as_new(key)
                    }
                },
            ),
            _ => (quote! {}, quote! {}),
        };

    let set_original_compact_impl = match &runtime_state_field_ident {
        Some(state_ident) => match indexed_layout && has_load_state_field {
            true => {
                quote! {
                    let snapshot_type = match &entity.__load_state {
                        ::teaql_core::eval::LoadState::Indexed(snapshot) => snapshot.layout().shared_entity_name(),
                        _ => unreachable!("indexed hydration installs the generated layout"),
                    };
                    entity.#state_ident.set_original_compact_row(snapshot_type, record);
                }
            }
            false => {
                quote! { entity.#state_ident.set_original_compact_row(#entity_name, record); }
            }
        },
        _ => Default::default(),
    };

    let root_methods_impl = match (&runtime_state_field_ident, &id_field_ident) {
        (Some(state_ident), Some(id_ident)) => {
            quote! {
                fn get_comment(&self) -> Option<String> {
                    let key = ::teaql_runtime::EntityKey::for_type::<Self>( self.#id_ident);
                    self.#state_ident.get_entity_comment(&key)
                }

                fn set_comment(&mut self, comment: String) {
                    let key = ::teaql_runtime::EntityKey::for_type::<Self>( self.#id_ident);
                    self.#state_ident.set_entity_comment(key, comment);
                }

                fn original_values(&self) -> Option<::teaql_core::EntitySnapshot> {
                    self.#state_ident.original_snapshot()
                }

                fn runtime_type(&self) -> &str {
                    self.#state_ident.loaded_runtime_type(#entity_name).unwrap_or(#entity_name)
                }
            }
        }
        _ => Default::default(),
    };

    let on_loaded_impl = match &runtime_state_field_ident {
        Some(state_ident) => {
            quote! {
                if let Some(root) = context.downcast_ref::<::teaql_runtime::EntityRuntimeState>() {
                    self.#state_ident = self.#state_ident.with_shared_graph(root);
                }
            }
        }
        _ => Default::default(),
    };

    let field_layout_impl = match indexed_layout {
        true => {
            quote! {
                fn field_layout() -> Result<Option<::std::sync::Arc<::teaql_core::FieldLayout>>, ::teaql_core::EntityError> {
                    static LAYOUT: ::std::sync::OnceLock<Result<::std::sync::Arc<::teaql_core::FieldLayout>, String>> = ::std::sync::OnceLock::new();
                    LAYOUT.get_or_init(|| ::teaql_core::FieldLayout::from_generated(
                        #entity_name, Self::__TEAQL_FIELD_LAYOUT_REVISION,
                        Self::__TEAQL_FIXED_FIELD_INDEXES, Self::__TEAQL_FIXED_FIELD_MAPPINGS,
                        &[#(#materialized_relation_names),*], &[#(#property_member_names),*],
                    )).clone().map(Some).map_err(|message| ::teaql_core::EntityError::new(#entity_name, message))
                }
            }
        }
        false => Default::default(),
    };

    let validate_layout = match indexed_layout {
        true => {
            quote! { <Self as ::teaql_core::TeaqlEntity>::field_layout().expect("invalid generated field layout"); }
        }
        false => Default::default(),
    };

    let set_load_state_impl = match (has_load_state_field, indexed_layout) {
        (true, true) => {
            quote! {
                entity.__load_state = record.indexed_load_state(
                    <Self as ::teaql_core::TeaqlEntity>::field_layout()?.expect("indexed entity layout"));
            }
        }
        (true, false) => {
            quote! {
                entity.__load_state =
                    ::teaql_core::eval::LoadState::SharedColumns(record.shared_columns());
            }
        }
        _ => Default::default(),
    };

    let checker_load_state_impl = match (has_load_state_field, indexed_layout) {
        (true, true) => {
            quote! {
                fn is_field_loaded(&self, field: &str) -> bool { self.__load_state.is_loaded(field) }
                fn set_checker_loaded_fields(&mut self, fields: ::std::collections::BTreeSet<String>) {
                    let layout = <Self as ::teaql_core::TeaqlEntity>::field_layout()
                        .expect("validated generated field layout").expect("indexed entity layout");
                    self.__load_state = ::teaql_core::eval::LoadState::Indexed(
                        ::teaql_core::LoadedSnapshot::projection(layout, fields.iter().map(String::as_str)).into_shared());
                }
            }
        }
        (true, false) => {
            quote! {
                fn is_field_loaded(&self, field: &str) -> bool {
                    self.__load_state.is_loaded(field)
                }

                fn set_checker_loaded_fields(&mut self, fields: ::std::collections::BTreeSet<String>) {
                    self.__load_state = ::teaql_core::eval::LoadState::Partial(fields.into_iter().collect());
                }
            }
        }
        _ => Default::default(),
    };

    let checker_dirty_state_impl = match (&runtime_state_field_ident, &id_field_ident) {
        (Some(state_ident), Some(id_ident)) => quote! {
            fn set_checker_dirty_fields(
                &mut self,
                fields: ::std::collections::BTreeSet<String>,
                values: &::teaql_core::MutationValues,
            ) {
                self.set_checker_dirty_fields_borrowed(&fields, values);
            }

            fn set_checker_dirty_fields_borrowed(
                &mut self,
                fields: &::std::collections::BTreeSet<String>,
                values: &::std::collections::BTreeMap<String, ::teaql_core::Value>,
            ) {
                let key = ::teaql_runtime::EntityKey::for_type::<Self>( self.#id_ident);
                for field in fields {
                    if let Some(value) = values.get(field) {
                        self.#state_ident.set(key.clone(), field.clone(), value.clone());
                    }
                }
            }


            fn set_checker_dirty_values(&mut self, fields: &::std::collections::BTreeSet<String>, values: &::teaql_core::MutationValues) {
                let key = ::teaql_runtime::EntityKey::for_type::<Self>(self.#id_ident);
                let symbols = <Self as ::teaql_core::TeaqlEntity>::symbols().unwrap();
                for field in fields {
                    if let Some(value) = values.get(field) {
                        match symbols.slot(field) {
                            Some(slot) => self.#state_ident.set_slot(key.clone(), symbols, slot, value.clone()),
                            None => self.#state_ident.set(key.clone(), field.clone(), value.clone()),
                        }
                    }
                }
            }

            fn begin_checker_fix(&self) -> bool {
                self.#state_ident.push_change_set();
                true
            }

            fn take_checker_fix_changes(&self) -> ::teaql_core::MutationValues {
                let key = ::teaql_runtime::EntityKey::for_type::<Self>( self.#id_ident);
                self.#state_ident.pop_change_set()
                    .and_then(|changes| changes.changes().get(&key).cloned())
                    .unwrap_or_default()
            }
        },
        _ => Default::default(),
    };

    let dynamic_field_impl = match &runtime_state_field_ident {
        Some(state_ident) => {
            let mutate = (has_load_state_field && indexed_layout).then(|| {
                id_field_ident.as_ref().map(|id_ident| quote! {
                    fn update_dynamic_field(&mut self, code: &str, value: ::teaql_core::Value) -> Result<(), ::teaql_core::dynamic_fields::DynamicFieldError> {
                        let state = <Self as ::teaql_core::Entity>::loaded_state_snapshot(self).ok_or_else(|| ::teaql_core::dynamic_fields::DynamicFieldError {
                            code: "DYNAMIC_FIELD_INDEXED_STATE_MISSING", field: code.to_owned(),
                        })?;
                        if <Self as ::teaql_core::TeaqlEntity>::field_layout().ok().flatten().is_none_or(|layout| !::std::sync::Arc::ptr_eq(state.layout(), &layout)) {
                            return Err(::teaql_core::dynamic_fields::DynamicFieldError { code: "DYNAMIC_FIELD_LAYOUT_MISMATCH", field: code.to_owned() });
                        }
                        if self.#state_ident.update_dynamic_field(::teaql_runtime::EntityKey::for_type::<Self>( self.#id_ident), code, value)? {
                            self.__load_state = ::teaql_core::eval::LoadState::Indexed(::teaql_core::LoadedSnapshot::with_dynamic_fields(
                                &state, self.#state_ident.loaded_dynamic_fields().expect("validated dynamic definitions")
                            ).expect("validated dynamic owner and layout"));
                        }
                        Ok(())
                    }
                    fn delete_dynamic_field(&mut self, code: &str) -> Result<(), ::teaql_core::dynamic_fields::DynamicFieldError> {
                        let state = <Self as ::teaql_core::Entity>::loaded_state_snapshot(self).ok_or_else(|| ::teaql_core::dynamic_fields::DynamicFieldError {
                            code: "DYNAMIC_FIELD_INDEXED_STATE_MISSING", field: code.to_owned(),
                        })?;
                        if <Self as ::teaql_core::TeaqlEntity>::field_layout().ok().flatten().is_none_or(|layout| !::std::sync::Arc::ptr_eq(state.layout(), &layout)) {
                            return Err(::teaql_core::dynamic_fields::DynamicFieldError { code: "DYNAMIC_FIELD_LAYOUT_MISMATCH", field: code.to_owned() });
                        }
                        if self.#state_ident.delete_dynamic_field(::teaql_runtime::EntityKey::for_type::<Self>( self.#id_ident), code)? {
                            self.__load_state = ::teaql_core::eval::LoadState::Indexed(::teaql_core::LoadedSnapshot::with_dynamic_fields(
                                &state, self.#state_ident.loaded_dynamic_fields().expect("validated dynamic definitions")
                            ).expect("validated dynamic owner and layout"));
                        }
                        Ok(())
                    }
                })
            }).flatten();
            let install = match has_load_state_field && indexed_layout {
                true => {
                    quote! {
                        fn supports_dynamic_field_load() -> bool { true }
                        fn loaded_state_snapshot(&self) -> Option<::std::sync::Arc<::teaql_core::LoadedSnapshot>> {
                            match &self.__load_state { ::teaql_core::eval::LoadState::Indexed(state) => Some(state.clone()), _ => None }
                        }
                        fn install_loaded_state_snapshot(
                            &mut self,
                            state: ::std::sync::Arc<::teaql_core::LoadedSnapshot>,
                        ) -> Result<(), ::teaql_core::EntityError> {
                            let layout = <Self as ::teaql_core::TeaqlEntity>::field_layout()?.expect("indexed entity layout");
                            if !::std::sync::Arc::ptr_eq(state.layout(), &layout) {
                                return Err(::teaql_core::EntityError::new(#entity_name, "incompatible loaded-state owner or layout revision"));
                            }
                            self.__load_state = ::teaql_core::eval::LoadState::Indexed(state);
                            Ok(())
                        }
                        fn install_loaded_dynamic_fields(
                            &mut self,
                            values: ::teaql_core::dynamic_fields::DynamicFieldValues,
                            state: ::std::sync::Arc<::teaql_core::LoadedSnapshot>,
                        ) -> Result<(), ::teaql_core::EntityError> {
                            let layout = <Self as ::teaql_core::TeaqlEntity>::field_layout()?.expect("indexed entity layout");
                            if !::std::sync::Arc::ptr_eq(state.layout(), &layout) || values.definitions().owner_type() != #entity_name {
                                return Err(::teaql_core::EntityError::new(#entity_name, "incompatible dynamic-field owner or loaded layout"));
                            }
                            self.#state_ident.install_loaded_dynamic_fields(values);
                            self.__load_state = ::teaql_core::eval::LoadState::Indexed(state);
                            Ok(())
                        }
                    }
                }
                false => quote! {},
            };
            quote! {
                fn __teaql_runtime_state_any(&self) -> Option<&dyn ::std::any::Any> { Some(&self.#state_ident) }
                fn dynamic_field_values(&self) -> Option<&::teaql_core::dynamic_fields::DynamicFieldValues> {
                    self.#state_ident.loaded_dynamic_fields()
                }
                fn has_pending_dynamic_mutations(&self) -> bool { self.#state_ident.has_pending_dynamic_mutations() }
                #install
                #mutate
            }
        }
        _ => quote! {},
    };

    let unknown_record_field_arm = match indexed_layout {
        true => {
            quote! {
                _ => {
                    // Known native/physical names take the match arms above. Only
                    // an unmatched spelling consults the shared generated table;
                    // never build or clone an alias dictionary per entity row.
                    let known = Self::__TEAQL_FIXED_FIELD_MAPPINGS.iter()
                        .find(|(canonical, _, column)| *canonical == key.as_str() || *column == key.as_str())
                        .is_some_and(|(_, member, _)| match *member {
                            #(#record_member_fallback_arms)*
                            _ => false,
                        });
                    if !known {
                        match key.as_str() { #unknown_record_field_arm }
                    }
                }
            }
        }
        false => unknown_record_field_arm,
    };

    let install_subtype = runtime_state_field_ident.as_ref().map(|state| quote! {
        if let Some(identity) = __teaql_view_subtype { entity.#state.set_loaded_runtime_type(identity); }
    });
    let subtype_json = runtime_state_field_ident.as_ref().map(|state| {
        quote! {
            if let Some(name) = self.#state.loaded_runtime_type(#entity_name) {
                record.insert("_type_".into(), ::teaql_core::Value::from(name));
            }
        }
    });
    let from_compact_body = quote! {
            let __teaql_view_subtype: Option<&'static ::teaql_core::RuntimeSubtypeIdentity> = match record.get("_type_") {
                None | Some(::teaql_core::Value::Null) => None,
                Some(::teaql_core::Value::Text(name)) => match name.as_str() {
                    #entity_name => Some({
                        static IDENTITY: ::teaql_core::RuntimeSubtypeIdentity = ::teaql_core::RuntimeSubtypeIdentity::new(#entity_name, #entity_name);
                        &IDENTITY
                    }),
                    #(#subtype_names => Some({
                        static IDENTITY: ::teaql_core::RuntimeSubtypeIdentity = ::teaql_core::RuntimeSubtypeIdentity::new(#entity_name, #subtype_names);
                        &IDENTITY
                    }),)*
                    _ => return Err(::teaql_core::EntityError::new(#entity_name, "invalid or ambiguous subtype metadata for typed view")),
                },
                _ => return Err(::teaql_core::EntityError::new(#entity_name, "invalid or ambiguous subtype metadata for typed view")),
            };
            record.validate_dynamic_properties()
                .map_err(|message| ::teaql_core::EntityError::new(#entity_name, message))?;
            #(#record_value_slots)*
            for (key, value) in record.iter() {
                match key.as_str() {
                    #(#record_value_match_arms)*
                    #unknown_record_field_arm
                }
            }
            #(#record_value_validations)*
            let mut entity = Self {
                #(#from_record_fields),*
            };
            #install_subtype
            #set_load_state_impl
            #(#alias_state_tokens)*
            #set_original_compact_impl
            Ok(entity)
    };

    let from_compact_with_context_impl = runtime_state_field_ident.as_ref().map(|_| {
        quote! {
            fn from_compact_row_with_context(
                record: ::teaql_core::CompactRow,
                load_context: &dyn std::any::Any,
            ) -> Result<Self, ::teaql_core::EntityError> {
                let load_context = Some(load_context);
                #from_compact_body
            }
        }
    });

    let from_compact_impl = quote! {
        fn from_compact_row(record: ::teaql_core::CompactRow) -> Result<Self, ::teaql_core::EntityError> {
            let load_context: Option<&dyn std::any::Any> = None;
            #from_compact_body
        }

        #from_compact_with_context_impl
    };

    quote! {
        #[allow(non_upper_case_globals)]
        impl #struct_name { #(#field_constants)* #(#relation_constants)* }

        impl ::teaql_core::TeaqlEntity for #struct_name {
            const ENTITY_NAME: &'static str = #entity_name;
            const CONTEXT_ROOT_METADATA_REVISION: u32 = #context_root_metadata_revision;
            const JOINED_INHERITANCE_METADATA_REVISION: u32 = #joined_inheritance_revision;
            const INHERITANCE_VIEW_METADATA_REVISION: u32 = 1;

            #field_layout_impl
            #symbols_impl

            fn entity_descriptor() -> ::teaql_core::EntityDescriptor {
                // One cache per concrete generated entity type, never keyed just by name.
                static DESCRIPTOR: ::std::sync::OnceLock<::teaql_core::EntityDescriptor> = ::std::sync::OnceLock::new();
                DESCRIPTOR.get_or_init(|| {
                    #validate_layout
                    let mut descriptor = ::teaql_core::EntityDescriptor::new(#entity_name)
                        .table_name(#table_name).symbols(Self::symbols().unwrap());

                    #data_service_token
                    #audit_mask_fields_token
                    #audit_value_max_len_token

                    #(#property_tokens)*
                    #(#relation_tokens)*
                    #(#container_relation_tokens)*
                    #joined_parent_token
                    #(#inheritance_view_tokens)*
                    descriptor
                }).clone()
            }
        }

        impl ::teaql_core::Entity for #struct_name {
            fn supports_dynamic_property_load() -> bool { #has_dynamic_properties }
            #dynamic_property_impl
            #from_compact_impl
            #borrowed_json_impl

            fn into_json_values(self) -> ::std::collections::BTreeMap<String, ::teaql_core::Value> {
                let mut record = ::std::collections::BTreeMap::new();
                #subtype_json
                #(#into_json_fields)*
                record
            }

            fn into_values(self) -> ::teaql_core::MutationValues {
                use ::teaql_core::Entity;
                let capacity = 0usize #(+ #mutation_capacity)*;
                let mut record = ::teaql_core::MutationValues::indexed_with_capacity(<Self as ::teaql_core::TeaqlEntity>::symbols().unwrap(), capacity);
                if let Some(comment) = self.get_comment() {
                    record.insert("_comment".to_owned(), ::teaql_core::Value::Text(comment));
                }
                if let Some(dirty_fields) = self.dirty_fields() {
                    let fields: Vec<::teaql_core::Value> = dirty_fields.into_iter().map(::teaql_core::Value::Text).collect();
                    record.insert("_dirty_fields".to_owned(), ::teaql_core::Value::List(fields));
                }
                if let Some(original_values) = self.original_values() {
                    record.insert("_original_values".to_owned(), ::teaql_core::Value::Object(original_values.into()));
                }
                if self.is_new() {
                    record.insert("_is_new".to_owned(), ::teaql_core::Value::Bool(true));
                }
                if self.is_marked_as_delete() {
                    record.insert("_is_deleted".to_owned(), ::teaql_core::Value::Bool(true));
                }
                if self.is_marked_as_recover() {
                    record.insert("_is_recovered".to_owned(), ::teaql_core::Value::Bool(true));
                }
                #(#into_record_fields)*
                record.into()
            }

            #checker_load_state_impl
            #checker_dirty_state_impl
            #dynamic_field_impl

            fn on_loaded(&mut self, context: &dyn std::any::Any) {
                #on_loaded_impl
            }

            #dirty_fields_impl
            #is_marked_as_delete_impl
            #root_methods_impl
        }

        #identifiable_impl_tokens
        #versioned_impl_tokens
        #ledger_entity_impl_tokens
    }
}

pub fn expand_teaql_reverse_relations(input: DeriveInput) -> proc_macro2::TokenStream {
    let struct_name = input.ident;
    let fields = match input.data {
        Data::Struct(data) => data.fields,
        _ => {
            return syn::Error::new(
                struct_name.span(),
                "TeaqlReverseRelations only supports structs",
            )
            .to_compile_error();
        }
    };

    let named_fields: Vec<_> = match fields {
        Fields::Named(fields) => fields.named.into_iter().collect(),
        _ => {
            return syn::Error::new(
                struct_name.span(),
                "TeaqlReverseRelations only supports structs with named fields",
            )
            .to_compile_error();
        }
    };

    let mut from_record_fields = Vec::new();
    let mut into_record_fields = Vec::new();
    let mut into_json_fields = Vec::new();
    let mut relation_tokens = Vec::new();
    let entity_name = struct_name.to_string();

    for field in named_fields {
        let field_ident = field.ident.expect("named field");
        let field_name = field_ident.to_string();

        let parsed = crate::attr::parse_field_attrs(&field.attrs);
        if let Some(relation) = parsed.relation {
            let local_key = relation.local_key.unwrap_or_else(|| "id".to_owned());
            let foreign_key = relation.foreign_key.unwrap_or_else(|| "id".to_owned());
            let target = relation.target;
            let many = relation.many;
            let attach = relation.attach;
            let delete_missing = relation.delete_missing;
            relation_tokens.push(quote! {
                *descriptor = descriptor.clone().relation(
                    ::teaql_core::RelationDescriptor::new(#field_name, #target)
                        .local_key(#local_key)
                        .foreign_key(#foreign_key)
                        #many
                        #attach
                        #delete_missing
                );
            });
        }

        let from_value =
            crate::mapping::from_relation_value_tokens(&field.ty, &field_name, &entity_name);
        let into_value =
            crate::mapping::into_relation_value_tokens(&field.ty, quote! { self.#field_ident });
        let json_value = crate::mapping::into_relation_json_value_tokens(
            &field.ty,
            quote! { self.#field_ident },
            quote! { loaded.is_some_and(|state| state.is_loaded(#field_name)) },
        );

        from_record_fields.push(quote! {
            #field_ident: #from_value
        });
        into_record_fields.push(quote! {
            if let Some(val) = #into_value {
                record.insert(#field_name.to_owned(), val);
            }
        });
        into_json_fields.push(quote! {
            if let Some(val) = #json_value { record.insert(#field_name.to_owned(), val); }
        });
    }

    quote! {
        impl ::teaql_core::TeaqlBoxedRelations for #struct_name {
            fn extend_descriptor(descriptor: &mut ::teaql_core::EntityDescriptor) {
                #(#relation_tokens)*
            }

            fn extract_from_values(record: &::teaql_core::CompactRow) -> Result<Self, ::teaql_core::EntityError> {
                Ok(Self {
                    #(#from_record_fields,)*
                })
            }

            fn inject_into_values(self, record: &mut ::std::collections::BTreeMap<String, ::teaql_core::Value>) {
                #(#into_record_fields)*
            }
            fn inject_into_json_values(self, record: &mut ::std::collections::BTreeMap<String, ::teaql_core::Value>, loaded: Option<&::teaql_core::eval::LoadState>) {
                let _ = loaded;
                #(#into_json_fields)*
            }
        }
    }
}
