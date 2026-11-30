use std::collections::BTreeSet;

use proc_macro::TokenStream;
use proc_macro2::TokenStream as TokenStream2;
use quote::{format_ident, quote};
use syn::{
    parse_macro_input, parse_quote, Attribute, Data, DeriveInput, Fields, FnArg, GenericArgument,
    ImplItem, ItemImpl, ItemStruct, LitStr, Pat, PathArguments, ReturnType, Type,
};

struct Argument {
    rust_name: syn::Ident,
    xml_name: LitStr,
    ty: Type,
}

struct MemberOptions {
    interface: LitStr,
    name: LitStr,
    output_names: Option<Vec<LitStr>>,
}

struct Method {
    rust_name: syn::Ident,
    interface: LitStr,
    member_name: LitStr,
    arguments: Vec<Argument>,
    output_names: Option<Vec<LitStr>>,
    output_type: Type,
    returns_result: bool,
}

struct Signal {
    interface: LitStr,
    member_name: LitStr,
    arguments: Vec<Argument>,
}

#[proc_macro_attribute]
pub fn alljoyn_service(attributes: TokenStream, item: TokenStream) -> TokenStream {
    let structure = parse_macro_input!(item as ItemStruct);
    match expand_service(attributes, structure) {
        Ok(expansion) => expansion.into(),
        Err(error) => error.to_compile_error().into(),
    }
}

#[proc_macro_attribute]
pub fn alljoyn_service_impl(_attributes: TokenStream, item: TokenStream) -> TokenStream {
    let implementation = parse_macro_input!(item as ItemImpl);
    match expand_service_impl(implementation) {
        Ok(expansion) => expansion.into(),
        Err(error) => error.to_compile_error().into(),
    }
}

#[proc_macro_derive(AllJoynValue)]
pub fn derive_alljoyn_value(item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as DeriveInput);
    match expand_alljoyn_value(input) {
        Ok(expansion) => expansion.into(),
        Err(error) => error.to_compile_error().into(),
    }
}

fn expand_alljoyn_value(input: DeriveInput) -> syn::Result<TokenStream2> {
    let name = input.ident;
    let fields = match input.data {
        Data::Struct(structure) => structure.fields,
        Data::Enum(_) => {
            return Err(syn::Error::new_spanned(
                name,
                "AllJoynValue can only be derived for structs",
            ))
        }
        Data::Union(_) => {
            return Err(syn::Error::new_spanned(
                name,
                "AllJoynValue cannot be derived for unions",
            ))
        }
    };

    let (field_types, accesses, locals, construction) = match fields {
        Fields::Named(fields) => {
            let mut field_types = Vec::new();
            let mut accesses = Vec::new();
            let mut initializers = Vec::new();
            for (index, field) in fields.named.into_iter().enumerate() {
                let ident = field.ident.expect("named fields have identifiers");
                let ty = field.ty;
                let local = format_ident!("__alljoyn_field_{index}");
                field_types.push(ty);
                accesses.push(quote!(#ident));
                initializers.push(quote!(#ident: #local));
            }
            let locals = (0..field_types.len())
                .map(|index| format_ident!("__alljoyn_field_{index}"))
                .collect::<Vec<_>>();
            let construction = quote!(Self { #(#initializers),* });
            (field_types, accesses, locals, construction)
        }
        Fields::Unnamed(fields) => {
            let mut field_types = Vec::new();
            let mut accesses = Vec::new();
            for (index, field) in fields.unnamed.into_iter().enumerate() {
                let index = syn::Index::from(index);
                field_types.push(field.ty);
                accesses.push(quote!(#index));
            }
            let locals = (0..field_types.len())
                .map(|index| format_ident!("__alljoyn_field_{index}"))
                .collect::<Vec<_>>();
            let construction = quote!(Self(#(#locals),*));
            (field_types, accesses, locals, construction)
        }
        Fields::Unit => {
            return Err(syn::Error::new_spanned(
                name,
                "unit structs cannot be represented as AllJoyn structs",
            ))
        }
    };

    if field_types.is_empty() {
        return Err(syn::Error::new_spanned(
            name,
            "AllJoyn structs must contain at least one field",
        ));
    }

    let field_count = field_types.len();
    let conversions = field_types.iter().zip(&locals).map(|(ty, local)| {
            quote! {
                let #local = <#ty as ::alljoyn::AllJoynValue>::from_value(
                    __alljoyn_values.next().ok_or_else(|| "missing AllJoyn struct field".to_owned())?
                )?;
            }
        }).collect::<Vec<_>>();
    let signatures = field_types
        .iter()
        .map(|ty| quote!(<#ty as ::alljoyn::AllJoynValue>::signature()));
    let values = field_types.iter().zip(&accesses).map(|(ty, access)| {
        quote! {
            <#ty as ::alljoyn::AllJoynValue>::into_value(self.#access)?
        }
    });

    let mut generics = input.generics;
    for ty in &field_types {
        generics
            .make_where_clause()
            .predicates
            .push(parse_quote!(#ty: ::alljoyn::AllJoynValue));
    }
    let (impl_generics, type_generics, where_clause) = generics.split_for_impl();

    Ok(quote! {
        impl #impl_generics ::alljoyn::AllJoynValue for #name #type_generics #where_clause {
            fn signature() -> ::std::string::String {
                format!("({})", [#(#signatures),*].concat())
            }

            fn from_value(value: ::alljoyn::Value) -> Result<Self, ::std::string::String> {
                let ::alljoyn::Value::Struct(__alljoyn_values) = value else {
                    return Err("expected an AllJoyn struct".to_owned());
                };
                if __alljoyn_values.len() != #field_count {
                    return Err(format!(
                        "expected an AllJoyn struct with {} fields, received {}",
                        #field_count,
                        __alljoyn_values.len()
                    ));
                }
                let mut __alljoyn_values = __alljoyn_values.into_iter();
                #(#conversions)*
                Ok(#construction)
            }

            fn into_value(self) -> Result<::alljoyn::Value, ::std::string::String> {
                Ok(::alljoyn::Value::Struct(vec![#(#values),*]))
            }
        }
    })
}

fn expand_service(attributes: TokenStream, structure: ItemStruct) -> syn::Result<TokenStream2> {
    let options = parse_service_options(attributes)?;
    let name = &structure.ident;
    let generics = &structure.generics;
    let (impl_generics, type_generics, where_clause) = generics.split_for_impl();
    let service_name = options.0;
    let object_path = options.1;
    Ok(quote! {
        #structure

        impl #impl_generics #name #type_generics #where_clause {
            #[doc(hidden)]
            const __ALLJOYN_SERVICE_NAME: &'static str = #service_name;
            #[doc(hidden)]
            const __ALLJOYN_OBJECT_PATH: &'static str = #object_path;
        }
    })
}

fn parse_service_options(attributes: TokenStream) -> syn::Result<(LitStr, LitStr)> {
    let metas = syn::parse::Parser::parse2(
        syn::punctuated::Punctuated::<syn::Meta, syn::Token![,]>::parse_terminated,
        attributes.into(),
    )?;
    let mut name = None;
    let mut path = None;
    for meta in metas {
        let syn::Meta::NameValue(value) = meta else {
            return Err(syn::Error::new_spanned(
                meta,
                "expected name = \"...\" or path = \"...\"",
            ));
        };
        let syn::Expr::Lit(expression) = value.value else {
            return Err(syn::Error::new_spanned(value, "expected a string literal"));
        };
        let syn::Lit::Str(literal) = expression.lit else {
            return Err(syn::Error::new_spanned(
                expression,
                "expected a string literal",
            ));
        };
        if value.path.is_ident("name") {
            name = Some(literal);
        } else if value.path.is_ident("path") {
            path = Some(literal);
        } else {
            return Err(syn::Error::new_spanned(
                value.path,
                "unknown service option",
            ));
        }
    }
    Ok((
        name.ok_or_else(|| {
            syn::Error::new(proc_macro2::Span::call_site(), "missing name = \"...\"")
        })?,
        path.ok_or_else(|| {
            syn::Error::new(proc_macro2::Span::call_site(), "missing path = \"...\"")
        })?,
    ))
}

fn expand_service_impl(mut implementation: ItemImpl) -> syn::Result<TokenStream2> {
    if implementation.trait_.is_some() {
        return Err(syn::Error::new_spanned(
            implementation,
            "alljoyn_service_impl only supports inherent impl blocks",
        ));
    }

    let mut methods = Vec::new();
    let mut signals = Vec::new();
    for item in &mut implementation.items {
        let ImplItem::Fn(method) = item else {
            continue;
        };
        let method_attribute = method
            .attrs
            .iter()
            .find(|attribute| attribute.path().is_ident("alljoyn_method"))
            .cloned();
        let signal_attribute = method
            .attrs
            .iter()
            .find(|attribute| attribute.path().is_ident("alljoyn_signal"))
            .cloned();
        if method_attribute.is_some() && signal_attribute.is_some() {
            return Err(syn::Error::new_spanned(
                method,
                "a method cannot be both an AllJoyn method and signal",
            ));
        }
        method.attrs.retain(|attribute| {
            !attribute.path().is_ident("alljoyn_method")
                && !attribute.path().is_ident("alljoyn_signal")
        });

        if let Some(attribute) = method_attribute {
            methods.push(parse_method(method, &attribute)?);
        } else if let Some(attribute) = signal_attribute {
            signals.push(parse_signal(method, &attribute)?);
        }
    }

    let interface_names = methods
        .iter()
        .map(|method: &Method| method.interface.value())
        .chain(
            signals
                .iter()
                .map(|signal: &Signal| signal.interface.value()),
        )
        .collect::<BTreeSet<_>>();
    if interface_names.is_empty() {
        return Err(syn::Error::new_spanned(
            &implementation,
            "add at least one #[alljoyn_method] or #[alljoyn_signal]",
        ));
    }

    let interface_lits = interface_names
        .iter()
        .map(|interface| LitStr::new(interface, proc_macro2::Span::call_site()))
        .collect::<Vec<_>>();
    let xml_interfaces = interface_names.iter().map(|interface_name| {
        let interface = LitStr::new(interface_name, proc_macro2::Span::call_site());
        let method_xml = methods
            .iter()
            .filter(|method| method.interface.value() == *interface_name)
            .map(method_xml);
        let signal_xml = signals
            .iter()
            .filter(|signal| signal.interface.value() == *interface_name)
            .map(signal_xml);
        quote! {
            xml.push_str(&format!("<interface name=\"{}\">", #interface));
            #(#method_xml)*
            #(#signal_xml)*
            xml.push_str("</interface>");
        }
    });
    let dispatch_arms = methods.iter().map(dispatch_method);
    let implementation_generics = &implementation.generics;
    let (impl_generics, _, where_clause) = implementation_generics.split_for_impl();
    let self_ty = &implementation.self_ty;

    Ok(quote! {
        #implementation

        impl #impl_generics #self_ty #where_clause {
            pub fn alljoyn_introspection_xml() -> String {
                let mut xml = format!(
                    "<node name=\"{}\"><interface name=\"org.freedesktop.DBus.Introspectable\"><method name=\"Introspect\"><arg type=\"s\" direction=\"out\"/></method></interface>",
                    Self::__ALLJOYN_OBJECT_PATH
                );
                #(#xml_interfaces)*
                xml.push_str("</node>");
                xml
            }

            pub async fn register_alljoyn<'__alljoyn>(
                &self,
                bus: &'__alljoyn ::alljoyn::BusAttachment,
            ) -> Result<::alljoyn::ServiceRegistration<'__alljoyn>, ::alljoyn::BusError> {
                bus.register_service(
                    Self::__ALLJOYN_SERVICE_NAME,
                    Self::__ALLJOYN_OBJECT_PATH,
                    &[#(#interface_lits),*],
                ).await
            }

            pub async fn dispatch_alljoyn(
                &self,
                bus: &::alljoyn::BusAttachment,
                message: &::alljoyn::Message,
            ) -> Result<bool, ::alljoyn::BusError> {
                if message.message_type != ::alljoyn::MessageType::MethodCall {
                    return Ok(false);
                }
                let Some(::alljoyn::HeaderField::Path(path)) = message.field(1) else {
                    bus.reply_with_error(
                        message,
                        "org.freedesktop.DBus.Error.InvalidArgs",
                        "method call has no object path",
                    ).await?;
                    return Ok(true);
                };
                if path != Self::__ALLJOYN_OBJECT_PATH {
                    return Ok(false);
                }
                let Some(::alljoyn::HeaderField::Interface(interface)) = message.field(2) else {
                    bus.reply_with_error(
                        message,
                        "org.freedesktop.DBus.Error.InvalidArgs",
                        "method call has no interface",
                    ).await?;
                    return Ok(true);
                };
                let Some(::alljoyn::HeaderField::Member(member)) = message.field(3) else {
                    bus.reply_with_error(
                        message,
                        "org.freedesktop.DBus.Error.InvalidArgs",
                        "method call has no member",
                    ).await?;
                    return Ok(true);
                };

                if interface == "org.freedesktop.DBus.Introspectable" && member == "Introspect" {
                    if !message.decode_body()?.is_empty() {
                        bus.reply_with_error(
                            message,
                            "org.freedesktop.DBus.Error.InvalidArgs",
                            "Introspect takes no arguments",
                        ).await?;
                    } else {
                        let xml = Self::alljoyn_introspection_xml();
                        bus.reply_to_method_call(
                            message,
                            "s",
                            &[::alljoyn::Value::String(xml)],
                        ).await?;
                    }
                    return Ok(true);
                }

                match (interface.as_str(), member.as_str()) {
                    #(#dispatch_arms)*
                    _ => {
                        bus.reply_with_error(
                            message,
                            "org.freedesktop.DBus.Error.UnknownMethod",
                            "method is not implemented",
                        ).await?;
                    }
                }
                Ok(true)
            }
        }
    })
}

fn parse_method(method: &mut syn::ImplItemFn, attribute: &Attribute) -> syn::Result<Method> {
    if method.sig.asyncness.is_none() {
        return Err(syn::Error::new_spanned(
            &method.sig,
            "AllJoyn methods must be async",
        ));
    }
    let options = parse_member_options(attribute, &method.sig.ident)?;
    validate_receiver(&method.sig.inputs, &method.sig)?;
    let arguments = method_arguments(&mut method.sig.inputs, 1)?;
    let declared_output = match &method.sig.output {
        ReturnType::Default => parse_quote!(()),
        ReturnType::Type(_, ty) => (**ty).clone(),
    };
    let (output_type, error_type) = split_result_type(&declared_output)?;
    if let Some(output_names) = &options.output_names {
        let output_count = output_argument_count(&output_type);
        if output_names.len() != output_count {
            return Err(syn::Error::new_spanned(
                &method.sig.output,
                format!(
                    "expected {output_count} output names, received {}",
                    output_names.len()
                ),
            ));
        }
    }
    Ok(Method {
        rust_name: method.sig.ident.clone(),
        interface: options.interface,
        member_name: options.name,
        arguments,
        output_names: options.output_names,
        output_type,
        returns_result: error_type.is_some(),
    })
}

fn parse_signal(method: &mut syn::ImplItemFn, attribute: &Attribute) -> syn::Result<Signal> {
    if method.sig.asyncness.is_none() {
        return Err(syn::Error::new_spanned(
            &method.sig,
            "AllJoyn signal emitters must be async",
        ));
    }
    let options = parse_member_options(attribute, &method.sig.ident)?;
    if options.output_names.is_some() {
        return Err(syn::Error::new_spanned(
            attribute,
            "out_names is only valid for AllJoyn methods",
        ));
    }
    validate_receiver(&method.sig.inputs, &method.sig)?;
    let Some(FnArg::Typed(bus_argument)) = method.sig.inputs.iter().nth(1) else {
        return Err(syn::Error::new_spanned(
            &method.sig,
            "signal emitter signature must be (&self, bus: &BusAttachment, ...)",
        ));
    };
    let Pat::Ident(bus_ident) = bus_argument.pat.as_ref() else {
        return Err(syn::Error::new_spanned(
            &bus_argument.pat,
            "expected an identifier for the BusAttachment argument",
        ));
    };
    let bus_ident = bus_ident.ident.clone();
    let arguments = method_arguments(&mut method.sig.inputs, 2)?;
    let argument_names = arguments
        .iter()
        .map(|argument| &argument.rust_name)
        .collect::<Vec<_>>();
    let argument_types = arguments
        .iter()
        .map(|argument| &argument.ty)
        .collect::<Vec<_>>();
    let interface = &options.interface;
    let member_name = &options.name;
    let body: syn::Block = parse_quote!({
        let __alljoyn_signature = [#(<#argument_types as ::alljoyn::AllJoynValue>::signature()),*].concat();
        let __alljoyn_values = vec![
            #(
                <#argument_types as ::alljoyn::AllJoynValue>::into_value(#argument_names)
                    .map_err(::alljoyn::BusError::InvalidServiceValue)?
            ),*
        ];
        match #bus_ident.emit_signal(
            Self::__ALLJOYN_OBJECT_PATH,
            #interface,
            #member_name,
            &__alljoyn_signature,
            &__alljoyn_values,
            None,
        ).await {
            Ok(_) => Ok(()),
            Err(error) => Err(error),
        }
    });
    method.block = body;
    Ok(Signal {
        interface: options.interface,
        member_name: options.name,
        arguments,
    })
}

fn validate_receiver(
    inputs: &syn::punctuated::Punctuated<FnArg, syn::Token![,]>,
    signature: &syn::Signature,
) -> syn::Result<()> {
    match inputs.first() {
        Some(FnArg::Receiver(receiver))
            if receiver.reference.is_some() && receiver.mutability.is_none() =>
        {
            Ok(())
        }
        _ => Err(syn::Error::new_spanned(
            signature,
            "AllJoyn handlers must use &self",
        )),
    }
}

fn method_arguments(
    inputs: &mut syn::punctuated::Punctuated<FnArg, syn::Token![,]>,
    skip: usize,
) -> syn::Result<Vec<Argument>> {
    inputs
        .iter_mut()
        .skip(skip)
        .map(|argument| {
            let FnArg::Typed(typed_argument) = argument else {
                return Err(syn::Error::new_spanned(argument, "unexpected receiver"));
            };
            let Pat::Ident(pattern) = typed_argument.pat.as_ref() else {
                return Err(syn::Error::new_spanned(
                    &typed_argument.pat,
                    "AllJoyn arguments must use simple identifier patterns",
                ));
            };
            let rust_name = pattern.ident.clone();
            let xml_name = parse_argument_name(&mut typed_argument.attrs, &rust_name)?;
            Ok(Argument {
                rust_name,
                xml_name,
                ty: (*typed_argument.ty).clone(),
            })
        })
        .collect()
}

fn parse_argument_name(attrs: &mut Vec<Attribute>, rust_name: &syn::Ident) -> syn::Result<LitStr> {
    let mut name = None;
    for attribute in attrs
        .iter()
        .filter(|attribute| attribute.path().is_ident("alljoyn_arg"))
    {
        if name.is_some() {
            return Err(syn::Error::new_spanned(
                attribute,
                "an argument can have only one #[alljoyn_arg] attribute",
            ));
        }
        attribute.parse_nested_meta(|meta| {
            if meta.path.is_ident("name") {
                if name.is_some() {
                    return Err(meta.error("argument name can only be specified once"));
                }
                name = Some(meta.value()?.parse::<LitStr>()?);
                Ok(())
            } else {
                Err(meta.error("expected name = \"...\""))
            }
        })?;
    }
    attrs.retain(|attribute| !attribute.path().is_ident("alljoyn_arg"));

    let name = name.unwrap_or_else(|| {
        LitStr::new(
            rust_name.to_string().trim_start_matches("r#"),
            rust_name.span(),
        )
    });
    if name.value().is_empty() {
        return Err(syn::Error::new_spanned(
            name,
            "AllJoyn argument names cannot be empty",
        ));
    }
    Ok(name)
}

fn parse_member_options(
    attribute: &Attribute,
    rust_name: &syn::Ident,
) -> syn::Result<MemberOptions> {
    let mut interface = None;
    let mut name = None;
    let mut output_names = None;
    attribute.parse_nested_meta(|meta| {
        if meta.path.is_ident("interface") {
            interface = Some(meta.value()?.parse::<LitStr>()?);
            Ok(())
        } else if meta.path.is_ident("name") {
            name = Some(meta.value()?.parse::<LitStr>()?);
            Ok(())
        } else if meta.path.is_ident("out_names") {
            if output_names.is_some() {
                return Err(meta.error("out_names can only be specified once"));
            }
            let content;
            syn::parenthesized!(content in meta.input);
            let names =
                syn::punctuated::Punctuated::<LitStr, syn::Token![,]>::parse_terminated(&content)?;
            if names.iter().any(|name| name.value().is_empty()) {
                return Err(meta.error("output argument names cannot be empty"));
            }
            output_names = Some(names.into_iter().collect());
            Ok(())
        } else {
            Err(meta
                .error("expected interface = \"...\", name = \"...\", or out_names(\"...\", ...)"))
        }
    })?;
    let interface = interface
        .ok_or_else(|| syn::Error::new_spanned(attribute, "missing interface = \"...\""))?;
    let name = name
        .unwrap_or_else(|| LitStr::new(&snake_to_pascal(&rust_name.to_string()), rust_name.span()));
    Ok(MemberOptions {
        interface,
        name,
        output_names,
    })
}

fn output_argument_count(ty: &Type) -> usize {
    match ty {
        Type::Tuple(tuple) => tuple.elems.len(),
        _ => 1,
    }
}

fn split_result_type(ty: &Type) -> syn::Result<(Type, Option<Type>)> {
    let Type::Path(path) = ty else {
        return Ok((ty.clone(), None));
    };
    let Some(segment) = path.path.segments.last() else {
        return Ok((ty.clone(), None));
    };
    if segment.ident != "Result" {
        return Ok((ty.clone(), None));
    }
    let PathArguments::AngleBracketed(arguments) = &segment.arguments else {
        return Err(syn::Error::new_spanned(
            ty,
            "Result must have output and error types",
        ));
    };
    let types = arguments
        .args
        .iter()
        .filter_map(|argument| match argument {
            GenericArgument::Type(ty) => Some(ty.clone()),
            _ => None,
        })
        .collect::<Vec<_>>();
    if types.len() != 2 {
        return Err(syn::Error::new_spanned(
            ty,
            "Result must have output and error types",
        ));
    }
    Ok((types[0].clone(), Some(types[1].clone())))
}

fn method_xml(method: &Method) -> TokenStream2 {
    let name = &method.member_name;
    let input_arguments = method.arguments.iter().map(|argument| {
        let xml_name = LitStr::new(
            &escape_xml_attribute(&argument.xml_name.value()),
            argument.xml_name.span(),
        );
        let ty = &argument.ty;
        quote! {
            xml.push_str(&format!(
                "<arg name=\"{}\" type=\"{}\" direction=\"in\"/>",
                #xml_name,
                <#ty as ::alljoyn::AllJoynValue>::signature()
            ));
        }
    });
    let output_type = &method.output_type;
    let output_names = method
        .output_names
        .iter()
        .flatten()
        .map(|name| LitStr::new(&escape_xml_attribute(&name.value()), name.span()))
        .collect::<Vec<_>>();
    quote! {
        xml.push_str(&format!("<method name=\"{}\">", #name));
        #(#input_arguments)*
        let __output_signatures =
            <#output_type as ::alljoyn::AllJoynOutput>::argument_signatures();
        let __output_names: &[&str] = &[#(#output_names),*];
        for (index, __output_signature) in __output_signatures.into_iter().enumerate() {
            if let Some(__output_name) = __output_names.get(index) {
                xml.push_str(&format!(
                    "<arg name=\"{}\" type=\"{}\" direction=\"out\"/>",
                    __output_name,
                    __output_signature
                ));
            } else {
                xml.push_str(&format!(
                    "<arg type=\"{}\" direction=\"out\"/>",
                    __output_signature
                ));
            }
        }
        xml.push_str("</method>");
    }
}

fn escape_xml_attribute(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('"', "&quot;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn signal_xml(signal: &Signal) -> TokenStream2 {
    let name = &signal.member_name;
    let arguments = signal.arguments.iter().map(|argument| {
        let xml_name = LitStr::new(
            &escape_xml_attribute(&argument.xml_name.value()),
            argument.xml_name.span(),
        );
        let ty = &argument.ty;
        quote! {
            xml.push_str(&format!(
                "<arg name=\"{}\" type=\"{}\"/>",
                #xml_name,
                <#ty as ::alljoyn::AllJoynValue>::signature()
            ));
        }
    });
    quote! {
        xml.push_str(&format!("<signal name=\"{}\">", #name));
        #(#arguments)*
        xml.push_str("</signal>");
    }
}

fn dispatch_method(method: &Method) -> TokenStream2 {
    let interface = &method.interface;
    let member = &method.member_name;
    let rust_name = &method.rust_name;
    let arguments = &method.arguments;
    let argument_bindings = arguments.iter().enumerate().map(|(index, argument)| {
        let index = syn::Index::from(index);
        let name = &argument.rust_name;
        let ty = &argument.ty;
        quote! {
            let #name = match <#ty as ::alljoyn::AllJoynValue>::from_value(__alljoyn_arguments[#index].clone()) {
                Ok(value) => value,
                Err(error) => {
                    bus.reply_with_error(
                        message,
                        "org.freedesktop.DBus.Error.InvalidArgs",
                        &error,
                    ).await?;
                    return Ok(true);
                }
            };
        }
    });
    let argument_names = arguments.iter().map(|argument| &argument.rust_name);
    let output_type = &method.output_type;
    let output_handling = if method.returns_result {
        quote! {
            let __alljoyn_output = match __alljoyn_result {
                Ok(output) => output,
                Err(error) => {
                    let description = ::std::string::ToString::to_string(&error);
                    bus.reply_with_error(
                        message,
                        "org.alljoyn.Error.Failed",
                        &description,
                    ).await?;
                    return Ok(true);
                }
            };
        }
    } else {
        quote! {
            let __alljoyn_output = __alljoyn_result;
        }
    };
    let argument_count = arguments.len();
    quote! {
        (#interface, #member) => {
            let __alljoyn_arguments = match message.decode_body() {
                Ok(arguments) => arguments,
                Err(error) => {
                    let description = error.to_string();
                    bus.reply_with_error(
                        message,
                        "org.freedesktop.DBus.Error.InvalidArgs",
                        &description,
                    ).await?;
                    return Ok(true);
                }
            };
            if __alljoyn_arguments.len() != #argument_count {
                bus.reply_with_error(
                    message,
                    "org.freedesktop.DBus.Error.InvalidArgs",
                    "argument count does not match the introspected method signature",
                ).await?;
                return Ok(true);
            }
            #(#argument_bindings)*
            let __alljoyn_result = self.#rust_name(#(#argument_names),*).await;
            #output_handling
            let __alljoyn_signature = <#output_type as ::alljoyn::AllJoynOutput>::signature();
            let __alljoyn_values = match ::alljoyn::AllJoynOutput::into_values(__alljoyn_output) {
                Ok(values) => values,
                Err(error) => {
                    bus.reply_with_error(
                        message,
                        "org.alljoyn.Error.Failed",
                        &error,
                    ).await?;
                    return Ok(true);
                }
            };
            bus.reply_to_method_call(message, &__alljoyn_signature, &__alljoyn_values).await?;
        }
    }
}

fn snake_to_pascal(name: &str) -> String {
    name.split('_')
        .filter(|part| !part.is_empty())
        .map(|part| {
            let mut chars = part.chars();
            chars
                .next()
                .map(|first| first.to_uppercase().collect::<String>() + chars.as_str())
                .unwrap_or_default()
        })
        .collect()
}
