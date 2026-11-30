use proc_macro::TokenStream;
use proc_macro2::TokenStream as TokenStream2;
use quote::quote;
use syn::{
    parse_macro_input, parse_quote, punctuated::Punctuated, Attribute, FnArg, GenericArgument,
    GenericParam, ImplItem, ItemImpl, ItemStruct, Lifetime, LifetimeParam, LitStr, Pat,
    PathArguments, ReturnType, Token, Type,
};

struct ClientOptions {
    name: LitStr,
    path: LitStr,
    signal_sender: Option<LitStr>,
}

struct MemberOptions {
    interface: LitStr,
    name: LitStr,
}

struct Argument {
    rust_name: syn::Ident,
    ty: Type,
}

/// Declares a typed AllJoyn client proxy.
///
/// The annotated item must be a unit struct. The macro adds the bus reference,
/// destination, object path, session id, and optional signal sender fields, and
/// generates `new`, `with_destination`, `with_session_id`, and
/// `with_signal_sender` constructors.
///
/// ```ignore
/// #[alljoyn_client(
///     name = "org.example.Greeter",
///     path = "/org/example/Greeter"
/// )]
/// struct GreeterClient;
/// ```
#[proc_macro_attribute]
pub fn alljoyn_client(attributes: TokenStream, item: TokenStream) -> TokenStream {
    let structure = parse_macro_input!(item as ItemStruct);
    match expand_client(attributes, structure) {
        Ok(expansion) => expansion.into(),
        Err(error) => error.to_compile_error().into(),
    }
}

/// Generates the body of typed client methods and typed signal subscriptions.
///
/// Methods are declared with `#[alljoyn_call(...)]` and signals with
/// `#[alljoyn_signal(...)]` inside the annotated inherent impl block.
#[proc_macro_attribute]
pub fn alljoyn_client_impl(_attributes: TokenStream, item: TokenStream) -> TokenStream {
    let implementation = parse_macro_input!(item as ItemImpl);
    match expand_client_impl(implementation) {
        Ok(expansion) => expansion.into(),
        Err(error) => error.to_compile_error().into(),
    }
}

fn expand_client(attributes: TokenStream, structure: ItemStruct) -> syn::Result<TokenStream2> {
    let options = parse_client_options(attributes)?;
    if !structure.generics.params.is_empty() {
        return Err(syn::Error::new_spanned(
            &structure.generics,
            "alljoyn_client does not support generic client structs",
        ));
    }
    if !matches!(structure.fields, syn::Fields::Unit) {
        return Err(syn::Error::new_spanned(
            &structure.fields,
            "alljoyn_client expects a unit struct; the macro adds the bus, destination, path, and session fields",
        ));
    }

    let name = structure.ident;
    let visibility = structure.vis;
    let attributes = structure.attrs;
    let service_name = options.name;
    let object_path = options.path;
    let signal_sender = match options.signal_sender {
        Some(sender) => quote!(::std::option::Option::Some(#sender.to_owned())),
        None => quote!(::std::option::Option::None),
    };
    let lifetime = Lifetime::new("'__alljoyn", proc_macro2::Span::call_site());

    Ok(quote! {
        #(#attributes)*
        #visibility struct #name<#lifetime> {
            #[doc(hidden)]
            pub __alljoyn_bus: &'__alljoyn ::alljoyn::BusAttachment,
            #[doc(hidden)]
            pub __alljoyn_destination: ::std::string::String,
            #[doc(hidden)]
            pub __alljoyn_path: ::std::string::String,
            #[doc(hidden)]
            pub __alljoyn_session_id: ::std::option::Option<u32>,
            #[doc(hidden)]
            pub __alljoyn_signal_sender: ::std::option::Option<::std::string::String>,
        }

        impl<#lifetime> #name<#lifetime> {
            /// Creates a client for the configured service name and object path.
            pub fn new(bus: &'__alljoyn ::alljoyn::BusAttachment) -> Self {
                Self {
                    __alljoyn_bus: bus,
                    __alljoyn_destination: #service_name.to_owned(),
                    __alljoyn_path: #object_path.to_owned(),
                    __alljoyn_session_id: ::std::option::Option::None,
                    __alljoyn_signal_sender: #signal_sender,
                }
            }

            /// Overrides the destination used by method calls.
            pub fn with_destination(
                mut self,
                destination: impl ::std::convert::Into<::std::string::String>,
            ) -> Self {
                self.__alljoyn_destination = destination.into();
                self
            }

            /// Associates calls and signals with a joined session.
            pub fn with_session_id(mut self, session_id: u32) -> Self {
                self.__alljoyn_session_id = ::std::option::Option::Some(session_id);
                self
            }

            /// Restricts signal subscriptions to a specific sender.
            ///
            /// By default, signals are matched by object path, interface, and
            /// member without filtering the sender. Use the service unique name
            /// here when several services expose the same signal.
            pub fn with_signal_sender(
                mut self,
                sender: impl ::std::convert::Into<::std::string::String>,
            ) -> Self {
                self.__alljoyn_signal_sender = ::std::option::Option::Some(sender.into());
                self
            }

            /// Returns the destination used for method calls.
            pub fn destination(&self) -> &str {
                &self.__alljoyn_destination
            }

            /// Returns the configured object path.
            pub fn path(&self) -> &str {
                &self.__alljoyn_path
            }

            /// Returns the joined session id, if any.
            pub fn session_id(&self) -> ::std::option::Option<u32> {
                self.__alljoyn_session_id
            }

            #[doc(hidden)]
            pub fn __alljoyn_proxy(&self) -> ::alljoyn::ProxyObject<'_> {
                let proxy = self.__alljoyn_bus.proxy_object(
                    &self.__alljoyn_destination,
                    &self.__alljoyn_path,
                );
                match self.__alljoyn_session_id {
                    ::std::option::Option::Some(session_id) => proxy.with_session_id(session_id),
                    ::std::option::Option::None => proxy,
                }
            }
        }
    })
}

fn parse_client_options(attributes: TokenStream) -> syn::Result<ClientOptions> {
    let metas = syn::parse::Parser::parse2(
        Punctuated::<syn::Meta, Token![,]>::parse_terminated,
        attributes.into(),
    )?;
    let mut name = None;
    let mut path = None;
    let mut signal_sender = None;
    for meta in metas {
        let syn::Meta::NameValue(value) = meta else {
            return Err(syn::Error::new_spanned(
                meta,
                "expected name = \"...\", path = \"...\", or signal_sender = \"...\"",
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
        } else if value.path.is_ident("signal_sender") {
            signal_sender = Some(literal);
        } else {
            return Err(syn::Error::new_spanned(value.path, "unknown client option"));
        }
    }
    Ok(ClientOptions {
        name: name.ok_or_else(|| {
            syn::Error::new(proc_macro2::Span::call_site(), "missing name = \"...\"")
        })?,
        path: path.ok_or_else(|| {
            syn::Error::new(proc_macro2::Span::call_site(), "missing path = \"...\"")
        })?,
        signal_sender,
    })
}

fn expand_client_impl(mut implementation: ItemImpl) -> syn::Result<TokenStream2> {
    if implementation.trait_.is_some() {
        return Err(syn::Error::new_spanned(
            implementation,
            "alljoyn_client_impl only supports inherent impl blocks",
        ));
    }
    if !implementation.generics.params.is_empty() {
        return Err(syn::Error::new_spanned(
            &implementation.generics,
            "alljoyn_client_impl does not support generic parameters; write `impl Client { ... }`",
        ));
    }

    let lifetime = Lifetime::new("'__alljoyn", proc_macro2::Span::call_site());
    let Type::Path(type_path) = implementation.self_ty.as_mut() else {
        return Err(syn::Error::new_spanned(
            &implementation.self_ty,
            "alljoyn_client_impl expects a named client type",
        ));
    };
    let Some(segment) = type_path.path.segments.last_mut() else {
        return Err(syn::Error::new_spanned(
            &implementation.self_ty,
            "alljoyn_client_impl expects a named client type",
        ));
    };
    segment.arguments = PathArguments::AngleBracketed(parse_quote!(<#lifetime>));
    implementation
        .generics
        .params
        .push(GenericParam::Lifetime(LifetimeParam::new(lifetime)));

    let mut member_count = 0usize;
    for item in &mut implementation.items {
        let ImplItem::Fn(method) = item else {
            continue;
        };
        let call_attribute = method
            .attrs
            .iter()
            .find(|attribute| attribute.path().is_ident("alljoyn_call"))
            .cloned();
        let signal_attribute = method
            .attrs
            .iter()
            .find(|attribute| attribute.path().is_ident("alljoyn_signal"))
            .cloned();
        if call_attribute.is_some() && signal_attribute.is_some() {
            return Err(syn::Error::new_spanned(
                method,
                "a client method cannot be both #[alljoyn_call] and #[alljoyn_signal]",
            ));
        }
        method.attrs.retain(|attribute| {
            !attribute.path().is_ident("alljoyn_call")
                && !attribute.path().is_ident("alljoyn_signal")
        });

        if let Some(attribute) = call_attribute {
            expand_call_method(method, &attribute)?;
            member_count += 1;
        } else if let Some(attribute) = signal_attribute {
            expand_signal_method(method, &attribute)?;
            member_count += 1;
        }
    }

    if member_count == 0 {
        return Err(syn::Error::new_spanned(
            &implementation,
            "add at least one #[alljoyn_call] or #[alljoyn_signal]",
        ));
    }

    Ok(quote! {
        #implementation
    })
}

fn expand_call_method(method: &mut syn::ImplItemFn, attribute: &Attribute) -> syn::Result<()> {
    if method.sig.asyncness.is_none() {
        return Err(syn::Error::new_spanned(
            &method.sig,
            "AllJoyn client methods must be async",
        ));
    }
    let options = parse_member_options(attribute, &method.sig.ident)?;
    validate_receiver(&method.sig.inputs, &method.sig)?;
    let arguments = method_arguments(&mut method.sig.inputs, 1)?;

    let declared_output = match &method.sig.output {
        ReturnType::Default => {
            return Err(syn::Error::new_spanned(
                &method.sig,
                "AllJoyn client methods must return Result<T, E>",
            ))
        }
        ReturnType::Type(_, ty) => (**ty).clone(),
    };
    let Some((output_type, _error_type)) = split_result_type(&declared_output) else {
        return Err(syn::Error::new_spanned(
            &method.sig.output,
            "AllJoyn client methods must return Result<T, E>",
        ));
    };

    let interface = &options.interface;
    let member = &options.name;
    let argument_names = arguments
        .iter()
        .map(|argument| &argument.rust_name)
        .collect::<Vec<_>>();
    let argument_types = arguments
        .iter()
        .map(|argument| &argument.ty)
        .collect::<Vec<_>>();
    let signature = if argument_types.is_empty() {
        quote!(::std::string::String::new())
    } else {
        quote!([#(<#argument_types as ::alljoyn::AllJoynValue>::signature()),*].concat())
    };
    let values = if argument_types.is_empty() {
        quote!(::std::vec::Vec::<::alljoyn::Value>::new())
    } else {
        quote!(vec![
            #(
                <#argument_types as ::alljoyn::AllJoynValue>::into_value(#argument_names)
                    .map_err(::alljoyn::BusError::InvalidServiceValue)?
            ),*
        ])
    };

    method.block = parse_quote!({
        let __alljoyn_signature = #signature;
        let __alljoyn_values = #values;
        let __alljoyn_reply = self
            .__alljoyn_proxy()
            .call_method(#interface, #member, &__alljoyn_signature, &__alljoyn_values)
            .await?;
        let __alljoyn_output =
            <#output_type as ::alljoyn::AllJoynOutput>::from_values(__alljoyn_reply)
                .map_err(::alljoyn::BusError::InvalidServiceValue)?;
        ::std::result::Result::Ok(__alljoyn_output)
    });
    Ok(())
}

fn expand_signal_method(method: &mut syn::ImplItemFn, attribute: &Attribute) -> syn::Result<()> {
    if method.sig.asyncness.is_none() {
        return Err(syn::Error::new_spanned(
            &method.sig,
            "AllJoyn signal subscriptions must be async",
        ));
    }
    let options = parse_member_options(attribute, &method.sig.ident)?;
    validate_receiver(&method.sig.inputs, &method.sig)?;
    let payload_types = signal_arguments(&mut method.sig.inputs, 1)?;

    let receiver = method.sig.inputs.first().cloned();
    method.sig.inputs = Punctuated::new();
    if let Some(receiver) = receiver {
        method.sig.inputs.push(receiver);
    }

    if payload_types.is_empty() {
        match &method.sig.output {
            ReturnType::Type(_, ty) => {
                if split_result_type(ty).is_none() {
                    return Err(syn::Error::new_spanned(
                        &method.sig.output,
                        "a signal without payload parameters must return Result<TypedSignalReceiver<'_, T>, E>",
                    ));
                }
            }
            ReturnType::Default => {
                return Err(syn::Error::new_spanned(
                    &method.sig,
                    "a signal without payload parameters must return Result<TypedSignalReceiver<'_, T>, E>",
                ))
            }
        }
    } else {
        let payload = if payload_types.len() == 1 {
            payload_types[0].clone()
        } else {
            parse_quote!((#(#payload_types),*))
        };
        method.sig.output = parse_quote!(
            -> ::std::result::Result<
                ::alljoyn::TypedSignalReceiver<'_, #payload>,
                ::alljoyn::BusError,
            >
        );
    }

    let interface = &options.interface;
    let member = &options.name;
    method.block = parse_quote!({
        let __alljoyn_receiver = self
            .__alljoyn_bus
            .subscribe_signal(
                self.__alljoyn_signal_sender.as_deref(),
                &self.__alljoyn_path,
                #interface,
                #member,
                self.__alljoyn_session_id,
            )
            .await?;
        ::std::result::Result::Ok(::alljoyn::TypedSignalReceiver::new(__alljoyn_receiver))
    });
    Ok(())
}

fn parse_member_options(
    attribute: &Attribute,
    rust_name: &syn::Ident,
) -> syn::Result<MemberOptions> {
    let mut interface = None;
    let mut name = None;
    attribute.parse_nested_meta(|meta| {
        if meta.path.is_ident("interface") {
            interface = Some(meta.value()?.parse::<LitStr>()?);
            Ok(())
        } else if meta.path.is_ident("name") {
            name = Some(meta.value()?.parse::<LitStr>()?);
            Ok(())
        } else {
            Err(meta.error("expected interface = \"...\" or name = \"...\""))
        }
    })?;
    let interface = interface
        .ok_or_else(|| syn::Error::new_spanned(attribute, "missing interface = \"...\""))?;
    let name = name
        .unwrap_or_else(|| LitStr::new(&snake_to_pascal(&rust_name.to_string()), rust_name.span()));
    Ok(MemberOptions { interface, name })
}

fn validate_receiver(
    inputs: &Punctuated<FnArg, Token![,]>,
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
            "AllJoyn client members must use &self",
        )),
    }
}

fn method_arguments(
    inputs: &mut Punctuated<FnArg, Token![,]>,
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
                    "AllJoyn client arguments must use simple identifier patterns",
                ));
            };
            typed_argument
                .attrs
                .retain(|attribute| !attribute.path().is_ident("alljoyn_arg"));
            Ok(Argument {
                rust_name: pattern.ident.clone(),
                ty: (*typed_argument.ty).clone(),
            })
        })
        .collect()
}

fn signal_arguments(
    inputs: &mut Punctuated<FnArg, Token![,]>,
    skip: usize,
) -> syn::Result<Vec<Type>> {
    inputs
        .iter_mut()
        .skip(skip)
        .map(|argument| {
            let FnArg::Typed(typed_argument) = argument else {
                return Err(syn::Error::new_spanned(argument, "unexpected receiver"));
            };
            typed_argument
                .attrs
                .retain(|attribute| !attribute.path().is_ident("alljoyn_arg"));
            Ok((*typed_argument.ty).clone())
        })
        .collect()
}

fn split_result_type(ty: &Type) -> Option<(Type, Type)> {
    let Type::Path(path) = ty else {
        return None;
    };
    let segment = path.path.segments.last()?;
    if segment.ident != "Result" {
        return None;
    }
    let PathArguments::AngleBracketed(arguments) = &segment.arguments else {
        return None;
    };
    let types = arguments
        .args
        .iter()
        .filter_map(|argument| match argument {
            GenericArgument::Type(ty) => Some(ty.clone()),
            _ => None,
        })
        .collect::<Vec<_>>();
    if types.len() == 2 {
        Some((types[0].clone(), types[1].clone()))
    } else {
        None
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
