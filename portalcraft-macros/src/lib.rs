//! The contract macro behind `portalcraft::emitter`.

use proc_macro::TokenStream;
use quote::quote;
use syn::{FnArg, ItemTrait, Pat, TraitItem, parse_macro_input};

/// The name a parameter travels under: leading underscores dropped, as objectspell does.
fn wire_name(ident: &syn::Ident) -> String {
    ident.to_string().trim_start_matches('_').to_string()
}

/// Declares a component that lives in another subsystem: its emitter block, and nothing else.
///
/// Registers the contract — routes, parameter names, and a decoder for each signal — so a
/// `Portal` can stand the component in locally. The block itself is consumed.
#[proc_macro_attribute]
pub fn emitter(_attr: TokenStream, item: TokenStream) -> TokenStream {
    let contract = parse_macro_input!(item as ItemTrait);
    let channel = contract.ident.to_string();

    let mut routes = Vec::new();
    let mut arms = Vec::new();

    for item in &contract.items {
        let TraitItem::Fn(method) = item else {
            return syn::Error::new_spanned(
                item,
                "a contract declares signals only: `async fn name(param: Type);`",
            )
            .to_compile_error()
            .into();
        };

        let route = method.sig.ident.to_string();
        let mut idents = Vec::new();
        let mut names = Vec::new();
        let mut types = Vec::new();

        for input in &method.sig.inputs {
            let FnArg::Typed(typed) = input else {
                return syn::Error::new_spanned(input, "a signal declaration takes no `self`")
                    .to_compile_error()
                    .into();
            };
            let Pat::Ident(pat) = &*typed.pat else {
                return syn::Error::new_spanned(&typed.pat, "a signal parameter must be a name")
                    .to_compile_error()
                    .into();
            };
            idents.push(pat.ident.clone());
            names.push(wire_name(&pat.ident));
            types.push((*typed.ty).clone());
        }

        routes.push(quote! {
            ::portalcraft::__private::RouteParams { name: #route, params: &[#(#names),*] }
        });
        arms.push(quote! {
            #route => {
                let (#(#idents,)*): (#(#types,)*) =
                    ::portalcraft::__private::decode_args(#channel, route, bytes)?;
                Ok(::portalcraft::__private::Signal::new(#channel, #route)
                    #(.with_param(#names, #idents))*)
            }
        });
    }

    quote! {
        ::portalcraft::__private::inventory::submit! {
            ::portalcraft::__private::ContractRegistration {
                channel: #channel,
                routes: &[#(#routes),*],
                decode: |route, bytes| {
                    let _ = &bytes;
                    match route {
                        #(#arms)*
                        _ => Err(::portalcraft::__private::unknown_route(#channel, route)),
                    }
                },
            }
        }
    }
    .into()
}
