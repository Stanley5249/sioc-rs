use darling::FromDeriveInput;
use proc_macro2::TokenStream;
use quote::{ToTokens, format_ident, quote, quote_spanned};

use crate::attrs::{SiocField, SiocInput, member};

pub fn expand(input: &syn::DeriveInput) -> darling::Result<TokenStream> {
    let input = SiocInput::from_derive_input(input)?;
    let fields = crate::attrs::payload_fields(&input)?;
    let owned = quote!(::sioc::__private::serde::de::DeserializeOwned);
    let generics = crate::attrs::bounded(&input, fields, owned.clone(), |field| {
        let ty = &field.ty;
        if field.flatten.is_present() {
            quote!(#ty: ::std::iter::IntoIterator<Item: #owned>
                + ::std::iter::FromIterator<<#ty as ::std::iter::IntoIterator>::Item>)
        } else if field.default.is_present() {
            quote!(#ty: #owned + ::std::default::Default)
        } else {
            quote!(#ty: #owned)
        }
    });
    let (impl_generics, type_generics, where_clause) = generics.split_for_impl();
    let ident = &input.ident;
    let body = generate_body(&input, fields);

    Ok(quote! {
        impl #impl_generics ::sioc::prelude::DeserializePayload for #ident #type_generics #where_clause {
            fn deserialize_payload<'__sioc_de, __SiocSequence>(__seq: &mut __SiocSequence) -> ::std::result::Result<Self, __SiocSequence::Error>
            where
                __SiocSequence: ::sioc::__private::serde::de::SeqAccess<'__sioc_de>,
            {
                #body
            }
        }
    })
}

fn generate_body(input: &SiocInput, fields: &darling::ast::Fields<SiocField>) -> TokenStream {
    let vars: Vec<_> = (0..fields.len())
        .map(|pos| format_ident!("__sioc_field_{pos}"))
        .collect();

    let missing = |name: &str| quote!(<__SiocSequence::Error as ::sioc::__private::serde::de::Error>::missing_field(#name));
    let decls = fields
        .iter()
        .zip(&vars)
        .enumerate()
        .map(|(i, (field, var))| {
            let ty = &field.ty;
            if field.flatten.is_present() {
                quote_spanned! {field.span()=>
                    let #var = ::std::iter::from_fn(|| {
                        __seq.next_element::<<#ty as ::std::iter::IntoIterator>::Item>().transpose()
                    })
                    .collect::<::std::result::Result<#ty, _>>()?;
                }
            } else if field.default.is_present() {
                quote_spanned! {field.span()=>
                    let #var = __seq.next_element::<#ty>()?.unwrap_or_default();
                }
            } else {
                let missing = missing(&member(i, field).to_token_stream().to_string());
                quote_spanned! {field.span()=>
                    let #var = __seq.next_element::<#ty>()?.ok_or_else(|| #missing)?;
                }
            }
        });

    let object = input.object.is_present();
    let drain = if fields.iter().any(|field| field.flatten.is_present()) {
        // The final field already read through the end of the sequence.
        TokenStream::new()
    } else if input.strict.is_present() {
        let count = if object { 1 } else { fields.len() };
        let expected = format!("expected exactly {count} payload elements");
        quote! {
            if __seq.next_element::<::sioc::__private::serde::de::IgnoredAny>()?.is_some() {
                return ::std::result::Result::Err(
                    ::sioc::__private::serde::de::Error::custom(#expected)
                );
            }
        }
    } else {
        quote! {
            <() as ::sioc::prelude::DeserializePayload>::deserialize_payload(__seq)?;
        }
    };

    let named_fields = fields.iter().zip(&vars).map(|(field, var)| {
        let name = &field.ident;
        quote! { #name: #var }
    });
    let construct = match fields.style {
        darling::ast::Style::Struct => quote! { Self { #(#named_fields),* } },
        darling::ast::Style::Tuple => quote! { Self(#(#vars),*) },
        darling::ast::Style::Unit => quote! { Self },
    };

    if object {
        let missing = missing(&input.ident.to_string());
        return quote! {
            let object = __seq.next_element::<Self>()?.ok_or_else(|| #missing)?;
            #drain
            ::std::result::Result::Ok(object)
        };
    }
    quote! {
        #(#decls)*
        #drain
        ::std::result::Result::Ok(#construct)
    }
}
