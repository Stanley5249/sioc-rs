use darling::FromDeriveInput;
use proc_macro2::TokenStream;
use quote::quote;

use crate::attrs::{SiocField, SiocInput};

pub fn expand(input: &syn::DeriveInput) -> darling::Result<TokenStream> {
    let input = SiocInput::from_derive_input(input)?;
    let fields = crate::attrs::payload_fields(&input)?;
    let sequence = crate::attrs::fresh_type_ident(&input.generics, "__SiocSequence");
    let (impl_generics, type_generics, where_clause) = input.generics.split_for_impl();
    let ident = &input.ident;
    let body = generate_body(fields);

    Ok(quote! {
        impl #impl_generics ::sioc::prelude::SerializePayload for #ident #type_generics #where_clause {
            fn serialize_payload<#sequence>(&self, __seq: &mut #sequence) -> ::std::result::Result<(), #sequence::Error>
            where
                #sequence: ::sioc::__private::serde::ser::SerializeSeq,
            {
                #body
            }
        }
    })
}

fn generate_body(fields: &darling::ast::Fields<SiocField>) -> TokenStream {
    let it = fields.iter().enumerate().map(|(i, field)| {
        let accessor = if let Some(name) = &field.ident {
            quote! { #name }
        } else {
            let index = syn::Index::from(i);
            quote! { #index }
        };

        if field.flatten.is_present() {
            quote! {
                for el in &self.#accessor {
                    __seq.serialize_element(el)?;
                }
            }
        } else {
            quote! { __seq.serialize_element(&self.#accessor)?; }
        }
    });

    quote! {
        #(#it)*
        ::std::result::Result::Ok(())
    }
}
