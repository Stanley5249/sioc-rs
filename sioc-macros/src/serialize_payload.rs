use darling::FromDeriveInput;
use proc_macro2::TokenStream;
use quote::{quote, quote_spanned};

use crate::attrs::{SiocField, SiocInput, member};

pub fn expand(input: &syn::DeriveInput) -> darling::Result<TokenStream> {
    let input = SiocInput::from_derive_input(input)?;
    let fields = crate::attrs::payload_fields(&input)?;
    let serialize = quote!(::sioc::__private::serde::Serialize);
    let generics = crate::attrs::bounded(&input, fields, serialize.clone(), |field| {
        let ty = &field.ty;
        if field.flatten.is_present() {
            quote!(for<'__sioc> &'__sioc #ty: ::std::iter::IntoIterator<Item: #serialize>)
        } else {
            quote!(#ty: #serialize)
        }
    });
    let (impl_generics, type_generics, where_clause) = generics.split_for_impl();
    let ident = &input.ident;
    let body = if input.object.is_present() {
        quote!(__seq.serialize_element(self))
    } else {
        generate_body(fields)
    };

    Ok(quote! {
        impl #impl_generics ::sioc::prelude::SerializePayload for #ident #type_generics #where_clause {
            fn serialize_payload<__SiocSequence>(&self, __seq: &mut __SiocSequence) -> ::std::result::Result<(), __SiocSequence::Error>
            where
                __SiocSequence: ::sioc::__private::serde::ser::SerializeSeq,
            {
                #body
            }
        }
    })
}

fn generate_body(fields: &darling::ast::Fields<SiocField>) -> TokenStream {
    let it = fields.iter().enumerate().map(|(i, field)| {
        let accessor = member(i, field);
        if field.flatten.is_present() {
            quote_spanned! {field.span()=>
                for el in &self.#accessor {
                    __seq.serialize_element(&el)?;
                }
            }
        } else {
            quote_spanned! {field.span()=> __seq.serialize_element(&self.#accessor)?; }
        }
    });

    quote! {
        #(#it)*
        ::std::result::Result::Ok(())
    }
}
