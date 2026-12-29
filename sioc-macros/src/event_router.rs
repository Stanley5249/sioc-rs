use darling::FromDeriveInput;
use darling::util::{Shape, ShapeSet};
use proc_macro2::TokenStream;
use quote::{quote, quote_spanned};

use crate::attrs::SiocInput;

pub fn expand(input: &syn::DeriveInput) -> darling::Result<TokenStream> {
    let input = SiocInput::from_derive_input(input)?;
    let ident = &input.ident;
    let darling::ast::Data::Enum(variants) = input.data else {
        return Err(
            darling::Error::unsupported_shape_with_expected("struct", &"enum").with_span(ident),
        );
    };
    let shape = ShapeSet::new([Shape::Newtype]);
    let mut errors = darling::Error::accumulator();
    let variants: Vec<_> = variants
        .into_iter()
        .filter_map(|variant| {
            errors.handle(
                shape
                    .check(&variant.fields)
                    .map_err(|e| e.with_span(&variant.ident)),
            )?;
            let ty = variant.fields.fields.into_iter().next()?.ty;
            Some((variant.ident, ty))
        })
        .collect();
    errors.finish()?;

    let handler = quote!(::sioc::prelude::EventHandler);
    let name =
        |ty: &syn::Type| quote!(<<#ty as #handler>::Payload as ::sioc::prelude::EventType>::NAME);
    let try_arms = variants.iter().map(|(variant, ty)| {
        let name = name(ty);
        quote! {
            if event_name == #name {
                return <#ty as #handler>::from_event(event).map(Self::#variant);
            }
        }
    });
    let name_arms = variants.iter().map(|(variant, ty)| {
        let name = name(ty);
        quote!(Self::#variant(_) => #name,)
    });
    // A name can depend on a type parameter, which a constant cannot.
    let checks = variants
        .iter()
        .enumerate()
        .filter(|_| input.generics.params.is_empty())
        .map(|(i, (variant, ty))| {
            let (name, earlier) = (name(ty), variants[..i].iter().map(|(_, ty)| name(ty)));
            quote_spanned! {variant.span()=>
                const _: () = ::std::assert!(
                    !::sioc::__private::contains(&[#(#earlier),*], #name),
                    "an earlier variant receives the event of this one"
                );
            }
        });
    let (impl_generics, type_generics, where_clause) = input.generics.split_for_impl();

    Ok(quote! {
        #(#checks)*

        impl #impl_generics ::sioc::prelude::EventRouter for #ident #type_generics #where_clause {
            fn name(&self) -> &'static str {
                match self {
                    #(#name_arms)*
                }
            }
        }

        impl #impl_generics ::std::convert::TryFrom<::sioc::prelude::DynEvent> for #ident #type_generics #where_clause {
            type Error = ::sioc::error::EventError;

            fn try_from(event: ::sioc::prelude::DynEvent) -> ::std::result::Result<Self, ::sioc::error::EventError> {
                let payload = ::std::clone::Clone::clone(&event.payload);
                let event_name = ::sioc::payload::event_name(&payload)?;
                #(#try_arms)*
                ::std::result::Result::Err(::sioc::error::EventError::UnknownEvent(event_name.into_owned()))
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_only_enums_of_newtype_variants() {
        let expand = |source| expand(&syn::parse_str(source).unwrap());
        expand("enum Router { A(Event<A>), B(Event<B>) }").unwrap();
        for source in [
            "struct Router { a: i32 }",
            "enum Router { A { a: i32 } }",
            "enum Router { A }",
            "enum Router { A(i32, i32) }",
        ] {
            expand(source).unwrap_err();
        }
    }
}
