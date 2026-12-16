//! Attributes that ignore a test under SPICE, or without it.
//!
//! Each one adds a `cfg_attr(<spice predicate>, ignore = "<reason>")` to the test.
//! The predicate reads the `protocol_feature_spice` feature of the crate that
//! defines the test.

use proc_macro::TokenStream;
use proc_macro2::Span;
use quote::quote;
use syn::{ItemFn, LitStr, parse_macro_input};

/// The area tags that a `TODO(spice-test, <area>)` reason may name.
const AREAS: &[&str] = &["cloud_archival", "spice-ecc", "spice-resharding"];

/// Ignores the test under SPICE, with a reason that starts with a label:
///
/// - `TODO(spice-test)`, or `TODO(spice-test, <area>)` with an area from `AREAS`,
///   optionally followed by `: <what is missing>`, while a fix or SPICE support is
///   pending.
/// - `intentional: <reason>` when SPICE does not apply to the test.
///
/// Put it above `#[test]`: `#[test]` reads the `ignore` attributes when it expands,
/// so it does not see one that a macro below it adds.
#[proc_macro_attribute]
pub fn ignore_spice(attr: TokenStream, item: TokenStream) -> TokenStream {
    let reason = parse_macro_input!(attr as LitStr);
    if let Err(message) = check_label(&reason.value()) {
        return syn::Error::new(reason.span(), message).into_compile_error().into();
    }
    let test = parse_macro_input!(item as ItemFn);
    if test_attr(&test).is_none() {
        return syn::Error::new(
            test.sig.ident.span(),
            "put `#[ignore_spice]` above `#[test]`: below it, the test is not ignored",
        )
        .into_compile_error()
        .into();
    }
    quote!(#[cfg_attr(feature = "protocol_feature_spice", ignore = #reason)] #test).into()
}

/// A test that runs only under SPICE. Replaces `#[test]`.
///
/// Without SPICE, it is ignored with the reason `spice only`. On a test with another
/// test attribute, such as `#[tokio::test]`, put it above that attribute.
#[proc_macro_attribute]
pub fn spice_only_test(attr: TokenStream, item: TokenStream) -> TokenStream {
    if !attr.is_empty() {
        return syn::Error::new(Span::call_site(), "spice_only_test takes no arguments")
            .into_compile_error()
            .into();
    }
    let test = parse_macro_input!(item as ItemFn);
    let ignore =
        quote!(#[cfg_attr(not(feature = "protocol_feature_spice"), ignore = "spice only")]);
    match test_attr(&test) {
        None => quote!(#[test] #ignore #test).into(),
        Some(attr) if attr.path().is_ident("test") => {
            syn::Error::new_spanned(attr, "remove `#[test]`: `#[spice_only_test]` adds it")
                .into_compile_error()
                .into()
        }
        Some(_) => quote!(#ignore #test).into(),
    }
}

/// A test attribute such as `#[test]` or `#[tokio::test]`.
fn test_attr(test: &ItemFn) -> Option<&syn::Attribute> {
    test.attrs
        .iter()
        .find(|attr| attr.path().segments.last().is_some_and(|segment| segment.ident == "test"))
}

fn check_label(reason: &str) -> Result<(), String> {
    if let Some(rest) = reason.strip_prefix("intentional: ") {
        if rest.is_empty() || rest.starts_with(char::is_whitespace) {
            return Err("give the reason SPICE does not apply after `intentional: `".into());
        }
        return Ok(());
    }
    let Some(rest) = reason.strip_prefix("TODO(spice-test") else {
        return Err("start the reason with `TODO(spice-test)` or `intentional: <reason>`".into());
    };
    let Some((tags, note)) = rest.split_once(')') else {
        return Err("close `TODO(spice-test` with `)`".into());
    };
    if !tags.is_empty() {
        let Some(area) = tags.strip_prefix(", ") else {
            return Err("write the area as `TODO(spice-test, <area>)`".into());
        };
        if !AREAS.contains(&area) {
            return Err(format!("unknown area `{area}`, expected one of: {}", AREAS.join(", ")));
        }
    }
    let bad_note = note
        .strip_prefix(": ")
        .is_none_or(|text| text.is_empty() || text.starts_with(char::is_whitespace));
    if !note.is_empty() && bad_note {
        return Err("write the note as `TODO(spice-test): <what is missing>`".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::check_label;

    #[test]
    fn test_check_label() {
        for ok in [
            "TODO(spice-test)",
            "TODO(spice-test, spice-ecc)",
            "TODO(spice-test): what is missing",
            "TODO(spice-test, cloud_archival): what is missing",
            "intentional: a reason",
        ] {
            assert_eq!(check_label(ok), Ok(()), "{ok}");
        }
        for bad in [
            "",
            "slow",
            "TODO(spice)",
            "TODO(spice-testing)",
            "TODO(spice-test",
            "TODO(spice-test, spice-other)",
            "TODO(spice-test,spice-ecc)",
            "TODO(spice-test):",
            "TODO(spice-test):  two spaces",
            "TODO(spice-test) no colon",
            "intentional:",
            "intentional: ",
            "intentional:  two spaces",
            "spice-ignore-ok: old label",
        ] {
            assert!(check_label(bad).is_err(), "{bad}");
        }
    }
}
