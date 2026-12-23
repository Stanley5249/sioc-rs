//! The string operations of both packet codecs. Verus takes them as they are,
//! so each only wraps the standard library.

use base64::prelude::{BASE64_STANDARD, Engine as _};
use bytes::Bytes;
#[cfg(verus_only)]
use {crate::spec::outside::*, crate::spec::wire, vstd::prelude::*, vstd::utf8::encode_utf8};

/// The first character and the rest.
#[cfg_attr(verus_only, verus_spec(out => ensures
    out is None <==> text@.len() == 0,
    out is Some ==> (out->0).0 == text@[0] && ((out->0).1)@ == text@.drop_first(),
))]
pub(crate) fn pop(text: &str) -> Option<(char, &str)> {
    let mut chars = text.chars();
    match chars.next() {
        Some(first) => Some((first, chars.as_str())),
        None => None,
    }
}

/// The text without the white space before it.
#[cfg_attr(verus_only, verus_verify(external_body), verus_spec(out => ensures out@ == wire::trimmed(text@)))]
pub(crate) fn trim(text: &str) -> &str {
    text.trim_start()
}

/// The text before and after the first `separator`.
#[cfg_attr(verus_only, verus_verify(external_body), verus_spec(out => ensures
    wire::cut(text@, separator) == match out { Some((a, b)) => Some((a@, b@)), None => None },
    out is Some ==> ((out->0).1)@.len() < text@.len(),
))]
pub(crate) fn cut(text: &str, separator: char) -> Option<(&str, &str)> {
    text.split_once(separator)
}

/// The digits that the text starts with, and the rest.
#[cfg_attr(verus_only, verus_verify(external_body), verus_spec(out => ensures
    (out.0@, out.1@) == wire::lead(text@),
    wire::all_digits(out.0@),
))]
pub(crate) fn digits(text: &str) -> (&str, &str) {
    text.split_at(text.bytes().take_while(u8::is_ascii_digit).count())
}

/// The number that digits stand for, if it fits.
#[cfg_attr(verus_only, verus_spec(out =>
    requires wire::all_digits(text@),
    ensures out == wire::id(text@),
))]
pub(crate) fn number(text: &str) -> Option<u64> {
    proof! { broadcast use parsed_number; }
    text.parse().ok()
}

#[cfg_attr(verus_only, verus_spec(ensures
    final(text)@ == old(text)@ + wire::digits(number as nat),
))]
pub(crate) fn push_number(text: &mut String, number: u64) {
    proof! { broadcast use shown_number; }
    text.push_str(number.to_string().as_str());
}

/// How many bytes the text takes.
#[cfg_attr(verus_only, verus_spec(out => ensures
    out == encode_utf8(text@).len() && out <= isize::MAX,
))]
pub(crate) fn size(text: &str) -> usize {
    proof! { broadcast use text_size; }
    text.len()
}

#[cfg_attr(verus_only, verus_verify(external_body), verus_spec(ensures
    final(text)@ == old(text)@ + base64(*bytes),
))]
pub(crate) fn push_base64(text: &mut String, bytes: &Bytes) {
    BASE64_STANDARD.encode_string(bytes, text);
}

#[cfg_attr(verus_only, verus_verify(external_body), verus_spec(out => ensures
    out is Some ==> text@ == base64(out->0),
))]
pub(crate) fn from_base64(text: &str) -> Option<Bytes> {
    BASE64_STANDARD.decode(text).ok().map(Bytes::from)
}
