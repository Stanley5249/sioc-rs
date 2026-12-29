//! The string operations of both packet codecs. Verus takes them as they are,
//! so each only wraps the standard library.

use std::borrow::Cow;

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

/// Allocates nothing, unlike `to_string`, because every request has an id.
#[cfg_attr(verus_only, verus_spec(
    ensures final(text)@ == old(text)@ + wire::digits(number as nat),
    decreases number,
))]
pub(crate) fn push_number(text: &mut String, number: u64) {
    if number >= 10 {
        push_number(text, number / 10);
    }
    text.push((b'0' + (number % 10) as u8) as char);
    proof! { assert(text@ =~= old(text)@ + wire::digits(number as nat)); }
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

/// Replaces the escape of half a surrogate pair in JSON with that of U+FFFD.
/// JavaScript sends one for a string cut inside an emoji, and `serde_json`
/// reads no string that holds it.
pub(crate) fn mend(json: &str) -> Cow<'_, str> {
    let unit = |at: usize| {
        let digits = json.get(at..at + 6)?.strip_prefix("\\u")?;
        u16::from_str_radix(digits, 16).ok()
    };
    let mut out = String::new();
    let (mut copied, mut at) = (0, 0);
    while let Some(next) = json.get(at..).and_then(|rest| rest.find('\\')) {
        at += next;
        at += match (unit(at), unit(at + 6)) {
            (Some(0xD800..=0xDBFF), Some(0xDC00..=0xDFFF)) => 12,
            (Some(0xD800..=0xDFFF), _) => {
                out.push_str(&json[copied..at]);
                out.push_str("\\ufffd");
                copied = at + 6;
                6
            }
            _ => 2,
        };
    }
    if copied == 0 {
        return Cow::Borrowed(json);
    }
    out.push_str(&json[copied..]);
    Cow::Owned(out)
}

/// Compares each function that the proofs trust with the definition in
/// `spec/wire.rs`, written out by hand.
#[cfg(test)]
mod tests {
    use super::*;

    /// Texts of up to `len` characters that matter to a codec, and one that
    /// takes four bytes.
    fn texts(len: usize) -> Vec<String> {
        let mut texts = vec![String::new()];
        let mut start = 0;
        for _ in 0..len {
            let end = texts.len();
            for at in start..end {
                for next in ['0', '9', 'a', ',', '-', '/', ' ', '\x1e', '🦀'] {
                    texts.push(format!("{}{next}", texts[at]));
                }
            }
            start = end;
        }
        texts
    }

    #[test]
    fn half_a_surrogate_pair_becomes_the_replacement_character() {
        for (json, mended) in [
            (r#""\ud83d""#, r#""\ufffd""#),
            (
                r#""\uDE00\ud83d\ud83d\ude00\ud83dx""#,
                r#""\ufffd\ufffd\ud83d\ude00\ufffdx""#,
            ),
            (r#""\\ud83d \n\u00e9""#, r#""\\ud83d \n\u00e9""#),
            // Not JSON, which the reader refuses.
            (r"\é\u\ud8", r"\é\u\ud8"),
        ] {
            assert_eq!(mend(json), mended);
        }
    }

    fn until(text: &str, stops: impl Fn(char) -> bool) -> (String, Vec<char>) {
        let chars: Vec<_> = text.chars().collect();
        let at = chars.iter().position(|&c| stops(c)).unwrap_or(chars.len());
        (chars[..at].iter().collect(), chars[at..].to_vec())
    }

    #[test]
    fn texts_split_as_the_specification_says() {
        for text in texts(4) {
            let (before, rest) = until(&text, |c| c == ',');
            let after = rest.get(1..).map(String::from_iter);
            let expected = after.as_ref().map(|after| (&*before, &**after));
            assert_eq!(cut(&text, ','), expected, "{text:?}");

            let (lead, rest) = until(&text, |c| !c.is_ascii_digit());
            let rest = String::from_iter(rest);
            assert_eq!(digits(&text), (&*lead, &*rest), "{text:?}");

            let (_, rest) = until(&text, |c| c != ' ');
            assert_eq!(trim(&text), String::from_iter(rest), "{text:?}");
        }
    }

    #[test]
    fn numbers_read_and_write_as_the_specification_says() {
        for (text, expected) in [
            ("", None),
            ("0", Some(0)),
            ("007", Some(7)),
            ("18446744073709551615", Some(u64::MAX)),
            ("18446744073709551616", None),
        ] {
            assert_eq!(number(text), expected, "{text:?}");
        }
        for number in [0, 9, 10, 1_000_203, u64::MAX] {
            let mut digits = Vec::new();
            let mut rest = number;
            while digits.is_empty() || rest > 0 {
                digits.insert(0, char::from(b'0' + (rest % 10) as u8));
                rest /= 10;
            }
            let mut text = "a".to_owned();
            push_number(&mut text, number);
            assert_eq!(text[1..], String::from_iter(digits));
        }
    }

    /// `from_base64` promises that its text is the only one for these bytes.
    #[test]
    fn base64_has_one_text_for_the_same_bytes() {
        for bytes in [&b""[..], b"a", b"ab", b"abc", &[0xfb, 0xff]] {
            let mut text = String::new();
            push_base64(&mut text, &Bytes::copy_from_slice(bytes));
            assert_eq!(from_base64(&text).as_deref(), Some(bytes));
        }
        for text in ["YQ", "YR==", "YQ==\n", "-_8=", "Y Q=="] {
            assert_eq!(from_base64(text), None, "{text:?}");
        }
    }
}
