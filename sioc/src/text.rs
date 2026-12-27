//! The string operations shared by the two packet codecs.

use base64::prelude::{BASE64_STANDARD, Engine as _};
use bytes::Bytes;
#[cfg(verus_only)]
use {
    crate::spec::outside::*,
    crate::spec::wire,
    vstd::prelude::*,
    vstd::utf8::{self, encode_utf8},
};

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
#[cfg_attr(verus_only, verus_spec(out => ensures out@ == wire::trimmed(text@)))]
pub(crate) fn trim(text: &str) -> &str {
    let mut rest = text;
    #[cfg_attr(verus_only, verus_spec(
        invariant wire::trimmed(rest@) == wire::trimmed(text@),
        decreases rest@.len(),
    ))]
    loop {
        match pop(rest) {
            Some((c, tail)) if c.is_whitespace() => rest = tail,
            _ => return rest,
        }
    }
}

/// Convert the suffix found by a character scan into a byte boundary.
#[cfg_attr(verus_only, verus_spec(out =>
    requires
        rest@.len() <= text@.len(),
        rest@ == text@.skip(text@.len() - rest@.len()),
    ensures
        out@ == text@.take(text@.len() - rest@.len()),
        text@ == out@ + rest@,
))]
fn before<'a>(text: &'a str, rest: &str) -> &'a str {
    proof_decl! { let ghost prefix = text@.take(text@.len() - rest@.len()); }
    proof! {
        assert(text@ =~= prefix + rest@);
        utf8::encode_utf8_concat(prefix, rest@);
    }
    let at = size(text) - size(rest);
    proof! {
        let all = encode_utf8(text@);
        let suffix = encode_utf8(rest@);
        utf8::encode_utf8_valid_utf8(text@);
        utf8::is_char_boundary_start_end_of_seq(all);
        if at < all.len() {
            utf8::encode_utf8_valid_utf8(rest@);
            utf8::is_char_boundary_start_end_of_seq(suffix);
            utf8::is_char_boundary_iff_not_is_continuation_byte(suffix, 0);
            assert(all[at as int] == suffix[0]);
            utf8::is_char_boundary_iff_not_is_continuation_byte(all, at as int);
        }
    }
    let head = text.split_at(at).0;
    proof! {
        assert(encode_utf8(head@) =~= encode_utf8(prefix));
        utf8::encode_utf8_decode_utf8(head@);
        utf8::encode_utf8_decode_utf8(prefix);
    }
    head
}

/// The text before and after the first `separator`.
#[cfg_attr(verus_only, verus_spec(out => ensures
    wire::cut(text@, separator) == match out { Some((a, b)) => Some((a@, b@)), None => None },
    out is Some ==> ((out->0).1)@.len() < text@.len(),
))]
pub(crate) fn cut(text: &str, separator: char) -> Option<(&str, &str)> {
    let mut rest = text;
    #[cfg_attr(verus_only, verus_spec(
        invariant
            rest@.len() <= text@.len(),
            rest@ == text@.skip(text@.len() - rest@.len()),
            forall|i| 0 <= i < text@.len() - rest@.len() ==> #[trigger] text@[i] != separator,
        decreases rest@.len(),
    ))]
    while !rest.is_empty() {
        let (c, tail) = pop(rest).unwrap();
        proof! {
            let i = text@.len() - rest@.len();
            assert(c == text@[i]);
            assert(tail@ =~= text@.skip(i + 1));
        }
        if c == separator {
            let head = before(text, rest);
            proof! {
                assert(forall|i| 0 <= i < head@.len() ==> head@[i] == text@[i]);
                assert(text@ =~= head@.push(separator) + tail@);
                wire::cut_at(head@, tail@, separator);
            }
            return Some((head, tail));
        }
        rest = tail;
    }
    proof! {
        assert(!text@.contains(separator));
        wire::cut_none(text@, separator);
    }
    None
}

/// The digits that the text starts with, and the rest.
#[cfg_attr(verus_only, verus_spec(out => ensures
    (out.0@, out.1@) == wire::lead(text@),
    wire::all_digits(out.0@),
))]
pub(crate) fn digits(text: &str) -> (&str, &str) {
    let mut rest = text;
    #[cfg_attr(verus_only, verus_spec(
        invariant
            rest@.len() <= text@.len(),
            rest@ == text@.skip(text@.len() - rest@.len()),
            forall|i| 0 <= i < text@.len() - rest@.len() ==> wire::is_digit(#[trigger] text@[i]),
        decreases rest@.len(),
    ))]
    loop {
        match pop(rest) {
            Some((c, tail)) if c.is_ascii_digit() => {
                proof! {
                    let i = text@.len() - rest@.len();
                    assert(c == text@[i]);
                    assert(tail@ =~= text@.skip(i + 1));
                }
                rest = tail;
            }
            _ => {
                let head = before(text, rest);
                proof! {
                    assert(forall|i| 0 <= i < head@.len() ==> head@[i] == text@[i]);
                    wire::lead_at(head@, rest@);
                }
                return (head, rest);
            }
        }
    }
}

/// The number that digits stand for, if it fits.
#[cfg_attr(verus_only, verus_spec(out =>
    requires wire::all_digits(text@),
    ensures out == wire::id(text@),
))]
pub(crate) fn number(text: &str) -> Option<u64> {
    if text.is_empty() {
        return None;
    }
    let mut rest = text;
    let mut value = 0u64;
    #[cfg_attr(verus_only, verus_spec(
        invariant
            rest@.len() <= text@.len(),
            rest@ == text@.skip(text@.len() - rest@.len()),
            value == wire::number(text@.take(text@.len() - rest@.len())),
            wire::all_digits(text@), text@.len() > 0,
        decreases rest@.len(),
    ))]
    while !rest.is_empty() {
        let (digit, tail) = pop(rest).unwrap();
        proof! {
            let i = text@.len() - rest@.len();
            let prefix = text@.take(i + 1);
            assert(digit == text@[i]);
            assert(prefix.last() == digit);
            assert(prefix.drop_last() =~= text@.take(i));
            assert(tail@ =~= text@.skip(i + 1));
            wire::prefix_bound(text@, i + 1);
        }
        let next = u128::from(value) * 10 + u128::from(digit as u8 - b'0');
        if next > u128::from(u64::MAX) {
            return None;
        }
        value = next as u64;
        rest = tail;
    }
    proof! { assert(text@.take(text@.len() as int) =~= text@); }
    Some(value)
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
    out == encode_utf8(text@).len(),
))]
#[expect(
    clippy::needless_as_bytes,
    reason = "the slice length proves the UTF-8 byte count fits in usize"
)]
pub(crate) fn size(text: &str) -> usize {
    text.as_bytes().len()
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

    fn until(text: &str, stops: impl Fn(char) -> bool) -> (String, Vec<char>) {
        let chars: Vec<_> = text.chars().collect();
        let at = chars.iter().position(|&c| stops(c)).unwrap_or(chars.len());
        (chars[..at].iter().collect(), chars[at..].to_vec())
    }

    #[test]
    fn texts_split_as_the_specification_says() {
        assert_eq!(cut("台灣。測試。", '。'), Some(("台灣", "測試。")));
        assert_eq!(digits("42０3"), ("42", "０3"));
        for text in ["\t\r\n 0", "\u{2003}\u{3000}9", "\u{200b}a", " \u{a0}"] {
            assert_eq!(trim(text), text.trim_start());
        }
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
        let zeros = "0".repeat(4096);
        assert_eq!(number(&format!("{zeros}42")), Some(42));
        assert_eq!(number(&format!("18446744073709551616{zeros}")), None);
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
