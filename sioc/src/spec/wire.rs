//! What a Socket.IO packet looks like as text, as `parser.rs` explains.

use vstd::prelude::*;

verus! {

pub open spec fn is_digit(c: char) -> bool {
    '0' <= c <= '9'
}

pub open spec fn all_digits(s: Seq<char>) -> bool {
    forall|i| 0 <= i < s.len() ==> is_digit(#[trigger] s[i])
}

pub open spec fn digits(n: nat) -> Seq<char>
    decreases n,
{
    let last = (('0' as int + n % 10) as u8) as char;
    if n < 10 { seq![last] } else { digits(n / 10).push(last) }
}

pub open spec fn number(s: Seq<char>) -> nat
    decreases s.len(),
{
    if s.len() == 0 { 0 } else { number(s.drop_last()) * 10 + (s.last() as int - '0' as int) as nat }
}

/// Once a decimal prefix overflows, no suffix can bring it back in range.
pub proof fn prefix_bound(s: Seq<char>, n: int)
    requires 0 <= n <= s.len(),
    ensures number(s.take(n)) <= number(s),
    decreases s.len(),
{
    if n < s.len() {
        prefix_bound(s.drop_last(), n);
        assert(s.drop_last().take(n) =~= s.take(n));
    } else {
        assert(s.take(n) =~= s);
    }
}

pub open spec fn id(digits: Seq<char>) -> Option<u64> {
    if digits.len() > 0 && number(digits) <= u64::MAX { Some(number(digits) as u64) } else { None }
}

pub open spec fn is(separator: char) -> spec_fn(char) -> bool {
    |c| c == separator
}

pub open spec fn no_digit() -> spec_fn(char) -> bool {
    |c| !is_digit(c)
}

/// How many characters come before the first that `stops`.
pub open spec fn until(s: Seq<char>, stops: spec_fn(char) -> bool) -> int
    decreases s.len(),
{
    if s.len() == 0 || stops(s[0]) { 0 } else { 1 + until(s.drop_first(), stops) }
}

/// The text around the first `separator`.
pub open spec fn cut(s: Seq<char>, separator: char) -> Option<(Seq<char>, Seq<char>)> {
    let at = until(s, is(separator));
    if at < s.len() { Some((s.take(at), s.skip(at + 1))) } else { None }
}

/// The digits at the start, and the rest.
pub open spec fn lead(s: Seq<char>) -> (Seq<char>, Seq<char>) {
    let at = until(s, no_digit());
    (s.take(at), s.skip(at))
}

pub struct Frame {
    /// As without attachments.
    pub kind: char,
    pub attachments: nat,
    pub ns: Seq<char>,
    pub id: Option<u64>,
    pub data: Seq<char>,
}

impl Frame {
    pub open spec fn head(self) -> Seq<char> {
        if self.attachments == 0 {
            seq![self.kind]
        } else {
            seq![if self.kind == '2' { '5' } else { '6' }] + digits(self.attachments).push('-')
        }
    }

    pub open spec fn tail(self) -> Seq<char> {
        let id = match self.id {
            Some(id) => digits(id as nat),
            None => Seq::empty(),
        };
        (if self.ns == seq!['/'] { Seq::empty() } else { self.ns.push(',') }) + (id + self.data)
    }

    pub open spec fn text(self) -> Seq<char> {
        self.head() + self.tail()
    }

    /// What either peer may send. Data is JSON or nothing, so it never starts
    /// like an id or a namespace.
    pub open spec fn valid(self) -> bool {
        &&& '0' <= self.kind <= '4'
        &&& self.attachments > 0 ==> self.kind == '2' || self.kind == '3'
        &&& is_namespace(self.ns)
        &&& self.data.len() > 0 ==> !is_digit(self.data[0]) && self.data[0] != '/'
    }
}

/// Whether the data is a JSON array that starts with a name, or any array for
/// an ack, and refers only to attachments that it has.
pub open spec fn well_formed(data: Seq<char>, attachments: nat, event: bool) -> bool {
    is_array(data) && (event ==> is_named(data)) && (attachments > 0 ==> fits(data, attachments))
}

pub uninterp spec fn is_array(data: Seq<char>) -> bool;

/// The text without the white space before it.
pub open spec fn trimmed(s: Seq<char>) -> Seq<char>
    decreases s.len(),
{
    if s.len() > 0 && s[0].is_whitespace() { trimmed(s.drop_first()) } else { s }
}

/// The inside of an array, up to the end of the text.
pub open spec fn elements(data: Seq<char>) -> Seq<char> {
    let array = trimmed(data);
    if array.len() > 0 && array[0] == '[' { trimmed(array.drop_first()) } else { seq![] }
}

/// Whether the first element is a string or a number.
pub open spec fn is_named(data: Seq<char>) -> bool {
    let first = elements(data);
    first.len() > 0 && (first[0] == '"' || first[0] == '-' || '0' <= first[0] <= '9')
}

/// Whether each placeholder has an attachment.
pub uninterp spec fn fits(data: Seq<char>, attachments: nat) -> bool;

/// Whether an event has a name that Socket.IO keeps for itself.
pub uninterp spec fn names_reserved(data: Seq<char>) -> bool;

/// Whether the data reads as the payload of CONNECT, an object with a string
/// `sid` (SIO-S1).
pub uninterp spec fn is_connect(data: Seq<char>) -> bool;

/// Whether the data reads as the payload of CONNECT_ERROR: an object with a
/// string `message`, or a bare string as python-socketio sends.
pub uninterp spec fn is_refusal(data: Seq<char>) -> bool;

pub open spec fn is_namespace(s: Seq<char>) -> bool {
    s.len() > 0 && s[0] == '/' && !s.contains(',') && !s.contains('\x1e')
}

/// The attachment count and what follows it.
pub open spec fn head(s: Seq<char>) -> Option<(nat, Seq<char>)> {
    let rest = s.drop_first();
    if s.len() == 0 {
        None
    } else if s[0] != '5' && s[0] != '6' {
        Some((0, rest))
    } else {
        match cut(rest, '-') {
            Some((count, tail)) if count.len() > 0 && lead(count).1.len() == 0 => Some((number(lead(count).0), tail)),
            _ => None,
        }
    }
}

/// The namespace and what follows it. The comma at the end is optional.
pub open spec fn name(s: Seq<char>) -> (Seq<char>, Seq<char>) {
    if s.len() == 0 || s[0] != '/' {
        (seq!['/'], s)
    } else {
        match cut(s, ',') {
            Some(parts) => parts,
            None => (s, Seq::empty()),
        }
    }
}

pub open spec fn parse(s: Seq<char>) -> Option<Frame> {
    match head(s) {
        Some((attachments, rest)) => {
            let (ns, rest) = name(rest);
            let (digits, data) = lead(rest);
            let kind = if s[0] == '5' { '2' } else if s[0] == '6' { '3' } else { s[0] };
            if digits.len() > 0 && id(digits) is None {
                None
            } else {
                Some(Frame { kind, attachments, ns, id: id(digits), data })
            }
        },
        None => None,
    }
}

/// The packets that the client reads from a server, at most `limit`
/// attachments each. The JSON is judged by `is_connect`, `is_refusal`,
/// `is_array`, `is_named`, `fits` and `names_reserved`, whose code is tested
/// rather than proved.
pub open spec fn accepts(s: Seq<char>, limit: nat) -> bool {
    match parse(s) {
        Some(frame) => {
            &&& frame.attachments <= limit
            &&& (s[0] == '5' || s[0] == '6') ==> frame.attachments > 0
            &&& frame.sent_by_server()
        },
        None => false,
    }
}

impl Frame {
    /// What the protocol lets a server put in a packet of this type.
    pub open spec fn sent_by_server(self) -> bool {
        match self.kind {
            '0' => is_connect(self.data),
            '1' => self.id is None && self.data.len() == 0,
            '2' => well_formed(self.data, self.attachments, true) && !names_reserved(self.data),
            '3' => self.id is Some && well_formed(self.data, self.attachments, false),
            '4' => is_refusal(self.data),
            _ => false,
        }
    }
}

proof fn until_is(s: Seq<char>, stops: spec_fn(char) -> bool, at: int)
    requires
        0 <= at <= s.len(),
        forall|i| 0 <= i < at ==> !stops(#[trigger] s[i]),
        at < s.len() ==> stops(s[at]),
    ensures
        until(s, stops) == at,
    decreases s.len(),
{
    if at > 0 {
        until_is(s.drop_first(), stops, at - 1);
    }
}

pub proof fn cut_none(s: Seq<char>, separator: char)
    ensures
        cut(s, separator) is None <==> !s.contains(separator),
    decreases s.len(),
{
    if s.len() > 0 && s[0] != separator {
        let rest = s.drop_first();
        cut_none(rest, separator);
        assert(s =~= seq![s[0]] + rest);
        if rest.contains(separator) {
            assert(s[rest.index_of(separator) + 1] == separator);
        }
        if s.contains(separator) {
            assert(rest[s.index_of(separator) - 1] == separator);
        }
    } else if s.len() > 0 {
        assert(s.contains(s[0]));
    }
}

proof fn digits_number(n: nat)
    ensures
        digits(n).len() > 0,
        all_digits(digits(n)),
        number(digits(n)) == n,
    decreases n,
{
    reveal_with_fuel(number, 2);
    if n >= 10 {
        digits_number(n / 10);
        assert(digits(n).drop_last() =~= digits(n / 10));
    } else {
        assert(digits(n).drop_last() =~= Seq::empty());
    }
}

pub proof fn cut_at(a: Seq<char>, b: Seq<char>, separator: char)
    requires
        !a.contains(separator),
    ensures
        cut(a.push(separator) + b, separator) == Some((a, b)),
{
    let s = a.push(separator) + b;
    assert forall|i| 0 <= i < a.len() implies s[i] != separator by {
        assert(a.contains(a[i]));
    }
    until_is(s, is(separator), a.len() as int);
    assert(s.take(a.len() as int) =~= a);
    assert(s.skip((a.len() + 1) as int) =~= b);
}

pub proof fn lead_at(a: Seq<char>, b: Seq<char>)
    requires
        all_digits(a),
        b.len() > 0 ==> !is_digit(b[0]),
    ensures
        lead(a + b) == (a, b),
{
    let s = a + b;
    assert(forall|i| 0 <= i < a.len() ==> s[i] == a[i]);
    until_is(s, no_digit(), a.len() as int);
    assert(s.take(a.len() as int) =~= a);
    assert(s.skip(a.len() as int) =~= b);
}

/// Whatever one peer writes, the other reads back.
pub proof fn round_trip(frame: Frame)
    requires
        frame.valid(),
    ensures
        parse(frame.text()) == Some(frame),
{
    let (text, tail) = (frame.text(), frame.tail());
    let count = digits(frame.attachments);
    digits_number(frame.attachments);
    if frame.attachments == 0 {
        assert(text.drop_first() =~= tail);
    } else {
        assert(text.drop_first() =~= count.push('-') + tail);
        cut_at(count, tail, '-');
        lead_at(count, Seq::empty());
        assert(count + Seq::<char>::empty() =~= count);
    }
    let id = match frame.id {
        Some(id) => digits(id as nat),
        None => Seq::empty(),
    };
    if frame.id is Some {
        digits_number(frame.id->0 as nat);
    }
    let rest = id + frame.data;
    if frame.ns == seq!['/'] {
        assert(tail =~= rest);
    } else {
        assert(tail[0] == '/');
        cut_at(frame.ns, rest, ',');
    }
    lead_at(id, frame.data);
}

/// A packet in its usual form is read exactly when its type allows what it
/// holds, so the client reads back every packet that it could write.
pub proof fn reads_its_form(frame: Frame, limit: nat)
    requires
        frame.valid(),
    ensures
        accepts(frame.text(), limit) == (frame.attachments <= limit && frame.sent_by_server()),
{
    round_trip(frame);
}

} // verus!
