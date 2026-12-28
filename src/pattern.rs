//! The pattern language: regular expressions that match whole strings,
//! compiled to automata so that overlap and containment are decided exactly.

use std::collections::HashSet;

use regex_automata::{
    Anchored, Input, MatchKind,
    dfa::{Automaton, StartKind, dense},
    nfa::thompson,
    util::primitives::StateID,
};
use regex_syntax::hir::literal::Extractor;

use crate::config::Holds;

/// What a comparison of two patterns found.
#[derive(Debug, Eq, PartialEq)]
pub enum Found {
    Nothing,
    /// A string that shows it.
    Example(String),
    /// The comparison reached `holds.pattern_max_product_states`.
    Undecided,
}

impl Found {
    /// Whether there is, or may be, something to find.
    pub fn possible(&self) -> bool {
        *self != Self::Nothing
    }
}

/// Bytes that every string the pattern matches starts with, as far as
/// literal extraction can tell.
pub fn literal_prefix(source: &str) -> Vec<u8> {
    let prefixes = regex_syntax::parse(source).map(|hir| Extractor::new().extract(&hir));
    let common = prefixes.ok().and_then(|prefixes| {
        let common = prefixes.longest_common_prefix();
        common.map(<[u8]>::to_vec)
    });
    common.unwrap_or_default()
}

/// One or more patterns; a string matches when any of them matches all of it.
pub struct Pattern {
    dfa: dense::DFA<Vec<u32>>,
}

impl Pattern {
    pub fn compile<S: AsRef<str>>(sources: &[S], limits: &Holds) -> Result<Self, String> {
        let mut parsed = Vec::new();
        for source in sources {
            let source = source.as_ref();
            if source.len() > limits.pattern_max_bytes {
                return Err(format!(
                    "pattern is {} bytes; the limit is {}",
                    source.len(),
                    limits.pattern_max_bytes
                ));
            }
            let hir = regex_syntax::parse(source)
                .map_err(|error| format!("invalid pattern `{source}`: {error}"))?;
            if hir.properties().look_set().contains_word() {
                return Err(format!(
                    "invalid pattern `{source}`: word boundaries are not supported"
                ));
            }
            parsed.push(hir);
        }
        let limit = Some(limits.pattern_max_dfa_bytes);
        let too_complex = |_| "pattern is too complex; use a simpler one".to_owned();
        let nfa = thompson::Compiler::new()
            .configure(thompson::Config::new().nfa_size_limit(limit))
            .build_many_from_hir(&parsed)
            .map_err(|_| too_complex(()))?;
        let dfa = dense::Builder::new()
            .configure(
                dense::Config::new()
                    .start_kind(StartKind::Anchored)
                    .match_kind(MatchKind::All)
                    .accelerate(false)
                    .dfa_size_limit(limit)
                    .determinize_size_limit(limit),
            )
            .build_from_nfa(&nfa)
            .map_err(|_| too_complex(()))?;
        Ok(Self { dfa })
    }

    pub fn matches(&self, text: &str) -> bool {
        self.accepts(self.after(text))
    }

    /// Looks for a string both patterns match.
    pub fn overlap(&self, other: &Self, limits: &Holds) -> Found {
        walk(
            (self, self.after("")),
            (other, other.after("")),
            |here, there| here && there,
            limits.pattern_max_product_states,
        )
    }

    /// Looks for a string this pattern matches for which `wider` does not match
    /// `prefix` followed by that string.
    pub fn escapes(&self, prefix: &str, wider: &Self, limits: &Holds) -> Found {
        walk(
            (self, self.after("")),
            (wider, wider.after(prefix)),
            |inner, outer| inner && !outer,
            limits.pattern_max_product_states,
        )
    }

    fn after(&self, text: &str) -> StateID {
        let start = self
            .dfa
            .start_state_forward(&Input::new("").anchored(Anchored::Yes))
            .expect("an anchored start state is always built");
        text.bytes()
            .fold(start, |state, byte| self.dfa.next_state(state, byte))
    }

    fn accepts(&self, state: StateID) -> bool {
        self.dfa.is_match_state(self.dfa.next_eoi_state(state))
    }
}

/// Breadth-first search of the product automaton for a shortest string on
/// which `wanted` holds for (left matches, right matches). Every use needs the
/// left side to match, so branches where it no longer can are dropped.
fn walk(
    (left, left_start): (&Pattern, StateID),
    (right, right_start): (&Pattern, StateID),
    wanted: impl Fn(bool, bool) -> bool,
    max_states: usize,
) -> Found {
    let bytes = distinct_bytes(left, right);
    let mut seen = HashSet::from([(left_start, right_start)]);
    // Each node remembers the node it came from and the byte in between.
    let mut nodes = vec![(left_start, right_start, 0, 0)];
    let mut at = 0;
    while let Some(&(l, r, _, _)) = nodes.get(at) {
        if wanted(left.accepts(l), right.accepts(r)) {
            let mut text = Vec::new();
            while at != 0 {
                let (_, _, parent, byte) = nodes[at];
                text.push(byte);
                at = parent;
            }
            text.reverse();
            return Found::Example(String::from_utf8_lossy(&text).into_owned());
        }
        for &byte in &bytes {
            let next = (left.dfa.next_state(l, byte), right.dfa.next_state(r, byte));
            if !left.dfa.is_dead_state(next.0) && seen.insert(next) {
                if nodes.len() >= max_states {
                    return Found::Undecided;
                }
                nodes.push((next.0, next.1, at, byte));
            }
        }
        at += 1;
    }
    Found::Nothing
}

/// One byte for each way the two automata tell bytes apart, readable ones first.
fn distinct_bytes(left: &Pattern, right: &Pattern) -> Vec<u8> {
    let mut order: Vec<u8> = (0..=255).collect();
    order.sort_by_key(|byte| match byte {
        b'a'..=b'z' => 0,
        b'0'..=b'9' => 1,
        b'!'..=b'~' => 2,
        _ => 3,
    });
    let mut classes = HashSet::new();
    order.retain(|&byte| {
        classes.insert((
            left.dfa.byte_classes().get(byte),
            right.dfa.byte_classes().get(byte),
        ))
    });
    order
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;

    fn limits() -> Holds {
        Config::load(None).unwrap().holds
    }

    fn pattern(source: &str) -> Pattern {
        Pattern::compile(&[source], &limits()).unwrap()
    }

    // @special: docs/handles/L1-handles#patterns pattern-regex
    #[test]
    fn a_pattern_matches_whole_strings_only() {
        for (source, yes, no) in [
            ("deploy:tars", "deploy:tars", "deploy:tars/db"),
            ("deploy:tars", "deploy:tars", "x deploy:tars"),
            ("deploy:tars(/.*)?", "deploy:tars/db", "deploy:tarsier"),
            ("a|ab", "ab", "abb"),
            ("(?i)@nora", "@NORA", "@norah"),
            ("^task:\\d+$", "task:42", "task:"),
        ] {
            assert!(pattern(source).matches(yes), "{source} {yes}");
            assert!(!pattern(source).matches(no), "{source} {no}");
        }
        let either = Pattern::compile(&["a+", "b"], &limits()).unwrap();
        assert!(either.matches("aa") && either.matches("b") && !either.matches("ab"));
        assert!(
            !Pattern::compile::<&str>(&[], &limits())
                .unwrap()
                .matches("")
        );
    }

    // @special: docs/handles/L1-handles#patterns pattern-regular
    #[test]
    fn features_beyond_regular_languages_are_rejected() {
        for source in ["(a)\\1", "a(?=b)", "(?<!a)b", "\\bword\\b", "a\\B", "("] {
            assert!(Pattern::compile(&[source], &limits()).is_err(), "{source}");
        }
    }

    // @special: docs/handles/L1-handles#patterns pattern-size
    // @special: docs/handles/L1-handles#patterns pattern-complexity
    #[test]
    fn long_or_exploding_patterns_are_rejected() {
        let max = limits().pattern_max_bytes;
        assert!(Pattern::compile(&["a".repeat(max)], &limits()).is_ok());
        assert!(Pattern::compile(&["a".repeat(max + 1)], &limits()).is_err());
        assert!(Pattern::compile(&["(a|b)*a(a|b){30}"], &limits()).is_err());
        for ordinary in ["path:\\w+/.*", "(?s).*", "task:\\d+", "(?i)@nora|\\pL+"] {
            assert!(
                Pattern::compile(&[ordinary], &limits()).is_ok(),
                "{ordinary}"
            );
        }
    }

    // @special: docs/handles/L1-handles#patterns pattern-overlap
    #[test]
    fn overlap_is_exact_and_gives_an_example_both_match() {
        for (a, b, overlaps) in [
            ("path:r/src/.*", "path:r/src/store/mod\\.rs", true),
            ("path:r/src/.*", "path:r/docs/.*", false),
            (".*\\.rs", "src/.*", true),
            ("(aa)*", "(aaa)*a", true),
            ("(aa)+", "a(aa)*", false),
            ("[a-m]+", "[n-z]+", false),
            ("é.*", ".*ü", true),
            ("a", "a", true),
            ("", ".*", true),
        ] {
            let (a_dfa, b_dfa) = (pattern(a), pattern(b));
            for (x, y) in [(&a_dfa, &b_dfa), (&b_dfa, &a_dfa)] {
                match x.overlap(y, &limits()) {
                    Found::Example(example) => {
                        assert!(overlaps, "{a} {b}");
                        assert!(x.matches(&example) && y.matches(&example), "{example:?}");
                    }
                    found => assert!(!overlaps && !found.possible(), "{a} {b}"),
                }
            }
        }
    }

    #[test]
    fn escapes_finds_what_a_wider_pattern_misses() {
        let scope = Pattern::compile(&["hold/path:r/.*", "hold/@nora"], &limits()).unwrap();
        let escapes = |source: &str| pattern(source).escapes("hold/", &scope, &limits());
        assert_eq!(escapes("path:r/src/.*"), Found::Nothing);
        assert_eq!(escapes("@nora|path:r/a"), Found::Nothing);
        let Found::Example(example) = escapes("path:.*") else {
            panic!("path:.* is wider than the scope");
        };
        assert!(!scope.matches(&format!("hold/{example}")));
        // An anchor inside the pattern must not make the check vacuous.
        assert_eq!(escapes("^@milo"), Found::Example("@milo".into()));
        let nothing = Pattern::compile::<&str>(&[], &limits()).unwrap();
        assert!(pattern("a").escapes("", &nothing, &limits()).possible());
    }

    // @special: docs/handles/L1-handles#patterns pattern-work
    #[test]
    fn a_comparison_stops_at_the_state_limit() {
        // Coprime cycles: the only shared strings are longer than n * (n - 1).
        let (a, b) = (pattern("(a{3000})*a"), pattern("(a{2999})*"));
        for (x, y) in [(&a, &b), (&b, &a)] {
            assert_eq!(x.overlap(y, &limits()), Found::Undecided);
        }
        // The wider pattern is `a*` in disguise, so nothing escapes it.
        let (inner, wider) = (pattern("(a{3000})*"), pattern("(a{2999})*a{0,2998}"));
        assert_eq!(inner.escapes("", &wider, &limits()), Found::Undecided);
        let mut few = limits();
        few.pattern_max_product_states = 3;
        assert_eq!(
            pattern("aa").overlap(&pattern("a+"), &few),
            Found::Example("aa".into())
        );
        assert_eq!(
            pattern("aaa").overlap(&pattern("a+"), &few),
            Found::Undecided
        );
    }
}
