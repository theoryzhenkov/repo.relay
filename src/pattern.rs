//! The pattern language: regular expressions that match whole strings,
//! compiled to automata so that overlap and containment are decided exactly.

use std::collections::HashSet;

use regex_automata::{
    Anchored, Input, MatchKind,
    dfa::{Automaton, StartKind, dense},
    nfa::thompson,
    util::primitives::StateID,
};

use crate::config::Holds;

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

    /// A string both patterns match, if there is one.
    pub fn overlap(&self, other: &Self) -> Option<String> {
        walk(
            (self, self.after("")),
            (other, other.after("")),
            |here, there| here && there,
        )
    }

    /// A string this pattern matches for which `wider` does not match
    /// `prefix` followed by that string.
    pub fn escapes(&self, prefix: &str, wider: &Self) -> Option<String> {
        walk(
            (self, self.after("")),
            (wider, wider.after(prefix)),
            |inner, outer| inner && !outer,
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
) -> Option<String> {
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
            return Some(String::from_utf8_lossy(&text).into_owned());
        }
        for &byte in &bytes {
            let next = (left.dfa.next_state(l, byte), right.dfa.next_state(r, byte));
            if !left.dfa.is_dead_state(next.0) && seen.insert(next) {
                nodes.push((next.0, next.1, at, byte));
            }
        }
        at += 1;
    }
    None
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

    // spec: docs/handles/L1-handles#pattern-regex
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

    // spec: docs/handles/L1-handles#pattern-regular
    #[test]
    fn features_beyond_regular_languages_are_rejected() {
        for source in ["(a)\\1", "a(?=b)", "(?<!a)b", "\\bword\\b", "a\\B", "("] {
            assert!(Pattern::compile(&[source], &limits()).is_err(), "{source}");
        }
    }

    // spec: docs/handles/L1-handles#pattern-size
    // spec: docs/handles/L1-handles#pattern-complexity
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

    // spec: docs/handles/L1-handles#pattern-overlap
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
                let example = x.overlap(y);
                assert_eq!(example.is_some(), overlaps, "{a} {b}");
                if let Some(example) = example {
                    assert!(x.matches(&example) && y.matches(&example), "{example:?}");
                }
            }
        }
    }

    #[test]
    fn escapes_finds_what_a_wider_pattern_misses() {
        let scope = Pattern::compile(&["hold/path:r/.*", "hold/@nora"], &limits()).unwrap();
        assert_eq!(pattern("path:r/src/.*").escapes("hold/", &scope), None);
        assert_eq!(pattern("@nora|path:r/a").escapes("hold/", &scope), None);
        let example = pattern("path:.*").escapes("hold/", &scope).unwrap();
        assert!(!scope.matches(&format!("hold/{example}")));
        // An anchor inside the pattern must not make the check vacuous.
        assert!(pattern("^@milo").escapes("hold/", &scope).is_some());
        assert!(
            pattern("a")
                .escapes("", &Pattern::compile::<&str>(&[], &limits()).unwrap())
                .is_some()
        );
    }
}
