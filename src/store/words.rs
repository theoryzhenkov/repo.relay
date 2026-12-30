//! Session ids: two adjectives and an animal, such as `quiet-amber-heron`.

use uuid::Uuid;

const ADJECTIVES: &str = include_str!("../words/adjectives.txt");
const ANIMALS: &str = include_str!("../words/animals.txt");

/// A random id. The caller checks that nothing has it yet.
pub(super) fn pick() -> String {
    let adjectives: Vec<&str> = ADJECTIVES.lines().collect();
    let animals: Vec<&str> = ANIMALS.lines().collect();
    loop {
        // The lower half of a v4 UUID is random except for its two highest bits.
        let mut random = Uuid::new_v4().as_u64_pair().1 & (u64::MAX >> 2);
        let mut draw = |words: &[&'static str]| {
            let count = words.len() as u64;
            let word = words[(random % count) as usize];
            random /= count;
            word
        };
        let (first, second, animal) = (draw(&adjectives), draw(&adjectives), draw(&animals));
        if first != second {
            return format!("{first}-{second}-{animal}");
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    // @special: docs/sessions/L1-sessions#joining join-id
    #[test]
    fn ids_are_three_plain_words_from_a_billion_combinations() {
        let mut counts = Vec::new();
        for list in [ADJECTIVES, ANIMALS] {
            let words: HashSet<&str> = list.lines().collect();
            assert_eq!(words.len(), list.lines().count(), "a word is there twice");
            for word in &words {
                assert!(word.len() > 1 && word.bytes().all(|byte| byte.is_ascii_lowercase()));
            }
            counts.push(words.len());
        }
        assert!(counts[0] * (counts[0] - 1) * counts[1] >= 1_000_000_000);

        let ids: HashSet<String> = (0..1000).map(|_| pick()).collect();
        assert!(ids.len() > 990);
        assert!(ids.iter().all(|id| id.split('-').count() == 3), "{ids:?}");
    }
}
