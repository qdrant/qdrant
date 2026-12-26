//! Counts of the bits set in little-endian words.
//!
//! A search asks for those of thousands of leaves. A CPU of the baseline this crate is built for has no
//! instruction to count them, and almost any other has.

/// Bytes of a word.
pub(super) type Word = [u8; size_of::<u32>()];

pub(super) const WORD_BITS: usize = u32::BITS as usize;

/// How many bits of `words` are set.
pub(super) fn count(words: &[Word]) -> usize {
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("popcnt") {
        // SAFETY: the CPU has the instruction.
        return unsafe { x86::count(words) };
    }
    count_in(words)
}

/// How many bits of `words` are set before each of the ascending `places`, which are within them.
pub(super) fn count_before(
    words: &[Word],
    places: impl Iterator<Item = usize>,
    counts: &mut Vec<u32>,
) {
    counts.clear();
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("popcnt") {
        // SAFETY: the CPU has the instruction.
        return unsafe { x86::count_before(words, places, counts) };
    }
    count_before_in(words, places, counts);
}

#[inline(always)]
fn count_in(words: &[Word]) -> usize {
    let ones = words
        .iter()
        .map(|word| u32::from_le_bytes(*word).count_ones());
    ones.sum::<u32>() as usize
}

#[inline(always)]
fn count_before_in(words: &[Word], places: impl Iterator<Item = usize>, counts: &mut Vec<u32>) {
    // The words gone through whole, and the bits set in them
    let (mut whole, mut ones) = (0, 0);
    for place in places {
        for word in &words[whole..place / WORD_BITS] {
            ones += u32::from_le_bytes(*word).count_ones();
        }
        whole = place / WORD_BITS;
        let in_last = match place % WORD_BITS {
            0 => 0,
            rest => (u32::from_le_bytes(words[whole]) & ((1 << rest) - 1)).count_ones(),
        };
        counts.push(ones + in_last);
    }
}

#[cfg(target_arch = "x86_64")]
mod x86 {
    use super::Word;

    #[target_feature(enable = "popcnt")]
    pub fn count(words: &[Word]) -> usize {
        super::count_in(words)
    }

    #[target_feature(enable = "popcnt")]
    pub fn count_before(
        words: &[Word],
        places: impl Iterator<Item = usize>,
        counts: &mut Vec<u32>,
    ) {
        super::count_before_in(words, places, counts);
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::rng::Rng;
    use super::*;

    #[test]
    fn counts_are_those_of_the_bits() {
        let mut rng = Rng::new(17);
        let bits: Vec<bool> = (0..320).map(|_| rng.below(3) != 0).collect();
        let words: Vec<Word> = bits
            .chunks(WORD_BITS)
            .map(|bits| {
                let ones = (0..).zip(bits).map(|(at, &bit)| u32::from(bit) << at);
                ones.sum::<u32>().to_le_bytes()
            })
            .collect();
        let before = |place: usize| bits[..place].iter().filter(|&&bit| bit).count();
        assert_eq!(count(&words), before(bits.len()));
        assert_eq!(count_in(&words), before(bits.len()));
        for step in 1..=bits.len() {
            let places = || (0..=bits.len()).step_by(step);
            let expected: Vec<u32> = places().map(|place| before(place) as u32).collect();
            let mut counts = vec![7];
            count_before(&words, places(), &mut counts);
            assert_eq!(counts, expected);
            counts.clear();
            count_before_in(&words, places(), &mut counts);
            assert_eq!(counts, expected);
        }
    }
}
