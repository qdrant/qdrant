//! Records of a leaf that are nothing like the rest of it.

use super::super::byte_rows::{ByteRows, Rows, dots};
use super::super::pca::dot;

/// A record is a stray when its squared distance to the center of the leaf is this many times the
/// median one.
const STRAY_DISTANCE: f32 = 3.0;

/// The rows of a leaf, both parts ascending.
pub(super) struct Parted {
    pub(super) alike: Vec<u32>,
    /// Fewer than half of the rows.
    pub(super) strays: Vec<u32>,
}

/// Parts the strays of a leaf from its other rows.
///
/// A stray in a cell with others moves the center of the cell away from them and makes their
/// spread look many times wider than it is, also upwards: the chances of such a cell to hold
/// neighbors of a query are high for every query, and a query that stops at an expected coverage
/// stops at them.
pub(super) fn part(rows: &ByteRows) -> Parted {
    let count = rows.len();
    let mut center = vec![0f32; rows.dim()];
    for row in 0..count {
        rows.add_to(row, &mut center);
    }
    center.iter_mut().for_each(|x| *x /= count.max(1) as f32);
    let mut distances = vec![0f32; count];
    dots(
        rows,
        Rows::All,
        &ByteRows::of(&center, rows.dim()),
        Rows::All,
        &mut distances,
    );
    let length = dot(&center, &center);
    for (row, distance) in distances.iter_mut().enumerate() {
        *distance = (rows.norm(row) - 2.0 * *distance + length).max(0.0);
    }
    let mut sorted = distances.clone();
    sorted.sort_unstable_by(f32::total_cmp);
    // Of an even number of rows the upper one, so that the strays are fewer than half
    let far = STRAY_DISTANCE * sorted.get(count / 2).copied().unwrap_or(0.0);
    let (strays, alike) = (0..count as u32).partition(|&row| distances[row as usize] > far);
    Parted { alike, strays }
}

#[cfg(test)]
mod tests {
    use super::super::super::rng::Rng;
    use super::*;

    #[test]
    fn parts_what_is_far_from_the_leaf() {
        const DIM: usize = 48;
        let mut rng = Rng::new(9);
        let mut leaf = vec![0f32; 120 * DIM];
        for (row, vector) in leaf.as_chunks_mut::<DIM>().0.iter_mut().enumerate() {
            let far = row % 50 == 7;
            for (i, x) in vector.iter_mut().enumerate() {
                let center = f32::from(u8::from((i % 2 == 0) != far));
                *x = center + 0.02 * (rng.below(21) as f32 - 10.0);
            }
        }
        let parted = part(&ByteRows::of(&leaf, DIM));
        assert_eq!(parted.strays, [7, 57, 107]);
        assert_eq!(parted.alike.len(), 117);

        // Nothing to part: equal rows, one row, none
        for count in [40, 1, 0] {
            let parted = part(&ByteRows::of(&vec![0.5; count * DIM], DIM));
            assert_eq!((parted.alike.len(), parted.strays.len()), (count, 0));
        }
    }
}
