//! Rows of a C-ordered two-dimensional `.npy` of `<f2` or `<f4`, read in chunks.

use std::io::{Read as _, Seek as _, SeekFrom};
use std::path::Path;

use fs_err as fs;
use rayon::prelude::*;

pub struct Npy {
    file: fs::File,
    pub rows: usize,
    pub dim: usize,
    element_bytes: usize,
    data_offset: u64,
}

impl Npy {
    pub fn open(path: &Path) -> Self {
        let mut file = fs::File::open(path).unwrap();
        let mut preamble = [0u8; 10];
        file.read_exact(&mut preamble).unwrap();
        assert_eq!(&preamble[..6], b"\x93NUMPY", "not an .npy file");
        let (header_len, preamble_len) = match preamble[6] {
            1 => (
                usize::from(u16::from_le_bytes([preamble[8], preamble[9]])),
                10,
            ),
            _ => {
                let mut rest = [0u8; 2];
                file.read_exact(&mut rest).unwrap();
                let len = u32::from_le_bytes([preamble[8], preamble[9], rest[0], rest[1]]);
                (len as usize, 12)
            }
        };
        let mut header = vec![0u8; header_len];
        file.read_exact(&mut header).unwrap();
        let header = String::from_utf8(header).unwrap();
        let element_bytes = if header.contains("'<f2'") {
            2
        } else if header.contains("'<f4'") {
            4
        } else {
            panic!("unsupported .npy element type: {header}");
        };
        assert!(header.contains("'fortran_order': False"), "{header}");
        let shape = header.split_once("'shape': (").unwrap().1;
        let shape = shape.split_once(')').unwrap().0;
        let shape: Vec<usize> = shape
            .split(',')
            .filter_map(|part| part.trim().parse().ok())
            .collect();
        let [rows, dim] = shape[..] else {
            panic!("expected a two-dimensional .npy, got {shape:?}");
        };
        Self {
            file,
            rows,
            dim,
            element_bytes,
            data_offset: (preamble_len + header_len) as u64,
        }
    }

    pub fn element_bytes(&self) -> usize {
        self.element_bytes
    }

    /// Rows `start..start + count` as `f32`, row after row.
    pub fn read_rows(&mut self, start: usize, count: usize) -> Vec<f32> {
        assert!(start + count <= self.rows, "rows past the end of the file");
        let row_bytes = self.dim * self.element_bytes;
        self.file
            .seek(SeekFrom::Start(
                self.data_offset + (start * row_bytes) as u64,
            ))
            .unwrap();
        let mut bytes = vec![0u8; count * row_bytes];
        self.file.read_exact(&mut bytes).unwrap();
        let mut out = vec![0f32; count * self.dim];
        match self.element_bytes {
            2 => out
                .par_chunks_mut(4096)
                .zip(bytes.par_chunks(4096 * 2))
                .for_each(|(out, bytes)| {
                    for (value, chunk) in out.iter_mut().zip(bytes.as_chunks::<2>().0) {
                        *value = half::f16::from_le_bytes(*chunk).to_f32();
                    }
                }),
            _ => out
                .par_chunks_mut(4096)
                .zip(bytes.par_chunks(4096 * 4))
                .for_each(|(out, bytes)| {
                    for (value, chunk) in out.iter_mut().zip(bytes.as_chunks::<4>().0) {
                        *value = f32::from_le_bytes(*chunk);
                    }
                }),
        }
        out
    }
}
