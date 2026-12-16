use std::env::var_os;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;

use anyhow::{Context, Result, anyhow};
use flate2::read::GzDecoder;
use fs_err as fs;
use fs_err::File;
use indicatif::{ProgressBar, ProgressDrawTarget};
use serde::Deserialize;

pub enum Dataset {
    // https://github.com/qdrant/sparse-vectors-experiments
    SpladeWikiMovies,

    // https://github.com/qdrant/sparse-vectors-benchmark
    NeurIps2023Full,
    NeurIps2023_1M,
    NeurIps2023Small,
    NeurIps2023Queries,

    // payload csv dataset
    HMArticles,

    // Dense, 2.1M × 384, cosine: https://github.com/qdrant/vector-db-benchmark
    ArxivTitles384,
}

impl Dataset {
    /// The file, or the directory a tarball unpacks into.
    pub fn download(&self) -> Result<PathBuf> {
        download_cached(&self.url())
    }

    fn url(&self) -> String {
        const NEUR_IPS_2023_BASE: &str =
            "https://storage.googleapis.com/ann-challenge-sparse-vectors/csr";
        match self {
            Dataset::SpladeWikiMovies => {
                "https://storage.googleapis.com/dataset-sparse-vectors/sparse-vectors.jsonl.gz"
                    .to_string()
            }
            Dataset::NeurIps2023Full => format!("{NEUR_IPS_2023_BASE}/base_full.csr.gz"),
            Dataset::NeurIps2023_1M => format!("{NEUR_IPS_2023_BASE}/base_1M.csr.gz"),
            Dataset::NeurIps2023Small => format!("{NEUR_IPS_2023_BASE}/base_small.csr.gz"),
            Dataset::NeurIps2023Queries => format!("{NEUR_IPS_2023_BASE}/queries.dev.csr.gz"),
            Dataset::HMArticles => {
                "https://storage.googleapis.com/qdrant-tests/h%26m-articles.csv.gz".to_string()
            }
            Dataset::ArxivTitles384 => {
                "https://storage.googleapis.com/ann-filtered-benchmark/datasets/arxiv_no_filters.tar.gz"
                    .to_string()
            }
        }
    }
}

fn download_cached(url: &str) -> Result<PathBuf> {
    // Filename without an ".gz" extension, e.g. "base_full.csr".
    let basename = {
        let path = Path::new(url);
        match path.extension() {
            Some(gz) if gz == "gz" => path.file_stem(),
            _ => path.file_name(),
        }
        .ok_or_else(|| anyhow!("Failed to extract basename from {url}"))?
    };

    // Cache directory, e.g. "target/datasets".
    let cache_dir = cargo_target_dir()?.join("datasets");

    // Cache path, e.g. "target/datasets/base_full.csr", or a directory for a tarball.
    let basename = Path::new(basename);
    let is_tar = basename.extension().is_some_and(|ext| ext == "tar");
    let cache_path = match is_tar {
        true => cache_dir.join(basename.file_stem().unwrap()),
        false => cache_dir.join(basename),
    };

    if cache_path.exists() {
        return Ok(cache_path);
    }

    eprintln!("Downloading {url} to {cache_path:?}...");

    fs::create_dir_all(cache_dir)?;

    let resp = reqwest::blocking::get(url)?;
    if !resp.status().is_success() {
        anyhow::bail!("Failed to download {url}, status: {}", resp.status());
    }
    let total_size = resp.content_length();

    // Download to a temporary file, e.g. "target/datasets/base_full.csr.tmp", to avoid
    // incomplete files.
    let mut tmp_fname = cache_path.clone().into_os_string();
    tmp_fname.push(".tmp");

    // Progress bar.
    let pb = ProgressBar::with_draw_target(total_size, ProgressDrawTarget::stderr_with_hz(12));
    pb.set_style(
        indicatif::ProgressStyle::default_bar()
            .template("{msg} {wide_bar} {bytes}/{total_bytes} (eta:{eta})")
            .expect("failed to set style"),
    );

    // Download + decompress.
    let mut decoder = GzDecoder::new(pb.wrap_read(resp));
    match is_tar {
        true => {
            if fs::exists(&tmp_fname)? {
                fs::remove_dir_all(&tmp_fname)?;
            }
            common::tar_unpack::tar_unpack_reader(decoder, Path::new(&tmp_fname))?;
        }
        false => {
            std::io::copy(&mut decoder, &mut File::create(&tmp_fname)?)?;
        }
    }

    fs::rename(&tmp_fname, &cache_path)
        .with_context(|| format!("Failed to rename {tmp_fname:?} to {cache_path:?}"))?;

    Ok(cache_path)
}

fn cargo_target_dir() -> Result<&'static PathBuf> {
    static CACHED: OnceLock<PathBuf> = OnceLock::new();

    if let Some(cached) = CACHED.get() {
        return Ok(cached);
    }

    #[derive(Deserialize)]
    struct Metadata {
        target_directory: PathBuf,
    }

    let result = Command::new(var_os("CARGO").context("$CARGO not set")?)
        .args(["metadata", "--no-deps", "--format-version=1"])
        .output()
        .context("Failed to run `cargo metadata`")?;
    if !result.status.success() {
        let stderr = String::from_utf8_lossy(&result.stderr);
        anyhow::bail!("`cargo metadata` failed:\n{stderr}");
    }
    let metadata: Metadata = serde_json::from_slice(&result.stdout)
        .context("Failed to parse `cargo metadata` output")?;
    Ok(CACHED.get_or_init(|| metadata.target_directory))
}
