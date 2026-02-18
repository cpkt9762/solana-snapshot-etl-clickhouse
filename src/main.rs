use crate::csv::CsvDumper;
use crate::db::{query_sqlite_to_csv, SqliteDumper};
use crate::filter::AccountFilter;

use clap::Parser;
use log::{error, info};
use modified_solana_snapshot_etl::{
    AppendVecIterator, ArchiveSnapshotExtractor, SnapshotExtractor,
};
use reqwest::blocking::Response;
use std::fs::File;
use std::path::Path;

mod modified_solana_snapshot_etl;

mod csv;
mod db;
mod filter;
mod parallel;

#[derive(Parser, Debug)]
#[clap(author, version, about, long_about = None)]
struct Args {
    /// Fetch the account for the specified public key
    #[clap(short, long)]
    pubkey: Vec<String>,

    /// Fetch all the accounts specified in the file
    #[clap(long)]
    pubkeyfile: Option<String>,

    /// Fetch all the accounts owned by the specified program id
    #[clap(short, long)]
    owner: Vec<String>,

    /// Suppress output of header line
    #[clap(short, long)]
    noheader: bool,

    /// Build ClickHouse table from snapshot (use with --incremental to merge full + incremental)
    #[clap(long)]
    clickhouse_out: bool,

    /// ClickHouse HTTP endpoint URL (default: http://localhost:8123)
    #[clap(long)]
    clickhouse_url: Option<String>,

    /// Incremental snapshot archive to merge on top of the full snapshot (only with --clickhouse-out)
    #[clap(long)]
    incremental: Option<String>,

    /// Use parallel mode: unpack to disk first, then rayon parallel read + concurrent ClickHouse write
    #[clap(long)]
    parallel: bool,

    /// Number of threads for parallel mode (default: number of CPUs)
    #[clap(long)]
    threads: Option<usize>,

    /// Directory to unpack snapshot files into for parallel mode
    #[clap(long)]
    tmp_dir: Option<String>,

    /// Query from ClickHouse table (requires --clickhouse-url)
    #[clap(long)]
    clickhouse_query: bool,

    /// ClickHouse HTTP endpoint URL for queries (default: http://localhost:8123)
    #[clap(long)]
    clickhouse_query_url: Option<String>,

    #[clap(help = "Full snapshot archive file")]
    source: Option<String>,
}

fn main() {
    env_logger::init_from_env(
        env_logger::Env::default().filter_or(env_logger::DEFAULT_FILTER_ENV, "info"),
    );
    if let Err(e) = _main() {
        error!("{}", e);
        std::process::exit(1);
    }
}

fn _main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();

    if args.clickhouse_query && (args.clickhouse_out || args.source.is_some()) {
        return Err(
            "--clickhouse-query cannot be used together with --clickhouse-out or <SOURCE>".into(),
        );
    }

    let filter = AccountFilter::new(&args.pubkey, &args.pubkeyfile, &args.owner)?;

    if args.clickhouse_query {
        let ch_url = args
            .clickhouse_query_url
            .as_deref()
            .unwrap_or("http://localhost:8123");
        info!("Querying from ClickHouse: {}", ch_url);
        query_sqlite_to_csv(&[ch_url.to_string()], &filter, args.noheader)?;
        info!("Done!");
        return Ok(());
    }

    if args.incremental.is_some() && !args.clickhouse_out {
        return Err("--incremental requires --clickhouse-out".into());
    }
    if args.parallel && !args.clickhouse_out {
        return Err("--parallel requires --clickhouse-out".into());
    }

    let source = args
        .source
        .as_ref()
        .ok_or("<SOURCE> is required unless --clickhouse-query is specified")?;

    if args.parallel {
        let ch_url = args
            .clickhouse_url
            .as_deref()
            .unwrap_or("http://localhost:8123");
        let num_threads = args.threads.unwrap_or_else(num_cpus::get);
        let mut archive_paths = vec![source.as_str()];
        let inc_path_owned;
        if let Some(ref inc) = args.incremental {
            inc_path_owned = inc.clone();
            archive_paths.push(inc_path_owned.as_str());
        }
        info!(
            "Parallel mode: {} threads, ClickHouse: {}, archives: {:?}",
            num_threads, ch_url, archive_paths
        );
        parallel::parallel_dump(
            &archive_paths,
            ch_url,
            args.tmp_dir.as_deref(),
            filter,
            num_threads,
        )?;
        info!("Done!");
        return Ok(());
    }

    let mut loader = SupportedLoader::new(source)?;
    let mut processed = 0;

    if args.clickhouse_out {
        let ch_url = args
            .clickhouse_url
            .as_deref()
            .unwrap_or("http://localhost:8123");
        let mut writer = SqliteDumper::new(ch_url, filter)?;

        info!("Loading full snapshot: {}", source);
        for append_vec in loader.iter() {
            let (slot, id, append_vec) = append_vec?;
            writer.dump_append_vec(slot, id, append_vec)?;
            processed += 1;
            if processed % 100 == 0 {
                info!("AppendVec processed: {}", processed);
            }
        }

        if let Some(inc_path) = args.incremental.as_ref() {
            info!("Loading incremental snapshot: {}", inc_path);
            let mut inc_loader = SupportedLoader::new(inc_path)?;
            for append_vec in inc_loader.iter() {
                let (slot, id, append_vec) = append_vec?;
                writer.dump_append_vec(slot, id, append_vec)?;
                processed += 1;
                if processed % 100 == 0 {
                    info!("AppendVec processed: {}", processed);
                }
            }
        }

        writer.finish()?;
    } else {
        info!("Dumping to CSV");
        let mut writer = CsvDumper::new(filter, args.noheader);
        for append_vec in loader.iter() {
            let (slot, id, append_vec) = append_vec?;
            writer.dump_append_vec(slot, id, append_vec);
            processed += 1;
            if processed % 100 == 0 {
                info!("AppendVec processed: {}", processed);
            }
        }
        drop(writer);
    }

    info!("Done!");

    Ok(())
}

pub enum SupportedLoader {
    ArchiveFile(ArchiveSnapshotExtractor<File>),
    ArchiveDownload(ArchiveSnapshotExtractor<Response>),
}

impl SupportedLoader {
    fn new(source: &str) -> Result<Self, Box<dyn std::error::Error>> {
        if source.starts_with("http://") || source.starts_with("https://") {
            Self::new_download(source)
        } else {
            Self::new_file(source.as_ref()).map_err(Into::into)
        }
    }

    fn new_download(url: &str) -> Result<Self, Box<dyn std::error::Error>> {
        let resp = reqwest::blocking::get(url)?;
        let loader = ArchiveSnapshotExtractor::from_reader(resp)?;
        info!("Streaming snapshot from HTTP");
        Ok(Self::ArchiveDownload(loader))
    }

    fn new_file(path: &Path) -> solana_snapshot_etl::Result<Self> {
        Ok(Self::ArchiveFile(ArchiveSnapshotExtractor::open(path)?))
    }
}

impl SnapshotExtractor for SupportedLoader {
    fn iter(&mut self) -> AppendVecIterator<'_> {
        match self {
            SupportedLoader::ArchiveFile(loader) => Box::new(loader.iter()),
            SupportedLoader::ArchiveDownload(loader) => Box::new(loader.iter()),
        }
    }
}
