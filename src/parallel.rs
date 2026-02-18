use crate::filter::AccountFilter;

use crossbeam::channel::{self, Sender};
use rayon::prelude::*;
use reqwest::blocking::Client;
use solana_snapshot_etl::{
    append_vec::AppendVec,
    append_vec_iter,
    solana::{
        deserialize_from, AccountsDbFields, DeserializableVersionedBank,
        SerializableAccountStorageEntry,
    },
};
use std::{
    collections::HashMap,
    error::Error,
    ffi::OsStr,
    fs::{self, File},
    io::{BufRead, BufReader, Write},
    path::{Component, Path, PathBuf},
    rc::Rc,
    str::FromStr,
    sync::atomic::{AtomicUsize, Ordering},
    thread,
    time::Instant,
};
use tar::Archive;

const READER_BATCH_SIZE: usize = 5_000;
const FLUSH_BATCH_SIZE: usize = 50_000;
const NUM_WRITERS: usize = 4;

struct Row {
    pubkey: String,
    owner: String,
    data_len: u64,
    lamports: u64,
    slot: u64,
    id: u64,
    offset: u64,
    write_version: u64,
    data: Vec<u8>,
}

struct AppendVecMeta {
    path: PathBuf,
    slot: u64,
    id: u64,
    current_len: usize,
}

fn parse_append_vec_name(name: &OsStr) -> Option<(u64, u64)> {
    let name = name.to_str()?;
    let mut parts = name.splitn(2, '.');
    let slot = u64::from_str(parts.next().unwrap_or("")).ok()?;
    let id = u64::from_str(parts.next().unwrap_or("")).ok()?;
    Some((slot, id))
}

fn is_snapshot_manifest(path: &Path) -> bool {
    let mut c = path.components();
    if c.next() != Some(Component::Normal("snapshots".as_ref())) {
        return false;
    }
    let s1 = match c.next() {
        Some(Component::Normal(s)) => s,
        _ => return false,
    };
    if s1.to_str().and_then(|s| s.parse::<u64>().ok()).is_none() {
        return false;
    }
    let s2 = match c.next() {
        Some(Component::Normal(s)) => s,
        _ => return false,
    };
    c.next().is_none() && s1 == s2
}

fn is_accounts_file(path: &Path) -> bool {
    let mut c = path.components();
    if c.next() != Some(Component::Normal("accounts".as_ref())) {
        return false;
    }
    let name = match c.next() {
        Some(Component::Normal(n)) => n,
        _ => return false,
    };
    c.next().is_none() && parse_append_vec_name(name).is_some()
}

fn unpack_snapshot(
    archive_path: &Path,
    unpack_dir: &Path,
) -> Result<HashMap<u64, Vec<SerializableAccountStorageEntry>>, Box<dyn Error>> {
    let done_marker = unpack_dir.join(".done");
    let manifest_cache = unpack_dir.join(".manifest");

    if done_marker.exists() && manifest_cache.exists() {
        log::info!(
            "Snapshot already unpacked at {:?}, loading cached manifest",
            unpack_dir
        );
        let f = File::open(&manifest_cache)?;
        let mut storage_map: HashMap<u64, Vec<SerializableAccountStorageEntry>> = HashMap::new();
        for line in BufReader::new(f).lines() {
            let line = line?;
            let mut parts = line.split_whitespace();
            let slot = parts
                .next()
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or("invalid manifest: bad slot")?;
            let id = parts
                .next()
                .and_then(|s| s.parse::<usize>().ok())
                .ok_or("invalid manifest: bad id")?;
            let current_len = parts
                .next()
                .and_then(|s| s.parse::<usize>().ok())
                .ok_or("invalid manifest: bad current_len")?;
            storage_map
                .entry(slot)
                .or_default()
                .push(SerializableAccountStorageEntry {
                    id,
                    accounts_current_len: current_len,
                });
        }
        return Ok(storage_map);
    }

    let accounts_dir = unpack_dir.join("accounts");
    fs::create_dir_all(&accounts_dir)?;

    let file = File::open(archive_path)?;
    let decoder = zstd::stream::read::Decoder::new(file)?;
    let mut archive = Archive::new(decoder);
    let mut accounts_db_fields: Option<AccountsDbFields<SerializableAccountStorageEntry>> = None;
    let t0 = Instant::now();

    for entry in archive.entries()? {
        let mut entry = entry?;
        let path = entry.path()?.into_owned();

        if is_snapshot_manifest(&path) {
            log::info!("Parsing snapshot manifest: {:?}", path);
            let mut reader = BufReader::new(&mut entry);
            let _bank: DeserializableVersionedBank = deserialize_from(&mut reader)?;
            let fields: AccountsDbFields<SerializableAccountStorageEntry> =
                deserialize_from(&mut reader)?;
            accounts_db_fields = Some(fields);
        } else if is_accounts_file(&path) {
            let file_name = path.file_name().unwrap();
            let dest = accounts_dir.join(file_name);
            entry.unpack(&dest)?;
        }
    }

    log::info!("Unpack finished in {:?}", t0.elapsed());

    let fields = accounts_db_fields.ok_or("no snapshot manifest found in archive")?;
    let storage_map = fields.0;

    let mut mf = File::create(&manifest_cache)?;
    for (slot, entries) in &storage_map {
        for e in entries {
            writeln!(mf, "{} {} {}", slot, e.id, e.accounts_current_len)?;
        }
    }
    fs::write(&done_marker, b"")?;

    Ok(storage_map)
}

fn collect_append_vec_metas(
    unpack_dir: &Path,
    storage_map: &HashMap<u64, Vec<SerializableAccountStorageEntry>>,
) -> Vec<AppendVecMeta> {
    let accounts_dir = unpack_dir.join("accounts");
    let mut metas = Vec::new();

    if let Ok(entries) = fs::read_dir(&accounts_dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            let file_name = match path.file_name() {
                Some(n) => n,
                None => continue,
            };
            let (slot, id) = match parse_append_vec_name(file_name) {
                Some(v) => v,
                None => continue,
            };
            let known_vecs = storage_map.get(&slot).map(|v| v.as_slice()).unwrap_or(&[]);
            let known = known_vecs.iter().find(|e| e.id == id as usize);
            let current_len = match known {
                Some(e) => e.accounts_current_len,
                None => {
                    log::warn!("No storage entry for slot={} id={}, skipping", slot, id);
                    continue;
                }
            };
            metas.push(AppendVecMeta {
                path,
                slot,
                id,
                current_len,
            });
        }
    }

    metas
}

// ── ClickHouse RowBinary serialization ────────────────────────────────────────
//
// RowBinary wire format: https://clickhouse.com/docs/en/interfaces/formats#rowbinary
//   String  → unsigned LEB128 byte-length, then raw bytes
//   UInt64  → 8 bytes little-endian

#[inline]
fn write_uvarint(buf: &mut Vec<u8>, mut v: u64) {
    loop {
        if v < 0x80 {
            buf.push(v as u8);
            break;
        }
        buf.push((v as u8 & 0x7F) | 0x80);
        v >>= 7;
    }
}

#[inline]
fn write_u64_rb(buf: &mut Vec<u8>, v: u64) {
    buf.extend_from_slice(&v.to_le_bytes());
}

#[inline]
fn write_str_rb(buf: &mut Vec<u8>, s: &str) {
    let b = s.as_bytes();
    write_uvarint(buf, b.len() as u64);
    buf.extend_from_slice(b);
}

#[inline]
fn write_bytes_rb(buf: &mut Vec<u8>, bytes: &[u8]) {
    write_uvarint(buf, bytes.len() as u64);
    buf.extend_from_slice(bytes);
}

// Column order must match the ClickHouse `accounts` table:
//   pubkey String, owner String, data_len UInt64, lamports UInt64,
//   slot UInt64, id UInt64, offset UInt64, write_version UInt64, data String
fn encode_row_binary(rows: &[Row]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(rows.len() * 250);
    for row in rows {
        write_str_rb(&mut buf, &row.pubkey);
        write_str_rb(&mut buf, &row.owner);
        write_u64_rb(&mut buf, row.data_len);
        write_u64_rb(&mut buf, row.lamports);
        write_u64_rb(&mut buf, row.slot);
        write_u64_rb(&mut buf, row.id);
        write_u64_rb(&mut buf, row.offset);
        write_u64_rb(&mut buf, row.write_version);
        write_bytes_rb(&mut buf, &row.data);
    }
    buf
}

fn flush_to_clickhouse(client: &Client, ch_url: &str, rows: &[Row]) -> Result<(), String> {
    if rows.is_empty() {
        return Ok(());
    }
    let body = encode_row_binary(rows);
    let url = format!("{ch_url}/?query=INSERT%20INTO%20accounts%20FORMAT%20RowBinary");
    let resp = client
        .post(&url)
        .header("Content-Type", "application/octet-stream")
        .body(body)
        .send()
        .map_err(|e| format!("ClickHouse HTTP error: {}", e))?;

    let status = resp.status();
    if !status.is_success() {
        let body_text = resp.text().unwrap_or_default();
        return Err(format!(
            "ClickHouse INSERT returned HTTP {}: {}",
            status, body_text
        ));
    }
    Ok(())
}

fn spawn_writer_thread(
    ch_url: String,
    row_receiver: channel::Receiver<Vec<Row>>,
    writer_id: usize,
) -> thread::JoinHandle<Result<usize, String>> {
    thread::spawn(move || {
        let client = Client::new();
        let mut accumulator: Vec<Row> = Vec::with_capacity(FLUSH_BATCH_SIZE + READER_BATCH_SIZE);
        let mut inserted = 0usize;

        for batch in row_receiver.iter() {
            accumulator.extend(batch);
            while accumulator.len() >= FLUSH_BATCH_SIZE {
                let chunk: Vec<Row> = accumulator.drain(..FLUSH_BATCH_SIZE).collect();
                flush_to_clickhouse(&client, &ch_url, &chunk)
                    .map_err(|e| format!("writer {}: {}", writer_id, e))?;
                inserted += FLUSH_BATCH_SIZE;
                log::debug!(
                    "Writer {}: flushed {} rows (running total {})",
                    writer_id,
                    FLUSH_BATCH_SIZE,
                    inserted
                );
            }
        }

        if !accumulator.is_empty() {
            let n = accumulator.len();
            flush_to_clickhouse(&client, &ch_url, &accumulator)
                .map_err(|e| format!("writer {}: final flush: {}", writer_id, e))?;
            inserted += n;
        }

        log::info!(
            "Writer {}: done, total {} rows inserted",
            writer_id,
            inserted
        );
        Ok(inserted)
    })
}

fn process_append_vec(
    meta: &AppendVecMeta,
    filter: &AccountFilter,
    row_sender: &Sender<Vec<Row>>,
) -> Result<usize, Box<dyn Error + Send + Sync>> {
    let append_vec = AppendVec::new_from_file(&meta.path, meta.current_len)
        .map_err(|e| format!("open {:?}: {}", meta.path, e))?;

    let mut batch: Vec<Row> = Vec::with_capacity(READER_BATCH_SIZE);
    let mut count = 0usize;

    for account in append_vec_iter(Rc::new(append_vec)) {
        let account = match account.access() {
            Some(a) => a,
            None => continue,
        };
        if !filter.is_match(&account) {
            continue;
        }
        batch.push(Row {
            pubkey: account.meta.pubkey.to_string(),
            owner: account.account_meta.owner.to_string(),
            data_len: account.meta.data_len as u64,
            lamports: account.account_meta.lamports as u64,
            slot: meta.slot,
            id: meta.id,
            offset: account.offset as u64,
            write_version: account.meta.write_version as u64,
            data: account.data.to_vec(),
        });

        if batch.len() >= READER_BATCH_SIZE {
            let send_batch = std::mem::take(&mut batch);
            count += send_batch.len();
            row_sender
                .send(send_batch)
                .map_err(|e| format!("send row batch failed: {}", e))?;
        }
    }

    if !batch.is_empty() {
        let send_batch = std::mem::take(&mut batch);
        count += send_batch.len();
        row_sender
            .send(send_batch)
            .map_err(|e| format!("send row batch failed: {}", e))?;
    }

    Ok(count)
}

pub fn parallel_dump(
    archive_paths: &[&str],
    ch_url: &str,
    tmp_dir: Option<&str>,
    filter: AccountFilter,
    num_threads: usize,
) -> Result<(), Box<dyn Error>> {
    let unpack_base: PathBuf = match tmp_dir {
        Some(d) => PathBuf::from(d),
        None => PathBuf::from("snapshot-unpack-tmp"),
    };
    fs::create_dir_all(&unpack_base)?;
    log::info!("Unpacking to: {:?}", unpack_base);

    let mut all_metas: Vec<AppendVecMeta> = Vec::new();

    for (i, archive_path) in archive_paths.iter().enumerate() {
        log::info!(
            "Unpacking snapshot {} of {}: {}",
            i + 1,
            archive_paths.len(),
            archive_path
        );
        let unpack_subdir = unpack_base.join(format!("snap{}", i));
        fs::create_dir_all(&unpack_subdir)?;

        let storage_map = unpack_snapshot(Path::new(archive_path), &unpack_subdir)?;
        let metas = collect_append_vec_metas(&unpack_subdir, &storage_map);
        log::info!(
            "Found {} AppendVec files in snapshot {}",
            metas.len(),
            i + 1
        );
        all_metas.extend(metas);
    }

    let total = all_metas.len();
    log::info!(
        "Total {} AppendVec files — {} rayon reader threads, {} ClickHouse writer threads",
        total,
        num_threads,
        NUM_WRITERS,
    );

    let done = AtomicUsize::new(0);
    let chan_cap = NUM_WRITERS.saturating_mul(8).max(32);
    let (row_sender, row_receiver) = channel::bounded::<Vec<Row>>(chan_cap);

    let mut writer_handles: Vec<thread::JoinHandle<Result<usize, String>>> =
        Vec::with_capacity(NUM_WRITERS);
    for i in 0..NUM_WRITERS {
        let rx = row_receiver.clone();
        writer_handles.push(spawn_writer_thread(ch_url.to_string(), rx, i));
    }
    drop(row_receiver);

    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(num_threads)
        .build()?;

    let total_accounts = pool.install(|| {
        all_metas
            .par_iter()
            .map(|meta| {
                let result = process_append_vec(meta, &filter, &row_sender);
                let n = match result {
                    Ok(n) => n,
                    Err(e) => {
                        log::error!("slot={} id={} error: {}", meta.slot, meta.id, e);
                        0
                    }
                };
                let completed = done.fetch_add(1, Ordering::Relaxed) + 1;
                if completed % 1000 == 0 || completed == total {
                    log::info!(
                        "Progress: {}/{} AppendVec files processed",
                        completed,
                        total
                    );
                }
                n
            })
            .sum::<usize>()
    });

    drop(row_sender);

    let mut total_inserted = 0usize;
    for (i, handle) in writer_handles.into_iter().enumerate() {
        match handle.join() {
            Ok(Ok(n)) => {
                log::info!("Writer {}: inserted {} rows", i, n);
                total_inserted += n;
            }
            Ok(Err(e)) => return Err(e.into()),
            Err(_) => return Err(format!("writer {} thread panicked", i).into()),
        }
    }

    if total_accounts != total_inserted {
        log::warn!(
            "Readers counted {} accounts but writers inserted {} (difference may be due to errors)",
            total_accounts,
            total_inserted
        );
    }
    log::info!(
        "Inserted {} accounts total into ClickHouse ({})",
        total_inserted,
        ch_url
    );

    for i in 0..archive_paths.len() {
        let accounts_dir = unpack_base.join(format!("snap{}", i)).join("accounts");
        if accounts_dir.exists() {
            log::info!("Cleaning up accounts dir: {:?}", accounts_dir);
            if let Err(e) = fs::remove_dir_all(&accounts_dir) {
                log::warn!("Failed to remove accounts dir: {}", e);
            }
        }
    }

    Ok(())
}
