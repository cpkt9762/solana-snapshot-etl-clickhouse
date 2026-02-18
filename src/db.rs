use crate::filter::AccountFilter;

use crossbeam::channel::{self, Sender};
use reqwest::blocking::Client;
use serde::Serialize;
use solana_snapshot_etl::append_vec::{AppendVec, StoredAccountMeta};
use solana_snapshot_etl::append_vec_iter;
use std::error::Error;
use std::rc::Rc;
use std::thread;

const BATCH_SIZE: usize = 10_000;
const DEFAULT_CLICKHOUSE_URL: &str = "http://localhost:8123";

struct AccountRow {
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

fn encode_batch_row_binary(rows: &[AccountRow]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(rows.len() * 200);
    for row in rows {
        write_ch_string(&mut buf, row.pubkey.as_bytes());
        write_ch_string(&mut buf, row.owner.as_bytes());
        write_u64_le(&mut buf, row.data_len);
        write_u64_le(&mut buf, row.lamports);
        write_u64_le(&mut buf, row.slot);
        write_u64_le(&mut buf, row.id);
        write_u64_le(&mut buf, row.offset);
        write_u64_le(&mut buf, row.write_version);
        write_ch_string(&mut buf, &row.data);
    }
    buf
}

#[inline]
fn write_ch_string(buf: &mut Vec<u8>, s: &[u8]) {
    write_leb128(buf, s.len() as u64);
    buf.extend_from_slice(s);
}

// LEB128 varint as required by ClickHouse RowBinary String encoding.
#[inline]
fn write_leb128(buf: &mut Vec<u8>, mut value: u64) {
    loop {
        let byte = (value & 0x7F) as u8;
        value >>= 7;
        if value == 0 {
            buf.push(byte);
            break;
        } else {
            buf.push(byte | 0x80);
        }
    }
}

#[inline]
fn write_u64_le(buf: &mut Vec<u8>, value: u64) {
    buf.extend_from_slice(&value.to_le_bytes());
}

fn clickhouse_insert(client: &Client, ch_url: &str, body: Vec<u8>) -> Result<(), String> {
    // Explicit column list keeps RowBinary column order unambiguous.
    // `offset` is backtick-quoted because OFFSET is a reserved keyword.
    let query = "INSERT INTO accounts \
        (pubkey, owner, data_len, lamports, slot, id, `offset`, write_version, data) \
        FORMAT RowBinary";

    let resp = client
        .post(ch_url)
        .query(&[("query", query)])
        .body(body)
        .send()
        .map_err(|e| e.to_string())?;

    if !resp.status().is_success() {
        let text = resp.text().unwrap_or_default();
        return Err(format!("ClickHouse INSERT error: {}", text));
    }
    Ok(())
}

pub(crate) struct SqliteDumper {
    ch_url: String,
    tx: Option<Sender<Vec<AccountRow>>>,
    writer: Option<thread::JoinHandle<Result<(), String>>>,
    batch: Vec<AccountRow>,
    filter: AccountFilter,
    finished: bool,
}

impl SqliteDumper {
    pub(crate) fn new(ch_url: &str, filter: AccountFilter) -> Result<Self, Box<dyn Error>> {
        let ch_url_string = ch_url.to_string();

        let client = Client::new();
        let ping_url = format!("{}/ping", ch_url);
        let resp = client.get(&ping_url).send()?;
        if !resp.status().is_success() {
            return Err(
                format!("ClickHouse not reachable at {} ({})", ch_url, resp.status()).into(),
            );
        }

        let (tx, rx) = channel::bounded::<Vec<AccountRow>>(64);
        let url_for_thread = ch_url_string.clone();

        let writer = thread::spawn(move || -> Result<(), String> {
            let client = Client::new();
            for batch in rx {
                let body = encode_batch_row_binary(&batch);
                clickhouse_insert(&client, &url_for_thread, body)?;
            }
            Ok(())
        });

        Ok(Self {
            ch_url: ch_url_string,
            tx: Some(tx),
            writer: Some(writer),
            batch: Vec::with_capacity(BATCH_SIZE),
            filter,
            finished: false,
        })
    }

    pub(crate) fn dump_append_vec(
        &mut self,
        slot: u64,
        id: u64,
        append_vec: AppendVec,
    ) -> Result<(), Box<dyn Error>> {
        for account in append_vec_iter(Rc::new(append_vec)) {
            let account = account.access().unwrap();
            if self.filter.is_match(&account) {
                self.buffer_account(slot, id, account)?;
            }
        }
        Ok(())
    }

    fn buffer_account(
        &mut self,
        slot: u64,
        id: u64,
        account: StoredAccountMeta,
    ) -> Result<(), Box<dyn Error>> {
        self.batch.push(AccountRow {
            pubkey: account.meta.pubkey.to_string(),
            owner: account.account_meta.owner.to_string(),
            data_len: account.meta.data_len,
            lamports: account.account_meta.lamports,
            slot,
            id,
            offset: account.offset as u64,
            write_version: account.meta.write_version,
            data: account.data.to_vec(),
        });

        if self.batch.len() >= BATCH_SIZE {
            self.flush_batch()?;
        }
        Ok(())
    }

    fn flush_batch(&mut self) -> Result<(), Box<dyn Error>> {
        if self.batch.is_empty() {
            return Ok(());
        }
        let batch = std::mem::replace(&mut self.batch, Vec::with_capacity(BATCH_SIZE));
        self.tx
            .as_ref()
            .ok_or("channel already closed")?
            .send(batch)
            .map_err(|e| format!("writer thread died: {}", e))?;
        Ok(())
    }

    pub(crate) fn finish(&mut self) -> Result<(), Box<dyn Error>> {
        if self.finished {
            return Ok(());
        }

        self.flush_batch()?;
        drop(self.tx.take());

        if let Some(handle) = self.writer.take() {
            handle
                .join()
                .map_err(|_| "writer thread panicked")?
                .map_err(|e| -> Box<dyn Error> { e.into() })?;
        }

        log::info!(
            "ClickHouse insert complete ({}). Background merge will deduplicate.",
            self.ch_url
        );
        self.finished = true;
        Ok(())
    }
}

impl Drop for SqliteDumper {
    fn drop(&mut self) {
        drop(self.tx.take());
        if let Some(h) = self.writer.take() {
            let _ = h.join();
        }
    }
}

#[derive(Serialize)]
struct CsvRecord {
    pubkey: String,
    owner: String,
    data_len: u64,
    lamports: u64,
    slot: u64,
    id: u64,
    offset: usize,
    write_version: u64,
    data: String,
}

fn escape_ch_string(s: &str) -> String {
    s.replace('\\', "\\\\").replace('\'', "\\'")
}

fn build_where_clause(filter: &AccountFilter) -> String {
    let mut clauses: Vec<String> = Vec::new();

    let mut pubkeys = filter
        .pubkey_filters()
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();
    pubkeys.sort_unstable();

    if !pubkeys.is_empty() {
        let quoted = pubkeys
            .iter()
            .map(|p| format!("'{}'", escape_ch_string(p)))
            .collect::<Vec<_>>()
            .join(", ");
        clauses.push(format!("pubkey IN ({})", quoted));
    }

    for owner_filter in filter.owner_filters() {
        let mut owner_clause: Vec<String> = vec![format!(
            "owner = '{}'",
            escape_ch_string(&owner_filter.owner().to_string())
        )];

        if let Some(size) = owner_filter.size_filter() {
            owner_clause.push(format!("data_len = {}", size));
        }

        for memcmp in owner_filter.memcmp_filters() {
            // substring is 1-indexed in ClickHouse (same as DuckDB).
            // unhex() avoids raw binary escaping in the SQL string.
            owner_clause.push(format!(
                "substring(data, {}, {}) = unhex('{}')",
                memcmp.offset() + 1,
                memcmp.bytes().len(),
                hex::encode(memcmp.bytes()),
            ));
        }

        clauses.push(format!("({})", owner_clause.join(" AND ")));
    }

    if clauses.is_empty() {
        "1".to_string()
    } else {
        clauses.join(" OR ")
    }
}

pub(crate) fn query_sqlite_to_csv(
    db_paths: &[String],
    filter: &AccountFilter,
    noheader: bool,
) -> Result<(), Box<dyn Error>> {
    let ch_url = db_paths
        .first()
        .map(String::as_str)
        .unwrap_or(DEFAULT_CLICKHOUSE_URL);

    let where_clause = build_where_clause(filter);

    // ORDER BY write_version DESC + LIMIT 1 BY pubkey = latest version per pubkey.
    // This is ClickHouse-native dedupe; no ROW_NUMBER() window function needed.
    let sql = format!(
        "SELECT pubkey, owner, data_len, lamports, slot, id, `offset`, write_version, \
         base64Encode(data) \
         FROM accounts \
         WHERE {where} \
         ORDER BY pubkey, write_version DESC \
         LIMIT 1 BY pubkey \
         FORMAT TabSeparated",
        where = where_clause,
    );

    let client = Client::new();
    let resp = client.post(ch_url).body(sql).send()?;

    if !resp.status().is_success() {
        let text = resp.text().unwrap_or_default();
        return Err(format!("ClickHouse query error: {}", text).into());
    }

    let mut writer = csv::WriterBuilder::new()
        .has_headers(!noheader)
        .from_writer(std::io::stdout());

    let text = resp.text()?;
    for line in text.lines() {
        if line.is_empty() {
            continue;
        }
        let fields: Vec<&str> = line.split('\t').collect();
        if fields.len() < 9 {
            continue;
        }
        let record = CsvRecord {
            pubkey: fields[0].to_string(),
            owner: fields[1].to_string(),
            data_len: fields[2].parse::<u64>()?,
            lamports: fields[3].parse::<u64>()?,
            slot: fields[4].parse::<u64>()?,
            id: fields[5].parse::<u64>()?,
            offset: fields[6].parse::<usize>()?,
            write_version: fields[7].parse::<u64>()?,
            data: fields[8].to_string(),
        };
        writer.serialize(record)?;
    }

    writer.flush()?;
    Ok(())
}
