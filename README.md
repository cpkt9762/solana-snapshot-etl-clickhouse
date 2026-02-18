# solana-snapshot-etl-clickhouse

[![license](https://img.shields.io/badge/license-Apache--2.0-blue?style=flat-square)](#license)

Extract accounts from Solana snapshot files and load them into ClickHouse for fast repeated queries.

Built on top of [solana-snapshot-etl](https://github.com/terorie/solana-snapshot-etl), extended with ClickHouse bulk ingestion, parallel writer architecture, and `getProgramAccounts`-style filtering.

## Features

- **ClickHouse ingestion**: bulk-writes via HTTP RowBinary, 4 parallel writers, ~1.1B rows in ~27 minutes on a 16-core machine
- **CSV output**: stream accounts directly to stdout
- **Filtering**: filter by pubkey, owner program, account size, and `memcmp` byte patterns
- **Incremental snapshots**: supports both full and incremental `.tar.zst` snapshot files

## Building

```shell
git clone https://github.com/cpkt9762/solana-snapshot-etl-clickhouse
cd solana-snapshot-etl-clickhouse
cargo build --release
```

Cross-compile for Linux (from macOS):

```shell
cargo zigbuild --release --target x86_64-unknown-linux-gnu
```

## ClickHouse Setup

Create the accounts table before ingestion:

```sql
CREATE TABLE default.accounts (
    pubkey        String,
    owner         String,
    data_len      UInt64,
    lamports      UInt64,
    slot          UInt64,
    id            UInt64,
    offset        UInt64,
    write_version UInt64,
    data          String
) ENGINE = MergeTree()
ORDER BY (pubkey, write_version)
SETTINGS index_granularity = 8192;
```

## Usage

### Ingest snapshot into ClickHouse

```shell
# full snapshot only
solana-snapshot-etl-clickhouse --clickhouse-out --clickhouse-url=http://localhost:8123 snapshot.tar.zst

# full + incremental snapshot
solana-snapshot-etl-clickhouse --clickhouse-out --clickhouse-url=http://localhost:8123 \
  --incremental incremental-snapshot-*.tar.zst \
  snapshot-*.tar.zst

# parallel mode (recommended for large snapshots)
solana-snapshot-etl-clickhouse --clickhouse-out --clickhouse-url=http://localhost:8123 \
  --parallel --threads 14 \
  --incremental incremental-snapshot-*.tar.zst \
  snapshot-*.tar.zst
```

### Query from ClickHouse

```shell
# query by pubkey
solana-snapshot-etl-clickhouse --clickhouse-query --clickhouse-query-url=http://localhost:8123 \
  --pubkey=pubkey1,pubkey2

# query by owner program with filters
solana-snapshot-etl-clickhouse --clickhouse-query --clickhouse-query-url=http://localhost:8123 \
  --owner=TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA,size:165,memcmp:0x06@44
```

Returns the latest account state (deduped by `write_version`) as CSV.

### Stream to CSV (no ClickHouse)

```shell
# all accounts
solana-snapshot-etl-clickhouse snapshot.tar.zst > result.csv

# filter by pubkey
solana-snapshot-etl-clickhouse --pubkey=pubkey1,pubkey2,pubkey3 snapshot.tar.zst > result.csv

# filter by pubkey file (one pubkey per line)
solana-snapshot-etl-clickhouse --pubkeyfile=pubkeys.txt snapshot.tar.zst > result.csv

# filter by owner program + memcmp
solana-snapshot-etl-clickhouse \
  --owner=TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA,size:165,memcmp:r21Gamwd9DtyjHeGywsneoQYR39C1VDwrw7tWxHAwh6@32 \
  snapshot.tar.zst > result.csv
```

### Output format (CSV)

```
pubkey,owner,data_len,lamports,slot,id,offset,write_version,data
HT55NVGVTjWmWLjV7BrSMPVZ7ppU8T2xE5nCAZ6YaGad,whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc,44,1197120,139240745,1,0,492556471222,OEufTI5EvmkT5EH4ORPKaLBjT7Al/eqohzfoQRDRJV41ezN33e4czUAAuAs=
```

- `data` is base64-encoded
- AppendVec may contain multiple versions of the same account; use the highest `write_version`

### Pick latest write_version from CSV

```shell
tail -n +2 result.csv | sort -t, -k8,8nr | awk -F, '!dup[$1]++' > result.latest.csv
```

### Load accounts into solana-test-validator

```shell
mkdir accounts
awk -F, 'NR>1 { file="accounts/"$1".json"; print "{\"pubkey\":\""$1"\",\"account\":{\"lamports\":"$4",\"data\":[\""$9"\",\"base64\"],\"owner\":\""$2"\",\"executable\":false,\"rentEpoch\":0}}" > file; close(file) }' result.latest.csv

solana-test-validator --account-dir accounts --reset
```

## License

Apache-2.0
