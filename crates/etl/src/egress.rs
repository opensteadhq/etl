//! Usage logging for acknowledged batches.

use std::{
    fs::{File, OpenOptions},
    io::{self, Write},
    sync::{Mutex, OnceLock},
    time::{SystemTime, UNIX_EPOCH},
};

use serde::Serialize;
use uuid::Uuid;

#[derive(Serialize)]
struct UsageRecord<'a> {
    id: String,
    timestamp_ms: u128,
    destination_type: &'a str,
    processing_type: &'a str,
    bytes_sent: u64,
}

fn append_usage(file: &mut File, record: &UsageRecord<'_>) -> io::Result<()> {
    let mut line = serde_json::to_vec(record)?;
    line.push(b'\n');
    file.write_all(&line)?;
    // The platform imports this journal independently of log rotation and process restarts.
    file.sync_data()
}

fn persist_usage(record: &UsageRecord<'_>) -> io::Result<()> {
    static JOURNAL: OnceLock<Result<Mutex<File>, io::Error>> = OnceLock::new();
    let Some(path) = std::env::var_os("OPENSTEAD_USAGE_JOURNAL") else {
        return Ok(());
    };
    let journal = JOURNAL.get_or_init(|| {
        let mut options = OpenOptions::new();
        options.create(true).append(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        options.open(path).map(Mutex::new)
    });
    let mutex = journal.as_ref().map_err(|_| io::Error::other("Usage journal unavailable"))?;
    let mut file = mutex.lock().map_err(|_| io::Error::other("Usage journal lock unavailable"))?;
    append_usage(&mut file, record)
}

/// Reports source payload bytes once the destination acknowledges a batch.
/// This excludes destination encoding and network overhead.
pub(crate) fn log_processed_bytes(
    destination_type: &'static str,
    processing_type: &'static str,
    bytes_sent: u64,
) {
    let record = UsageRecord {
        id: Uuid::new_v4().to_string(),
        timestamp_ms: SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis(),
        destination_type,
        processing_type,
        bytes_sent,
    };
    if persist_usage(&record).is_err() {
        // Continuing would acknowledge new work without durable accounting evidence.
        tracing::error!("Acknowledged usage could not be persisted; stopping the replicator");
        std::process::exit(74);
    }
    tracing::info!(
        message = "etl_processed_bytes",
        egress_metric = true,
        destination_type,
        processing_type,
        bytes_sent
    );
}

#[cfg(test)]
mod tests {
    use super::{UsageRecord, append_usage};
    use std::{
        fs::OpenOptions,
        io::{Read, Seek},
    };
    use uuid::Uuid;

    #[test]
    fn journal_preserves_ids_and_acknowledged_payload_sizes() {
        let path = std::env::temp_dir().join(format!("etl-usage-{}", Uuid::new_v4()));
        let mut file =
            OpenOptions::new().read(true).append(true).create_new(true).open(&path).unwrap();
        let id = Uuid::new_v4();
        append_usage(
            &mut file,
            &UsageRecord {
                id: id.to_string(),
                timestamp_ms: 1,
                destination_type: "clickhouse",
                processing_type: "table_copy",
                bytes_sent: 123,
            },
        )
        .unwrap();
        let mut text = String::new();
        file.rewind().unwrap();
        file.read_to_string(&mut text).unwrap();
        let value: serde_json::Value = serde_json::from_str(text.trim()).unwrap();
        assert_eq!(value["id"], id.to_string());
        assert_eq!(value["bytes_sent"], 123);
        assert!(text.ends_with('\n'));
        std::fs::remove_file(path).unwrap();
    }
}
