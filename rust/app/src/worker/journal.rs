use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum OperationState { Received, Running, Succeeded, Failed, Interrupted }

impl OperationState {
    fn name(self) -> &'static str {
        match self { Self::Received => "received", Self::Running => "running", Self::Succeeded => "succeeded", Self::Failed => "failed", Self::Interrupted => "interrupted" }
    }

    fn parse(value: &str) -> anyhow::Result<Self> {
        match value {
            "received" => Ok(Self::Received), "running" => Ok(Self::Running), "succeeded" => Ok(Self::Succeeded),
            "failed" => Ok(Self::Failed), "interrupted" => Ok(Self::Interrupted),
            _ => anyhow::bail!("Invalid journal state"),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum BeginOutcome { New, Existing(OperationState) }

#[derive(Debug, Serialize)]
pub struct OperationRecord {
    pub operation_id: String,
    pub nonce: String,
    pub payload_sha256: String,
    pub state: OperationState,
    pub seq_high_water: i64,
    pub result: Option<String>,
}

#[derive(Debug)]
pub struct DownloadCheckpoint {
    pub bytes_downloaded: u64,
    pub etag: Option<String>,
}

pub struct Journal { connection: Connection }

impl Journal {
    pub fn open(path: &Path) -> anyhow::Result<Self> {
        super::config::reject_links(path)?;
        let connection = Connection::open(path)?;
        super::secrets::restrict_access(path)?;
        connection.busy_timeout(std::time::Duration::from_secs(5))?;
        connection.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;
            CREATE TABLE IF NOT EXISTS operations (
                operation_id TEXT PRIMARY KEY, nonce TEXT NOT NULL UNIQUE, payload_sha256 TEXT NOT NULL,
                state TEXT NOT NULL CHECK(state IN ('received','running','succeeded','failed','interrupted')),
                seq_high_water INTEGER NOT NULL DEFAULT 0 CHECK(seq_high_water >= 0), result TEXT,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP);
            CREATE TABLE IF NOT EXISTS download_checkpoints (
                operation_id TEXT NOT NULL REFERENCES operations(operation_id), file_path TEXT NOT NULL,
                bytes_downloaded INTEGER NOT NULL CHECK(bytes_downloaded >= 0), etag TEXT,
                PRIMARY KEY(operation_id, file_path));")?;
        Ok(Self { connection })
    }

    pub fn begin(&mut self, operation_id: &str, nonce: &str, payload_sha256: &str) -> anyhow::Result<BeginOutcome> {
        anyhow::ensure!(!operation_id.is_empty() && !nonce.is_empty() && !payload_sha256.is_empty(), "Operation identity cannot be empty");
        let transaction = self.connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing: Option<(String, String, String)> = transaction.query_row(
            "SELECT nonce, payload_sha256, state FROM operations WHERE operation_id=?1", [operation_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        ).optional()?;
        let outcome = if let Some((old_nonce, old_digest, state)) = existing {
            anyhow::ensure!(old_nonce == nonce && old_digest == payload_sha256, "Operation ID was reused with different signed content");
            BeginOutcome::Existing(OperationState::parse(&state)?)
        } else {
            transaction.execute("INSERT INTO operations(operation_id,nonce,payload_sha256,state) VALUES(?1,?2,?3,'received')", params![operation_id, nonce, payload_sha256])?;
            BeginOutcome::New
        };
        transaction.commit()?;
        Ok(outcome)
    }

    pub fn transition(&mut self, operation_id: &str, next: OperationState, result: Option<&str>) -> anyhow::Result<()> {
        let transaction = self.connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let state: String = transaction.query_row("SELECT state FROM operations WHERE operation_id=?1", [operation_id], |row| row.get(0))?;
        let state = OperationState::parse(&state)?;
        let allowed = state == next || matches!((state, next),
            (OperationState::Received, OperationState::Running | OperationState::Failed | OperationState::Interrupted)
            | (OperationState::Running, OperationState::Succeeded | OperationState::Failed | OperationState::Interrupted)
            | (OperationState::Interrupted, OperationState::Running | OperationState::Failed));
        anyhow::ensure!(allowed, "Invalid operation state transition");
        transaction.execute("UPDATE operations SET state=?2, result=COALESCE(?3,result), updated_at=CURRENT_TIMESTAMP WHERE operation_id=?1", params![operation_id, next.name(), result])?;
        transaction.commit()?;
        Ok(())
    }

    pub fn advance_sequence(&self, operation_id: &str, sequence: i64) -> anyhow::Result<bool> {
        anyhow::ensure!(sequence > 0, "Operation sequence must be positive");
        Ok(self.connection.execute("UPDATE operations SET seq_high_water=?2 WHERE operation_id=?1 AND seq_high_water < ?2", params![operation_id, sequence])? == 1)
    }

    pub fn checkpoint(&self, operation_id: &str, file_path: &str, bytes: u64, etag: Option<&str>) -> anyhow::Result<()> {
        self.connection.execute("INSERT INTO download_checkpoints(operation_id,file_path,bytes_downloaded,etag) VALUES(?1,?2,?3,?4)
            ON CONFLICT(operation_id,file_path) DO UPDATE SET bytes_downloaded=excluded.bytes_downloaded,etag=excluded.etag", params![operation_id, file_path, i64::try_from(bytes)?, etag])?;
        Ok(())
    }

    pub fn download_checkpoint(&self, operation_id: &str, file_path: &str) -> anyhow::Result<Option<DownloadCheckpoint>> {
        Ok(self.connection.query_row("SELECT bytes_downloaded,etag FROM download_checkpoints WHERE operation_id=?1 AND file_path=?2", params![operation_id,file_path], |row| {
            Ok(DownloadCheckpoint { bytes_downloaded: row.get::<_, i64>(0)? as u64, etag: row.get(1)? })
        }).optional()?)
    }

    pub fn pending(&self) -> anyhow::Result<Vec<OperationRecord>> {
        let mut statement = self.connection.prepare("SELECT operation_id,nonce,payload_sha256,state,seq_high_water,result FROM operations WHERE state IN ('received','running','interrupted') ORDER BY operation_id")?;
        let rows = statement.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?, row.get::<_, String>(3)?, row.get::<_, i64>(4)?, row.get::<_, Option<String>>(5)?)))?;
        rows.map(|row| {
            let (operation_id, nonce, payload_sha256, state, seq_high_water, result) = row?;
            Ok(OperationRecord { operation_id, nonce, payload_sha256, state: OperationState::parse(&state)?, seq_high_water, result })
        }).collect()
    }

    pub fn get(&self, operation_id: &str) -> anyhow::Result<Option<OperationRecord>> {
        let row = self.connection.query_row("SELECT nonce,payload_sha256,state,seq_high_water,result FROM operations WHERE operation_id=?1", [operation_id], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?, row.get::<_, i64>(3)?, row.get::<_, Option<String>>(4)?))
        }).optional()?;
        row.map(|(nonce, payload_sha256, state, seq_high_water, result)| {
            Ok(OperationRecord { operation_id: operation_id.into(), nonce, payload_sha256, state: OperationState::parse(&state)?, seq_high_water, result })
        }).transpose()
    }

    pub fn interrupt_running(&self) -> anyhow::Result<usize> {
        Ok(self.connection.execute("UPDATE operations SET state='interrupted', updated_at=CURRENT_TIMESTAMP WHERE state='running'", [])?)
    }
}
