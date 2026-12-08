use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum OperationState {
    Received,
    Running,
    Succeeded,
    Failed,
    Interrupted,
}

impl OperationState {
    fn name(self) -> &'static str {
        match self {
            Self::Received => "received",
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Interrupted => "interrupted",
        }
    }

    fn parse(value: &str) -> anyhow::Result<Self> {
        match value {
            "received" => Ok(Self::Received),
            "running" => Ok(Self::Running),
            "succeeded" => Ok(Self::Succeeded),
            "failed" => Ok(Self::Failed),
            "interrupted" => Ok(Self::Interrupted),
            _ => anyhow::bail!("Invalid journal state"),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum BeginOutcome {
    New,
    Existing(OperationState),
}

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

pub struct Journal {
    connection: Connection,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AttemptIdentity {
    pub job_id: String,
    pub attempt_id: String,
    pub lease_id: String,
    pub session_id: String,
}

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
                PRIMARY KEY(operation_id, file_path));
            CREATE TABLE IF NOT EXISTS attempts (
                attempt_id TEXT PRIMARY KEY, job_id TEXT NOT NULL, lease_id TEXT NOT NULL,
                session_id TEXT NOT NULL, assignment_sha256 TEXT NOT NULL,
                state TEXT NOT NULL, seq INTEGER NOT NULL DEFAULT 0,
                result TEXT, updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP);
            CREATE TABLE IF NOT EXISTS restart_intents (
                operation_id TEXT PRIMARY KEY REFERENCES operations(operation_id));
            CREATE TABLE IF NOT EXISTS model_locations (
                storage_root TEXT NOT NULL, relative_path TEXT NOT NULL, package_sha256 TEXT NOT NULL,
                resolved_path TEXT NOT NULL, receipt_json TEXT NOT NULL, verified_at TEXT NOT NULL,
                PRIMARY KEY(storage_root,relative_path));
            CREATE TABLE IF NOT EXISTS operation_outbox (
                operation_id TEXT NOT NULL REFERENCES operations(operation_id), seq INTEGER NOT NULL,
                kind TEXT NOT NULL, payload TEXT NOT NULL, PRIMARY KEY(operation_id,seq));")?;
        Ok(Self { connection })
    }

    pub(super) fn record_location(&mut self, receipt: &crate::cluster::packages::Location) -> anyhow::Result<()> {
        receipt.validate()?;
        self.connection.execute("INSERT INTO model_locations(storage_root,relative_path,package_sha256,resolved_path,receipt_json,verified_at) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(storage_root,relative_path) DO UPDATE SET package_sha256=excluded.package_sha256,resolved_path=excluded.resolved_path,receipt_json=excluded.receipt_json,verified_at=excluded.verified_at", params![receipt.storage_root,receipt.path,receipt.package_sha256,receipt.resolved_path,serde_json::to_string(receipt)?,receipt.verified_at])?;
        Ok(())
    }

    pub fn begin(
        &mut self,
        operation_id: &str,
        nonce: &str,
        payload_sha256: &str,
    ) -> anyhow::Result<BeginOutcome> {
        anyhow::ensure!(
            !operation_id.is_empty() && !nonce.is_empty() && !payload_sha256.is_empty(),
            "Operation identity cannot be empty"
        );
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing: Option<(String, String, String)> = transaction
            .query_row(
                "SELECT nonce, payload_sha256, state FROM operations WHERE operation_id=?1",
                [operation_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        let outcome = if let Some((old_nonce, old_digest, state)) = existing {
            anyhow::ensure!(
                old_nonce == nonce && old_digest == payload_sha256,
                "Operation ID was reused with different signed content"
            );
            BeginOutcome::Existing(OperationState::parse(&state)?)
        } else {
            transaction.execute("INSERT INTO operations(operation_id,nonce,payload_sha256,state) VALUES(?1,?2,?3,'received')", params![operation_id, nonce, payload_sha256])?;
            BeginOutcome::New
        };
        transaction.commit()?;
        Ok(outcome)
    }

    pub fn transition(
        &mut self,
        operation_id: &str,
        next: OperationState,
        result: Option<&str>,
    ) -> anyhow::Result<()> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let state: String = transaction.query_row(
            "SELECT state FROM operations WHERE operation_id=?1",
            [operation_id],
            |row| row.get(0),
        )?;
        let state = OperationState::parse(&state)?;
        let allowed = state == next
            || matches!(
                (state, next),
                (
                    OperationState::Received,
                    OperationState::Running | OperationState::Failed | OperationState::Interrupted
                ) | (
                    OperationState::Running,
                    OperationState::Succeeded
                        | OperationState::Failed
                        | OperationState::Interrupted
                ) | (
                    OperationState::Interrupted,
                    OperationState::Running | OperationState::Failed
                )
            );
        anyhow::ensure!(allowed, "Invalid operation state transition");
        transaction.execute("UPDATE operations SET state=?2, result=COALESCE(?3,result), updated_at=CURRENT_TIMESTAMP WHERE operation_id=?1", params![operation_id, next.name(), result])?;
        transaction.commit()?;
        Ok(())
    }

    pub fn advance_sequence(&self, operation_id: &str, sequence: i64) -> anyhow::Result<bool> {
        anyhow::ensure!(sequence > 0, "Operation sequence must be positive");
        Ok(self.connection.execute(
            "UPDATE operations SET seq_high_water=?2 WHERE operation_id=?1 AND seq_high_water < ?2",
            params![operation_id, sequence],
        )? == 1)
    }

    pub fn operation_event(
        &mut self,
        operation: &str,
        kind: &str,
        mut data: serde_json::Value,
        terminal: Option<OperationState>,
    ) -> anyhow::Result<serde_json::Value> {
        anyhow::ensure!(
            matches!(kind, "OP_PROGRESS" | "OP_RESULT"),
            "Invalid operation event type"
        );
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let sequence: i64 = transaction.query_row("UPDATE operations SET seq_high_water=seq_high_water+1 WHERE operation_id=?1 AND seq_high_water<1024 RETURNING seq_high_water", [operation], |row| row.get(0))?;
        data["operation_id"] = serde_json::json!(operation);
        data["seq"] = serde_json::json!(sequence);
        data["event_type"] = serde_json::json!(kind);
        let payload = serde_json::to_string(&data)?;
        anyhow::ensure!(payload.len() <= 65536, "Operation event exceeds bound");
        transaction.execute(
            "INSERT INTO operation_outbox(operation_id,seq,kind,payload) VALUES(?1,?2,?3,?4)",
            params![operation, sequence, kind, payload],
        )?;
        if let Some(state) = terminal {
            transaction.execute("UPDATE operations SET state=?2,result=?3,updated_at=CURRENT_TIMESTAMP WHERE operation_id=?1", params![operation,state.name(),payload])?;
            transaction.execute(
                "DELETE FROM restart_intents WHERE operation_id=?1",
                [operation],
            )?;
        }
        transaction.commit()?;
        Ok(data)
    }

    pub fn request_restart(&self, operation: &str) -> anyhow::Result<()> {
        self.connection.execute(
            "INSERT INTO restart_intents(operation_id) VALUES(?1) ON CONFLICT DO NOTHING",
            [operation],
        )?;
        Ok(())
    }

    pub fn pending_restart(&self) -> anyhow::Result<Option<String>> {
        Ok(self
            .connection
            .query_row(
                "SELECT operation_id FROM restart_intents LIMIT 1",
                [],
                |row| row.get(0),
            )
            .optional()?)
    }

    pub fn operation_events(
        &self,
        operation: &str,
        after: i64,
    ) -> anyhow::Result<Vec<serde_json::Value>> {
        let mut statement = self.connection.prepare("SELECT payload FROM operation_outbox WHERE operation_id=?1 AND seq>?2 ORDER BY seq LIMIT 1024")?;
        let rows = statement.query_map(params![operation, after], |row| row.get::<_, String>(0))?;
        rows.map(|row| Ok(serde_json::from_str(&row?)?)).collect()
    }

    pub fn checkpoint(
        &self,
        operation_id: &str,
        file_path: &str,
        bytes: u64,
        etag: Option<&str>,
    ) -> anyhow::Result<()> {
        self.connection.execute("INSERT INTO download_checkpoints(operation_id,file_path,bytes_downloaded,etag) VALUES(?1,?2,?3,?4)
            ON CONFLICT(operation_id,file_path) DO UPDATE SET bytes_downloaded=excluded.bytes_downloaded,etag=excluded.etag", params![operation_id, file_path, i64::try_from(bytes)?, etag])?;
        Ok(())
    }

    pub fn download_checkpoint(
        &self,
        operation_id: &str,
        file_path: &str,
    ) -> anyhow::Result<Option<DownloadCheckpoint>> {
        Ok(self.connection.query_row("SELECT bytes_downloaded,etag FROM download_checkpoints WHERE operation_id=?1 AND file_path=?2", params![operation_id,file_path], |row| {
            Ok(DownloadCheckpoint { bytes_downloaded: row.get::<_, i64>(0)? as u64, etag: row.get(1)? })
        }).optional()?)
    }

    pub fn pending(&self) -> anyhow::Result<Vec<OperationRecord>> {
        let mut statement = self.connection.prepare("SELECT operation_id,nonce,payload_sha256,state,seq_high_water,result FROM operations WHERE state IN ('received','running','interrupted') ORDER BY operation_id")?;
        let rows = statement.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, i64>(4)?,
                row.get::<_, Option<String>>(5)?,
            ))
        })?;
        rows.map(|row| {
            let (operation_id, nonce, payload_sha256, state, seq_high_water, result) = row?;
            Ok(OperationRecord {
                operation_id,
                nonce,
                payload_sha256,
                state: OperationState::parse(&state)?,
                seq_high_water,
                result,
            })
        })
        .collect()
    }

    pub fn get(&self, operation_id: &str) -> anyhow::Result<Option<OperationRecord>> {
        let row = self.connection.query_row("SELECT nonce,payload_sha256,state,seq_high_water,result FROM operations WHERE operation_id=?1", [operation_id], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?, row.get::<_, i64>(3)?, row.get::<_, Option<String>>(4)?))
        }).optional()?;
        row.map(|(nonce, payload_sha256, state, seq_high_water, result)| {
            Ok(OperationRecord {
                operation_id: operation_id.into(),
                nonce,
                payload_sha256,
                state: OperationState::parse(&state)?,
                seq_high_water,
                result,
            })
        })
        .transpose()
    }

    pub fn interrupt_running(&self) -> anyhow::Result<usize> {
        Ok(self.connection.execute("UPDATE operations SET state='interrupted', updated_at=CURRENT_TIMESTAMP WHERE state='running'", [])?)
    }

    pub fn begin_attempt(
        &mut self,
        identity: &AttemptIdentity,
        assignment: &serde_json::Value,
    ) -> anyhow::Result<BeginOutcome> {
        anyhow::ensure!(
            [
                &identity.job_id,
                &identity.attempt_id,
                &identity.lease_id,
                &identity.session_id
            ]
            .iter()
            .all(|value| !value.is_empty() && value.len() <= 128),
            "Invalid attempt identity"
        );
        let digest = crate::cluster::protocol::token_hash(&serde_json::to_string(assignment)?);
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing = transaction.query_row("SELECT job_id,lease_id,session_id,assignment_sha256,state FROM attempts WHERE attempt_id=?1", [&identity.attempt_id], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?, row.get::<_, String>(3)?, row.get::<_, String>(4)?))
        }).optional()?;
        let outcome = if let Some((job, lease, session, hash, state)) = existing {
            anyhow::ensure!(
                job == identity.job_id
                    && lease == identity.lease_id
                    && session == identity.session_id
                    && hash == digest,
                "Attempt identity reused with different assignment"
            );
            BeginOutcome::Existing(OperationState::parse(&state)?)
        } else {
            transaction.execute("INSERT INTO attempts(attempt_id,job_id,lease_id,session_id,assignment_sha256,state) VALUES(?1,?2,?3,?4,?5,'received')", params![identity.attempt_id, identity.job_id, identity.lease_id, identity.session_id, digest])?;
            BeginOutcome::New
        };
        transaction.commit()?;
        Ok(outcome)
    }

    pub fn next_attempt_sequence(&self, attempt: &str) -> anyhow::Result<i64> {
        Ok(self.connection.query_row("UPDATE attempts SET seq=seq+1,updated_at=CURRENT_TIMESTAMP WHERE attempt_id=?1 RETURNING seq", [attempt], |row| row.get(0))?)
    }

    /// Only the session's single socket writer allocates wire sequences. It
    /// may retract its last reservation if the frame never reached start_send.
    pub fn retract_unsent_attempt_sequence(
        &self,
        attempt: &str,
        sequence: i64,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(sequence > 0 && self.connection.execute("UPDATE attempts SET seq=seq-1,updated_at=CURRENT_TIMESTAMP WHERE attempt_id=?1 AND seq=?2", params![attempt, sequence])? == 1, "Unsent sequence is not the latest reservation");
        Ok(())
    }

    pub fn finish_attempt(
        &self,
        attempt: &str,
        state: OperationState,
        result: Option<&str>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(self.connection.execute("UPDATE attempts SET state=?2,result=?3,updated_at=CURRENT_TIMESTAMP WHERE attempt_id=?1", params![attempt, state.name(), result])? == 1, "Attempt not found");
        Ok(())
    }

    pub fn interrupt_attempts(&self) -> anyhow::Result<usize> {
        Ok(self.connection.execute("UPDATE attempts SET state='interrupted',updated_at=CURRENT_TIMESTAMP WHERE state IN ('received','running')", [])?)
    }

    pub fn active_attempts(&self) -> anyhow::Result<Vec<serde_json::Value>> {
        let mut query = self.connection.prepare("SELECT job_id,attempt_id,lease_id,session_id,state,seq FROM attempts WHERE state IN ('received','running','interrupted') ORDER BY updated_at DESC LIMIT 128")?;
        let rows = query.query_map([], |row| Ok(serde_json::json!({"job_id":row.get::<_,String>(0)?,"attempt_id":row.get::<_,String>(1)?,"lease_id":row.get::<_,String>(2)?,"session_id":row.get::<_,String>(3)?,"state":row.get::<_,String>(4)?,"seq":row.get::<_,i64>(5)?})))?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }
}
