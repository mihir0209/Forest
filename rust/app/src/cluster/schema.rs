pub const VERSION: u32 = 16;

pub const DDL: &str = r#"
CREATE TABLE IF NOT EXISTS users (
    id TEXT PRIMARY KEY, email TEXT UNIQUE, display_name TEXT, password_hash TEXT,
    oidc_sub TEXT UNIQUE, status TEXT NOT NULL DEFAULT 'active' CHECK(status IN ('active','disabled','pending')),
    mfa_enabled BOOLEAN NOT NULL DEFAULT FALSE, mfa_secret_enc TEXT,
    quota_policy_json JSONB NOT NULL DEFAULT '{}', created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS roles (
    id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE CHECK(name IN ('admin','operator','user')),
    permissions_json JSONB NOT NULL DEFAULT '[]'
);
CREATE TABLE IF NOT EXISTS user_roles (
    user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    role_id TEXT NOT NULL REFERENCES roles(id) ON DELETE CASCADE, PRIMARY KEY(user_id,role_id)
);
CREATE TABLE IF NOT EXISTS workers (
    id TEXT PRIMARY KEY CONSTRAINT workers_portable_id_check CHECK(id COLLATE "C" ~ '^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$'), hostname TEXT, os_info TEXT, gpu_model TEXT,
    vram_total_mb BIGINT NOT NULL DEFAULT 0 CHECK(vram_total_mb >= 0),
    vram_free_mb BIGINT NOT NULL DEFAULT 0 CHECK(vram_free_mb >= 0),
    disk_free_bytes BIGINT NOT NULL DEFAULT 0 CHECK(disk_free_bytes >= 0),
    status TEXT NOT NULL DEFAULT 'offline' CHECK(status IN ('online','stale','offline','disconnected','unhealthy')),
    drained BOOLEAN NOT NULL DEFAULT FALSE, lan_group_id TEXT, capabilities_json JSONB NOT NULL DEFAULT '{}',
    last_heartbeat_at TIMESTAMPTZ, active_session_id TEXT, updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS worker_credentials (
    id TEXT PRIMARY KEY, worker_id TEXT NOT NULL REFERENCES workers(id), token_hash TEXT NOT NULL,
    token_prefix TEXT NOT NULL, revoked_at TIMESTAMPTZ, created_at TIMESTAMPTZ NOT NULL DEFAULT now(), last_used_at TIMESTAMPTZ,
    credential_kind TEXT NOT NULL DEFAULT 'session' CHECK(credential_kind IN ('enrollment','session')),
    expires_at TIMESTAMPTZ, consumed_at TIMESTAMPTZ,
    CHECK(credential_kind <> 'enrollment' OR expires_at IS NOT NULL)
);
CREATE TABLE IF NOT EXISTS worker_sessions (
    session_id TEXT PRIMARY KEY, worker_id TEXT NOT NULL REFERENCES workers(id), connected_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    disconnected_at TIMESTAMPTZ, status TEXT NOT NULL CHECK(status IN ('active','fenced','disconnected')),
    remote_addr TEXT, agent_version TEXT, UNIQUE(worker_id,session_id)
);
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname='workers_active_session_fk' AND conrelid='workers'::regclass) THEN
        ALTER TABLE workers ADD CONSTRAINT workers_active_session_fk FOREIGN KEY(id,active_session_id)
            REFERENCES worker_sessions(worker_id,session_id) DEFERRABLE INITIALLY DEFERRED;
    END IF;
END $$;
CREATE TABLE IF NOT EXISTS model_versions (
    id TEXT PRIMARY KEY, model_id TEXT NOT NULL, version TEXT NOT NULL,
    workload TEXT NOT NULL CHECK(workload IN ('text','image','video','embedding','audio')),
    runtime TEXT NOT NULL CHECK(runtime IN ('llama.cpp','comfyui','openai-compatible')), manifest_json JSONB NOT NULL,
    manifest_sha256 TEXT NOT NULL, signature_b64 TEXT NOT NULL,
    min_vram_mb BIGINT NOT NULL CHECK(min_vram_mb >= 0), min_disk_bytes BIGINT NOT NULL CHECK(min_disk_bytes >= 0),
    runtime_version TEXT NOT NULL, deprecated BOOLEAN NOT NULL DEFAULT FALSE, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(model_id,version)
);
CREATE TABLE IF NOT EXISTS worker_models (
    worker_id TEXT NOT NULL REFERENCES workers(id), model_id TEXT NOT NULL, version TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('staged','installed','active','failed','deleting')),
    is_loaded BOOLEAN NOT NULL DEFAULT FALSE, disk_bytes BIGINT NOT NULL DEFAULT 0 CHECK(disk_bytes >= 0),
    verified_at TIMESTAMPTZ, last_error TEXT, PRIMARY KEY(worker_id,model_id,version),
    FOREIGN KEY(model_id,version) REFERENCES model_versions(model_id,version)
);
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY, user_id TEXT NOT NULL REFERENCES users(id), api_key_id TEXT REFERENCES "apiKeys"(id) ON DELETE SET NULL,
    idempotency_key TEXT, workload TEXT NOT NULL CHECK(workload IN ('text','image','video','embedding','audio')),
    model_id TEXT NOT NULL, model_version TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'QUEUED' CHECK(status IN ('QUEUED','RESERVED','RUNNING','SUCCEEDED','FAILED','CANCELLED','INTERRUPTED')),
    request_json JSONB NOT NULL, result_json JSONB, error_json JSONB, priority INTEGER NOT NULL DEFAULT 0,
    deadline_at TIMESTAMPTZ NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now(), started_at TIMESTAMPTZ, completed_at TIMESTAMPTZ,
    FOREIGN KEY(model_id,model_version) REFERENCES model_versions(model_id,version)
);
CREATE TABLE IF NOT EXISTS job_attempts (
    attempt_id TEXT PRIMARY KEY, job_id TEXT NOT NULL REFERENCES jobs(id), attempt_no INTEGER NOT NULL CHECK(attempt_no > 0),
    worker_id TEXT NOT NULL REFERENCES workers(id), session_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('RESERVED','RUNNING','SUCCEEDED','FAILED','CANCELLED','INTERRUPTED')),
    seq_high_water BIGINT NOT NULL DEFAULT 0 CHECK(seq_high_water >= 0), started_at TIMESTAMPTZ, ended_at TIMESTAMPTZ, error_reason TEXT,
    UNIQUE(job_id,attempt_no), UNIQUE(job_id,attempt_id), UNIQUE(worker_id,attempt_id),
    FOREIGN KEY(worker_id,session_id) REFERENCES worker_sessions(worker_id,session_id)
);
CREATE TABLE IF NOT EXISTS resource_leases (
    lease_id TEXT PRIMARY KEY, worker_id TEXT NOT NULL REFERENCES workers(id), attempt_id TEXT NOT NULL UNIQUE,
    slots_reserved INTEGER NOT NULL CHECK(slots_reserved > 0), vram_mb_reserved BIGINT NOT NULL CHECK(vram_mb_reserved >= 0),
    expires_at TIMESTAMPTZ NOT NULL, released_at TIMESTAMPTZ,
    FOREIGN KEY(worker_id,attempt_id) REFERENCES job_attempts(worker_id,attempt_id)
);
CREATE TABLE IF NOT EXISTS job_events (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, job_id TEXT NOT NULL REFERENCES jobs(id), attempt_id TEXT,
    seq BIGINT NOT NULL CHECK(seq >= 0), event_type TEXT NOT NULL CHECK(event_type IN ('status','token','progress','reset','complete','error')),
    payload_json JSONB NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    FOREIGN KEY(job_id,attempt_id) REFERENCES job_attempts(job_id,attempt_id)
);
CREATE TABLE IF NOT EXISTS model_packages (
    id TEXT PRIMARY KEY, name TEXT NOT NULL, revision TEXT NOT NULL, source TEXT NOT NULL,
    recipe_json JSONB NOT NULL, recipe_sha256 TEXT NOT NULL UNIQUE, created_by TEXT NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(), UNIQUE(name,revision)
);
CREATE TABLE IF NOT EXISTS model_locations (
    id TEXT PRIMARY KEY, package_sha256 TEXT NOT NULL, worker_id TEXT NOT NULL REFERENCES workers(id),
    storage_root TEXT NOT NULL, relative_path TEXT NOT NULL, resolved_path TEXT NOT NULL,
    source_worker_id TEXT, transferred_bytes BIGINT NOT NULL DEFAULT 0, receipt_json JSONB NOT NULL,
    verified_at TIMESTAMPTZ NOT NULL DEFAULT now(), UNIQUE(worker_id,package_sha256,storage_root,relative_path)
);
CREATE TABLE IF NOT EXISTS deployments (
    id TEXT PRIMARY KEY, parent_op_id TEXT, action TEXT NOT NULL CONSTRAINT deployments_action_v15 CHECK(action IN ('INSTALL_MODEL','SWITCH_MODEL','UNLOAD_MODEL','DELETE_MODEL','RESTART_MODEL','DRAIN','RESUME','RESTART_AGENT','UPDATE_AGENT','GET_STATUS','EXECUTE_COMMAND','FETCH_PACKAGE','SYNC_PACKAGE')),
    model_id TEXT, version TEXT, target_selector_json JSONB NOT NULL, canary_worker_id TEXT REFERENCES workers(id),
    batch_size INTEGER NOT NULL DEFAULT 2 CHECK(batch_size BETWEEN 1 AND 256),
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK(status IN ('PENDING','CANARY','RUNNING','PAUSED','SUCCEEDED','FAILED','CANCELLED','EXPIRED')),
    created_by TEXT NOT NULL REFERENCES users(id), created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    FOREIGN KEY(model_id,version) REFERENCES model_versions(model_id,version)
);
CREATE TABLE IF NOT EXISTS deployment_targets (
    id TEXT PRIMARY KEY, deployment_id TEXT NOT NULL REFERENCES deployments(id), worker_id TEXT NOT NULL REFERENCES workers(id),
    operation_id TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK(status IN ('PENDING','RUNNING','SUCCEEDED','FAILED','CANCELLED','EXPIRED')),
    bytes_downloaded BIGINT NOT NULL DEFAULT 0 CHECK(bytes_downloaded >= 0), total_bytes BIGINT CHECK(total_bytes >= 0),
    error_message TEXT, updated_at TIMESTAMPTZ NOT NULL DEFAULT now(), UNIQUE(deployment_id,worker_id), UNIQUE(worker_id,operation_id)
);
CREATE TABLE IF NOT EXISTS operation_events (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, operation_id TEXT NOT NULL, worker_id TEXT NOT NULL REFERENCES workers(id),
    seq BIGINT NOT NULL CHECK(seq >= 0), stage TEXT NOT NULL, payload_json JSONB NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(operation_id,seq), FOREIGN KEY(worker_id,operation_id) REFERENCES deployment_targets(worker_id,operation_id)
);
CREATE TABLE IF NOT EXISTS media_assets (
    id TEXT PRIMARY KEY, job_id TEXT NOT NULL REFERENCES jobs(id), worker_id TEXT NOT NULL REFERENCES workers(id),
    user_id TEXT NOT NULL REFERENCES users(id), workload TEXT NOT NULL CHECK(workload IN ('image','video','audio')),
    provider TEXT NOT NULL CHECK(provider IN ('cloudinary','s3')), public_id TEXT NOT NULL,
    resource_type TEXT NOT NULL CHECK(resource_type IN ('image','video','audio')), format TEXT NOT NULL,
    bytes BIGINT NOT NULL CHECK(bytes >= 0), width INTEGER CHECK(width > 0), height INTEGER CHECK(height > 0),
    duration_secs DOUBLE PRECISION CHECK(duration_secs >= 0), delivery_meta_json JSONB NOT NULL DEFAULT '{}',
    expires_at TIMESTAMPTZ, created_at TIMESTAMPTZ NOT NULL DEFAULT now(), UNIQUE(provider,public_id)
);
CREATE TABLE IF NOT EXISTS media_upload_grants (
    id TEXT PRIMARY KEY, asset_id TEXT NOT NULL UNIQUE,
    job_id TEXT NOT NULL REFERENCES jobs(id), attempt_id TEXT NOT NULL REFERENCES job_attempts(attempt_id),
    worker_id TEXT NOT NULL REFERENCES workers(id), session_id TEXT NOT NULL REFERENCES worker_sessions(session_id),
    user_id TEXT NOT NULL REFERENCES users(id), workload TEXT NOT NULL CHECK(workload IN ('image','video','audio')),
    resource_type TEXT NOT NULL CHECK(resource_type IN ('image','video','audio')), format TEXT NOT NULL,
    object_key TEXT NOT NULL UNIQUE, sha256 TEXT NOT NULL CHECK(sha256 ~ '^[0-9a-f]{64}$'),
    bytes BIGINT NOT NULL CHECK(bytes > 0), artifact_index INTEGER NOT NULL CHECK(artifact_index BETWEEN 0 AND 31),
    state TEXT NOT NULL CHECK(state IN ('authorized','verified','settled','expired')),
    expires_at TIMESTAMPTZ NOT NULL, verified_at TIMESTAMPTZ, settled_at TIMESTAMPTZ,
    remote_etag TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(attempt_id,artifact_index),
    FOREIGN KEY(job_id,attempt_id) REFERENCES job_attempts(job_id,attempt_id)
);
CREATE TABLE IF NOT EXISTS telegram_admins (
    telegram_user_id BIGINT PRIMARY KEY, user_id TEXT NOT NULL REFERENCES users(id), username TEXT,
    active BOOLEAN NOT NULL DEFAULT TRUE, last_update_id BIGINT, created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS telegram_nonces (
    nonce_hash TEXT PRIMARY KEY, telegram_user_id BIGINT NOT NULL REFERENCES telegram_admins(telegram_user_id),
    action TEXT NOT NULL, payload_json JSONB NOT NULL, expires_at TIMESTAMPTZ NOT NULL, consumed_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS outbox (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, topic TEXT NOT NULL, payload_json JSONB NOT NULL,
    dispatched_at TIMESTAMPTZ, attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0), created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS audit_log (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, actor_user_id TEXT REFERENCES users(id),
    actor_json JSONB NOT NULL DEFAULT '{}', target TEXT NOT NULL, action TEXT NOT NULL,
    outcome TEXT NOT NULL CHECK(outcome IN ('success','failure','denied')), correlation_id TEXT,
    details_json JSONB NOT NULL DEFAULT '{}', created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_user_roles_role ON user_roles(role_id);
CREATE INDEX IF NOT EXISTS idx_workers_heartbeat ON workers(status,last_heartbeat_at) WHERE NOT drained;
CREATE INDEX IF NOT EXISTS idx_worker_credentials_worker ON worker_credentials(worker_id) WHERE revoked_at IS NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_worker_sessions_active ON worker_sessions(worker_id) WHERE status='active';
CREATE INDEX IF NOT EXISTS idx_worker_sessions_connected ON worker_sessions(status,connected_at);
CREATE INDEX IF NOT EXISTS idx_model_versions_workload ON model_versions(workload,model_id,version) WHERE NOT deprecated;
CREATE INDEX IF NOT EXISTS idx_worker_models_available ON worker_models(model_id,version,state,is_loaded);
CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_idempotency ON jobs(user_id,idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_jobs_queue ON jobs(status,priority DESC,created_at) WHERE status='QUEUED';
CREATE INDEX IF NOT EXISTS idx_jobs_deadline ON jobs(deadline_at) WHERE status IN ('QUEUED','RESERVED','RUNNING');
CREATE INDEX IF NOT EXISTS idx_jobs_owner_created ON jobs(user_id,created_at DESC);
CREATE INDEX IF NOT EXISTS idx_job_attempts_session_status ON job_attempts(session_id,status);
CREATE INDEX IF NOT EXISTS idx_job_attempts_worker_status ON job_attempts(worker_id,status);
CREATE INDEX IF NOT EXISTS idx_leases_worker_expiry ON resource_leases(worker_id,expires_at) WHERE released_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_leases_expiry ON resource_leases(expires_at) WHERE released_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_job_events_resume ON job_events(job_id,id);
CREATE UNIQUE INDEX IF NOT EXISTS idx_job_events_attempt_seq ON job_events(attempt_id,seq) WHERE attempt_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_job_events_seq ON job_events(job_id,seq);
CREATE INDEX IF NOT EXISTS idx_deployments_status ON deployments(status,created_at);
CREATE INDEX IF NOT EXISTS idx_deployment_targets_worker ON deployment_targets(worker_id,status);
CREATE INDEX IF NOT EXISTS idx_operation_events_resume ON operation_events(operation_id,id);
CREATE INDEX IF NOT EXISTS idx_media_assets_owner ON media_assets(user_id,job_id);
CREATE INDEX IF NOT EXISTS idx_media_assets_expiry ON media_assets(expires_at);
CREATE INDEX IF NOT EXISTS idx_media_grants_owner_expiry ON media_upload_grants(user_id,expires_at) WHERE state IN ('authorized','verified');
CREATE INDEX IF NOT EXISTS idx_media_grants_attempt ON media_upload_grants(attempt_id,state);
CREATE INDEX IF NOT EXISTS idx_telegram_nonces_expiry ON telegram_nonces(expires_at) WHERE consumed_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_outbox_pending ON outbox(created_at,id) WHERE dispatched_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_audit_log_actor_time ON audit_log(actor_user_id,created_at DESC);
CREATE INDEX IF NOT EXISTS idx_audit_log_correlation ON audit_log(correlation_id);
INSERT INTO roles(id,name,permissions_json) VALUES
    ('admin','admin','["*"]'),
    ('operator','operator','["workers:read","workers:operate","models:read","deployments:write","jobs:read"]'),
    ('user','user','["models:read","jobs:own","media:own"]')
    ON CONFLICT(name) DO NOTHING;
CREATE TABLE IF NOT EXISTS cluster_master (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK(singleton), owner_id TEXT NOT NULL,
    renewed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
ALTER TABLE worker_sessions ADD COLUMN IF NOT EXISTS master_id TEXT;
ALTER TABLE worker_sessions ADD COLUMN IF NOT EXISTS credential_id TEXT REFERENCES worker_credentials(id);
ALTER TABLE worker_sessions ADD COLUMN IF NOT EXISTS registered BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE workers ADD COLUMN IF NOT EXISTS capacity INTEGER NOT NULL DEFAULT 1 CHECK(capacity BETWEEN 1 AND 64);
ALTER TABLE workers ADD COLUMN IF NOT EXISTS runtime_healthy BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS cancel_requested BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS max_attempts INTEGER NOT NULL DEFAULT 3 CHECK(max_attempts BETWEEN 1 AND 5);
ALTER TABLE deployments ADD COLUMN IF NOT EXISTS expires_at TIMESTAMPTZ NOT NULL DEFAULT now()+interval '1 day';
ALTER TABLE deployments ADD COLUMN IF NOT EXISTS failure_threshold INTEGER NOT NULL DEFAULT 1 CHECK(failure_threshold BETWEEN 1 AND 10000);
ALTER TABLE deployment_targets ADD COLUMN IF NOT EXISTS envelope_json JSONB;
ALTER TABLE deployment_targets ADD COLUMN IF NOT EXISTS seq_high_water BIGINT NOT NULL DEFAULT 0 CHECK(seq_high_water>=0);
ALTER TABLE deployment_targets ADD COLUMN IF NOT EXISTS session_id TEXT REFERENCES worker_sessions(session_id);
ALTER TABLE deployment_targets ADD COLUMN IF NOT EXISTS sent_at TIMESTAMPTZ;
CREATE TABLE IF NOT EXISTS operation_confirmations (
    nonce_hash TEXT PRIMARY KEY, actor TEXT NOT NULL, request_sha256 TEXT NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL, consumed_at TIMESTAMPTZ
);
ALTER TABLE users ADD COLUMN IF NOT EXISTS mfa_pending_secret_enc TEXT;
ALTER TABLE users ADD COLUMN IF NOT EXISTS mfa_counter BIGINT NOT NULL DEFAULT -1;
ALTER TABLE users ADD COLUMN IF NOT EXISTS mfa_attempt_window BIGINT NOT NULL DEFAULT 0;
ALTER TABLE users ADD COLUMN IF NOT EXISTS mfa_attempts INTEGER NOT NULL DEFAULT 0;
ALTER TABLE users ADD COLUMN IF NOT EXISTS mfa_authenticators_migrated BOOLEAN NOT NULL DEFAULT FALSE;
CREATE TABLE IF NOT EXISTS user_authenticators (
    id TEXT PRIMARY KEY, user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    name TEXT NOT NULL CHECK(char_length(name) BETWEEN 1 AND 64), secret_enc TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('pending','active')),
    counter BIGINT NOT NULL DEFAULT -1 CHECK(counter>=-1),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(), confirmed_at TIMESTAMPTZ, last_used_at TIMESTAMPTZ,
    CHECK((state='pending' AND confirmed_at IS NULL) OR (state='active' AND confirmed_at IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS idx_user_authenticators_owner ON user_authenticators(user_id,state);
-- Import once, atomically with the migration marker. Deleting an imported entry
-- must never cause an old users-column secret to reappear on the next boot.
LOCK TABLE users IN SHARE ROW EXCLUSIVE MODE;
INSERT INTO user_authenticators(id,user_id,name,secret_enc,state,counter,created_at,confirmed_at)
    SELECT md5(random()::text||clock_timestamp()::text||id),id,'Original authenticator',mfa_secret_enc,'active',mfa_counter,created_at,now()
    FROM users WHERE NOT mfa_authenticators_migrated AND mfa_enabled AND mfa_secret_enc IS NOT NULL;
INSERT INTO user_authenticators(id,user_id,name,secret_enc,state,created_at)
    SELECT md5(random()::text||clock_timestamp()::text||id),id,'Pending authenticator',mfa_pending_secret_enc,'pending',created_at
    FROM users WHERE NOT mfa_authenticators_migrated AND mfa_pending_secret_enc IS NOT NULL;
UPDATE users u SET mfa_authenticators_migrated=TRUE,mfa_secret_enc=NULL,mfa_pending_secret_enc=NULL,mfa_counter=-1,
    mfa_enabled=EXISTS(SELECT 1 FROM user_authenticators a WHERE a.user_id=u.id AND a.state='active')
    WHERE NOT mfa_authenticators_migrated;
CREATE TABLE IF NOT EXISTS cluster_sessions (
    id_hash TEXT PRIMARY KEY, user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    csrf_hash TEXT NOT NULL, expires_at TIMESTAMPTZ NOT NULL, revoked_at TIMESTAMPTZ,
    mfa_verified_at TIMESTAMPTZ, created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_cluster_sessions_user ON cluster_sessions(user_id);
CREATE TABLE IF NOT EXISTS cluster_identities (
    issuer TEXT NOT NULL, subject TEXT NOT NULL, user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    PRIMARY KEY(issuer,subject), CHECK(length(issuer) BETWEEN 1 AND 2048), CHECK(length(subject) BETWEEN 1 AND 256)
);
CREATE TABLE IF NOT EXISTS cluster_quota_usage (
    user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE, minute BIGINT NOT NULL,
    requests BIGINT NOT NULL CHECK(requests>=0), tokens BIGINT NOT NULL CHECK(tokens>=0),
    PRIMARY KEY(user_id,minute)
);
CREATE TABLE IF NOT EXISTS telegram_updates (
    update_id BIGINT PRIMARY KEY, actor_id BIGINT NOT NULL, chat_id BIGINT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('pending','completed')), payload_json JSONB NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now(), completed_at TIMESTAMPTZ
);
ALTER TABLE telegram_nonces ADD COLUMN IF NOT EXISTS chat_id BIGINT;
ALTER TABLE telegram_nonces ADD COLUMN IF NOT EXISTS session_hash TEXT REFERENCES cluster_sessions(id_hash);
ALTER TABLE telegram_admins ADD COLUMN IF NOT EXISTS session_hash TEXT REFERENCES cluster_sessions(id_hash);
ALTER TABLE deployments ADD COLUMN IF NOT EXISTS source_key TEXT;
CREATE UNIQUE INDEX IF NOT EXISTS idx_deployment_source ON deployments(source_key) WHERE source_key IS NOT NULL;
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS dedup_key TEXT;
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS available_at TIMESTAMPTZ NOT NULL DEFAULT now();
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS locked_until TIMESTAMPTZ;
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS last_error TEXT;
CREATE UNIQUE INDEX IF NOT EXISTS idx_outbox_dedup ON outbox(dedup_key) WHERE dedup_key IS NOT NULL;
-- Replace only the original fleet CHECK, irrespective of its generated/custom name.
DO $$ DECLARE legacy RECORD; BEGIN
    FOR legacy IN SELECT conname FROM pg_constraint
        WHERE conrelid='workers'::regclass AND contype='c'
          AND position('^PC(0[1-9]|1[0-4])$' in pg_get_constraintdef(oid)) > 0
    LOOP EXECUTE format('ALTER TABLE workers DROP CONSTRAINT %I', legacy.conname); END LOOP;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='workers'::regclass AND conname='workers_portable_id_check') THEN
        ALTER TABLE workers ADD CONSTRAINT workers_portable_id_check CHECK(id COLLATE "C" ~ '^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$');
    END IF;
    FOR legacy IN SELECT conname FROM pg_constraint
        WHERE conrelid='deployments'::regclass AND contype='c'
          AND conkey=ARRAY[(SELECT attnum FROM pg_attribute WHERE attrelid='deployments'::regclass AND attname='failure_threshold')]
          AND position('14' in pg_get_constraintdef(oid)) > 0
    LOOP EXECUTE format('ALTER TABLE deployments DROP CONSTRAINT %I', legacy.conname); END LOOP;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='deployments'::regclass AND conname='deployments_failure_limit') THEN
        ALTER TABLE deployments ADD CONSTRAINT deployments_failure_limit CHECK(failure_threshold BETWEEN 1 AND 10000);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='deployments'::regclass AND conname='deployments_batch_limit') THEN
        ALTER TABLE deployments ADD CONSTRAINT deployments_batch_limit CHECK(batch_size BETWEEN 1 AND 256);
    END IF;
END $$;
DO $$ DECLARE legacy RECORD; BEGIN
    FOR legacy IN SELECT conname FROM pg_constraint
        WHERE conrelid='model_versions'::regclass AND contype='c'
          AND conkey=ARRAY[(SELECT attnum FROM pg_attribute WHERE attrelid='model_versions'::regclass AND attname='runtime')]
          AND position('openai-compatible' in pg_get_constraintdef(oid)) = 0
    LOOP EXECUTE format('ALTER TABLE model_versions DROP CONSTRAINT %I', legacy.conname); END LOOP;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='model_versions'::regclass AND conname='model_versions_runtime_check') THEN
        ALTER TABLE model_versions ADD CONSTRAINT model_versions_runtime_check CHECK(runtime IN ('llama.cpp','comfyui','openai-compatible'));
    END IF;
END $$;
ALTER TABLE worker_models ADD COLUMN IF NOT EXISTS resource_class TEXT NOT NULL DEFAULT 'gpu' CHECK(resource_class IN ('gpu','endpoint'));
ALTER TABLE worker_models ADD COLUMN IF NOT EXISTS endpoint_profile JSONB;
ALTER TABLE resource_leases ADD COLUMN IF NOT EXISTS resource_class TEXT NOT NULL DEFAULT 'gpu' CHECK(resource_class IN ('gpu','endpoint'));
DO $$ DECLARE legacy RECORD; BEGIN
    FOR legacy IN SELECT conname FROM pg_constraint
        WHERE conrelid='deployments'::regclass AND contype='c'
          AND conkey=ARRAY[(SELECT attnum FROM pg_attribute WHERE attrelid='deployments'::regclass AND attname='action')]
          AND conname<>'deployments_action_v15'
    LOOP EXECUTE format('ALTER TABLE deployments DROP CONSTRAINT %I',legacy.conname); END LOOP;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='deployments'::regclass AND conname='deployments_action_v15') THEN
        ALTER TABLE deployments ADD CONSTRAINT deployments_action_v15 CHECK(action IN ('INSTALL_MODEL','SWITCH_MODEL','UNLOAD_MODEL','DELETE_MODEL','RESTART_MODEL','DRAIN','RESUME','RESTART_AGENT','UPDATE_AGENT','GET_STATUS','EXECUTE_COMMAND','FETCH_PACKAGE','SYNC_PACKAGE'));
    END IF;
END $$;
DO $$ DECLARE target TEXT; column_name TEXT; old RECORD; BEGIN
    FOREACH target IN ARRAY ARRAY['model_versions','jobs','media_assets','media_upload_grants'] LOOP
        FOREACH column_name IN ARRAY ARRAY['workload','resource_type'] LOOP
            IF EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid=target::regclass AND attname=column_name) THEN
                FOR old IN SELECT conname FROM pg_constraint WHERE conrelid=target::regclass AND contype='c'
                    AND conkey=ARRAY[(SELECT attnum FROM pg_attribute WHERE attrelid=target::regclass AND attname=column_name)]
                    AND position('audio' IN pg_get_constraintdef(oid))=0
                LOOP EXECUTE format('ALTER TABLE %I DROP CONSTRAINT %I',target,old.conname); END LOOP;
                IF NOT EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid=target::regclass AND conname=target||'_'||column_name||'_v13') THEN
                    IF target IN ('model_versions','jobs') THEN
                        EXECUTE format('ALTER TABLE %I ADD CONSTRAINT %I CHECK(%I IN (''text'',''embedding'',''image'',''video'',''audio''))',target,target||'_'||column_name||'_v13',column_name);
                    ELSE
                        EXECUTE format('ALTER TABLE %I ADD CONSTRAINT %I CHECK(%I IN (''image'',''video'',''audio''))',target,target||'_'||column_name||'_v13',column_name);
                    END IF;
                END IF;
            END IF;
        END LOOP;
    END LOOP;
END $$;
DO $$ DECLARE legacy RECORD; BEGIN
    FOR legacy IN SELECT conname FROM pg_constraint WHERE conrelid='deployments'::regclass AND contype='c' AND conname <> 'deployments_action_v15' LOOP EXECUTE format('ALTER TABLE deployments DROP CONSTRAINT %I', legacy.conname); END LOOP;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='deployments'::regclass AND conname='deployments_action_v15') THEN
        ALTER TABLE deployments ADD CONSTRAINT deployments_action_v15 CHECK(action IN ('INSTALL_MODEL','SWITCH_MODEL','UNLOAD_MODEL','DELETE_MODEL','RESTART_MODEL','DRAIN','RESUME','RESTART_AGENT','UPDATE_AGENT','GET_STATUS','EXECUTE_COMMAND','FETCH_PACKAGE','SYNC_PACKAGE'));
    END IF;
END $$;
INSERT INTO "_meta"(key,value) VALUES('cluster_schema_version','16') ON CONFLICT(key) DO UPDATE SET value=excluded.value;
"#;

pub async fn migrate(client: &mut tokio_postgres::Client) -> anyhow::Result<()> {
    let transaction = client.transaction().await?;
    transaction.batch_execute(DDL).await?;
    transaction.commit().await?;
    Ok(())
}

#[cfg(test)]
mod migration_tests {
    use super::migrate;
    use crate::db_pg::{PgBackend, PgConfig};

    #[tokio::test]
    async fn migrates_unnamed_legacy_worker_check_without_resetting_rows() {
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            eprintln!("TEST_DATABASE_URL absent; schema migration integration skipped");
            return;
        };
        let root = std::env::temp_dir().join(format!(
            "forest-schema-{}",
            crate::cluster::protocol::identifier()
        ));
        let root_text = root.to_string_lossy().to_string();
        let config = PgConfig::new(&url, Some(&root_text), false, Some(4)).unwrap();
        let schema_name = config.schema.clone().unwrap();
        let backend = PgBackend::connect(config).unwrap();
        let pool = backend.cluster_pool();
        {
            let mut connection = pool.acquire().await.unwrap();
            connection
                .client()
                .execute(
                    "INSERT INTO workers(id,hostname) VALUES('PC01','preserve-me')",
                    &[],
                )
                .await
                .unwrap();
            connection.client().batch_execute("ALTER TABLE workers DROP CONSTRAINT workers_portable_id_check; ALTER TABLE workers ADD CHECK(id ~ '^PC(0[1-9]|1[0-4])$')").await.unwrap();
            connection.client().batch_execute("ALTER TABLE deployments DROP CONSTRAINT deployments_action_v15; ALTER TABLE deployments ADD CONSTRAINT deployments_action_v13 CHECK(action IN ('INSTALL_MODEL','SWITCH_MODEL','UNLOAD_MODEL','DELETE_MODEL','RESTART_MODEL','DRAIN','RESUME','RESTART_AGENT','GET_STATUS','EXECUTE_COMMAND'))").await.unwrap();
            migrate(connection.client_mut()).await.unwrap();
            connection
                .client()
                .execute(
                    "INSERT INTO workers(id,hostname) VALUES('worker_15','new-fleet')",
                    &[],
                )
                .await
                .unwrap();
            let hostname: String = connection
                .client()
                .query_one("SELECT hostname FROM workers WHERE id='PC01'", &[])
                .await
                .unwrap()
                .get(0);
            assert_eq!(hostname, "preserve-me");
            let action_check: String = connection.client().query_one("SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid='deployments'::regclass AND conname='deployments_action_v15'", &[]).await.unwrap().get(0);
            assert!(action_check.contains("UPDATE_AGENT"));
        }
        drop(backend);
        let cleanup = pool.acquire().await.unwrap();
        cleanup
            .client()
            .batch_execute(&format!("DROP SCHEMA \"{schema_name}\" CASCADE"))
            .await
            .unwrap();
        drop(cleanup);
        drop(pool);
        let _ = std::fs::remove_dir_all(root);
    }
}
