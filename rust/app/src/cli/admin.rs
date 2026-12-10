use anyhow::{Context, Result, ensure};

pub async fn dispatch(args: &[String]) -> Result<()> {
    ensure!(
        args.len() == 5
            && args[0] == "recover-mfa"
            && args[1] == "--user-id"
            && args[3] == "--confirm",
        "Usage: 9r admin recover-mfa --user-id ACCOUNT_ID --confirm ACCOUNT_ID (local DATABASE_URL authority required)"
    );
    ensure!(
        args[2] == args[4] && !args[2].is_empty(),
        "Account confirmation must match exactly"
    );
    let user = &args[2];
    let config = crate::db_pg::PgConfig::from_env()
        .context("DATABASE_URL is required for local recovery")?;
    let backend =
        tokio::task::spawn_blocking(move || crate::db_pg::PgBackend::connect(config)).await??;
    let pool = backend.cluster_pool();
    let mut connection = pool.acquire().await?;
    let tx = connection.client_mut().transaction().await?;
    ensure!(tx.query_opt("SELECT u.id FROM users u JOIN user_roles r ON r.user_id=u.id WHERE u.id=$1 AND u.status='active' AND r.role_id='admin' FOR UPDATE OF u", &[user]).await?.is_some(), "Active administrator account not found");
    tx.execute("DELETE FROM user_authenticators WHERE user_id=$1", &[user])
        .await?;
    tx.execute("UPDATE users SET mfa_enabled=false,mfa_authenticators_migrated=true,mfa_secret_enc=NULL,mfa_pending_secret_enc=NULL,mfa_counter=-1,mfa_attempt_window=0,mfa_attempts=0 WHERE id=$1", &[user]).await?;
    tx.execute("UPDATE cluster_sessions SET revoked_at=now(),mfa_verified_at=NULL WHERE user_id=$1 AND revoked_at IS NULL", &[user]).await?;
    tx.execute("DELETE FROM telegram_nonces WHERE telegram_user_id IN (SELECT telegram_user_id FROM telegram_admins WHERE user_id=$1)", &[user]).await?;
    crate::cluster::store::audit(&tx, user, user, "mfa.local_recovery").await?;
    tx.commit().await?;
    println!(
        "Authenticator reset. All account sessions revoked. Sign in and enroll your own authenticator in Cluster → Security."
    );
    Ok(())
}
