use anyhow::{Result, ensure};
use serde_json::Value;
use tokio_postgres::Transaction;

pub(crate) fn validate(policy: &Value) -> Result<()> {
    let object = policy
        .as_object()
        .ok_or_else(|| anyhow::anyhow!("invalid quota policy"))?;
    for (key, value) in object {
        let maximum = match key.as_str() {
            "rpm" => 100_000,
            "tpm" => 1_000_000_000,
            "daily_jobs" => 100_000,
            "max_concurrent" => 100,
            "daily_media_bytes" => 1_099_511_627_776,
            "max_context_tokens" | "max_output_tokens" => 1_048_576,
            _ => anyhow::bail!("unknown quota policy"),
        };
        ensure!(
            value
                .as_i64()
                .is_some_and(|number| (0..=maximum).contains(&number)),
            "invalid quota policy"
        );
    }
    Ok(())
}

pub(crate) async fn admit(
    tx: &Transaction<'_>,
    user: &str,
    policy: &Value,
    request: &Value,
) -> Result<()> {
    validate(policy)?;
    let limit = |name: &str, default: i64| policy[name].as_i64().unwrap_or(default);
    let input = &request["input"];
    let context = input.to_string().len() as i64;
    let output = if request["workload"] == "text" {
        input
            .get("max_tokens")
            .or_else(|| input.get("max_completion_tokens"))
            .filter(|value| !value.is_null())
            .map(|value| {
                value
                    .as_i64()
                    .filter(|value| *value > 0)
                    .ok_or_else(|| anyhow::anyhow!("invalid output quota request"))
            })
            .transpose()?
            .unwrap_or(2048)
    } else {
        0
    };
    ensure!(
        context <= limit("max_context_tokens", 131_072),
        "context quota exceeded"
    );
    ensure!(
        output <= limit("max_output_tokens", 32768),
        "output quota exceeded"
    );
    let counts=tx.query_one("SELECT count(*) FILTER(WHERE status IN ('QUEUED','RESERVED','RUNNING','INTERRUPTED') OR EXISTS(SELECT 1 FROM job_attempts a JOIN resource_leases l USING(attempt_id) WHERE a.job_id=jobs.id AND l.released_at IS NULL AND l.expires_at>now())),count(*) FILTER(WHERE created_at>=(date_trunc('day',now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC')) FROM jobs WHERE user_id=$1", &[&user]).await?;
    ensure!(
        counts.get::<_, i64>(0) < limit("max_concurrent", 4),
        "concurrency quota exceeded"
    );
    ensure!(
        counts.get::<_, i64>(1) < limit("daily_jobs", 1000),
        "daily quota exceeded"
    );
    let minute: i64 = tx
        .query_one("SELECT floor(extract(epoch FROM now())/60)::bigint", &[])
        .await?
        .get(0);
    let previous = tx
        .query_opt(
            "SELECT requests,tokens FROM cluster_quota_usage WHERE user_id=$1 AND minute=$2",
            &[&user, &minute],
        )
        .await?;
    let requests = previous
        .as_ref()
        .map(|row| row.get::<_, i64>(0))
        .unwrap_or(0);
    let tokens = previous
        .as_ref()
        .map(|row| row.get::<_, i64>(1))
        .unwrap_or(0);
    let reserved = context
        .checked_add(output)
        .ok_or_else(|| anyhow::anyhow!("token quota exceeded"))?;
    ensure!(requests < limit("rpm", 600), "RPM quota exceeded");
    ensure!(
        tokens.saturating_add(reserved) <= limit("tpm", 1_000_000),
        "TPM quota exceeded"
    );
    tx.execute("INSERT INTO cluster_quota_usage(user_id,minute,requests,tokens) VALUES($1,$2,1,$3) ON CONFLICT(user_id,minute) DO UPDATE SET requests=cluster_quota_usage.requests+1,tokens=cluster_quota_usage.tokens+excluded.tokens", &[&user,&minute,&reserved]).await?;
    tx.execute(
        "DELETE FROM cluster_quota_usage WHERE user_id=$1 AND minute<$2::bigint-2",
        &[&user, &minute],
    )
    .await?;
    Ok(())
}
