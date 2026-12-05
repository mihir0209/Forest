WITH available AS MATERIALIZED (
    SELECT w.id, w.capacity,
           w.vram_free_mb - leases.vram AS free_vram,
           w.disk_free_bytes, leases.slots
    FROM workers w
    JOIN worker_sessions s ON s.session_id = w.active_session_id
    JOIN worker_credentials c ON c.id = s.credential_id
    CROSS JOIN LATERAL (
        SELECT COALESCE(sum(l.slots_reserved), 0) AS slots,
               COALESCE(sum(l.vram_mb_reserved), 0) AS vram
        FROM resource_leases l
        WHERE l.worker_id = w.id AND l.released_at IS NULL AND l.expires_at > now()
    ) leases
    WHERE w.status = 'online' AND NOT w.drained AND w.runtime_healthy
      AND w.last_heartbeat_at > now() - interval '20 seconds'
      AND s.status = 'active' AND s.registered AND s.master_id = $5
      AND c.revoked_at IS NULL
      AND NOT EXISTS (
          SELECT 1 FROM deployment_targets t WHERE t.worker_id = w.id AND t.status = 'RUNNING'
      )
      AND w.capacity > leases.slots
), ready_text AS MATERIALIZED (
    SELECT DISTINCT available.id
    FROM available
    JOIN worker_models inventory ON inventory.worker_id = available.id
    JOIN model_versions profile ON profile.model_id = inventory.model_id AND profile.version = inventory.version
    WHERE inventory.state = 'active' AND inventory.verified_at IS NOT NULL
      AND (profile.workload = 'text' OR profile.runtime = 'openai-compatible' AND profile.manifest_json->'endpoint_profile'->'capabilities' ? 'chat') AND NOT profile.deprecated
      AND available.disk_free_bytes >= profile.min_disk_bytes
      AND available.free_vram >= CASE
          WHEN profile.runtime = 'openai-compatible' AND inventory.resource_class = 'endpoint' THEN 0
          WHEN NOT profile.manifest_json ? 'execution_vram_mb' THEN GREATEST(profile.min_vram_mb, 1)
          WHEN jsonb_typeof(profile.manifest_json->'execution_vram_mb') = 'number'
               AND profile.manifest_json->>'execution_vram_mb' ~ '^[0-9]{1,7}$' THEN
              CASE WHEN (profile.manifest_json->>'execution_vram_mb')::bigint <= 1048576
                   THEN CASE WHEN inventory.is_loaded
                             THEN GREATEST((profile.manifest_json->>'execution_vram_mb')::bigint, 1)
                             ELSE GREATEST(profile.min_vram_mb, 1) END END
      END
)
SELECT w.id, w.active_session_id, reservation.vram, m.is_loaded
FROM workers w
JOIN available ON available.id = w.id
JOIN worker_models m ON m.worker_id = w.id AND m.model_id = $1 AND m.version = $2
CROSS JOIN LATERAL (
    SELECT CASE WHEN m.is_loaded THEN $6::bigint ELSE $3::bigint END AS vram
) reservation
LEFT JOIN LATERAL (
    SELECT max((timing->>'load_ms')::bigint) FILTER (
               WHERE (timing->>'load_ms')::bigint > 0 AND recent.cold
           ) AS load_ms,
           avg((timing->>'inference_ms')::bigint) FILTER (WHERE (timing->>'inference_ms')::bigint > 0) AS inference_ms,
           sum((timing->>'inference_ms')::bigint) FILTER (
               WHERE (timing->>'inference_ms')::bigint > 0 AND (timing->>'completion_tokens')::bigint > 0
           ) / NULLIF(sum((timing->>'completion_tokens')::bigint) FILTER (
               WHERE (timing->>'inference_ms')::bigint > 0 AND (timing->>'completion_tokens')::bigint > 0
           ), 0)::numeric AS ms_per_token
    FROM (
        SELECT e.payload_json->'timing' AS timing,
               EXISTS (
                   SELECT 1 FROM job_events reserved
                   WHERE reserved.job_id = history.id AND reserved.event_type = 'status'
                     AND reserved.payload_json->>'attempt_id' = attempt.attempt_id
                     AND reserved.payload_json->>'status' = 'RESERVED'
                     AND reserved.payload_json->'loaded_at_reservation' = 'false'::jsonb
               ) AS cold
        FROM job_attempts attempt
        JOIN jobs history ON history.id = attempt.job_id
        JOIN job_events e ON e.attempt_id = attempt.attempt_id AND e.event_type = 'complete'
        WHERE attempt.worker_id = w.id AND attempt.status = 'SUCCEEDED'
          AND history.model_id = $1 AND history.model_version = $2 AND history.workload = $7
          AND e.created_at > now() - interval '7 days'
        ORDER BY e.id DESC LIMIT 32
    ) recent
) measured ON true
CROSS JOIN LATERAL (
    SELECT GREATEST(1, LEAST(3600000, CASE WHEN $7 = 'text'
               THEN $8::bigint * GREATEST(1, LEAST(10000, COALESCE(measured.ms_per_token, 100)))
               ELSE COALESCE(measured.inference_ms, 60000) END)) AS inference_ms,
           CASE WHEN m.is_loaded THEN 0
                ELSE GREATEST(1000, LEAST(3600000, COALESCE(measured.load_ms, 60000))) END AS load_ms
) predicted
WHERE m.state = 'active' AND m.verified_at IS NOT NULL
  AND m.resource_class = $9::text AND ($9::text <> 'endpoint' OR (available.capacity = 1
      AND m.endpoint_profile->'capabilities' ? CASE $7::text
          WHEN 'text' THEN 'chat' WHEN 'embedding' THEN 'embedding' WHEN 'image' THEN 'image-generation'
          WHEN 'video' THEN 'video-generation' WHEN 'audio' THEN 'audio-speech' ELSE 'unsupported' END))
  AND available.disk_free_bytes >= $4::bigint AND available.free_vram >= reservation.vram
ORDER BY
    CASE WHEN $7 IN ('image', 'video') AND (SELECT count(*) FROM ready_text) = 1
              AND EXISTS (SELECT 1 FROM ready_text WHERE ready_text.id = w.id) THEN 1 ELSE 0 END,
    m.is_loaded DESC,
    predicted.load_ms + predicted.inference_ms
        + LEAST(3600000, predicted.inference_ms * available.slots / (available.capacity - available.slots)),
    w.id
LIMIT 1 FOR UPDATE OF w SKIP LOCKED
