-- 用 psql 显式指定时间范围和请求模型，输出仅包含汇总，参数见同目录 README
\set ON_ERROR_STOP on
BEGIN READ ONLY;
SET LOCAL statement_timeout = '30s';
SET LOCAL lock_timeout = '1s';

-- 同一请求的早期尝试和回退可能也有出站事件，按 ReplayAttempt::unique_event 取证
WITH sample AS (
    SELECT r.continuation_requested, r.upstream_transport,
           r.input_tokens, r.cached_input_tokens,
           r.cached_input_tokens BETWEEN 0 AND r.input_tokens AND r.input_tokens > 0 AS valid_usage,
           r.diagnostic_trace_json ->> 'droppedEvidenceEvents' AS dropped,
           r.diagnostic_trace_json -> 'cacheResearchV1' AS extra, r.attempt_count,
           e.n, e.body
    FROM model_requests r
    CROSS JOIN LATERAL (
        SELECT count(*) AS n, (jsonb_agg(event -> 'data') -> 0) AS body
        FROM jsonb_array_elements(
            CASE WHEN jsonb_typeof(r.diagnostic_trace_json -> 'events') = 'array'
                 THEN r.diagnostic_trace_json -> 'events' ELSE '[]'::jsonb END
        ) AS event
        WHERE event -> 'attemptIndex' = to_jsonb(r.attempt_count)
          AND event ->> 'stage' = 'provider.request.outbound'
    ) e
    WHERE r.started_at >= :'sample_from'::timestamptz
      AND r.started_at < :'sample_until'::timestamptz
      AND r.requested_model_id = :'model'
      AND (r.request_observation_json #>> '{request,userAgent}') IS DISTINCT FROM 'cpr-cache-study/1.0'
      AND NOT starts_with(coalesce(r.request_observation_json #>> '{request,userAgent}', ''), 'cpr-cache-study/2.0')
      AND r.provider_kind = 'openai' AND r.client_transport = 'websocket'
      AND r.request_kind IS DISTINCT FROM 'prewarm'
      AND r.outcome = 'succeeded' AND r.upstream_send_state = 'sent'
), classified AS (
    SELECT *,
        CASE
            WHEN n = 0 THEN 'missing'
            WHEN n > 1 THEN 'ambiguous'
            WHEN body -> 'truncated' = 'true'::jsonb THEN 'truncated'
            WHEN body #> '{fields,previous_response_id}' = 'null'::jsonb THEN 'no_previous_id'
            WHEN body #>> '{fields,previous_response_id,sha256}' ~ '^[0-9a-f]{64}$' THEN 'previous_id'
            ELSE 'unknown'
        END AS outbound
    FROM sample
)
SELECT upstream_transport, continuation_requested, outbound,
       count(*) AS requests,
       count(*) FILTER (WHERE extra -> 'attemptIndex' = to_jsonb(attempt_count)
                         AND extra -> 'outboundCount' = '1'::jsonb
                         AND outbound = 'no_previous_id'
                         AND jsonb_typeof(extra -> 'outbound') = 'object') AS research_outbound,
       count(*) FILTER (WHERE extra = 'null'::jsonb) AS research_overflow,
       max(octet_length(extra::text)) AS max_research_json_bytes,
       count(*) FILTER (WHERE dropped ~ '^[1-9][0-9]*$') AS with_evidence_loss,
       count(*) FILTER (WHERE outbound = 'no_previous_id'
                         AND body #>> '{input,omittedItems}' ~ '^[1-9][0-9]*$') AS beyond_blocks,
       count(*) FILTER (WHERE valid_usage IS NOT TRUE) AS invalid_usage,
       sum(input_tokens) FILTER (WHERE valid_usage) AS input_tokens,
       sum(input_tokens - cached_input_tokens) FILTER (WHERE valid_usage) AS uncached_tokens,
       round(100 * (sum(cached_input_tokens) FILTER (WHERE valid_usage))
             / nullif(sum(input_tokens) FILTER (WHERE valid_usage), 0), 2) AS hit_pct
FROM classified
GROUP BY upstream_transport, continuation_requested, outbound
ORDER BY upstream_transport, continuation_requested, outbound;
ROLLBACK;
