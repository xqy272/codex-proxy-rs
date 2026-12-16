-- 仅核对第二版合成流量，参数与 coverage.sql 相同。编号只在本次查询内有效
\set ON_ERROR_STOP on
BEGIN READ ONLY;
SET LOCAL statement_timeout = '8s';
SET LOCAL lock_timeout = '1s';

WITH trials AS (
    SELECT r.id, r.started_at, r.client_transport, r.upstream_transport, r.websocket_pool,
           r.client_api_key_ref, r.provider_account_ref, r.upstream_model_id, r.outcome,
           r.attempt_count, r.first_token_ms, r.input_tokens, r.cached_input_tokens, r.output_tokens,
           r.provider_account_ref = e.required AS on_target, e.sends,
           CASE WHEN e.sends = 1 AND e.body -> 'truncated' IS DISTINCT FROM 'true'::jsonb
                     AND e.body #> '{fields,previous_response_id}' = 'null'::jsonb
                     AND r.upstream_send_state = 'sent' THEN e.body END AS wire
    FROM model_request_observations r
    CROSS JOIN LATERAL (
        SELECT max(event #>> '{data,requiredAccount}')
                   FILTER (WHERE event ->> 'stage' = 'request.routed') AS required,
               count(*) FILTER (WHERE event ->> 'stage' = 'provider.request.outbound') AS sends,
               (jsonb_agg(event -> 'data')
                   FILTER (WHERE event ->> 'stage' = 'provider.request.outbound')) -> 0 AS body
        FROM jsonb_array_elements(CASE WHEN jsonb_typeof(r.diagnostic_trace_json -> 'events') = 'array'
                                 THEN r.diagnostic_trace_json -> 'events' ELSE '[]'::jsonb END) event
    ) e
    WHERE r.started_at >= :'sample_from'::timestamptz AND r.started_at < :'sample_until'::timestamptz
      AND r.requested_model_id = :'model'
      AND r.user_agent ~ '^cpr-cache-study/2[.]0 [a-fA-F0-9]{32}$'
), groups AS (
    SELECT trials.*, wire #>> '{fields,prompt_cache_key,sha256}' AS cache_key,
           wire #>> '{input,fingerprint,sha256}' AS fingerprint
    FROM trials
)
SELECT row_number() OVER (ORDER BY started_at,id) AS sequence,
       CASE WHEN cache_key IS NOT NULL THEN dense_rank() OVER (ORDER BY client_api_key_ref,cache_key) END AS arm,
       CASE WHEN provider_account_ref IS NOT NULL THEN dense_rank() OVER (ORDER BY provider_account_ref) END AS account_no,
       on_target, outcome, attempt_count, sends, client_transport, upstream_transport, websocket_pool,
       CASE WHEN cache_key IS NOT NULL THEN round(extract(epoch FROM started_at - lag(started_at) OVER w),1) END AS gap_s,
       CASE WHEN cache_key IS NOT NULL THEN fingerprint = first_value(fingerprint) OVER w END AS same_input,
       CASE WHEN cache_key IS NOT NULL THEN upstream_model_id = first_value(upstream_model_id) OVER w END AS same_model,
       CASE WHEN cache_key IS NOT NULL THEN wire -> 'correlation' = first_value(wire -> 'correlation') OVER w END AS same_headers,
       first_token_ms, input_tokens, cached_input_tokens, output_tokens,
       CASE WHEN input_tokens > 0 AND cached_input_tokens BETWEEN 0 AND input_tokens
            THEN round(100.0*cached_input_tokens/input_tokens,2) END AS hit_pct
FROM groups
WINDOW w AS (PARTITION BY client_api_key_ref,cache_key ORDER BY started_at,id)
ORDER BY started_at,id;
ROLLBACK;
