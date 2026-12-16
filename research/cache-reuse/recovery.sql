-- 单次正式恢复与同轮 EOF 候选分组，输出不含请求、账号或摘要标识
\set ON_ERROR_STOP on
BEGIN READ ONLY;
SET LOCAL statement_timeout = '8s';
SET LOCAL lock_timeout = '1s';

WITH RECURSIVE sample AS MATERIALIZED (
    SELECT id, started_at, completed_at, client_api_key_ref AS client,
           continuation_affinity_hash AS affinity, continuation_requested AS incremental,
           continuation_previous_response_id_hash AS parent_hash,
           encode(sha256(convert_to('codex-previous-response-observation-v1','UTF8')
                         || decode('00','hex') || convert_to(client_api_key_ref,'UTF8')
                         || decode('00','hex') || client_response_id),'hex') AS response_hash,
           outcome, error_kind, recovery_request_id, recovery_attempt_count,
           upstream_connection_exit_reason AS exit_reason, continuation_unavailable_reason AS reason,
           diagnostic_trace_json ->> 'turnHash' AS turn_hash,
           provider_account_ref AS account, upstream_model_id, upstream_transport,
           upstream_send_state, input_tokens, cached_input_tokens
    FROM model_request_observations
    WHERE started_at >= :'sample_from'::timestamptz AND started_at < :'sample_until'::timestamptz
      AND requested_model_id = :'model' AND client_transport = 'websocket'
      AND user_agent IS DISTINCT FROM 'cpr-cache-study/1.0'
      AND NOT starts_with(coalesce(user_agent, ''), 'cpr-cache-study/2.0')
      AND request_kind IS DISTINCT FROM 'prewarm'
      AND (provider_kind = 'openai' OR error_kind = 'continuation_recovery_required')
), candidates AS (
    SELECT f.id AS failure, r.id AS recovery, 'linked' AS relation
    FROM sample f JOIN sample r ON r.id = f.recovery_request_id
        AND f.client = r.client AND f.affinity = r.affinity
    WHERE f.error_kind = 'continuation_recovery_required'
      AND f.incremental AND f.completed_at <= r.started_at
      AND r.outcome = 'succeeded' AND NOT r.incremental AND r.upstream_send_state = 'sent'
    UNION ALL
    SELECT f.id, r.id, 'eof_candidate'
    FROM sample f JOIN sample r ON f.client = r.client AND f.affinity = r.affinity
      AND f.turn_hash = r.turn_hash AND f.turn_hash <> ''
      AND r.started_at BETWEEN f.completed_at AND f.completed_at + interval '45 seconds'
    WHERE f.incremental AND f.outcome NOT IN ('succeeded','running')
      AND f.exit_reason = 'unexpected_eof' AND f.recovery_request_id IS NULL
      AND f.error_kind IS DISTINCT FROM 'continuation_recovery_required'
      AND r.outcome = 'succeeded' AND NOT r.incremental AND r.upstream_send_state = 'sent'
      AND NOT EXISTS (SELECT 1 FROM sample s WHERE s.recovery_request_id = r.id)
), links AS (
    SELECT *, count(*) OVER (PARTITION BY failure) AS successors,
              count(*) OVER (PARTITION BY recovery) AS predecessors
    FROM candidates
), parents AS (
    SELECT client, affinity, response_hash, min(id) AS parent_id
    FROM sample
    WHERE outcome = 'succeeded' AND response_hash IS NOT NULL AND upstream_send_state = 'sent'
    GROUP BY client, affinity, response_hash HAVING count(*) = 1
), chain AS (
    SELECT l.recovery, 0 AS depth, f.id, f.client, f.affinity, f.started_at, f.parent_hash, f.incremental
    FROM links l JOIN sample f ON f.id = l.failure
    WHERE l.successors = 1 AND l.predecessors = 1
      AND (l.relation = 'eof_candidate' OR f.recovery_attempt_count = 1)
    UNION ALL
    SELECT c.recovery, c.depth+1, p.id, p.client, p.affinity, p.started_at, p.parent_hash, p.incremental
    FROM chain c JOIN parents k ON k.client = c.client AND k.affinity = c.affinity
                              AND k.response_hash = c.parent_hash
    JOIN sample p ON p.id = k.parent_id
    WHERE c.incremental AND c.depth < 512 AND p.started_at < c.started_at AND p.completed_at <= c.started_at
), pairs AS (
    SELECT c.recovery, c.depth-1 AS increments, c.id AS base_id, direct.id AS parent_id
    FROM chain c JOIN chain direct ON direct.recovery = c.recovery AND direct.depth = 1
    WHERE NOT c.incremental
), evidence AS (
    SELECT ids.id, events.body, events.selection, events.incoming, r.attempt_count,
           first_attempt.chosen, first_attempt.failure,
           CASE WHEN extra -> 'attemptIndex' = to_jsonb(r.attempt_count)
                     AND extra -> 'outboundCount' = '1'::jsonb
                     AND extra #> '{outbound,items}' = events.body #> '{input,items}'
                THEN extra END AS study
    FROM (SELECT recovery AS id FROM pairs UNION SELECT base_id FROM pairs) ids
    JOIN model_requests r USING (id)
    CROSS JOIN LATERAL (SELECT r.diagnostic_trace_json -> 'cacheResearchV1' AS extra) d
    CROSS JOIN LATERAL (
        SELECT (jsonb_agg(e -> 'data') FILTER (WHERE e ->> 'stage' = 'provider.request.outbound')) -> 0 AS body,
               CASE WHEN count(*) FILTER (WHERE e ->> 'stage' = 'provider.request.input') = 1
                    THEN (jsonb_agg(e -> 'data') FILTER (WHERE e ->> 'stage' = 'provider.request.input')) -> 0 END AS incoming,
               (jsonb_agg(e -> 'data' ORDER BY ord DESC) FILTER (WHERE e ->> 'stage' = 'account.selection')) -> 0 AS selection
        FROM jsonb_array_elements(CASE WHEN jsonb_typeof(r.diagnostic_trace_json -> 'events') = 'array'
                                 THEN r.diagnostic_trace_json -> 'events' ELSE '[]'::jsonb END)
             WITH ORDINALITY AS event(e,ord)
        WHERE e -> 'attemptIndex' = to_jsonb(r.attempt_count)
        HAVING count(*) FILTER (WHERE e ->> 'stage' = 'provider.request.outbound') = 1
    ) events
    -- 首次选号解释调度，最终出站解释缓存。两者可能属于不同尝试
    CROSS JOIN LATERAL (
        SELECT (jsonb_agg(e -> 'data' ORDER BY ord DESC)
                FILTER (WHERE e ->> 'stage' = 'account.selection')) -> 0 AS chosen,
               (jsonb_agg(e -> 'data' ORDER BY ord DESC)
                FILTER (WHERE e ->> 'stage' = 'attempt.failed')) -> 0 AS failure
        FROM jsonb_array_elements(CASE WHEN jsonb_typeof(r.diagnostic_trace_json -> 'events') = 'array'
                                 THEN r.diagnostic_trace_json -> 'events' ELSE '[]'::jsonb END)
             WITH ORDINALITY AS event(e,ord)
        WHERE e -> 'attemptIndex' = '1'::jsonb
    ) first_attempt
    WHERE events.body #> '{fields,previous_response_id}' = 'null'::jsonb
      AND events.body -> 'truncated' IS DISTINCT FROM 'true'::jsonb
)
SELECT l.relation, f.reason, r.upstream_transport, p.account <> r.account AS switched,
       re.attempt_count AS attempts,
       re.chosen ->> 'candidateCount' AS first_pool,
       re.selection ->> 'candidateCount' AS final_pool,
       (re.chosen ->> 'selectedAccountId') = r.account AS first_picked_final,
       (re.chosen ->> 'selectedAccountId') = p.account AS first_picked_prior,
       re.failure ->> 'sendState' AS first_send_state,
       re.failure #>> '{diagnostic,code}' AS first_failure_code,
       initial.item IS NOT NULL AS first_prior_observed,
       initial.item ->> 'weight' AS first_prior_weight,
       initial.item ->> 'blocker' AS first_prior_blocker,
       initial.item ->> 'inFlight' AS first_prior_in_flight,
       initial.item ->> 'smartScore' AS first_prior_score,
       b.upstream_transport AS base_transport,
       b.upstream_model_id = r.upstream_model_id AS same_model,
       (be.body #>> '{fields,prompt_cache_key,sha256}') =
           (re.body #>> '{fields,prompt_cache_key,sha256}') AS same_key,
       be.body #> '{fields,instructions}' = re.body #> '{fields,instructions}' AS same_instructions,
       be.body #> '{fields,tools}' = re.body #> '{fields,tools}' AS same_tools,
       be.body #> '{fields,reasoning}' = re.body #> '{fields,reasoning}' AS same_reasoning,
       be.body #> '{fields,service_tier}' = re.body #> '{fields,service_tier}' AS same_tier,
       nullif(be.body -> 'correlation', 'null') = nullif(re.body -> 'correlation', 'null') AS same_headers,
       re.incoming #>> '{input,fingerprint,sha256}' <> re.body #>> '{input,fingerprint,sha256}' AS rewritten,
       b.input_tokens AS base_tokens, p.input_tokens AS last_tokens,
       r.cached_input_tokens AS cached_tokens,
       round(100.0*r.cached_input_tokens/nullif(b.input_tokens,0),2) AS cached_vs_base_pct,
       legacy.blocks_checked, legacy.blocks_equal,
       r.input_tokens - b.input_tokens AS growth_tokens,
       bounds.confirmed_items, bounds.first_different_end,
       prior.item IS NOT NULL AS prior_observed,
       prior.item ->> 'blocker' AS prior_blocker, prior.item ->> 'inFlight' AS prior_in_flight,
       prior.item ->> 'quotaRemainingBasisPoints' AS prior_quota_bp,
       prior.item ->> 'smartScore' AS prior_score,
       CASE WHEN re.selection ->> 'selectedAccountId' = r.account
            THEN re.selection #>> '{candidates,0,smartScore}' END AS selected_score,
       round(extract(epoch FROM r.started_at-b.started_at)) AS full_gap_s,
       round(extract(epoch FROM r.started_at-p.completed_at)) AS idle_s,
       x.increments, be.body #>> '{input,items}' AS base_items,
       re.body #>> '{input,items}' AS recovery_items,
       re.body #>> '{input,omittedItems}' AS omitted,
       r.input_tokens, r.input_tokens - r.cached_input_tokens AS uncached_tokens,
       round(100.0*r.cached_input_tokens/r.input_tokens,2) AS hit_pct
FROM pairs x JOIN sample r ON r.id = x.recovery
JOIN links l ON l.recovery = x.recovery
JOIN sample f ON f.id = l.failure
JOIN sample p ON p.id = x.parent_id JOIN sample b ON b.id = x.base_id
JOIN evidence be ON be.id = b.id JOIN evidence re ON re.id = r.id
CROSS JOIN LATERAL (
    SELECT count(*) AS blocks_checked, bool_and(bh ->> 'sha256' = rh ->> 'sha256') AS blocks_equal
    FROM jsonb_array_elements(be.body #> '{input,blockHashes}') WITH ORDINALITY AS base(bh,ord)
    JOIN jsonb_array_elements(re.body #> '{input,blockHashes}') WITH ORDINALITY AS replay(rh,ord) USING (ord)
    WHERE be.body #>> '{input,blockSize}' = '16' AND re.body #>> '{input,blockSize}' = '16'
      AND ord*16 <= (be.body #>> '{input,items}')::int AND ord*16 <= (re.body #>> '{input,items}')::int
      AND bh ->> 'sha256' IS NOT NULL AND rh ->> 'sha256' IS NOT NULL
) legacy
CROSS JOIN LATERAL (
    SELECT max(bn * bs) FILTER (WHERE bh = rh) AS confirmed_items,
           min(bn * bs) FILTER (WHERE bh <> rh) AS first_different_end
    FROM (SELECT (be.study #>> '{outbound,stride}')::int AS bs,
                 (re.study #>> '{outbound,stride}')::int AS rs) strides
    JOIN LATERAL jsonb_array_elements_text(be.study #> '{outbound,prefixes}')
        WITH ORDINALITY AS base(bh,bn) ON true
    JOIN LATERAL jsonb_array_elements_text(re.study #> '{outbound,prefixes}')
        WITH ORDINALITY AS recovery(rh,rn) ON bn * bs = rn * rs
) bounds
LEFT JOIN LATERAL (
    SELECT c AS item FROM jsonb_array_elements(re.chosen -> 'candidates') c
    WHERE c ->> 'accountId' = p.account
    UNION ALL
    SELECT c FROM (SELECT CASE WHEN re.attempt_count = 1 THEN re.study -> 'selection'
                               ELSE re.study -> 'firstSelection' END AS detail) first_detail
    CROSS JOIN LATERAL jsonb_array_elements(detail -> 'tail') c
    WHERE detail ->> 'selectedHash' =
          encode(sha256(convert_to(re.chosen ->> 'selectedAccountId','UTF8')),'hex')
      AND c ->> 'accountHash' = encode(sha256(convert_to(p.account,'UTF8')),'hex')
    LIMIT 1
) initial ON true
LEFT JOIN LATERAL (
    SELECT c AS item FROM jsonb_array_elements(re.selection -> 'candidates') c
    WHERE re.selection ->> 'selectedAccountId' = r.account AND c ->> 'accountId' = p.account
    UNION ALL
    SELECT c FROM jsonb_array_elements(re.study #> '{selection,tail}') c
    WHERE re.study #>> '{selection,selectedHash}' = encode(sha256(convert_to(r.account,'UTF8')),'hex')
      AND c ->> 'accountHash' = encode(sha256(convert_to(p.account,'UTF8')),'hex')
    LIMIT 1
) prior ON true
WHERE r.input_tokens > 0 AND r.cached_input_tokens BETWEEN 0 AND r.input_tokens
ORDER BY r.started_at, r.id;
ROLLBACK;
