//! 仅为预授权的完整 Responses 实验请求兑换一次性选号许可

use std::{
    collections::BTreeMap,
    sync::Mutex,
    time::{SystemTime, UNIX_EPOCH},
};

use serde::Deserialize;

use super::contract::{ClientTransport, ExecutionRequestMetadata};
use crate::{
    account::ProviderAccountId,
    error::{GatewayError, GatewayErrorKind},
    policy::ClientApiKeyId,
    routing::PublicModelId,
};

const PREFIX: &str = "cpr-cache-study/2.0";
const MAX_SECONDS: u64 = 1800;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Plan {
    client_key_id: String,
    model: String,
    expires_at: u64,
    trials: Vec<Trial>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Trial {
    nonce: String,
    account_id: String,
    transport: String,
}

struct Batch {
    key: ClientApiKeyId,
    model: PublicModelId,
    expires_at: u64,
    tickets: BTreeMap<String, (ProviderAccountId, ClientTransport)>,
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

impl Batch {
    fn parse(bytes: &[u8]) -> Option<Self> {
        let plan: Plan = serde_json::from_slice(bytes).ok()?;
        if !(1..=MAX_SECONDS).contains(&plan.expires_at.saturating_sub(now()))
            || !(1..=32).contains(&plan.trials.len())
        {
            return None;
        }
        let mut tickets = BTreeMap::new();
        for trial in plan.trials {
            let transport = match trial.transport.as_str() {
                "websocket" => ClientTransport::WebSocket,
                "http_sse" => ClientTransport::HttpSse,
                "http_json" => ClientTransport::HttpJson,
                _ => return None,
            };
            let account = ProviderAccountId::new(trial.account_id).ok()?;
            if trial.nonce.len() != 32
                || !trial.nonce.bytes().all(|c| c.is_ascii_hexdigit())
                || tickets.insert(trial.nonce, (account, transport)).is_some()
            {
                return None;
            }
        }
        Some(Self {
            key: ClientApiKeyId::new(plan.client_key_id).ok()?,
            model: PublicModelId::new(plan.model).ok()?,
            expires_at: plan.expires_at,
            tickets,
        })
    }
}

/// 每个执行服务独立持有，普通请求不获取锁
#[derive(Default)]
pub struct CacheTrials(Mutex<Option<Batch>>);

impl CacheTrials {
    /// 替换或撤销当前批次，解析失败时撤销旧许可
    pub fn replace(&self, bytes: Option<&[u8]>) -> bool {
        let batch = bytes.filter(|b| b.len() <= 16384).and_then(Batch::parse);
        let accepted = batch.is_some();
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = batch;
        accepted
    }

    pub(super) fn claim(
        &self,
        key: &ClientApiKeyId,
        model: Option<&PublicModelId>,
        metadata: &ExecutionRequestMetadata,
    ) -> Result<Option<ProviderAccountId>, GatewayError> {
        let Some(suffix) = metadata
            .user_agent
            .as_deref()
            .and_then(|ua| ua.strip_prefix(PREFIX))
        else {
            return Ok(None);
        };
        let denied = || {
            GatewayError::new(
                GatewayErrorKind::PolicyDenied,
                "Cache trial is not authorized.",
            )
            .with_client_code("cache_trial_denied")
        };
        let nonce = suffix.strip_prefix(' ').ok_or_else(denied)?;
        if metadata.endpoint != gateway_protocol::openai::RESPONSES_PATH
            || metadata.previous_response_id.is_some()
            || metadata.protocol != gateway_protocol::openai::OPENAI_PROTOCOL
        {
            return Err(denied());
        }
        let mut guard = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let batch = guard.as_mut().ok_or_else(denied)?;
        if &batch.key != key
            || Some(&batch.model) != model
            || !(1..=MAX_SECONDS).contains(&batch.expires_at.saturating_sub(now()))
            || batch
                .tickets
                .get(nonce)
                .is_none_or(|(_, transport)| *transport != metadata.transport)
        {
            return Err(denied());
        }
        // 在任何异步执行、准入或租约竞争之前消耗许可，失败也不重新授权
        Ok(Some(batch.tickets.remove(nonce).ok_or_else(denied)?.0))
    }
}
