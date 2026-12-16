//! 验证真实执行入口的实验许可、范围限制与单次消费

use super::*;

const NONCE: &str = "0123456789abcdef1234567890abcdef";

fn plan() -> serde_json::Value {
    json!({
        "expiresAt": SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_secs()+300,
        "clientKeyId":"key_start_test", "model":"gpt-start",
        "trials":[{"nonce":NONCE, "accountId":"acct_start", "transport":"websocket"}],
    })
}

fn trial(service: &DefaultExecutionService) -> StartExecution {
    let mut req = request(service, ClientTransport::WebSocket);
    req.metadata.user_agent = Some(format!("cpr-cache-study/2.0 {NONCE}"));
    req
}

fn denied(service: &DefaultExecutionService, req: StartExecution) {
    assert!(
        matches!(block_on(service.start(req)), Err(e) if e.kind() == GatewayErrorKind::PolicyDenied)
    );
}

#[test]
fn trial_requires_an_unexpired_matching_ticket_and_frozen_access() {
    let admissions = Arc::new(Admissions::default());
    let budget = Arc::new(Budget {
        active: admissions.active.clone(),
        ..Default::default()
    });
    let service = service(admissions.clone(), budget);
    let trials = service.cache_trials();
    let install =
        |data: serde_json::Value| trials.replace(Some(&serde_json::to_vec(&data).unwrap()));
    denied(&service, trial(&service));
    for field in ["model", "clientKeyId", "accountId"] {
        let mut data = plan();
        if field == "accountId" {
            data["trials"][0][field] = json!("acct_other");
        } else {
            data[field] = json!("other");
        }
        assert!(install(data));
        denied(&service, trial(&service));
    }
    assert!(install(plan()));
    let mut http = trial(&service);
    http.metadata.transport = ClientTransport::HttpSse;
    denied(&service, http);
    let mut continuation = trial(&service);
    continuation.metadata.previous_response_id = Some(
        gateway_core::engine::continuation::PreviousResponseId::new("resp_old".to_owned()),
    );
    denied(&service, continuation);
    assert!(!admissions.active.load(Ordering::SeqCst));
    let started = block_on(service.start(trial(&service))).expect("authorized");
    assert!(admissions.active.load(Ordering::SeqCst));
    block_on(started.session.detach_finalize());
    denied(&service, trial(&service));
    assert!(install(plan()));
    trials.replace(None);
    denied(&service, trial(&service));
    for transport in [ClientTransport::HttpSse, ClientTransport::HttpJson] {
        let mut data = plan();
        data["trials"][0]["transport"] = json!(transport.as_str());
        assert!(install(data));
        let mut req = trial(&service);
        req.metadata.transport = transport;
        req.metadata.stream = transport == ClientTransport::HttpSse;
        let session = block_on(service.start(req)).unwrap().session;
        block_on(session.detach_finalize());
    }
    let normal = block_on(service.start(request(&service, ClientTransport::WebSocket))).unwrap();
    block_on(normal.session.detach_finalize());
}

#[test]
fn invalid_or_duplicate_trials_revoke_the_entire_plan() {
    let trials = gateway_core::engine::execution::CacheTrials::default();
    for expiry in [0, u64::MAX] {
        let mut data = plan();
        data["expiresAt"] = json!(expiry);
        assert!(!trials.replace(Some(&serde_json::to_vec(&data).unwrap())));
    }
    let mut data = plan();
    let duplicate = data["trials"][0].clone();
    data["trials"].as_array_mut().unwrap().push(duplicate);
    assert!(!trials.replace(Some(&serde_json::to_vec(&data).unwrap())));
}
