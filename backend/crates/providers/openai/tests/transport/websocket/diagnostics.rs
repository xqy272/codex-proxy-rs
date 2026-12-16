//! 验证 WebSocket 出站历史和异常断开诊断保留事实并脱敏正文

use super::*;
use gateway_core::diagnostics::TraceContext;

#[tokio::test]
async fn research_preserves_full_websocket_payload_and_detects_changes_after_item_512() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut ws = accept_codex_test_websocket(socket).await;
        let mut sent = Vec::new();
        for i in 0..3 {
            let frame = ws.next().await.unwrap().unwrap().into_text().unwrap();
            let body = serde_json::from_str::<Value>(&frame).unwrap();
            assert!(body.get("previous_response_id").is_none());
            sent.push(body["input"].clone());
            let completed = json!({"type":"response.completed","response":{"id":format!("resp_{i}"),"output":[]}});
            ws.send(Message::Text(completed.to_string().into()))
                .await
                .unwrap();
        }
        sent
    });
    let backend = CodexBackendClient::new(
        reqwest::Client::builder().no_proxy().build().unwrap(),
        format!("http://{addr}"),
        test_wire_profile(),
    )
    .with_websocket_pool(Arc::new(CodexWebSocketPool::default()));
    let mut input = vec![json!({"role":"user","content":"private-history"}); 1151];
    let mut summaries = Vec::new();
    for i in 0..3 {
        if i == 2 {
            input[576]["content"] = json!("private-change");
        }
        let trace = TraceContext::new("full_ws").attempt(1);
        let trace = if i == 0 {
            trace
        } else {
            trace.with_cache_research()
        };
        let mut request = codex_request("model", "instructions", input.clone());
        request.local_conversation_id = Some("session".into());
        request.downstream_websocket_connection_id = Some("downstream".into());
        request.client_api_key_id = Some("key".into());
        request.use_websocket = true;
        timeout(
            Duration::from_secs(10),
            backend.create_response(
                &request,
                request_context("full_ws", Some("acct")).with_trace(&trace),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        let snapshot = trace.snapshot().unwrap();
        assert!(!snapshot.to_string().contains("private-history"));
        summaries.push(snapshot["cacheResearchV1"]["outbound"].clone());
    }
    let sent = server.await.unwrap();
    assert_eq!(sent[0], sent[1]);
    assert_eq!(sent[2], json!(input));
    assert!(summaries[0].is_null());
    assert_eq!(summaries[1]["stride"], 16);
    assert_eq!(summaries[1]["prefixes"][35], summaries[2]["prefixes"][35]);
    assert_ne!(summaries[1]["prefixes"][36], summaries[2]["prefixes"][36]);
}

#[tokio::test]
async fn closed_connection_handoff_rejects_payload_as_not_sent() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut ws = accept_codex_test_websocket(socket).await;
        // 空闲连接的 1009 早于本次请求首帧，不能触发大小回退
        ws.close(Some(tungstenite::protocol::CloseFrame {
            code: tungstenite::protocol::frame::coding::CloseCode::Size,
            reason: "idle".into(),
        }))
        .await
        .unwrap();
        // pump 的关闭确认是 best-effort；无业务帧的 EOF 同样能证明连接已退出
        assert!(
            matches!(
                ws.next().await,
                Some(Ok(Message::Close(_)))
                    | Some(Err(tungstenite::Error::Protocol(
                        tungstenite::error::ProtocolError::ResetWithoutClosingHandshake
                    )))
            ),
            "no business payload may arrive after the observed close"
        );
    });
    let trace = TraceContext::new("req_closed_handoff");
    let mut request = codex_request("gpt-5.5", "be brief", Vec::new());
    request.set_previous_response_id(Some("resp_previous".to_owned()));
    request.previous_response_scope = Some(PreviousResponseScope::Persisted);
    request.local_conversation_id = Some("closed-handoff".to_owned());
    request.force_http_sse = false;
    let backend = CodexBackendClient::new(
        reqwest::Client::builder().no_proxy().build().unwrap(),
        format!("http://{addr}"),
        test_wire_profile(),
    )
    .with_websocket_pool(Arc::new(CodexWebSocketPool::new(Duration::from_mins(1))));
    let pending = backend.create_response_stream(
        &request,
        request_context("req_closed_handoff", Some("chatgpt-account")).with_trace(&trace),
    );
    tokio::pin!(pending);
    // 停在后台建连交接处，等 pump 确认关闭后才恢复业务请求，确定性覆盖检查与发送间的窗口
    assert!(futures::poll!(pending.as_mut()).is_pending());
    timeout(Duration::from_secs(2), server)
        .await
        .unwrap()
        .unwrap();
    let error = pending
        .await
        .err()
        .expect("closed handoff must reject send");
    assert!(matches!(error, CodexClientError::WebSocket(
        CodexWebSocketExchangeError::ConnectionObserved { source, .. }
    ) if matches!(*source, CodexWebSocketExchangeError::SendNotStarted)));
    let snapshot = trace.snapshot().unwrap();
    let events = snapshot["events"].as_array().unwrap();
    let failure = events
        .iter()
        .find(|event| event["stage"] == "upstream.send.failed")
        .unwrap();
    assert_eq!(failure["data"]["sendState"], "not_sent");
    assert_eq!(failure["data"]["failureReason"], "upstream_close");
    assert!(
        !events
            .iter()
            .any(|event| event["stage"] == "upstream.payload.sent")
    );
}

#[tokio::test]
async fn close_observation_preserves_idle_time_since_last_inbound_activity() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (close, closed) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut ws = accept_codex_test_websocket(socket).await;
        ws.next().await.unwrap().unwrap();
        ws.send(Message::Text(
            json!({
                "type": "response.output_text.delta", "delta": "initial"
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
        closed.await.unwrap();
        ws.close(Some(tokio_tungstenite::tungstenite::protocol::CloseFrame {
            code: tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Normal,
            reason: "".into(),
        }))
        .await
        .unwrap();
    });
    let trace = TraceContext::new("req_idle_close");
    let mut request = codex_request("gpt-5.5", "be brief", Vec::new());
    request.set_previous_response_id(Some("resp_previous".to_owned()));
    request.previous_response_scope = Some(PreviousResponseScope::Persisted);
    request.force_http_sse = false;
    let backend = CodexBackendClient::new(
        reqwest::Client::builder().no_proxy().build().unwrap(),
        format!("http://{addr}"),
        test_wire_profile(),
    );
    let mut response = backend
        .create_response_stream(
            &request,
            request_context("req_idle_close", Some("chatgpt-account")).with_trace(&trace),
        )
        .await
        .unwrap();
    response.body.next().await.unwrap().unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    close.send(()).unwrap();
    let error = response.body.next().await.unwrap().unwrap_err();
    let CodexClientError::WebSocket(error) = error else {
        panic!("expected websocket close");
    };
    assert_eq!(error.close_before_terminal().unwrap().code(), Some(1000));
    let observation = error.connection_observation().unwrap();
    assert_eq!(observation.exit_reason(), "normal_close");
    assert!(
        observation.idle_ms() >= 80,
        "Close must not reset idle time"
    );
    server.await.unwrap();
}

#[tokio::test]
async fn diagnostics_preserve_abrupt_disconnect_facts_without_response_content() {
    for (reuse, send_event) in [(false, false), (false, true), (true, false), (true, true)] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = accept_codex_test_websocket(stream).await;
            websocket.next().await.unwrap().unwrap();
            if reuse {
                websocket
                    .send(Message::Text(
                        completed_websocket_response("resp_warmup", 1, 1).into(),
                    ))
                    .await
                    .unwrap();
                websocket.next().await.unwrap().unwrap();
            }
            if send_event {
                websocket
                    .send(Message::Text(
                        json!({"type": "codex.response.metadata", "private": "private-response-body"})
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
            }
            // 直接丢弃传输连接，不执行 WebSocket 关闭握手
        });
        let trace = TraceContext::new("req_abrupt_disconnect").with_cache_research();
        let attempt = trace.attempt(1);
        let mut request = codex_request("gpt-5.5", "private-request-body", Vec::new());
        request.set_previous_response_id(Some("resp_previous".to_owned()));
        request.previous_response_scope = Some(PreviousResponseScope::Persisted);
        request.force_http_sse = false;
        request.local_conversation_id = Some("diagnostics-conversation".to_owned());
        let backend = CodexBackendClient::new(
            reqwest::Client::builder().no_proxy().build().unwrap(),
            format!("http://{addr}"),
            test_wire_profile(),
        )
        .with_websocket_pool(Arc::new(CodexWebSocketPool::new(Duration::from_mins(1))));
        if reuse {
            backend
                .create_response(
                    &request,
                    request_context("req_warmup", Some("chatgpt-account")),
                )
                .await
                .expect("warmup response must complete");
        }
        let result = backend
            .create_response_stream(
                &request,
                request_context("req_abrupt_disconnect", Some("chatgpt-account"))
                    .with_trace(&attempt),
            )
            .await;
        let mut failed = result.is_err();
        if let Ok(response) = result {
            let mut body = response.body;
            while let Some(chunk) = body.next().await {
                if chunk.is_err() {
                    failed = true;
                    break;
                }
            }
        }
        assert!(failed, "an abrupt disconnect must fail the exchange");
        server.await.unwrap();
        let snapshot = trace.snapshot().unwrap();
        assert!(snapshot.get("cacheResearchV1").is_none());
        let events = snapshot["events"].as_array().unwrap();
        let connection = events
            .iter()
            .find(|event| event["stage"] == "upstream.connection")
            .unwrap();
        let failure = events
            .iter()
            .find(|event| event["stage"] == "upstream.read.failed")
            .unwrap();
        assert_eq!(
            failure["data"]["failureReason"],
            "reset_without_closing_handshake"
        );
        assert_eq!(
            failure["data"]["connectionId"],
            connection["data"]["connectionId"]
        );
        assert_eq!(failure["data"]["reused"], reuse);
        assert_eq!(
            failure["data"]["lastEventType"],
            if send_event {
                json!("codex.response.metadata")
            } else {
                Value::Null
            }
        );
        assert!(failure["data"]["connectionAgeMs"].is_u64());
        assert!(failure["data"]["connectionIdleMs"].is_u64());
        assert!(!snapshot.to_string().contains("private-response-body"));
        assert!(!snapshot.to_string().contains("private-request-body"));
    }
}
