use super::*;
use crate::hooks::intake::PublishedSource;
use crate::hooks::types::{HookDiscovery, HookEventFilter, HookEventKind, HookLookup, HookProvider, HookReceipt};
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

fn source_input() -> NewHookSource {
    NewHookSource {
        display_name: "fixture".into(),
        provider: HookProvider::GitHub,
        repository: "owner/repo".into(),
        event_filter: HookEventFilter {
            kinds: vec![HookEventKind::PullRequestOpened],
        },
        enabled: true,
        secret_ref: "fixture-ref".into(),
    }
}

fn edit_input() -> EditHookSource {
    let source = source_input();
    EditHookSource {
        display_name: source.display_name,
        provider: source.provider,
        repository: "owner/other".into(),
        event_filter: source.event_filter,
        secret_ref: source.secret_ref,
    }
}

async fn request(actor: &mut Actor, payload: HooksRequestPayload) -> Result<HooksResponse, HooksError> {
    let (reply_to, reply) = oneshot::channel();
    tokio::time::timeout(
        Duration::from_secs(10),
        actor.handle_message(HooksRequest { payload, reply_to }),
    )
    .await
    .unwrap();
    reply.await.unwrap()
}

async fn fixture() -> (tempfile::TempDir, Actor, SpectaUuid) {
    let dir = tempfile::tempdir().unwrap();
    let (_, rx) = mpsc::channel(16);
    let mut actor = Actor::new(rx, dir.path().to_owned()).await.unwrap();
    let HooksResponse::Source { source } =
        request(&mut actor, HooksRequestPayload::CreateSource { input: source_input() })
            .await
            .unwrap()
    else {
        panic!("expected source")
    };
    request(
        &mut actor,
        HooksRequestPayload::SupplySecret {
            secret_ref: "fixture-ref".into(),
            secret: Zeroizing::new("fixture-secret".into()),
        },
    )
    .await
    .unwrap();
    request(
        &mut actor,
        HooksRequestPayload::SetEndpoint {
            endpoint: HookEndpoint {
                address: "127.0.0.1:0".into(),
            },
        },
    )
    .await
    .unwrap();
    request(&mut actor, HooksRequestPayload::StartServer)
        .await
        .unwrap();
    (dir, actor, source.id)
}

fn receipt(source: &PublishedSource) -> HookReceipt {
    HookReceipt {
        source_id: source.id,
        source_version: source.version,
        delivery_id: uuid::Uuid::new_v4().to_string(),
        event_kind: HookEventKind::PullRequestOpened,
        repository: source.repository.clone(),
        pull_request_number: 42,
        pull_request_title: "title".into(),
        pull_request_url: "https://example.invalid/42".into(),
    }
}

async fn offer(actor: &mut Actor, source: &PublishedSource, generation: u64, receipt: HookReceipt) -> HookOfferOutcome {
    let (reply_to, reply) = oneshot::channel();
    actor.intake.accept(HookOffer {
        generation,
        source_id: source.id,
        source_version: source.version,
        secret_generation: source.secret_generation,
        receipt,
        reply_to,
    });
    tokio::time::timeout(Duration::from_secs(10), reply)
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn discovery_endpoint_binding_and_versions() {
    let dir = tempfile::tempdir().unwrap();
    let (_, rx) = mpsc::channel(16);
    let mut actor = Actor::new(rx, dir.path().to_owned()).await.unwrap();
    assert!(matches!(
        request(&mut actor, HooksRequestPayload::DiscoverSources)
            .await
            .unwrap(),
        HooksResponse::Discovery {
            discovery: HookDiscovery::Unavailable
        }
    ));
    request(&mut actor, HooksRequestPayload::StartServer)
        .await
        .unwrap();
    assert!(actor.listener.is_none());
    request(
        &mut actor,
        HooksRequestPayload::SetEndpoint {
            endpoint: HookEndpoint {
                address: "127.0.0.1:0".into(),
            },
        },
    )
    .await
    .unwrap();
    assert!(
        matches!(request(&mut actor, HooksRequestPayload::DiscoverSources).await.unwrap(),
        HooksResponse::Discovery { discovery: HookDiscovery::Available { sources } } if sources.is_empty())
    );
    let address = actor.listener.as_ref().unwrap().address;
    let generation = actor.listener.as_ref().unwrap().generation;
    request(
        &mut actor,
        HooksRequestPayload::SetEndpoint {
            endpoint: HookEndpoint {
                address: address.to_string(),
            },
        },
    )
    .await
    .unwrap();
    assert_eq!(actor.listener.as_ref().unwrap().generation, generation);
    let HooksResponse::Source { source } =
        request(&mut actor, HooksRequestPayload::CreateSource { input: source_input() })
            .await
            .unwrap()
    else {
        panic!("expected source")
    };
    assert_eq!(source.version, 1);
    assert!(matches!(
        request(&mut actor, HooksRequestPayload::DisableSource { id: source.id })
            .await
            .unwrap(),
        HooksResponse::Success
    ));
    assert!(matches!(
        request(&mut actor, HooksRequestPayload::EnableSource { id: source.id })
            .await
            .unwrap(),
        HooksResponse::Success
    ));
    let HooksResponse::Source { source: edited } = request(
        &mut actor,
        HooksRequestPayload::EditSource {
            id: source.id,
            input: edit_input(),
        },
    )
    .await
    .unwrap() else {
        panic!("expected source")
    };
    assert_eq!(edited.version, 4);
    assert!(matches!(
        request(
            &mut actor,
            HooksRequestPayload::SupplySecret {
                secret_ref: "fixture-ref".into(),
                secret: Zeroizing::new(String::new()),
            }
        )
        .await,
        Err(HooksError::InvalidSourceSettings { .. })
    ));
    request(
        &mut actor,
        HooksRequestPayload::SupplySecret {
            secret_ref: "fixture-ref".into(),
            secret: Zeroizing::new("fixture-secret".into()),
        },
    )
    .await
    .unwrap();
    let HooksResponse::Sources { sources } = request(&mut actor, HooksRequestPayload::ListSources)
        .await
        .unwrap()
    else {
        panic!("expected sources")
    };
    assert_eq!(sources[0].version, 5);
    request(
        &mut actor,
        HooksRequestPayload::SetEndpoint {
            endpoint: HookEndpoint {
                address: address.to_string(),
            },
        },
    )
    .await
    .unwrap();
    let HooksResponse::Sources { sources } = request(&mut actor, HooksRequestPayload::ListSources)
        .await
        .unwrap()
    else {
        panic!("expected sources")
    };
    assert_eq!(sources[0].version, 5);
    request(
        &mut actor,
        HooksRequestPayload::RemoveSecret {
            secret_ref: "fixture-ref".into(),
        },
    )
    .await
    .unwrap();
    let HooksResponse::Sources { sources } = request(&mut actor, HooksRequestPayload::ListSources)
        .await
        .unwrap()
    else {
        panic!("expected sources")
    };
    assert_eq!(sources[0].version, 6);
    request(&mut actor, HooksRequestPayload::StopServer)
        .await
        .unwrap();
    request(&mut actor, HooksRequestPayload::StartServer)
        .await
        .unwrap();
    assert_eq!(actor.listener.as_ref().unwrap().address, address);
    request(&mut actor, HooksRequestPayload::StopServer)
        .await
        .unwrap();
}

#[tokio::test]
async fn stale_offers_are_never_admitted() {
    for change in ["disable", "delete", "edit", "rotate"] {
        let (_dir, mut actor, id) = fixture().await;
        let generation = actor.listener.as_ref().unwrap().generation;
        let source = actor.intake.subscribe().borrow().sources[&id].clone();
        let payload = match change {
            "disable" => HooksRequestPayload::DisableSource { id },
            "delete" => HooksRequestPayload::DeleteSource { id },
            "edit" => HooksRequestPayload::EditSource {
                id,
                input: edit_input(),
            },
            _ => HooksRequestPayload::SupplySecret {
                secret_ref: "fixture-ref".into(),
                secret: Zeroizing::new("replacement".into()),
            },
        };
        request(&mut actor, payload).await.unwrap();
        assert_eq!(
            offer(&mut actor, &source, generation, receipt(&source)).await,
            HookOfferOutcome::SourceChanged
        );
        assert!(actor.intake.take(10).is_empty());
        request(&mut actor, HooksRequestPayload::StopServer)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn accepted_receipt_is_stale_at_claim_after_source_change() {
    for change in ["disable", "delete", "edit", "rotate"] {
        let (_dir, mut actor, id) = fixture().await;
        let generation = actor.listener.as_ref().unwrap().generation;
        let source = actor.intake.subscribe().borrow().sources[&id].clone();
        assert_eq!(
            offer(&mut actor, &source, generation, receipt(&source)).await,
            HookOfferOutcome::Accepted
        );
        let payload = match change {
            "disable" => HooksRequestPayload::DisableSource { id },
            "delete" => HooksRequestPayload::DeleteSource { id },
            "edit" => HooksRequestPayload::EditSource {
                id,
                input: edit_input(),
            },
            _ => HooksRequestPayload::SupplySecret {
                secret_ref: "fixture-ref".into(),
                secret: Zeroizing::new("replacement".into()),
            },
        };
        request(&mut actor, payload).await.unwrap();
        let received = actor.intake.take(10);
        assert_eq!(received.len(), 1);
        assert_eq!(received[0].source_version, source.version);
        let lookup = actor.registry.lookup(id, actor.listener_state()).unwrap();
        assert!(
            matches!(lookup, HookLookup::UnknownSource)
                || matches!(lookup,
            HookLookup::Found { available, version } if !available || version != received[0].source_version)
        );
        request(&mut actor, HooksRequestPayload::StopServer)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn generation_exit_and_full_intake_are_fenced() {
    let (_dir, mut actor, id) = fixture().await;
    let generation = actor.listener.as_ref().unwrap().generation;
    let source = actor.intake.subscribe().borrow().sources[&id].clone();
    let HooksResponse::Source { source: second } =
        request(&mut actor, HooksRequestPayload::CreateSource { input: source_input() })
            .await
            .unwrap()
    else {
        panic!("expected source")
    };
    assert!(matches!(
        actor
            .registry
            .lookup(second.id, actor.listener_state())
            .unwrap(),
        HookLookup::Found { available: true, .. }
    ));
    actor.listener_exited(generation - 1, Ok(()));
    assert!(actor.listener.is_some());
    assert!(matches!(
        actor.registry.lookup(id, actor.listener_state()).unwrap(),
        HookLookup::Found { available: true, .. }
    ));
    assert!(matches!(
        actor
            .registry
            .lookup(second.id, actor.listener_state())
            .unwrap(),
        HookLookup::Found { available: true, .. }
    ));
    assert_eq!(
        offer(&mut actor, &source, generation - 1, receipt(&source)).await,
        HookOfferOutcome::SourceChanged
    );
    for _ in 0..64 {
        assert_eq!(
            offer(&mut actor, &source, generation, receipt(&source)).await,
            HookOfferOutcome::Accepted
        );
    }
    assert_eq!(
        offer(&mut actor, &source, generation, receipt(&source)).await,
        HookOfferOutcome::IntakeFull
    );
    actor.listener_exited(generation, Ok(()));
    assert!(matches!(
        actor.registry.lookup(id, actor.listener_state()).unwrap(),
        HookLookup::Found { available: false, .. }
    ));
    assert!(matches!(
        actor
            .registry
            .lookup(second.id, actor.listener_state())
            .unwrap(),
        HookLookup::Found { available: false, .. }
    ));
    assert_eq!(
        offer(&mut actor, &source, generation, receipt(&source)).await,
        HookOfferOutcome::IntakeClosed
    );
    request(&mut actor, HooksRequestPayload::StopServer)
        .await
        .unwrap();
}

#[tokio::test]
async fn serialized_receipt_limit_is_inclusive() {
    let (_dir, mut actor, id) = fixture().await;
    let generation = actor.listener.as_ref().unwrap().generation;
    let source = actor.intake.subscribe().borrow().sources[&id].clone();
    let mut value = receipt(&source);
    value.pull_request_title.clear();
    let overhead = serde_json::to_vec(&value).unwrap().len();
    let limit = crate::limits::RECEIPT_SIZE_LIMIT_BYTES as usize;
    value.pull_request_title = "x".repeat(limit - overhead);
    assert!(serde_json::to_vec(&value).unwrap().len() == limit);
    assert_eq!(
        offer(&mut actor, &source, generation, value).await,
        HookOfferOutcome::Accepted
    );
    let mut value = actor.intake.take(1).pop().unwrap();
    assert!(value.pull_request_title.len() == limit - overhead);
    value.pull_request_title.push('x');
    assert!(serde_json::to_vec(&value).unwrap().len() == limit + 1);
    assert_eq!(
        offer(&mut actor, &source, generation, value).await,
        HookOfferOutcome::ReceiptTooLarge
    );
    assert!(actor.intake.take(1).is_empty());
    request(&mut actor, HooksRequestPayload::StopServer)
        .await
        .unwrap();
}

#[tokio::test]
async fn failed_rebind_keeps_endpoint_and_start_failure_leaves_server_running() {
    let (_dir, mut actor, _id) = fixture().await;
    let previous = actor.registry.get_endpoint().await.unwrap();
    let generation = actor.listener.as_ref().unwrap().generation;
    let occupied = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = HookEndpoint {
        address: occupied.local_addr().unwrap().to_string(),
    };
    assert!(
        request(
            &mut actor,
            HooksRequestPayload::SetEndpoint {
                endpoint: endpoint.clone()
            }
        )
        .await
        .is_err()
    );
    assert_eq!(actor.registry.get_endpoint().await.unwrap(), previous);
    assert_eq!(actor.listener.as_ref().unwrap().generation, generation);
    request(&mut actor, HooksRequestPayload::StopServer)
        .await
        .unwrap();
    request(&mut actor, HooksRequestPayload::SetEndpoint { endpoint })
        .await
        .unwrap();
    assert!(
        request(&mut actor, HooksRequestPayload::StartServer)
            .await
            .is_err()
    );
    assert!(actor.running && actor.listener.is_none());
    assert!(matches!(
        request(&mut actor, HooksRequestPayload::DiscoverSources)
            .await
            .unwrap(),
        HooksResponse::Discovery {
            discovery: HookDiscovery::Unavailable
        }
    ));
    request(&mut actor, HooksRequestPayload::StopServer)
        .await
        .unwrap();
}

fn signature(body: &[u8]) -> String {
    let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(b"fixture-secret").unwrap();
    mac.update(body);
    let digest = mac.finalize().into_bytes();
    format!(
        "sha256={}",
        digest
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    )
}

async fn deliver(
    actor: &mut Actor,
    id: SpectaUuid,
    body: &str,
    event: &str,
    signature: Option<&str>,
) -> reqwest::StatusCode {
    let address = actor.listener.as_ref().unwrap().address;
    let mut request = reqwest::Client::new()
        .post(format!("http://{address}/hooks/{}", id.0))
        .header("x-github-event", event)
        .header("x-github-delivery", "00000000-0000-4000-8000-000000000042")
        .body(body.to_owned());
    if let Some(signature) = signature {
        request = request.header("x-hub-signature-256", signature);
    }
    tokio::time::timeout(Duration::from_secs(20), async {
        let mut response = Box::pin(request.send());
        tokio::select! {
            result = &mut response => result.unwrap().status(),
            incoming = actor.offer_rx.recv() => {
                actor.intake.accept(incoming.unwrap());
                response.await.unwrap().status()
            }
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn signed_delivery_and_nonqualifying_inputs() {
    let (dir, mut actor, id) = fixture().await;
    let body = r#"{"action":"opened","number":42,"repository":{"full_name":"owner/repo"},"pull_request":{"title":"body-marker-7dc9c8d6","html_url":"https://example.invalid/42"}}"#;
    let signed = signature(body.as_bytes());
    assert_eq!(
        deliver(&mut actor, id, body, "pull_request", None).await,
        reqwest::StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        deliver(&mut actor, id, body, "pull_request", Some("sha256=wrong")).await,
        reqwest::StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        deliver(&mut actor, id, body, "ping", Some(&signed)).await,
        reqwest::StatusCode::NO_CONTENT
    );
    assert_eq!(
        deliver(&mut actor, id, body, "issues", Some(&signed)).await,
        reqwest::StatusCode::NO_CONTENT
    );
    let other_action = body.replace("opened", "closed");
    assert_eq!(
        deliver(
            &mut actor,
            id,
            &other_action,
            "pull_request",
            Some(&signature(other_action.as_bytes()))
        )
        .await,
        reqwest::StatusCode::NO_CONTENT
    );
    let other_repo = body.replace("owner/repo", "owner/other");
    assert_eq!(
        deliver(
            &mut actor,
            id,
            &other_repo,
            "pull_request",
            Some(&signature(other_repo.as_bytes()))
        )
        .await,
        reqwest::StatusCode::NO_CONTENT
    );
    assert!(actor.intake.take(10).is_empty());
    let source = actor.intake.subscribe().borrow().sources[&id].clone();
    assert_eq!(
        deliver(&mut actor, id, body, "pull_request", Some(&signed)).await,
        reqwest::StatusCode::NO_CONTENT
    );
    let receipts = actor.intake.take(10);
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].source_version, source.version);
    assert_eq!(receipts[0].delivery_id, "00000000-0000-4000-8000-000000000042");
    request(&mut actor, HooksRequestPayload::DisableSource { id })
        .await
        .unwrap();
    assert_eq!(
        deliver(&mut actor, id, body, "pull_request", Some(&signed)).await,
        reqwest::StatusCode::NOT_FOUND
    );
    request(&mut actor, HooksRequestPayload::EnableSource { id })
        .await
        .unwrap();
    request(
        &mut actor,
        HooksRequestPayload::RemoveSecret {
            secret_ref: "fixture-ref".into(),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        deliver(&mut actor, id, body, "pull_request", Some(&signed)).await,
        reqwest::StatusCode::NOT_FOUND
    );
    assert!(actor.intake.take(10).is_empty());
    request(&mut actor, HooksRequestPayload::StopServer)
        .await
        .unwrap();
    let secret_request = HooksRequestPayload::SupplySecret {
        secret_ref: "fixture-ref".into(),
        secret: Zeroizing::new("fixture-secret".into()),
    };
    assert!(!format!("{secret_request:?}").contains("fixture-secret"));
    for entry in std::fs::read_dir(dir.path()).unwrap() {
        let path = entry.unwrap().path();
        if path.is_file() {
            let bytes = std::fs::read(path).unwrap();
            assert!(
                !bytes
                    .windows(b"body-marker-7dc9c8d6".len())
                    .any(|window| window == b"body-marker-7dc9c8d6")
            );
            assert!(
                !bytes
                    .windows(b"fixture-secret".len())
                    .any(|window| window == b"fixture-secret")
            );
        }
    }
}

const BODY: &str = r#"{"action":"opened","number":42,"repository":{"full_name":"owner/repo"},"pull_request":{"title":"title","html_url":"https://example.invalid/42"}}"#;

fn pending_delivery(actor: &Actor, id: SpectaUuid) -> tokio::task::JoinHandle<reqwest::StatusCode> {
    let address = actor.listener.as_ref().unwrap().address;
    tokio::spawn(async move {
        reqwest::Client::new()
            .post(format!("http://{address}/hooks/{}", id.0))
            .header("x-github-event", "pull_request")
            .header("x-github-delivery", "00000000-0000-4000-8000-000000000042")
            .header("x-hub-signature-256", signature(BODY.as_bytes()))
            .body(BODY)
            .send()
            .await
            .unwrap()
            .status()
    })
}

#[tokio::test]
async fn listener_reports_full_closed_and_stale() {
    let (_dir, mut actor, id) = fixture().await;
    let generation = actor.listener.as_ref().unwrap().generation;
    let source = actor.intake.subscribe().borrow().sources[&id].clone();
    for _ in 0..64 {
        assert_eq!(
            offer(&mut actor, &source, generation, receipt(&source)).await,
            HookOfferOutcome::Accepted
        );
    }
    let signed = signature(BODY.as_bytes());
    assert_eq!(
        deliver(&mut actor, id, BODY, "pull_request", Some(&signed)).await,
        reqwest::StatusCode::SERVICE_UNAVAILABLE
    );
    actor.intake.take(64);
    let response = pending_delivery(&actor, id);
    let pending = tokio::time::timeout(Duration::from_secs(10), actor.offer_rx.recv())
        .await
        .unwrap()
        .unwrap();
    request(&mut actor, HooksRequestPayload::DisableSource { id })
        .await
        .unwrap();
    actor.intake.accept(pending);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(10), response)
            .await
            .unwrap()
            .unwrap(),
        reqwest::StatusCode::CONFLICT
    );
    assert!(actor.intake.take(1).is_empty());
    request(&mut actor, HooksRequestPayload::EnableSource { id })
        .await
        .unwrap();
    let response = pending_delivery(&actor, id);
    let pending = tokio::time::timeout(Duration::from_secs(10), actor.offer_rx.recv())
        .await
        .unwrap()
        .unwrap();
    actor.intake.stop();
    actor.intake.accept(pending);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(10), response)
            .await
            .unwrap()
            .unwrap(),
        reqwest::StatusCode::SERVICE_UNAVAILABLE
    );
    request(&mut actor, HooksRequestPayload::StopServer)
        .await
        .unwrap();
}

#[tokio::test]
async fn stop_fails_an_unanswered_in_flight_offer() {
    let (_dir, mut actor, id) = fixture().await;
    let response = pending_delivery(&actor, id);
    tokio::time::timeout(Duration::from_secs(10), async {
        while actor.offer_rx.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        request(&mut actor, HooksRequestPayload::StopServer)
            .await
            .unwrap(),
        HooksResponse::Success
    ));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(10), response)
            .await
            .unwrap()
            .unwrap(),
        reqwest::StatusCode::SERVICE_UNAVAILABLE
    );
    assert!(actor.intake.take(1).is_empty());
}

#[tokio::test]
async fn superseded_listener_returns_unavailable() {
    let (_dir, mut actor, id) = fixture().await;
    let generation = actor.listener.as_ref().unwrap().generation;
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = socket.local_addr().unwrap();
    let handle = super::super::listener::serve_hooks_listener(
        socket,
        generation - 1,
        actor.intake.subscribe(),
        actor.offer_tx.clone(),
    );
    let response = tokio::time::timeout(
        Duration::from_secs(10),
        reqwest::Client::new()
            .post(format!("http://{address}/hooks/{}", id.0))
            .header("x-github-event", "pull_request")
            .header("x-github-delivery", "00000000-0000-4000-8000-000000000042")
            .header("x-hub-signature-256", signature(BODY.as_bytes()))
            .body(BODY)
            .send(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
    assert!(actor.offer_rx.try_recv().is_err());
    let _ = handle.shutdown.send(());
    tokio::time::timeout(Duration::from_secs(10), handle.task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    request(&mut actor, HooksRequestPayload::StopServer)
        .await
        .unwrap();
}

async fn raw_delivery(
    actor: &mut Actor,
    id: SpectaUuid,
    body: std::sync::Arc<Vec<u8>>,
    length: usize,
    chunked: bool,
    headers_only: bool,
    signed: &str,
) -> u16 {
    let address = actor.listener.as_ref().unwrap().address;
    let socket = tokio::time::timeout(Duration::from_secs(10), tokio::net::TcpStream::connect(address))
        .await
        .unwrap()
        .unwrap();
    let (reader, mut writer) = socket.into_split();
    let framing = if chunked {
        "Transfer-Encoding: chunked\r\n".to_owned()
    } else {
        format!("Content-Length: {length}\r\n")
    };
    let headers = format!(
        "POST /hooks/{} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n{framing}x-github-event: pull_request\r\nx-github-delivery: 00000000-0000-4000-8000-000000000042\r\nx-hub-signature-256: {signed}\r\n\r\n",
        id.0,
    );
    let sender = tokio::spawn(async move {
        async {
            if writer.write_all(headers.as_bytes()).await.is_err() || headers_only {
                return;
            }
            if chunked && length > crate::limits::RECEIPT_SIZE_LIMIT_BYTES as usize {
                // No bytes follow the byte that trips the limit, so the server
                // need not close with unread chunk framing in its receive queue.
                let prefix = format!("{length:x}\r\n");
                if writer.write_all(prefix.as_bytes()).await.is_ok() {
                    let _ = writer.write_all(&body[..length]).await;
                }
            } else if chunked {
                for part in body[..length].chunks(64 * 1024) {
                    let prefix = format!("{:x}\r\n", part.len());
                    if writer.write_all(prefix.as_bytes()).await.is_err()
                        || writer.write_all(part).await.is_err()
                        || writer.write_all(b"\r\n").await.is_err()
                    {
                        return;
                    }
                }
                let _ = writer.write_all(b"0\r\n\r\n").await;
            } else {
                let _ = writer.write_all(&body[..length]).await;
            }
        }
        .await;
        // Keep the write direction open even after an error or a headers-only
        // request, until the reader has received the response.
        std::future::pending::<()>().await;
        drop(writer);
    });
    let status = tokio::time::timeout(Duration::from_secs(180), async {
        let mut reader = BufReader::new(reader);
        let mut line = String::new();
        let response = async {
            reader.read_line(&mut line).await.unwrap();
            assert!(
                !line.is_empty(),
                "missing status: chunked={chunked}, length={length}, headers_only={headers_only}"
            );
            line.split_whitespace()
                .nth(1)
                .unwrap()
                .parse::<u16>()
                .unwrap()
        };
        tokio::pin!(response);
        tokio::select! {
            status = &mut response => status,
            incoming = actor.offer_rx.recv() => {
                actor.intake.accept(incoming.unwrap());
                response.await
            }
        }
    })
    .await
    .unwrap();
    sender.abort();
    let _ = sender.await;
    status
}

#[tokio::test]
async fn raw_body_limit_for_declared_and_chunked_transfers() {
    let (_dir, mut actor, id) = fixture().await;
    let limit = crate::limits::RECEIPT_SIZE_LIMIT_BYTES as usize;
    let prefix = format!("{},\"padding\":\"", &BODY[..BODY.len() - 1]);
    let suffix = "\"}";
    let mut body = Vec::with_capacity(limit + 1);
    body.extend_from_slice(prefix.as_bytes());
    body.resize(limit - suffix.len(), b'x');
    body.extend_from_slice(suffix.as_bytes());
    assert!(body.len() == limit);
    let exact_signature = signature(&body);
    body.push(b' ');
    let oversized_signature = signature(&body);
    let body = std::sync::Arc::new(body);
    for chunked in [false, true] {
        assert_eq!(
            raw_delivery(&mut actor, id, body.clone(), limit, chunked, false, &exact_signature).await,
            204
        );
        let receipts = actor.intake.take(2);
        assert_eq!(receipts.len(), 1);
        assert_eq!(receipts[0].pull_request_number, 42);
        assert_eq!(
            raw_delivery(
                &mut actor,
                id,
                body.clone(),
                limit + 1,
                chunked,
                !chunked,
                &oversized_signature
            )
            .await,
            413
        );
        assert!(actor.intake.take(1).is_empty());
    }
    request(&mut actor, HooksRequestPayload::StopServer)
        .await
        .unwrap();
}
