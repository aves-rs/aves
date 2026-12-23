use std::{collections::HashMap, sync::Arc};

use hmac::Mac;
use tokio::sync::watch;
use zeroize::Zeroizing;

use super::*;
use crate::hooks::{intake::PublishedSource, types::HookEventFilter};

#[test]
fn github_signature_vector_and_strict_format() {
    let signature = "sha256=757107ea0eb2509fc211221cce984b8a37570b6d7586c22c46f4379c8b043e17";
    assert!(verify(b"It's a Secret to Everybody", signature, b"Hello, World!"));
    assert!(!verify(b"It's a Secret to Everybody", signature, b"Hello, world!"));
    assert!(!verify(b"secret", "sha1=0123", b"body"));
    assert!(!verify(b"secret", "sha256=xyz", b"body"));
}

#[tokio::test]
async fn loopback_intake_accepts_only_matching_opened_delivery() {
    let id = SpectaUuid(uuid::Uuid::new_v4());
    let source = PublishedSource {
        id,
        available: true,
        version: 1,
        secret_generation: 2,
        repository: "owner/repo".into(),
        event_filter: HookEventFilter {
            kinds: vec![HookEventKind::PullRequestOpened],
        },
        secret: Some(Arc::new(Zeroizing::new(b"fixture-secret".to_vec()))),
    };
    let (_publisher, snapshot) = watch::channel(Arc::new(PublishedSnapshot {
        generation: Some(3),
        accepting: true,
        sources: HashMap::from([(id, source)]),
    }));
    let (offers, mut receiver) = mpsc::channel::<HookOffer>(2);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let handle = serve_hooks_listener(listener, 3, snapshot, offers);
    let body = r#"{"action":"opened","number":42,"repository":{"full_name":"owner/repo"},"pull_request":{"title":"title","html_url":"https://example.invalid/pr/42"}}"#;
    let mut mac = <Hmac<Sha256> as hmac::KeyInit>::new_from_slice(b"fixture-secret").unwrap();
    mac.update(body.as_bytes());
    let digest = mac.finalize().into_bytes();
    let signature = format!(
        "sha256={}",
        digest
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    );
    let client = reqwest::Client::new();
    let url = format!("http://{address}{}", crate::hooks_delivery_path(id));
    let rejected = client
        .post(&url)
        .header("x-hub-signature", "sha1=0000")
        .header("x-github-event", "pull_request")
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(rejected.status(), StatusCode::UNAUTHORIZED);
    let ignored = client
        .post(&url)
        .header("x-hub-signature-256", &signature)
        .header("x-github-event", "ping")
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(ignored.status(), StatusCode::NO_CONTENT);
    let form_body = "payload=%7B%22action%22%3A%22opened%22%7D";
    let mut form_mac = <Hmac<Sha256> as hmac::KeyInit>::new_from_slice(b"fixture-secret").unwrap();
    form_mac.update(form_body.as_bytes());
    let form_signature = format!(
        "sha256={}",
        form_mac
            .finalize()
            .into_bytes()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    );
    for event in ["ping", "pull_request"] {
        let response = client
            .post(&url)
            .header("x-hub-signature-256", &form_signature)
            .header("x-github-event", event)
            .header("content-type", "Application/X-Www-Form-Urlencoded; charset=utf-8")
            .body(form_body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
        assert!(matches!(receiver.try_recv(), Err(mpsc::error::TryRecvError::Empty)));
    }
    let invalid = client
        .post(&url)
        .header("x-hub-signature-256", &signature)
        .header("x-github-event", "pull_request")
        .header("x-github-delivery", "not-a-uuid")
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
    assert!(matches!(receiver.try_recv(), Err(mpsc::error::TryRecvError::Empty)));
    let delivery_id = "ABCDEF01-2345-4678-9ABC-DEF012345678";
    let actor = tokio::spawn(async move {
        let offer = receiver.recv().await.unwrap();
        assert_eq!(offer.receipt.pull_request_number, 42);
        assert_eq!(offer.receipt.delivery_id, delivery_id);
        assert_eq!(offer.generation, 3);
        offer.reply_to.send(HookOfferOutcome::Accepted).unwrap();
    });
    let response = client
        .post(&url)
        .header("x-hub-signature-256", signature)
        .header("x-github-event", "pull_request")
        .header("x-github-delivery", delivery_id)
        .header("content-type", "application/json")
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    actor.await.unwrap();
    let _ = handle.shutdown.send(());
    handle.task.await.unwrap().unwrap();
}

#[tokio::test]
async fn superseded_listener_rejects_signed_delivery_without_offer() {
    let id = SpectaUuid(uuid::Uuid::new_v4());
    let source = PublishedSource {
        id,
        available: true,
        version: 1,
        secret_generation: 2,
        repository: "owner/repo".into(),
        event_filter: HookEventFilter {
            kinds: vec![HookEventKind::PullRequestOpened],
        },
        secret: Some(Arc::new(Zeroizing::new(b"fixture-secret".to_vec()))),
    };
    let (_publisher, snapshot) = watch::channel(Arc::new(PublishedSnapshot {
        generation: Some(4),
        accepting: true,
        sources: HashMap::from([(id, source)]),
    }));
    let (offers, mut receiver) = mpsc::channel::<HookOffer>(2);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let handle = serve_hooks_listener(listener, 3, snapshot, offers);
    let body = r#"{"action":"opened","number":42,"repository":{"full_name":"owner/repo"},"pull_request":{"title":"title","html_url":"https://example.invalid/pr/42"}}"#;
    let mut mac = <Hmac<Sha256> as hmac::KeyInit>::new_from_slice(b"fixture-secret").unwrap();
    mac.update(body.as_bytes());
    let digest = mac.finalize().into_bytes();
    let signature = format!(
        "sha256={}",
        digest
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    );
    let response = reqwest::Client::new()
        .post(format!("http://{address}/hooks/{}", id.0))
        .header("x-hub-signature-256", signature)
        .header("x-github-event", "pull_request")
        .header("x-github-delivery", uuid::Uuid::new_v4().to_string())
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(matches!(receiver.try_recv(), Err(mpsc::error::TryRecvError::Empty)));
    let _ = handle.shutdown.send(());
    handle.task.await.unwrap().unwrap();
}
