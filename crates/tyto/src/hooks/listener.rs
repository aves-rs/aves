//! Bounded, authenticated webhook ingress. The actor owns receipt admission.

use std::{sync::Arc, time::Duration};

use aves::utils::uuid::SpectaUuid;
use axum::{
    Router,
    body::Bytes,
    extract::{DefaultBodyLimit, FromRequest, Path, Request, State},
    http::{
        HeaderMap, StatusCode,
        header::{CONTENT_LENGTH, CONTENT_TYPE},
    },
    routing::post,
};
use hmac::{Hmac, KeyInit, Mac};
use serde::Deserialize;
use sha2::Sha256;
use tokio::{
    net::TcpListener,
    sync::{Semaphore, mpsc, oneshot, watch},
    task::JoinHandle,
};

use super::{
    intake::{HookOffer, HookOfferOutcome, PublishedSnapshot},
    types::{HookEventKind, HookReceipt},
};
use crate::limits::RECEIPT_SIZE_LIMIT_BYTES;

const IN_FLIGHT: usize = 4;
const BODY_DEADLINE: Duration = Duration::from_secs(30);
const OFFER_DEADLINE: Duration = Duration::from_secs(30);
const DELIVERY_PREFIX: &str = "/hooks/";

/// Returns the delivery path for a source. Configure the webhook to send application/json.
pub fn hooks_delivery_path(source_id: SpectaUuid) -> String {
    format!("{DELIVERY_PREFIX}{}", source_id.0)
}

#[derive(Clone)]
struct ListenerState {
    generation: u64,
    snapshot: watch::Receiver<Arc<PublishedSnapshot>>,
    offers: mpsc::Sender<HookOffer>,
    slots: Arc<Semaphore>,
}

pub(super) struct HookListenerHandle {
    pub(super) shutdown: oneshot::Sender<()>,
    pub(super) task: JoinHandle<std::io::Result<()>>,
}

pub(super) fn build_hooks_router(
    generation: u64,
    snapshot: watch::Receiver<Arc<PublishedSnapshot>>,
    offers: mpsc::Sender<HookOffer>,
) -> Router {
    let state = ListenerState {
        generation,
        snapshot,
        offers,
        slots: Arc::new(Semaphore::new(IN_FLIGHT)),
    };
    Router::new()
        .route(&format!("{DELIVERY_PREFIX}{{source_id}}"), post(delivery))
        .layer(DefaultBodyLimit::max(RECEIPT_SIZE_LIMIT_BYTES as usize))
        .with_state(state)
}

pub(super) fn serve_hooks_listener(
    listener: TcpListener,
    generation: u64,
    snapshot: watch::Receiver<Arc<PublishedSnapshot>>,
    offers: mpsc::Sender<HookOffer>,
) -> HookListenerHandle {
    let router = build_hooks_router(generation, snapshot, offers);
    let (shutdown, receive) = oneshot::channel();
    let task = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async {
                let _ = receive.await;
            })
            .await
    });
    HookListenerHandle { shutdown, task }
}

#[derive(Deserialize)]
struct Payload {
    action: Option<String>,
    repository: Option<Repository>,
    number: Option<u32>,
    pull_request: Option<PullRequest>,
}

#[derive(Deserialize)]
struct Repository {
    full_name: String,
}

#[derive(Deserialize)]
struct PullRequest {
    title: String,
    html_url: String,
}

fn single_header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?.to_str().ok()?;
    if values.next().is_some() { None } else { Some(value) }
}

fn verify(secret: &[u8], signature: &str, body: &[u8]) -> bool {
    let Some(hex) = signature.strip_prefix("sha256=") else {
        return false;
    };
    if hex.len() != 64 {
        return false;
    }
    let mut tag = [0u8; 32];
    for (pair, byte) in hex.as_bytes().as_chunks::<2>().0.iter().zip(tag.iter_mut()) {
        let digit = |c: u8| match c {
            b'0'..=b'9' => Some(c - b'0'),
            b'a'..=b'f' => Some(c - b'a' + 10),
            b'A'..=b'F' => Some(c - b'A' + 10),
            _ => None,
        };
        let (Some(high), Some(low)) = (digit(pair[0]), digit(pair[1])) else {
            return false;
        };
        *byte = high * 16 + low;
    }
    let Ok(mut mac) = <Hmac<Sha256> as KeyInit>::new_from_slice(secret) else {
        return false;
    };
    mac.update(body);
    mac.verify_slice(&tag).is_ok()
}

async fn delivery(State(state): State<ListenerState>, Path(id): Path<uuid::Uuid>, request: Request) -> StatusCode {
    let source_id = SpectaUuid(id);
    let snapshot = state.snapshot.borrow().clone();
    if !snapshot.accepting || snapshot.generation != Some(state.generation) {
        return StatusCode::SERVICE_UNAVAILABLE;
    }
    let Some((source, secret)) = snapshot
        .sources
        .get(&source_id)
        .filter(|source| source.available)
        .and_then(|source| source.secret.as_ref().map(|secret| (source, secret)))
    else {
        return StatusCode::NOT_FOUND;
    };
    let Ok(_permit) = state.slots.try_acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE;
    };
    if request
        .headers()
        .get(CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .is_some_and(|length| length > RECEIPT_SIZE_LIMIT_BYTES)
    {
        return StatusCode::PAYLOAD_TOO_LARGE;
    }
    let headers = request.headers().clone();
    let body = match tokio::time::timeout(BODY_DEADLINE, Bytes::from_request(request, &state)).await {
        Err(_) => return StatusCode::REQUEST_TIMEOUT,
        Ok(Err(rejection)) => return rejection.status(),
        Ok(Ok(body)) => body,
    };
    let Some(signature) = single_header(&headers, "x-hub-signature-256") else {
        return StatusCode::UNAUTHORIZED;
    };
    if !verify(secret.as_slice(), signature, &body) {
        return StatusCode::UNAUTHORIZED;
    }
    if headers.get_all(CONTENT_TYPE).iter().any(|value| {
        value.to_str().ok().is_some_and(|value| {
            value
                .split(';')
                .next()
                .unwrap_or_default()
                .trim()
                .eq_ignore_ascii_case("application/x-www-form-urlencoded")
        })
    }) {
        return StatusCode::UNSUPPORTED_MEDIA_TYPE;
    }
    let Some(event) = single_header(&headers, "x-github-event") else {
        return StatusCode::BAD_REQUEST;
    };
    if event != "pull_request" {
        return StatusCode::NO_CONTENT;
    }
    let Ok(payload) = serde_json::from_slice::<Payload>(&body) else {
        return StatusCode::BAD_REQUEST;
    };
    if payload.action.as_deref() != Some("opened")
        || !source
            .event_filter
            .kinds
            .contains(&HookEventKind::PullRequestOpened)
    {
        return StatusCode::NO_CONTENT;
    }
    let Some(repository) = payload.repository else {
        return StatusCode::BAD_REQUEST;
    };
    if !repository
        .full_name
        .eq_ignore_ascii_case(&source.repository)
    {
        return StatusCode::NO_CONTENT;
    }
    let (Some(number), Some(pr), Some(delivery_id)) = (
        payload.number,
        payload.pull_request,
        single_header(&headers, "x-github-delivery"),
    ) else {
        return StatusCode::BAD_REQUEST;
    };
    // Delivery identities are UUIDs; never forward arbitrary header data.
    if uuid::Uuid::parse_str(delivery_id).is_err() {
        return StatusCode::BAD_REQUEST;
    }
    let receipt = HookReceipt {
        source_id,
        source_version: source.version,
        delivery_id: delivery_id.to_owned(),
        event_kind: HookEventKind::PullRequestOpened,
        repository: repository.full_name,
        pull_request_number: number,
        pull_request_title: pr.title,
        pull_request_url: pr.html_url,
    };
    match tokio::time::timeout(
        OFFER_DEADLINE,
        HookOffer::send(
            &state.snapshot,
            &state.offers,
            state.generation,
            source_id,
            source.version,
            source.secret_generation,
            receipt,
        ),
    )
    .await
    {
        Ok(HookOfferOutcome::Accepted) => StatusCode::NO_CONTENT,
        Ok(HookOfferOutcome::ReceiptTooLarge) => StatusCode::PAYLOAD_TOO_LARGE,
        Ok(HookOfferOutcome::SourceChanged) => StatusCode::CONFLICT,
        Ok(HookOfferOutcome::IntakeFull | HookOfferOutcome::IntakeClosed) => StatusCode::SERVICE_UNAVAILABLE,
        Err(_) => StatusCode::GATEWAY_TIMEOUT,
    }
}

#[cfg(test)]
mod tests;
