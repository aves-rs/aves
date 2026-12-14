//! Typed Feeds requests and responses.

use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

use aves::bus::BusRpcContext;
use aves::utils::uuid::SpectaUuid;

use super::domain::FeedsDomain;
use super::error::FeedsError;
use super::types::{EditFeed, FeedItemDetail, FeedItemSummary, FeedRecord, NewFeed};

/// Internal actor envelope for a Feeds request and its reply.
pub(super) struct FeedsRequest {
    pub(super) payload: FeedsRequestPayload,
    pub(super) reply_to: oneshot::Sender<Result<FeedsResponse, FeedsError>>,
}

/// Public Feeds operations and internal trigger-inventory notification.
#[aves::bus_requests(marker = FeedsDomain, context = BusRpcContext, root_error = FeedsError, domain_error = FeedsError)]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum FeedsRequestPayload {
    /// Start the Feeds runtime.
    #[operation(name = "startServer", kind = "mutation", response = SuccessOutput, response_variant = "Success")]
    StartServer,
    /// Stop the Feeds runtime.
    #[operation(name = "stopServer", kind = "mutation", response = SuccessOutput, response_variant = "Success")]
    StopServer,
    /// Create a feed.
    #[operation(name = "createFeed", kind = "mutation", response = FeedOutput, response_variant = "Feed")]
    CreateFeed { input: NewFeed },
    /// List feeds.
    #[operation(name = "listFeeds", kind = "query", response = FeedsOutput, response_variant = "Feeds")]
    ListFeeds,
    /// Edit a feed without replacing its identity.
    #[operation(name = "editFeed", kind = "mutation", response = FeedOutput, response_variant = "Feed")]
    EditFeed { id: SpectaUuid, input: EditFeed },
    /// Enable or disable polling for a feed.
    #[operation(name = "setFeedEnabled", kind = "mutation", response = SuccessOutput, response_variant = "Success")]
    SetFeedEnabled { id: SpectaUuid, enabled: bool },
    /// Delete a feed and its retained data.
    #[operation(name = "deleteFeed", kind = "mutation", response = SuccessOutput, response_variant = "Success")]
    DeleteFeed { id: SpectaUuid },
    /// Request a normal immediate poll.
    #[operation(name = "refreshFeed", kind = "mutation", response = SuccessOutput, response_variant = "Success")]
    RefreshFeed { id: SpectaUuid },
    /// List a page of retained feed items.
    #[operation(name = "listFeedItems", kind = "query", response = ItemsOutput, response_variant = "Items")]
    ListFeedItems {
        feed_id: SpectaUuid,
        offset: u32,
        limit: u32,
    },
    /// Read an item and its retained, untrusted artifacts without changing read state.
    #[operation(name = "readFeedItem", kind = "query", response = ItemOutput, response_variant = "Item")]
    ReadFeedItem { item_id: SpectaUuid },
    /// Mark an item read.
    #[operation(name = "markFeedItemRead", kind = "mutation", response = SuccessOutput, response_variant = "Success")]
    MarkFeedItemRead { item_id: SpectaUuid },
    /// Mark an item unread.
    #[operation(name = "markFeedItemUnread", kind = "mutation", response = SuccessOutput, response_variant = "Success")]
    MarkFeedItemUnread { item_id: SpectaUuid },
    /// Refresh the candidate inventory after a Flow trigger change.
    #[serde(skip)]
    TriggersChanged,
}

/// Results of Feeds operations.
#[aves::bus_responses]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum FeedsResponse {
    Feed { feed: FeedRecord },
    Feeds { feeds: Vec<FeedRecord> },
    Items { items: Vec<FeedItemSummary> },
    Item { item: FeedItemDetail },
    Success,
}

/// Notifications for newly stored feed items, independent of Flow dispatch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum FeedsBroadcast {
    /// The new item is readable and any requested enrichment has settled.
    FeedItemReceived { feed_id: SpectaUuid, item_id: SpectaUuid },
    /// Requested enrichment failed; the raw item remains available.
    FeedItemEnrichmentFailed {
        feed_id: SpectaUuid,
        item_id: SpectaUuid,
        reason: FeedItemEnrichmentFailure,
    },
}

/// Stage at which requested article enrichment failed, without remote error text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FeedItemEnrichmentFailure {
    ArticleUrlUnavailable,
    ArticleFetchFailed,
    ArticleExtractionFailed,
    MarkdownConversionFailed,
    StorageFailed,
}
