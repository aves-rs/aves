//! Public Feeds data contracts and local input validation.

use aves::utils::uuid::SpectaUuid;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use specta::Type;
use url::Url;

use super::error::FeedsError;

pub const FEEDS_MIN_INTERVAL_SECONDS: u32 = 60;
pub const FEEDS_DEFAULT_INTERVAL_SECONDS: u32 = 900;
pub const FEEDS_DEFAULT_RETENTION_DAYS: u32 = 30;
pub const FEEDS_ITEM_PAGE_MAX: u32 = 200;

/// Retention clock for an artifact.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RetentionPolicy {
    Forever,
    AfterStorageDays { days: u32 },
    AfterMarkReadDays { days: u32 },
}

impl Default for RetentionPolicy {
    fn default() -> Self {
        Self::AfterMarkReadDays {
            days: FEEDS_DEFAULT_RETENTION_DAYS,
        }
    }
}

/// Independent policies for the three retained artifacts.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize, Type, JsonSchema)]
pub struct FeedRetention {
    pub raw: RetentionPolicy,
    pub html: RetentionPolicy,
    pub markdown: RetentionPolicy,
}

/// Optional article enrichment stages.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize, Type, JsonSchema)]
pub struct FeedEnrichment {
    pub full_text: bool,
    pub markdown: bool,
}

/// Persisted feed configuration and polling status.
#[derive(Debug, Clone, Serialize, Deserialize, Type, JsonSchema)]
pub struct FeedRecord {
    pub id: SpectaUuid,
    pub url: String,
    /// Title resolved from the feed, if present.
    pub title: Option<String>,
    pub interval_seconds: u32,
    pub enabled: bool,
    pub enrichment: FeedEnrichment,
    pub retention: FeedRetention,
    pub initialized: bool,
    pub next_poll_at: Option<i64>,
    pub consecutive_failures: u32,
    pub backoff_until: Option<i64>,
    pub last_outcome: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
}

/// Input to create a feed. An omitted enabled value means enabled.
#[derive(Debug, Clone, Serialize, Deserialize, Type, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NewFeed {
    pub url: String,
    pub interval_seconds: Option<u32>,
    pub enabled: Option<bool>,
    pub enrichment: FeedEnrichment,
    pub retention: Option<FeedRetention>,
}

/// Fields that can be changed without replacing a feed's identity.
#[derive(Debug, Clone, Serialize, Deserialize, Type, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EditFeed {
    pub url: Option<String>,
    pub interval_seconds: Option<u32>,
    pub enrichment: Option<FeedEnrichment>,
    pub retention: Option<FeedRetention>,
}

/// Discoverable item metadata and retained-artifact availability.
#[derive(Debug, Clone, Serialize, Deserialize, Type, JsonSchema)]
pub struct FeedItemSummary {
    pub id: SpectaUuid,
    pub feed_id: SpectaUuid,
    pub title: Option<String>,
    pub url: Option<String>,
    pub published_at: Option<i64>,
    pub first_seen_at: i64,
    pub read_at: Option<i64>,
    pub has_raw: bool,
    pub has_html: bool,
    pub has_markdown: bool,
}

/// Item metadata and untrusted retained artifacts.
#[derive(Debug, Clone, Serialize, Deserialize, Type, JsonSchema)]
pub struct FeedItemDetail {
    pub summary: FeedItemSummary,
    /// Summary embedded in the feed entry, distinct from item metadata.
    pub summary_text: Option<String>,
    /// Body embedded in the feed entry, not the retained XML snapshot.
    pub body_raw: Option<String>,
    /// Extracted linked-article HTML.
    pub body_html: Option<String>,
    /// Converted linked-article Markdown.
    pub body_markdown: Option<String>,
    pub html: Option<String>,
    pub markdown: Option<String>,
    pub raw_xml: Option<Vec<u8>>,
}

/// Feeds-owned configuration in a Flow source trigger.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FeedsTriggerConfig {
    pub feed_id: SpectaUuid,
}

/// Validate the URL syntax; destination address policy is enforced at fetch time.
pub fn validate_feed_url(raw: &str) -> Result<Url, FeedsError> {
    let invalid = || FeedsError::InvalidUrl {
        reason: "URL must be absolute HTTPS with a host and no userinfo".into(),
    };
    let url = Url::parse(raw).map_err(|_| invalid())?;
    // Parsing normalizes empty userinfo away, so check the original authority too.
    let authority = raw
        .split_once("://")
        .map(|(_, rest)| rest.split(['/', '?', '#']).next().unwrap_or(""));
    if url.scheme() != "https"
        || !url.has_host()
        || !url.username().is_empty()
        || url.password().is_some()
        || authority.is_some_and(|authority| authority.contains('@'))
    {
        return Err(invalid());
    }
    Ok(url)
}

fn validate_settings(
    interval: Option<u32>,
    enrichment: Option<&FeedEnrichment>,
    retention: Option<&FeedRetention>,
) -> Result<(), FeedsError> {
    let invalid = |reason: &str| FeedsError::InvalidSettings { reason: reason.into() };
    if interval.is_some_and(|seconds| seconds < FEEDS_MIN_INTERVAL_SECONDS) {
        return Err(invalid("poll interval must be at least 60 seconds"));
    }
    if enrichment.is_some_and(|settings| settings.markdown && !settings.full_text) {
        return Err(invalid("markdown requires full text"));
    }
    if let Some(retention) = retention {
        for policy in [retention.raw, retention.html, retention.markdown] {
            if matches!(
                policy,
                RetentionPolicy::AfterStorageDays { days: 0 } | RetentionPolicy::AfterMarkReadDays { days: 0 }
            ) {
                return Err(invalid("retention days must be positive"));
            }
        }
    }
    Ok(())
}

impl NewFeed {
    /// Validate the supplied settings before applying defaults.
    pub fn validate(&self) -> Result<(), FeedsError> {
        validate_feed_url(&self.url)?;
        validate_settings(self.interval_seconds, Some(&self.enrichment), self.retention.as_ref())
    }
}

impl EditFeed {
    /// Validate supplied fields; the caller must also validate merged settings.
    pub fn validate(&self) -> Result<(), FeedsError> {
        if let Some(url) = &self.url {
            validate_feed_url(url)?;
        }
        validate_settings(self.interval_seconds, self.enrichment.as_ref(), self.retention.as_ref())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn new_feed() -> NewFeed {
        NewFeed {
            url: "https://example.org/feed".into(),
            interval_seconds: Some(83),
            enabled: None,
            enrichment: FeedEnrichment {
                full_text: true,
                markdown: true,
            },
            retention: None,
        }
    }

    #[test]
    fn url_validation_requires_https_host_and_no_userinfo() {
        for raw in [
            "http://example.org/",
            "/feed",
            "https://",
            "https://user@example.org/",
            "https://:pass@example.org/",
            "https://@example.org/",
        ] {
            assert!(validate_feed_url(raw).is_err(), "{raw}");
        }
        assert!(validate_feed_url("https://example.org:8443/feed?q=2").is_ok());
    }

    #[test]
    fn validates_create_and_edit_settings() {
        let mut feed = new_feed();
        assert!(feed.validate().is_ok());
        feed.interval_seconds = Some(59);
        assert!(feed.validate().is_err());
        feed.interval_seconds = Some(60);
        feed.enrichment.full_text = false;
        assert!(feed.validate().is_err());
        feed.enrichment.markdown = false;
        feed.retention = Some(FeedRetention {
            raw: RetentionPolicy::Forever,
            html: RetentionPolicy::AfterStorageDays { days: 7 },
            markdown: RetentionPolicy::AfterMarkReadDays { days: 0 },
        });
        assert!(feed.validate().is_err());
        let edit = EditFeed {
            url: None,
            interval_seconds: Some(73),
            enrichment: None,
            retention: None,
        };
        assert!(edit.validate().is_ok());
        let invalid_edit = EditFeed {
            enrichment: Some(FeedEnrichment {
                full_text: false,
                markdown: true,
            }),
            ..edit
        };
        assert!(invalid_edit.validate().is_err());
    }

    #[test]
    fn trigger_config_rejects_unknown_fields() {
        let value = serde_json::json!({"feed_id": "12345678-1234-4234-8234-123456789abc", "extra": true});
        assert!(serde_json::from_value::<FeedsTriggerConfig>(value).is_err());
        assert_eq!(
            RetentionPolicy::default(),
            RetentionPolicy::AfterMarkReadDays { days: 30 }
        );
    }
}
