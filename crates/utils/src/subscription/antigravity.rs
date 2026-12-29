//! Account quota from the configured Antigravity CLI, independent of live sessions.

use std::process::Stdio;
use std::time::{Duration, SystemTime};

use agent_client_protocol::v1::schema::McpServer;
use aves::bus::BusRpcContext;
use aves::config::{GetConfigSectionInput, dispatch_get_config_section};
use aves::utils::time::system_time_to_rfc3339;
use corv::{
    DiscussAllowanceExtraWindow, DiscussAllowanceProjection, DiscussAllowanceWindow, DiscussAllowanceWindows,
    DiscussSettings,
};
use serde::Deserialize;
use tokio::io::AsyncReadExt;
use tokio::process::Command;
use tokio::time::timeout;

const RUNTIME: &str = "antigravity-acp";
const LIMIT: u64 = 256 * 1024;

/// Replace only the anonymous observation, and only on a usable CLI response.
pub(super) async fn refresh(context: &BusRpcContext, entries: &mut Vec<DiscussAllowanceProjection>) {
    let Ok(Some(windows)) = timeout(Duration::from_secs(10), read(context)).await else {
        return;
    };
    entries.retain(|entry| entry.provider != "antigravity" || entry.account.is_some());
    entries.push(DiscussAllowanceProjection {
        provider: "antigravity".into(),
        display_provider: RUNTIME.into(),
        api_provider: Some("google".into()),
        account: None,
        account_info: None,
        fetched_at: Some(system_time_to_rfc3339(SystemTime::now())),
        stale: None,
        error: None,
        error_class: None,
        windows: Some(windows),
        pools: None,
        saved_resets: None,
    });
}

async fn read(context: &BusRpcContext) -> Option<DiscussAllowanceWindows> {
    let section = dispatch_get_config_section(
        context,
        GetConfigSectionInput {
            section: "discuss".into(),
        },
    )
    .await
    .ok()?;
    let settings: DiscussSettings = serde_json::from_value(section.value).ok()?;
    let mut child = usage_command(&settings)?
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .ok()?;
    let mut bytes = Vec::new();
    child
        .stdout
        .take()?
        .take(LIMIT + 1)
        .read_to_end(&mut bytes)
        .await
        .ok()?;
    if bytes.len() > LIMIT as usize || !child.wait().await.ok()?.success() {
        return None;
    }
    parse(&bytes)
}

fn usage_command(settings: &DiscussSettings) -> Option<Command> {
    let McpServer::Stdio(server) = settings.agents.get(RUNTIME)?.server() else {
        return None;
    };
    // Preserve launcher prefixes, but never pass ACP-only arguments to usage.
    let acp = server.args.iter().position(|arg| arg == "acp")?;
    let mut command = Command::new(&server.command);
    command
        .args(&server.args[..acp])
        .args(["usage", "--json"])
        .envs(server.env.iter().map(|var| (&var.name, &var.value)));
    Some(command)
}

#[derive(Deserialize)]
struct Reply {
    command: UsageCommand,
}

#[derive(Deserialize)]
struct UsageCommand {
    name: String,
    data: Quota,
}

#[derive(Deserialize)]
struct Quota {
    groups: Vec<Group>,
}

#[derive(Deserialize)]
struct Group {
    name: String,
    buckets: Vec<Bucket>,
}

#[derive(Deserialize)]
struct Bucket {
    id: String,
    window: String,
    remaining_fraction: Option<f64>,
    reset_time: Option<String>,
}

fn parse(bytes: &[u8]) -> Option<DiscussAllowanceWindows> {
    let reply: Reply = serde_json::from_slice(bytes).ok()?;
    if reply.command.name != "usage" {
        return None;
    }
    let mut extra = Vec::new();
    for group in reply.command.data.groups {
        for bucket in group.buckets {
            let Some(remaining) = bucket
                .remaining_fraction
                .filter(|n| (0.0..=1.0).contains(n))
            else {
                continue;
            };
            let minutes = match bucket.window.as_str() {
                "5h" => 300,
                "weekly" => 10080,
                _ => continue,
            };
            extra.push(DiscussAllowanceExtraWindow {
                id: Some(bucket.id),
                title: Some(format!("{} {}", group.name, bucket.window)),
                window: Some(DiscussAllowanceWindow {
                    used_percent: (1.0 - remaining) * 100.0,
                    raw_used_percent: None,
                    resets_at: bucket.reset_time,
                    window_minutes: Some(minutes),
                    window_kind: Some(bucket.window),
                    used_count: None,
                    total_count: None,
                }),
            });
        }
    }
    (!extra.is_empty()).then_some(DiscussAllowanceWindows {
        primary: None,
        secondary: None,
        tertiary: None,
        extra_rate_windows: Some(extra),
    })
}

#[cfg(test)]
mod tests {
    use super::{DiscussSettings, parse, usage_command};
    use serde_json::json;
    use std::ffi::OsStr;

    #[test]
    fn configured_launcher_and_environment_survive_without_acp_flags() {
        let settings: DiscussSettings = serde_json::from_value(json!({
            "agents": {"antigravity-acp": {
                "name": "antigravity-acp", "command": "/custom/launcher",
                "args": ["custom-agy", "acp", "--process-per-session"],
                "env": [{"name": "PROFILE", "value": "test"}]
            }}
        }))
        .unwrap();
        let command = usage_command(&settings).unwrap();
        let command = command.as_std();
        assert_eq!(command.get_program(), "/custom/launcher");
        assert!(command.get_args().eq(["custom-agy", "usage", "--json"]));
        assert_eq!(
            command.get_envs().next(),
            Some((OsStr::new("PROFILE"), Some(OsStr::new("test"))))
        );
        assert!(usage_command(&DiscussSettings::default()).is_none());
    }

    #[test]
    fn quota_uses_remaining_fraction_not_session_tokens() {
        let bytes = br#"{"usage":{"total_tokens":0},"command":{"name":"usage","data":{"groups":[
            {"name":"Gemini Models","buckets":[{"id":"gemini-weekly","window":"weekly",
                "remaining_fraction":0.75,"reset_time":"2027-01-03T17:58:17Z"}]},
            {"name":"Claude and GPT models","buckets":[{"id":"3p-5h","window":"5h","remaining_fraction":1}]}
        ]}}}"#;
        let windows = parse(bytes).unwrap().extra_rate_windows.unwrap();
        assert_eq!(windows.len(), 2);
        assert_eq!(windows[0].id.as_deref(), Some("gemini-weekly"));
        let weekly = windows[0].window.as_ref().unwrap();
        assert_eq!(weekly.used_percent, 25.0);
        assert_eq!(weekly.window_minutes, Some(10080));
        assert_eq!(weekly.resets_at.as_deref(), Some("2027-01-03T17:58:17Z"));
        assert_eq!(windows[1].id.as_deref(), Some("3p-5h"));
        let short = windows[1].window.as_ref().unwrap();
        assert_eq!(short.window_minutes, Some(300));
        assert_eq!(short.used_percent, 0.0);
        assert!(short.resets_at.is_none());
        assert!(parse(br#"{"usage":{"total_tokens":123}}"#).is_none());
        assert!(parse(br#"{"command":{"name":"usage","data":{"groups":[]}}}"#).is_none());
    }
}
