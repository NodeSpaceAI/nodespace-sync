//! A device's report to its workspace, and the level it declares on every request.
//!
//! Each device tells its workspace what it is: its Sync release, the wire levels it
//! speaks, the level it declares, its local shape level and the state of its local
//! upgrade. It does so through the workspace's `report_device` call when a session starts
//! and every few minutes while connected ([`REPORT_INTERVAL`]). The workspace keeps one
//! row per device and no content.
//!
//! The declared level is the device's local shape level, in the units of the workspace's
//! `typed_wire_level()`. It travels on every request to the workspace in the
//! [`DECLARED_LEVEL_HEADER`] request header: every client built by
//! [`workspace_client_builder`] carries it.
//!
//! A device whose local upgrade is under way or failed reports not ready and does not
//! sync ([`local_pause_detail`]): a half-upgraded database never pushes. It syncs again
//! once the upgrade has succeeded.
//!
//! Reporting never stops syncing. A report that is refused, or cannot be made, is logged
//! and tried again at the next interval. A workspace that refuses the device because its
//! person already holds the most devices a person may hold is answered with a device id
//! the person already has ([`Reporter`]).

use std::sync::Mutex;
use std::time::Duration;

use serde_json::{json, Value};
use tracing::{debug, warn};

use crate::typed_wire::{EDGE_LEVEL, REQUIRED_LEVEL};

/// The request header every request to the workspace carries: the device's declared level.
pub const DECLARED_LEVEL_HEADER: &str = "x-nodespace-declared-level";

/// How often a connected device reports. The workspace counts a device as active when it
/// has been seen in the last 30 days, so this is frequent enough to show a device is
/// connected without costing a request per edit.
pub const REPORT_INTERVAL: Duration = Duration::from_secs(5 * 60);

/// How long a report (or the read that picks an existing device id) may take.
const REPORT_TIMEOUT: Duration = Duration::from_secs(15);

/// The SQLSTATE the workspace answers when a person already holds the most devices a
/// person may hold and the report is for a new one.
const TOO_MANY_DEVICES: &str = "54000";

/// Where a device's local upgrade stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalUpgrade {
    /// No upgrade under way, and the last one (if any) succeeded.
    None,
    /// The local database is being upgraded.
    InProgress,
    /// The last local upgrade failed.
    Failed,
}

impl LocalUpgrade {
    /// The word the workspace stores.
    pub fn as_str(self) -> &'static str {
        match self {
            LocalUpgrade::None => "none",
            LocalUpgrade::InProgress => "in_progress",
            LocalUpgrade::Failed => "failed",
        }
    }
}

/// What this device's local database holds: its shape level and where its upgrade stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalShape {
    /// The local shape level, in the units of the workspace's `typed_wire_level()`.
    pub level: i64,
    pub upgrade: LocalUpgrade,
}

impl LocalShape {
    /// Ready to sync: no upgrade under way and none failed.
    pub fn is_ready(&self) -> bool {
        self.upgrade == LocalUpgrade::None
    }
}

/// The wire levels this build speaks, lowest first.
pub fn wire_levels() -> Vec<i64> {
    vec![REQUIRED_LEVEL, EDGE_LEVEL]
}

/// What a database that this build has not been told about holds: the shape this build
/// writes, with no upgrade under way. The local upgrade replaces it with the database's
/// own level and state through [`set_local_shape`].
pub fn default_local_shape() -> LocalShape {
    LocalShape {
        level: EDGE_LEVEL,
        upgrade: LocalUpgrade::None,
    }
}

static LOCAL_SHAPE: Mutex<Option<LocalShape>> = Mutex::new(None);

/// Tell Sync what the local database holds. Called by whatever upgrades the local
/// database, before sessions start and whenever the upgrade changes state.
pub fn set_local_shape(shape: LocalShape) {
    *LOCAL_SHAPE.lock().unwrap_or_else(|e| e.into_inner()) = Some(shape);
}

/// What the local database holds now ([`default_local_shape`] until told otherwise).
pub fn local_shape() -> LocalShape {
    LOCAL_SHAPE
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .unwrap_or_else(default_local_shape)
}

/// The text of the pill for a session that must not start because the local upgrade is
/// not done, or `None` when the device may sync.
pub fn local_pause_detail(shape: &LocalShape) -> Option<&'static str> {
    match shape.upgrade {
        LocalUpgrade::None => None,
        LocalUpgrade::InProgress => Some(
            "This device's database is being upgraded. Sync is paused until the upgrade is done.",
        ),
        LocalUpgrade::Failed => Some(
            "This device's database upgrade failed. Sync is paused until the upgrade has succeeded.",
        ),
    }
}

/// An HTTP client builder for requests to the workspace: every request it sends carries
/// the declared level ([`DECLARED_LEVEL_HEADER`]) read from [`local_shape`] when the
/// builder is made. Every client that talks to the workspace is built from this.
pub fn workspace_client_builder() -> reqwest::ClientBuilder {
    declared_level_client_builder(local_shape().level)
}

fn declared_level_client_builder(level: i64) -> reqwest::ClientBuilder {
    let mut headers = reqwest::header::HeaderMap::new();
    if let Ok(value) = reqwest::header::HeaderValue::from_str(&level.to_string()) {
        headers.insert(DECLARED_LEVEL_HEADER, value);
    }
    reqwest::Client::builder().default_headers(headers)
}

/// What one report says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeviceReport {
    pub device_id: String,
    /// The Sync release.
    pub release: String,
    pub wire_levels: Vec<i64>,
    pub declared_level: i64,
    pub local_level: i64,
    pub local_upgrade: LocalUpgrade,
}

impl DeviceReport {
    /// A report of `shape` for `device_id`: the declared level is the local shape level.
    pub fn new(device_id: &str, release: &str, shape: &LocalShape) -> Self {
        DeviceReport {
            device_id: device_id.to_string(),
            release: release.to_string(),
            wire_levels: wire_levels(),
            declared_level: shape.level,
            local_level: shape.level,
            local_upgrade: shape.upgrade,
        }
    }

    fn body(&self) -> Value {
        json!({
            "p_device_id": self.device_id,
            "p_sync_release": self.release,
            "p_wire_levels": self.wire_levels,
            "p_declared_level": self.declared_level,
            "p_local_level": self.local_level,
            "p_local_upgrade": self.local_upgrade.as_str(),
        })
    }
}

/// What one report call came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReportOutcome {
    /// The workspace recorded the report.
    Recorded,
    /// The person already holds the most devices a person may hold; this device id is new.
    TooManyDevices,
    /// The workspace has no such call (the migration is not applied there).
    Absent,
    /// The workspace refused or could not be asked. Says nothing about syncing.
    Failed(String),
}

fn classify(status: u16, body: &str) -> ReportOutcome {
    if (200..300).contains(&status) {
        return ReportOutcome::Recorded;
    }
    let code = serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|v| v.get("code").and_then(Value::as_str).map(str::to_string));
    match code.as_deref() {
        Some(TOO_MANY_DEVICES) => ReportOutcome::TooManyDevices,
        Some("PGRST202") | Some("42883") => ReportOutcome::Absent,
        _ if status == 404 => ReportOutcome::Absent,
        _ => ReportOutcome::Failed(format!("HTTP {status}: {body}")),
    }
}

fn client() -> Result<reqwest::Client, String> {
    workspace_client_builder()
        .timeout(REPORT_TIMEOUT)
        .build()
        .map_err(|e| format!("http client: {e}"))
}

/// Make one report call.
pub async fn report(
    base_url: &str,
    anon_key: &str,
    schema: &str,
    jwt: &str,
    report: &DeviceReport,
) -> ReportOutcome {
    let http = match client() {
        Ok(http) => http,
        Err(e) => return ReportOutcome::Failed(e),
    };
    let resp = http
        .post(crate::push::postgrest::rpc_url(base_url, "report_device"))
        .header("apikey", anon_key)
        .header("Authorization", format!("Bearer {jwt}"))
        .header("Content-Profile", schema)
        .json(&report.body())
        .send()
        .await;
    match resp {
        Ok(resp) => {
            let status = resp.status().as_u16();
            let body = resp.text().await.unwrap_or_default();
            classify(status, &body)
        }
        Err(e) => ReportOutcome::Failed(e.to_string()),
    }
}

/// The device ids `person_id` already reports, the one seen longest ago first. The
/// workspace shows a person their own devices (and an owner or admin everyone's, which
/// is why the person is named).
pub async fn own_device_ids(
    base_url: &str,
    anon_key: &str,
    schema: &str,
    jwt: &str,
    person_id: &str,
) -> Result<Vec<String>, String> {
    let http = client()?;
    let url = format!("{}/rest/v1/device_registry", base_url.trim_end_matches('/'));
    let resp = http
        .get(url)
        .query(&[
            ("select", "device_id"),
            ("person_node_id", &format!("eq.{person_id}")),
            ("order", "last_seen_at.asc"),
        ])
        .header("apikey", anon_key)
        .header("Authorization", format!("Bearer {jwt}"))
        .header("Accept-Profile", schema)
        .send()
        .await
        .map_err(|e| e.to_string())?;
    let status = resp.status().as_u16();
    let body = resp.text().await.unwrap_or_default();
    if !(200..300).contains(&status) {
        return Err(format!("HTTP {status}: {body}"));
    }
    let rows: Vec<Value> = serde_json::from_str(&body).map_err(|e| e.to_string())?;
    Ok(rows
        .iter()
        .filter_map(|r| r.get("device_id").and_then(Value::as_str))
        .map(str::to_string)
        .collect())
}

/// Makes this device's reports for one session. Holds the device id it reports as: its
/// own, until the workspace refuses it as one device too many for the person, then the id
/// of a device the person already has.
#[derive(Debug, Clone)]
pub struct Reporter {
    own_id: String,
    person_id: Option<String>,
    release: String,
    /// The existing device id this one reports as, once the workspace refused its own.
    stand_in: Option<String>,
}

impl Reporter {
    /// `person_id` is the workspace person node this device is bound to, used only to find
    /// an existing device id when the workspace refuses a new one.
    pub fn new(device_id: String, person_id: Option<String>, release: &str) -> Self {
        Reporter {
            own_id: device_id,
            person_id,
            release: release.to_string(),
            stand_in: None,
        }
    }

    /// The id the next report goes out under.
    pub fn reporting_as(&self) -> &str {
        self.stand_in.as_deref().unwrap_or(&self.own_id)
    }

    /// Report `shape`. Never an error and never a reason to stop syncing: an outcome that
    /// is not `Recorded` is logged and the next interval tries again.
    pub async fn report(
        &mut self,
        base_url: &str,
        anon_key: &str,
        schema: &str,
        jwt: &str,
        shape: &LocalShape,
    ) -> ReportOutcome {
        let first = DeviceReport::new(self.reporting_as(), &self.release, shape);
        let mut outcome = report(base_url, anon_key, schema, jwt, &first).await;
        if outcome == ReportOutcome::TooManyDevices {
            outcome = self
                .report_as_existing_device(base_url, anon_key, schema, jwt, shape)
                .await;
        }
        match &outcome {
            ReportOutcome::Recorded => {
                debug!(device = %self.reporting_as(), "device report recorded");
            }
            ReportOutcome::Absent => {
                debug!("the workspace has no device report call; not reporting")
            }
            ReportOutcome::TooManyDevices => {
                warn!("the workspace holds the most devices this person may report and no existing id could be used; syncing goes on")
            }
            ReportOutcome::Failed(why) => {
                debug!(error = %why, "device report not recorded; syncing goes on")
            }
        }
        outcome
    }

    /// The workspace refused this device as one too many: report as the device the person
    /// saw longest ago instead. Remembered for the rest of the session.
    async fn report_as_existing_device(
        &mut self,
        base_url: &str,
        anon_key: &str,
        schema: &str,
        jwt: &str,
        shape: &LocalShape,
    ) -> ReportOutcome {
        let Some(person) = self.person_id.clone() else {
            return ReportOutcome::TooManyDevices;
        };
        let ids = match own_device_ids(base_url, anon_key, schema, jwt, &person).await {
            Ok(ids) => ids,
            Err(e) => return ReportOutcome::Failed(format!("reading own devices: {e}")),
        };
        let Some(existing) = ids.into_iter().next() else {
            return ReportOutcome::TooManyDevices;
        };
        let retry = DeviceReport::new(&existing, &self.release, shape);
        let outcome = report(base_url, anon_key, schema, jwt, &retry).await;
        if outcome == ReportOutcome::Recorded {
            self.stand_in = Some(existing);
        }
        outcome
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::push::test_server;
    use std::sync::Arc;

    const SHAPE: LocalShape = LocalShape {
        level: 4,
        upgrade: LocalUpgrade::None,
    };

    fn too_many() -> (u16, String) {
        (
            400,
            r#"{"code":"54000","message":"a person can report at most 50 devices"}"#.to_string(),
        )
    }

    #[tokio::test]
    async fn a_report_carries_every_field_the_workspace_keeps() {
        let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
            "/rest/v1/rpc/report_device" => (200, "\"2026-01-01T00:00:00Z\"".to_string()),
            _ => (500, format!("unexpected {path}")),
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let shape = LocalShape {
            level: 4,
            upgrade: LocalUpgrade::InProgress,
        };
        let r = DeviceReport::new("dev-1", "0.1.22", &shape);
        assert_eq!(
            report(&base, "anon", "tenant_x", "jwt", &r).await,
            ReportOutcome::Recorded
        );
        let seen = requests.lock().unwrap();
        let head = seen[0].head.to_ascii_lowercase();
        assert!(
            head.starts_with("post /rest/v1/rpc/report_device"),
            "{head}"
        );
        assert!(head.contains("content-profile: tenant_x"), "{head}");
        assert!(head.contains("authorization: bearer jwt"), "{head}");
        assert!(head.contains("apikey: anon"), "{head}");
        let body: Value = serde_json::from_str(&seen[0].body).unwrap();
        assert_eq!(
            body,
            json!({
                "p_device_id": "dev-1",
                "p_sync_release": "0.1.22",
                "p_wire_levels": [3, 4],
                "p_declared_level": 4,
                "p_local_level": 4,
                "p_local_upgrade": "in_progress",
            })
        );
    }

    #[tokio::test]
    async fn every_request_of_a_workspace_client_carries_the_declared_level() {
        let script: Arc<test_server::Script> = Arc::new(|_, _| (200, "[]".to_string()));
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let http = declared_level_client_builder(7).build().unwrap();
        http.get(format!("{base}/rest/v1/nodes"))
            .send()
            .await
            .unwrap();
        http.post(format!("{base}/rest/v1/rpc/anything"))
            .json(&json!({}))
            .send()
            .await
            .unwrap();
        let seen = requests.lock().unwrap();
        assert_eq!(seen.len(), 2);
        for r in seen.iter() {
            let head = r.head.to_ascii_lowercase();
            assert!(
                head.contains(&format!("{DECLARED_LEVEL_HEADER}: 7")),
                "{head}"
            );
        }
    }

    #[tokio::test]
    async fn the_report_and_the_probe_send_the_declared_level_too() {
        let script: Arc<test_server::Script> = Arc::new(|_, path| match path {
            "/rest/v1/rpc/report_device" => (200, "\"t\"".to_string()),
            "/rest/v1/rpc/typed_wire_level" => (200, "3".to_string()),
            _ => (500, format!("unexpected {path}")),
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let r = DeviceReport::new("d", "0.1.22", &SHAPE);
        report(&base, "anon", "t", "jwt", &r).await;
        crate::typed_wire::probe(&base, "anon", "t", "jwt").await;
        let want = format!("{DECLARED_LEVEL_HEADER}: {}", local_shape().level);
        for r in requests.lock().unwrap().iter() {
            assert!(r.head.to_ascii_lowercase().contains(&want), "{}", r.head);
        }
    }

    #[test]
    fn a_device_is_ready_only_with_no_upgrade_under_way_or_failed() {
        let ready = |upgrade| LocalShape { level: 4, upgrade }.is_ready();
        assert!(ready(LocalUpgrade::None));
        assert!(!ready(LocalUpgrade::InProgress));
        assert!(!ready(LocalUpgrade::Failed));
        assert_eq!(local_pause_detail(&SHAPE), None);
        for upgrade in [LocalUpgrade::InProgress, LocalUpgrade::Failed] {
            assert!(local_pause_detail(&LocalShape { level: 4, upgrade }).is_some());
        }
    }

    #[test]
    fn the_declared_level_is_the_local_shape_level_in_the_units_the_workspace_reports() {
        // A build that has been told nothing declares the level it writes, which is a
        // level `typed_wire_level()` answers in.
        let shape = default_local_shape();
        assert_eq!(shape.level, EDGE_LEVEL);
        assert!(wire_levels().contains(&shape.level));
        let r = DeviceReport::new("d", "1", &shape);
        assert_eq!(r.declared_level, shape.level);
        assert_eq!(r.local_level, shape.level);
    }

    #[test]
    fn a_refusal_for_too_many_devices_and_a_missing_call_are_told_apart() {
        assert_eq!(classify(200, "\"x\""), ReportOutcome::Recorded);
        assert_eq!(
            classify(400, r#"{"code":"54000"}"#),
            ReportOutcome::TooManyDevices
        );
        assert_eq!(
            classify(404, r#"{"code":"PGRST202"}"#),
            ReportOutcome::Absent
        );
        assert!(matches!(
            classify(403, r#"{"code":"42501"}"#),
            ReportOutcome::Failed(_)
        ));
        assert!(matches!(classify(503, ""), ReportOutcome::Failed(_)));
    }

    /// The workspace refuses a new device id because the person holds the most devices a
    /// person may hold: the device reports as one it already has and carries on.
    #[tokio::test]
    async fn a_device_the_workspace_refuses_as_one_too_many_reports_an_existing_id() {
        let script: Arc<test_server::Script> = Arc::new(|nth, path| {
            if path == "/rest/v1/rpc/report_device" {
                // the first call is for the device's own id, the rest for a stand-in
                return if nth == 1 {
                    too_many()
                } else {
                    (200, "\"t\"".to_string())
                };
            }
            if path.starts_with("/rest/v1/device_registry") {
                return (
                    200,
                    r#"[{"device_id":"stalest"},{"device_id":"newer"}]"#.to_string(),
                );
            }
            (500, format!("unexpected {path}"))
        });
        let (base, _seen, requests) = test_server::spawn_recording(script).await;
        let mut reporter = Reporter::new("brand-new".into(), Some("person-1".into()), "0.1.22");
        assert_eq!(
            reporter.report(&base, "anon", "t", "jwt", &SHAPE).await,
            ReportOutcome::Recorded
        );
        assert_eq!(reporter.reporting_as(), "stalest");
        {
            let seen = requests.lock().unwrap();
            let ids: Vec<String> = seen
                .iter()
                .filter(|r| r.head.contains("report_device"))
                .map(|r| {
                    serde_json::from_str::<Value>(&r.body).unwrap()["p_device_id"]
                        .as_str()
                        .unwrap()
                        .to_string()
                })
                .collect();
            assert_eq!(ids, ["brand-new", "stalest"]);
            let read = seen
                .iter()
                .find(|r| r.head.contains("device_registry"))
                .unwrap();
            assert!(
                read.head.contains("person_node_id=eq.person-1"),
                "{}",
                read.head
            );
            assert!(
                read.head.contains("order=last_seen_at.asc"),
                "{}",
                read.head
            );
        }
        // the next report goes straight out under the id that was accepted
        reporter.report(&base, "anon", "t", "jwt", &SHAPE).await;
        let seen = requests.lock().unwrap();
        let last: Value = serde_json::from_str(&seen.last().unwrap().body).unwrap();
        assert_eq!(last["p_device_id"], "stalest");
        assert_eq!(seen.len(), 4, "no second read of the devices");
    }

    /// With no existing id to use (or no person to look for), the refusal is logged and
    /// reported as it is; nothing here stops a session.
    #[tokio::test]
    async fn a_refusal_with_no_existing_device_to_use_is_an_outcome_not_an_error() {
        let script: Arc<test_server::Script> = Arc::new(|_, path| {
            if path == "/rest/v1/rpc/report_device" {
                too_many()
            } else {
                (200, "[]".to_string())
            }
        });
        let (base, _seen, _requests) = test_server::spawn_recording(script).await;
        let mut with_person = Reporter::new("d".into(), Some("p".into()), "1");
        assert_eq!(
            with_person.report(&base, "a", "t", "j", &SHAPE).await,
            ReportOutcome::TooManyDevices
        );
        assert_eq!(with_person.reporting_as(), "d");
        let mut no_person = Reporter::new("d".into(), None, "1");
        assert_eq!(
            no_person.report(&base, "a", "t", "j", &SHAPE).await,
            ReportOutcome::TooManyDevices
        );
    }

    #[tokio::test]
    async fn an_unreachable_workspace_is_an_outcome_not_an_error() {
        let mut reporter = Reporter::new("d".into(), None, "1");
        let outcome = reporter
            .report("http://127.0.0.1:1", "a", "t", "j", &SHAPE)
            .await;
        assert!(matches!(outcome, ReportOutcome::Failed(_)), "{outcome:?}");
    }
}
