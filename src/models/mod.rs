pub mod alert;
pub mod anomaly;
pub mod custom_skills;
pub mod dashboard;
pub mod deploy;
pub mod detection;
pub mod ingest;
pub mod kubernetes_access;
pub mod log;
pub mod maintenance;
pub mod metrics;
pub mod monitor;
pub mod notebook;
pub mod profile;
pub mod query;
pub mod rum;
pub mod saved_query;
pub mod service_link;
pub mod slo;
pub mod slo_maintenance;
pub mod trace;

// Notification routing belongs to signed-in users, even for guest-visible rules.
fn notification_channels(raw: &str) -> serde_json::Value {
    if crate::request_auth::is_guest_read() {
        return serde_json::json!([]);
    }
    serde_json::from_str(raw).unwrap_or_else(|_| serde_json::json!([]))
}
