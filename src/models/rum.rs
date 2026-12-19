use clickhouse::Row;
use serde::{Deserialize, Serialize};

/// A single RUM event from the rum table.
#[derive(Debug, Clone, Serialize, Deserialize, Row)]
pub struct RumRecord {
    pub tenant_id: String,
    #[serde(rename = "Timestamp")]
    pub timestamp: i64,
    #[serde(rename = "AppName")]
    pub app_name: String,
    #[serde(rename = "AppVersion")]
    pub app_version: String,
    #[serde(rename = "Environment")]
    pub environment: String,
    #[serde(rename = "SessionId")]
    pub session_id: String,
    #[serde(rename = "UserId")]
    pub user_id: String,
    #[serde(rename = "PageUrl")]
    pub page_url: String,
    #[serde(rename = "PagePath")]
    pub page_path: String,
    #[serde(rename = "ViewName")]
    pub view_name: String,
    #[serde(rename = "Referrer")]
    pub referrer: String,
    #[serde(rename = "BrowserName")]
    pub browser_name: String,
    #[serde(rename = "BrowserVersion")]
    pub browser_version: String,
    #[serde(rename = "OsName")]
    pub os_name: String,
    #[serde(rename = "OsVersion")]
    pub os_version: String,
    #[serde(rename = "DeviceType")]
    pub device_type: String,
    #[serde(rename = "ScreenWidth")]
    pub screen_width: u16,
    #[serde(rename = "ScreenHeight")]
    pub screen_height: u16,
    #[serde(rename = "EventType")]
    pub event_type: String,
    #[serde(rename = "EventName")]
    pub event_name: String,
    #[serde(rename = "VitalName")]
    pub vital_name: String,
    #[serde(rename = "VitalValue")]
    pub vital_value: f64,
    #[serde(rename = "VitalRating")]
    pub vital_rating: String,
    #[serde(rename = "ErrorMessage")]
    pub error_message: String,
    #[serde(rename = "ErrorStack")]
    pub error_stack: String,
    #[serde(rename = "ErrorType")]
    pub error_type: String,
    #[serde(rename = "InteractionTarget")]
    pub interaction_target: String,
    #[serde(rename = "InteractionType")]
    pub interaction_type: String,
    #[serde(rename = "DurationMs")]
    pub duration_ms: f64,
    #[serde(rename = "TraceId")]
    pub trace_id: String,
    #[serde(rename = "SpanId")]
    pub span_id: String,
    #[serde(rename = "Attributes")]
    pub attributes: String,
    // Wire format v2. Defaults keep older spooled rows readable.
    #[serde(rename = "AnonymousId", default)]
    pub anonymous_id: String,
    #[serde(rename = "UtmSource", default)]
    pub utm_source: String,
    #[serde(rename = "UtmMedium", default)]
    pub utm_medium: String,
    #[serde(rename = "UtmCampaign", default)]
    pub utm_campaign: String,
    #[serde(rename = "UtmTerm", default)]
    pub utm_term: String,
    #[serde(rename = "UtmContent", default)]
    pub utm_content: String,
    #[serde(rename = "Timezone", default)]
    pub timezone: String,
    #[serde(rename = "Language", default)]
    pub language: String,
    #[serde(rename = "ViewportWidth", default)]
    pub viewport_width: u16,
    #[serde(rename = "ViewportHeight", default)]
    pub viewport_height: u16,
    #[serde(rename = "SdkVersion", default)]
    pub sdk_version: String,
    #[serde(rename = "Country", default)]
    pub country: String,
    #[serde(rename = "ErrorFingerprint", default)]
    pub error_fingerprint: String,
}

/// Every `rum` column in `RumRecord` order, for typed reads.
pub const RUM_RECORD_COLUMNS: &str = "tenant_id, Timestamp, AppName, AppVersion, Environment, \
    SessionId, UserId, PageUrl, PagePath, ViewName, Referrer, BrowserName, BrowserVersion, \
    OsName, OsVersion, DeviceType, ScreenWidth, ScreenHeight, EventType, EventName, VitalName, \
    VitalValue, VitalRating, ErrorMessage, ErrorStack, ErrorType, InteractionTarget, \
    InteractionType, DurationMs, TraceId, SpanId, Attributes, AnonymousId, UtmSource, UtmMedium, \
    UtmCampaign, UtmTerm, UtmContent, Timezone, Language, ViewportWidth, ViewportHeight, \
    SdkVersion, Country, ErrorFingerprint";
