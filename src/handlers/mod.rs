// The selected backend supplies these query implementations. Routes and
// middleware remain shared across storage engines.
pub use crate::storage::queries::{
    bubbleup, dashboard_panels, deployment_health, explore, funnels, jaeger, logs, metrics,
    query_diagnostics, rum, services, setup, stats, suggest, telemetry_quality, usage,
    usage_metering,
};

pub mod alerts;
pub mod anomalies;
pub mod argocd;
pub mod audit;
pub mod auth;
pub mod cloudwatch;
pub mod csp_reports;
pub mod custom_skills;
pub mod dashboard_drafts;
pub mod dashboards;
pub mod dd_common;
pub mod dd_logs;
pub mod dd_metrics;
pub mod dd_traces;
pub mod deploys;
pub mod detection;
pub mod export;
mod export_store;
pub mod fluxcd;
pub mod groups;
pub mod health;
pub(crate) mod infrastructure;
pub mod ingest_buffer;
pub mod ingest_gate;
pub mod insights;
pub mod kubernetes;
pub mod license;
pub mod llm_providers;
pub mod log_views;
pub mod maintenance;
pub mod metric_firewall;
pub mod monitors;
pub mod noise_waste;
pub mod notebooks;
pub mod otlp;
pub mod parse_promql;
pub mod parse_query;
pub mod profiles;
pub mod query;
pub mod query_contract;
pub mod remote_write;
pub mod repository_access;
pub mod retention;
pub mod saved_queries;
pub mod service_links;
pub mod settings;
pub mod shutdown;
pub mod slos;
pub mod sre_internal;
pub mod sre_proxy;
pub mod sre_sessions;
pub mod sso;
pub mod tenants;
pub mod trace_sampling;
pub mod traces;
pub mod users;
pub mod whoami;

pub mod frontend_telemetry;
