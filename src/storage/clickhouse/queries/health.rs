use crate::storage::clickhouse::clickhouse_config::ConfigDb;

#[derive(clickhouse::Row, serde::Deserialize)]
pub(crate) struct OpenTenant {
    pub name: String,
    pub open_query: u8,
    pub open_ingest: u8,
}

impl ConfigDb {
    pub(crate) async fn open_tenants(&self, limit: usize) -> anyhow::Result<Vec<OpenTenant>> {
        let rows = self
            .client
            .query(
                "SELECT leftUTF8(t.name, 256) AS name, toUInt8(t.auth_required = 0) AS open_query,
                toUInt8(ifNull(a.required, t.auth_required) = 0) AS open_ingest
         FROM config_tenants AS t FINAL
         LEFT JOIN (SELECT tenant_id, toNullable(ingest_auth_required) AS required
                    FROM config_tenant_ingest_auth FINAL WHERE is_deleted = 0) AS a
           ON a.tenant_id = t.id
         WHERE t.is_deleted = 0 AND t.enabled != 0 AND (open_query OR open_ingest)
         ORDER BY t.id LIMIT ?
         SETTINGS join_use_nulls = 0, use_query_cache = 0, max_execution_time = 4",
            )
            .bind(limit)
            .fetch_all::<OpenTenant>()
            .await?;
        Ok(rows)
    }
}
