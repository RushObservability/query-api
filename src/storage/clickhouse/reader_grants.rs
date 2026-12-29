//! Validate every grant the tenant reader can activate, including non-default roles.
//! SHOW GRANTS FINAL alone would only cover roles enabled on this connection.
use anyhow::{Context, ensure};
use clickhouse::Client;
use std::collections::HashSet;

use crate::replica_guard::on_every_server;

#[derive(clickhouse::Row, serde::Deserialize)]
struct Grant {
    privilege: String,
    db: String,
    object: String,
    wildcard: u8,
    delegable: u8,
}

#[derive(clickhouse::Row, serde::Deserialize)]
struct Role {
    name: String,
    delegable: u8,
}

pub(crate) async fn verify(admin: &Client, user: &str) -> anyhow::Result<()> {
    let protected = crate::migrations::tenant_policy_tables(admin).await?;
    // The bundled chart grants a prefix for ClickHouse-generated view backing
    // tables. Never accept that prefix if it also covers an unprotected table.
    let backing = on_every_server(admin, |table| {
        format!(
            "SELECT name FROM {} WHERE database = 'observability' AND startsWith(name, '.inner_id.')",
            table("tables")
        )
    })
    .fetch_all::<String>()
    .await?;
    let safe_prefix = backing.iter().all(|name| protected.contains(name));
    let mut pending = vec![("user_name", user.to_owned())];
    let mut roles = HashSet::new();
    let mut saw_grant = false;
    while let Some((kind, name)) = pending.pop() {
        // Only fixed table and column names are interpolated. User and role
        // names are bound values, even for externally provisioned roles.
        // Users are local to each replica unless they are in Keeper.
        let grants = on_every_server(admin, |table| {
            format!(
                "SELECT toString(access_type) AS privilege, ifNull(database, '') AS db, \
                 ifNull(table, '') AS object, is_wildcard AS wildcard, grant_option AS delegable \
                 FROM {} WHERE {kind} = ? AND NOT is_partial_revoke",
                table("grants")
            )
        })
            .bind(&name)
            .fetch_all::<Grant>()
            .await
            .context("cannot inspect CLICKHOUSE_READ_USER grants (check system.grants visibility and is_wildcard support)")?;
        for grant in grants {
            saw_grant = true;
            ensure!(
                grant.allowed(&protected, safe_prefix),
                "CLICKHOUSE_READ_USER has an unsafe {} grant on {:?}.{:?} via {kind} {name:?}. Revoke excess privileges and grant only SELECT on row-protected telemetry tables without GRANT OPTION",
                grant.privilege,
                grant.db,
                grant.object
            );
        }
        let memberships = on_every_server(admin, |table| {
            format!(
                "SELECT granted_role_name AS name, with_admin_option AS delegable \
                 FROM {} WHERE {kind} = ?",
                table("role_grants")
            )
        })
        .bind(&name)
        .fetch_all::<Role>()
        .await
        .context("cannot inspect CLICKHOUSE_READ_USER role grants")?;
        for role in memberships {
            ensure!(
                role.delegable == 0,
                "revoke ADMIN OPTION on role {:?} from the CLICKHOUSE_READ_USER role chain",
                role.name
            );
            if roles.insert(role.name.clone()) {
                pending.push(("role_name", role.name));
            }
        }
    }
    ensure!(
        saw_grant,
        "no visible grants for CLICKHOUSE_READ_USER. Check system.grants and system.role_grants visibility"
    );
    Ok(())
}

impl Grant {
    fn allowed(&self, protected: &[String], safe_prefix: bool) -> bool {
        self.privilege == "SELECT"
            && self.db == "observability"
            && self.delegable == 0
            && match self.wildcard {
                0 => protected.contains(&self.object),
                1 => safe_prefix && self.object == ".inner_id.",
                _ => false,
            }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_telemetry_and_the_checked_backing_table_prefix_are_allowed() {
        let tables = ["logs".into(), ".inner_id.test".into()];
        for (privilege, db, object, wildcard, delegable, allowed) in [
            ("SELECT", "observability", "logs", 0, 0, true),
            ("SELECT", "observability", "logs", 1, 0, false),
            ("SELECT", "observability", "logs", 0, 1, false),
            ("INSERT", "observability", "logs", 0, 0, false),
            ("SELECT", "observability", "config_users", 0, 0, false),
            ("SELECT", "observability", "", 0, 0, false),
            ("SELECT", "other", "logs", 0, 0, false),
            ("SELECT", "observability", ".inner_id.test", 0, 0, true),
            ("SELECT", "observability", ".inner_id.", 1, 0, true),
        ] {
            let grant = Grant {
                privilege: privilege.into(),
                db: db.into(),
                object: object.into(),
                wildcard,
                delegable,
            };
            assert_eq!(grant.allowed(&tables, true), allowed);
            if wildcard == 1 {
                assert!(!grant.allowed(&tables, false));
            }
        }
    }
}
