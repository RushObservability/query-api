//! Exercises the real binary, session cookies and production middleware against a
//! disposable ClickHouse supplied through RUSH_TEST_CLICKHOUSE_URL. Never use a
//! development/production database: the API bootstraps its test admin and schema.
use anyhow::{Context, Result};
use reqwest::{Client, StatusCode, header};
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
struct ApiProcess {
    child: Child,
    root: PathBuf,
}
impl Drop for ApiProcess {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.root);
    }
}
async fn login(client: &Client, base: &str, user: &str, password: &str) -> Result<String> {
    let response = client
        .post(format!("{base}/api/v1/auth/login"))
        .header(header::ORIGIN, base)
        .json(&json!({"username":user,"password":password}))
        .send()
        .await?;
    anyhow::ensure!(
        response.status() == StatusCode::OK,
        "test login failed: {}",
        response.status()
    );
    Ok(response
        .headers()
        .get(header::SET_COOKIE)
        .context("session cookie")?
        .to_str()?
        .split(';')
        .next()
        .context("cookie value")?
        .into())
}

async fn check_guest_respond(client: &Client, base: &str, admin: &str) -> Result<()> {
    let url = |path: &str| format!("{base}/api/v1/{path}");
    let create = |path: &str, body: Value| {
        client
            .post(url(path))
            .header(header::ORIGIN, base)
            .header(header::COOKIE, admin)
            .json(&body)
    };
    let get = |path: &str| client.get(url(path));
    for (path, key, body) in [
        (
            "monitors",
            "monitor",
            json!({"name":"Checkout errors","type":"log","query_config":{"search":"timeout"},"critical":1,"notification_channels":["internal-route"]}),
        ),
        (
            "anomaly-rules",
            "rule",
            json!({"name":"Checkout anomalies","source":"prometheus","pattern":"^guest_metric$","notification_channel_ids":["internal-route"]}),
        ),
        (
            "slos",
            "slo",
            json!({"name":"Checkout availability","service_name":"checkout","target_percentage":99.9,"notification_channel_ids":["internal-route"]}),
        ),
    ] {
        let saved = create(path, body)
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        let id = saved["id"].as_str().context("missing rule id")?;
        let detail = format!("{path}/{id}");
        let list = get(path)
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert!(
            list[format!("{key}s")]
                .as_array()
                .context("missing list")?
                .iter()
                .any(|item| item["id"] == id)
        );
        let data = get(&detail)
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(data[key]["id"], id);
        assert!(saved.to_string().contains("internal-route"));
        assert!(!list.to_string().contains("internal-route"));
        assert!(!data.to_string().contains("internal-route"));
        if path != "anomaly-rules" {
            get(&format!("{detail}/events"))
                .send()
                .await?
                .error_for_status()?;
        }
        if path == "monitors" {
            let chart = get(&format!("{detail}/preview?lookback_secs=3600"))
                .send()
                .await?
                .error_for_status()?
                .json::<Value>()
                .await?;
            assert!(chart["timeseries"].is_array());
            assert_eq!(
                get(&format!("{detail}/preview?lookback_secs=0"))
                    .send()
                    .await?
                    .status(),
                StatusCode::BAD_REQUEST
            );
        }
        for method in [reqwest::Method::PUT, reqwest::Method::DELETE] {
            assert_eq!(
                client
                    .request(method, url(&detail))
                    .header(header::ORIGIN, base)
                    .json(&saved)
                    .send()
                    .await?
                    .status(),
                StatusCode::FORBIDDEN
            );
        }
    }
    for visibility in ["private", "tenant"] {
        let nb = create("notebooks",json!({"name":"Incident notes","visibility":visibility,"incident_start":"2026-01-01T00:00:00Z"})).send().await?.error_for_status()?.json::<Value>().await?;
        let id = nb["id"].as_str().context("missing notebook id")?;
        let path = format!("notebooks/{id}");
        create(
            &format!("{path}/cells"),
            json!({"cell_type":"note","body":"incident update"}),
        )
        .send()
        .await?
        .error_for_status()?;
        let list = get("notebooks")
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        let listed = list["notebooks"]
            .as_array()
            .context("missing notebooks")?
            .iter()
            .any(|n| n["id"] == id);
        assert_eq!(listed, visibility == "tenant");
        let detail = get(&path).send().await?;
        if listed {
            assert_eq!(
                detail.error_for_status()?.json::<Value>().await?["cells"][0]["body"],
                "incident update"
            );
        } else {
            assert_eq!(detail.status(), StatusCode::NOT_FOUND);
        }
    }
    get("anomaly-events").send().await?.error_for_status()?;
    for path in ["channels", "notifications/log", "alert-routes"] {
        assert_eq!(
            get(path).send().await?.status(),
            StatusCode::FORBIDDEN,
            "{path}"
        );
    }
    for path in [
        "monitors",
        "monitors/preview",
        "monitors/example/mute",
        "monitors/example/unmute",
        "anomaly-rules",
        "anomaly-events/example/analyze",
        "slos",
        "notebooks",
        "notebooks/example/cells",
        "deploys",
    ] {
        assert_eq!(
            client
                .post(url(path))
                .header(header::ORIGIN, base)
                .json(&json!({}))
                .send()
                .await?
                .status(),
            StatusCode::FORBIDDEN,
            "{path}"
        );
    }
    Ok(())
}

async fn check_guest_tenants(client: &Client, base: &str, admin: &str, viewer: &str) -> Result<()> {
    let url = |path: &str| format!("{base}/api/v1/{path}");
    let policy = "settings/guest-access";
    let get = |path: &str| client.get(url(path));
    let update = |mode: &str, names: &[&str]| {
        client
            .put(url(policy))
            .header(header::ORIGIN, base)
            .header(header::COOKIE, admin)
            .json(&json!({"enabled": true, "tenant_mode": mode, "allowed_tenants": names}))
    };
    let other = "frontend-other";
    let read_other = |path: &str| get(path).header("x-rush-tenant", other);
    let directory = || async {
        let me = get("auth/me")
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        let mut names = Vec::new();
        for tenant in me["tenants"].as_array().context("guest tenants")? {
            assert_eq!(tenant.as_object().unwrap().len(), 2);
            assert!(tenant["signals"].is_object());
            names.push(tenant["name"].as_str().unwrap().to_owned());
        }
        names.sort();
        Ok::<_, anyhow::Error>(names)
    };

    assert_eq!(get(policy).send().await?.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        get(policy)
            .header(header::COOKIE, viewer)
            .send()
            .await?
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(directory().await?, ["default"]);
    for names in [&[][..], &["_audit"], &["missing"], &["default", "missing"]] {
        assert_eq!(
            update("selected", names).send().await?.status(),
            StatusCode::BAD_REQUEST
        );
    }
    assert_eq!(
        update("all", &[other]).send().await?.status(),
        StatusCode::BAD_REQUEST
    );
    update("selected", &[other])
        .send()
        .await?
        .error_for_status()?;
    let saved = get(policy)
        .header(header::COOKIE, admin)
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(
        saved,
        json!({"guest_access":true, "tenant_mode":"selected", "allowed_tenants":[other]})
    );
    assert_eq!(directory().await?, [other]);
    for path in ["features", "dashboards", "notebooks", "services", "deploys"] {
        assert_eq!(
            get(path).send().await?.status(),
            StatusCode::UNAUTHORIZED,
            "{path}"
        );
        read_other(path).send().await?.error_for_status()?;
    }
    let other_features = read_other("features").send().await?.json::<Value>().await?;
    assert_eq!(other_features["rum"], true);
    assert!(other_features.get("allowed_tenants").is_none());
    let notebooks = read_other("notebooks")
        .send()
        .await?
        .json::<Value>()
        .await?;
    assert_eq!(
        notebooks["notebooks"],
        json!([]),
        "default tenant notebook leaked"
    );
    assert_eq!(
        read_other("services")
            .header(header::COOKIE, viewer)
            .send()
            .await?
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        client
            .post(url("notebooks"))
            .header("x-rush-tenant", other)
            .header(header::ORIGIN, base)
            .json(&json!({}))
            .send()
            .await?
            .status(),
        StatusCode::FORBIDDEN
    );
    update("selected", &["default", other, other])
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(directory().await?, ["default", other]);
    get("dashboards").send().await?.error_for_status()?;
    read_other("dashboards").send().await?.error_for_status()?;
    update("all", &[]).send().await?.error_for_status()?;
    let new_tenant = client
        .post(url("tenants"))
        .header(header::ORIGIN, base)
        .header(header::COOKIE, admin)
        .json(&json!({"name":"guest-new"}))
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(directory().await?, ["default", other, "guest-new"]);
    get("services")
        .header("x-rush-tenant", "guest-new")
        .send()
        .await?
        .error_for_status()?;
    let id = new_tenant["id"].as_str().context("new tenant id")?;
    client
        .put(url(&format!("tenants/{id}/toggle")))
        .header(header::ORIGIN, base)
        .header(header::COOKIE, admin)
        .json(&json!({"enabled":false}))
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(directory().await?, ["default", other]);
    for name in ["guest-new", "_audit", "missing"] {
        assert_eq!(
            get("services")
                .header("x-rush-tenant", name)
                .send()
                .await?
                .status(),
            StatusCode::FORBIDDEN
        );
    }
    assert_eq!(
        update("selected", &["guest-new"]).send().await?.status(),
        StatusCode::BAD_REQUEST
    );
    client
        .delete(url(&format!("tenants/{id}")))
        .header(header::ORIGIN, base)
        .header(header::COOKIE, admin)
        .send()
        .await?
        .error_for_status()?;
    update("selected", &["default"])
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(
        read_other("dashboards").send().await?.status(),
        StatusCode::UNAUTHORIZED
    );
    Ok(())
}

async fn check_guest_access(client: &Client, base: &str, admin: &str, viewer: &str) -> Result<()> {
    let url = |path: &str| format!("{base}/api/v1/{path}");
    let get = |path: &str| client.get(url(path));
    let set = |cookie: &str, enabled: bool| {
        client
            .put(url("settings/guest-access"))
            .header(header::ORIGIN, base)
            .header(header::COOKIE, cookie)
            .json(&json!({"enabled":enabled}))
    };

    assert_eq!(
        get("auth/me").send().await?.status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        set(viewer, true).send().await?.status(),
        StatusCode::FORBIDDEN
    );
    set(admin, true).send().await?.error_for_status()?;
    let me = get("auth/me").send().await?.error_for_status()?;
    assert!(me.headers().get(header::SET_COOKIE).is_none());
    let me = me.json::<Value>().await?;
    assert!(me["user"].is_null());
    assert_eq!(me["guest"], true);
    assert_eq!(me["tenants"][0]["name"], "default");
    assert_eq!(me["tenants"][0]["signals"]["rum"], false);
    assert_eq!(
        get("auth/me")
            .header(header::COOKIE, admin)
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?["user"]["role"],
        "admin"
    );
    assert_eq!(
        get("auth/me")
            .header("x-rush-tenant", "frontend-other")
            .send()
            .await?
            .status(),
        StatusCode::UNAUTHORIZED
    );
    let features = get("features")
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert!(features.get("guest_access").is_none());
    assert_eq!(features["max_time_range_secs"], 7 * 86400);
    assert_eq!(
        features["rum"], false,
        "RUM is disabled on the default tenant"
    );
    for path in ["settings/log-views", "services", "funnels", "deploys"] {
        get(path).send().await?.error_for_status()?;
    }
    check_guest_respond(client, base, admin).await?;
    for signal in ["logs", "spans"] {
        let result = client
            .post(url("query/execute"))
            .header(header::ORIGIN, base)
            .json(
                &json!({"version":"v1","signal":signal,"operation":"explore",
                "time_range":{"from":"2026-01-01T00:00:00Z","to":"2026-01-01T01:00:00Z"},
                "filters":[], "options":{"include_rows":true,"include_summary":false}}),
            )
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert!(result["data"]["rows"].is_array(), "{signal}");
    }
    for visibility in ["private", "tenant", "global"] {
        let dash = client
            .post(url("dashboards"))
            .header(header::ORIGIN, base)
            .header(header::COOKIE, admin)
            .json(&json!({"name":format!("Test {visibility}"), "visibility":visibility}))
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        let id = dash["id"].as_str().context("dashboard id")?;
        let path = format!("dashboards/{id}");
        let list = get("dashboards")
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        let listed = list["dashboards"]
            .as_array()
            .context("list")?
            .iter()
            .any(|item| item["id"] == id);
        assert_eq!(listed, visibility != "private");
        assert_eq!(
            get(&path).send().await?.status(),
            if listed {
                StatusCode::OK
            } else {
                StatusCode::NOT_FOUND
            }
        );
        for method in [reqwest::Method::PUT, reqwest::Method::DELETE] {
            assert_eq!(
                client
                    .request(method, url(&path))
                    .header(header::ORIGIN, base)
                    .json(&dash)
                    .send()
                    .await?
                    .status(),
                StatusCode::FORBIDDEN
            );
        }
    }
    for path in ["users", "saved-queries", "tenants", "auth/sessions"] {
        assert_eq!(
            get(path).send().await?.status(),
            StatusCode::FORBIDDEN,
            "{path}"
        );
    }
    for path in ["dashboards", "saved-queries", "query/export", "logs/export"] {
        assert_eq!(
            client
                .post(url(path))
                .header(header::ORIGIN, base)
                .json(&json!({"name":"denied"}))
                .send()
                .await?
                .status(),
            StatusCode::FORBIDDEN,
            "{path}"
        );
    }
    assert_eq!(set("", false).send().await?.status(), StatusCode::FORBIDDEN);
    let end = time::OffsetDateTime::now_utc().unix_timestamp();
    client.post(url("query/metric-previews")).header(header::ORIGIN,base)
        .json(&json!({"names":["demo.cpu"],"time_range":{"from":(end-60).to_string(),"to":end.to_string()}}))
        .send().await?.error_for_status()?;
    check_guest_tenants(client, base, admin, viewer).await?;
    set(admin, false).send().await?.error_for_status()?;
    for path in ["auth/me", "dashboards"] {
        assert_eq!(
            get(path).send().await?.status(),
            StatusCode::UNAUTHORIZED,
            "{path}"
        );
    }
    Ok(())
}

// Reuse the isolated server, sessions and two tenants from the delivery test.
async fn check_frontend_reads(
    client: &Client,
    base: &str,
    clickhouse: &str,
    admin: &str,
    viewer: &str,
) -> Result<()> {
    let get = |path: &str, cookie: &str| {
        client
            .get(format!("{base}/api/v1/{path}"))
            .header(header::COOKIE, cookie)
    };
    for path in ["tenants?include_details=true", "users?include_groups=true"] {
        assert_eq!(
            get(path, viewer).send().await?.status(),
            StatusCode::FORBIDDEN
        );
    }
    let read = async |path: &str, cookie: &str| {
        get(path, cookie)
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await
    };
    let visible = read("tenants", viewer).await?;
    let visible = visible["tenants"].as_array().unwrap();
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[0]["id"], "default");
    assert_eq!(visible[0]["signals"]["rum"], false);
    assert!(visible[0].get("retention").is_none() && visible[0].get("dropped").is_none());

    let plain = read("users", admin).await?;
    assert!(
        plain["users"]
            .as_array()
            .unwrap()
            .iter()
            .all(|u| u.get("group_ids").is_none())
    );
    let users = read("users?include_groups=true", admin).await?;
    let user = users["users"]
        .as_array()
        .unwrap()
        .iter()
        .find(|u| u["username"] == "frontendviewer")
        .unwrap();
    assert_eq!(user["group_ids"], json!(["viewers"]));

    let start = time::OffsetDateTime::now_utc().unix_timestamp() - 60;
    let db = clickhouse::Client::default().with_url(clickhouse);
    db.query(
        "INSERT INTO config_tenant_retention (tenant_id, signal, retain_days, version)
              VALUES ('default', 'logs', 4, 1)",
    )
    .execute()
    .await?;
    db.query(
        "INSERT INTO observability.tenant_usage (tenant_id, signal, bucket, events_count)
              VALUES ('default', 'logs_dropped', now(), 7), ('other', 'logs_dropped', now(), 29)",
    )
    .execute()
    .await?;
    let details = read("tenants?include_details=true", admin).await?;
    let tenants = details["tenants"].as_array().unwrap();
    assert_eq!(tenants.len(), 2);
    let default = tenants.iter().find(|t| t["id"] == "default").unwrap();
    assert_eq!(default["retention"]["logs_days"], 4);
    assert_eq!(default["dropped"]["logs"], 7);
    assert_eq!(default["signals"], visible[0]["signals"]);
    let other = tenants
        .iter()
        .find(|t| t["name"] == "frontend-other")
        .unwrap();
    assert_eq!(other["dropped"]["logs"], 0);
    assert!(other["retention"]["logs_days"].is_null());

    db.query("INSERT INTO observability.logs (tenant_id, Timestamp, LogAttributes, ResourceAttributes) VALUES
        ('default', now(), map('kubernetes.deployment','gateway'), map('kubernetes.deployment','payments')),
        ('frontend-other', now(), map('foreign.key','private'), map('kubernetes.deployment','unrelated')),
        ('default', now()-INTERVAL 2 DAY, map('old.key','stale'), map('kubernetes.deployment','stale'))")
        .execute().await?;
    db.query(r#"INSERT INTO observability.spans (tenant_id, timestamp, attributes, resource_attributes) VALUES
        ('default', now(), '{"kubernetes.deployment":"gateway"}', '{"kubernetes.deployment":"payments"}'),
        ('frontend-other', now(), '{"foreign.key":"private"}', '{"kubernetes.deployment":"unrelated"}')"#)
        .execute().await?;
    for signal in ["logs", "traces"] {
        let metadata = format!("tenants/default/retention-metadata?signal={signal}");
        assert_eq!(
            get(&metadata, viewer).send().await?.status(),
            StatusCode::FORBIDDEN
        );
        let keys = read(&metadata, admin).await?;
        let keys = keys.as_array().unwrap();
        assert!(keys.contains(&json!("kubernetes.deployment")));
        assert!(!keys.contains(&json!("foreign.key")) && !keys.contains(&json!("old.key")));
        assert_eq!(
            read(&format!("{metadata}&key=kubernetes.deployment"), admin).await?,
            json!(["gateway", "payments"])
        );
        let field = if signal == "logs" {
            "log.kubernetes.deployment"
        } else {
            "attributes.kubernetes.deployment"
        };
        assert_eq!(
            read(&format!("{metadata}&field={field}"), admin).await?,
            json!(["gateway"])
        );
        assert_eq!(
            read(
                &format!("{metadata}&field=resource.kubernetes.deployment"),
                admin
            )
            .await?,
            json!(["payments"])
        );
        for query in [
            "field=tenant_id",
            "field=body",
            "field=service_name&key=foo",
        ] {
            assert_eq!(
                get(&format!("{metadata}&{query}"), admin)
                    .send()
                    .await?
                    .status(),
                StatusCode::BAD_REQUEST
            );
        }
        // A service outside the newest 2,000 events and the first 40 names is still suggestable.
        let (table, ts, svc) = if signal == "logs" {
            ("logs", "Timestamp", "ServiceName")
        } else {
            ("spans", "timestamp", "service_name")
        };
        db.query(&format!(
            "INSERT INTO observability.{table} (tenant_id, {ts}, {svc}) VALUES
            ('default', now() - INTERVAL 1 HOUR, 'payments'),
            ('frontend-other', now(), 'pay-private')"
        ))
        .execute()
        .await?;
        db.query(&format!("INSERT INTO observability.{table} (tenant_id, {ts}, {svc})
            SELECT 'default', now() - INTERVAL 5 MINUTE, concat('api-', toString(number%60)) FROM numbers(2050)")).execute().await?;
        assert_eq!(
            read(&format!("{metadata}&field=service_name&prefix=PaY"), admin).await?,
            json!(["payments"])
        );
        assert_eq!(
            read(
                &format!("{metadata}&field=service_name&prefix=pay%25"),
                admin
            )
            .await?,
            json!([])
        );
        let other_path = format!(
            "tenants/{}/retention-metadata?signal={signal}&key=kubernetes.deployment",
            other["id"].as_str().unwrap()
        );
        assert_eq!(read(&other_path, admin).await?, json!(["unrelated"]));
    }
    assert_eq!(
        get("tenants/_audit/retention-metadata?signal=logs", admin)
            .send()
            .await?
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        get("tenants/default/retention-metadata?signal=metrics", admin)
            .send()
            .await?
            .status(),
        StatusCode::BAD_REQUEST
    );

    let path = "tenants/default/retention-rules";
    let put_rules = |cookie: &str, rules: Value| {
        client
            .put(format!("{base}/api/v1/{path}"))
            .header(header::ORIGIN, base)
            .header(header::COOKIE, cookie)
            .json(&json!({ "rules": rules }))
    };
    assert_eq!(
        get(path, viewer).send().await?.status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        put_rules(viewer, json!([])).send().await?.status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        get("tenants/_audit/retention-rules", admin)
            .send()
            .await?
            .status(),
        StatusCode::NOT_FOUND
    );
    let policy = read(path, admin).await?;
    assert_eq!(policy["limits"]["logs"], 4);
    assert_eq!(policy["rules"], json!([]));
    let rules = json!([
        {"signal":"logs","field":"service_name","op":"neq","value":"payments","retain_days":3,"and":[
            {"field":"explore","key":"http_status_code","op":"gte","value":"500"}]},
        {"signal":"metrics","field":"metric_name","op":"regex","value":"^node_.*","retain_days":2}
    ]);
    put_rules(admin, rules.clone())
        .send()
        .await?
        .error_for_status()?;
    for (index, field, value) in [(0, "retain_days", json!(5)), (1, "value", json!("x{2000}"))] {
        let mut invalid = rules.clone();
        invalid[index][field] = value;
        assert_eq!(
            put_rules(admin, invalid).send().await?.status(),
            StatusCode::BAD_REQUEST
        );
    }
    let mut bad_term = rules.clone();
    bad_term[0]["and"][0] = json!({"field":"explore","key":"level","op":"regex","value":"x{2000}"});
    assert_eq!(
        put_rules(admin, bad_term).send().await?.status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(read(path, admin).await?["rules"], rules);
    put_rules(admin, json!([]))
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(read(path, admin).await?["rules"], json!([]));
    assert_eq!(
        read("tenants/default/retention", admin).await?["logs_days"],
        4
    );

    let keep = json!([{"signal":"logs","matches":[{"field":"metadata","key":"kubernetes.deployment","op":"eq","value":"payments","and":[
            {"field":"explore","key":"level","op":"eq","value":"error"}]}],
        "delete_others_after_days":3}]);
    let put_keep = |lists: Value| {
        client
            .put(format!("{base}/api/v1/{path}"))
            .header(header::ORIGIN, base)
            .header(header::COOKIE, admin)
            .json(&json!({"rules":[], "keep_only":lists}))
    };
    put_keep(keep.clone()).send().await?.error_for_status()?;
    let mixed = |signal: &str| {
        client.put(format!("{base}/api/v1/{path}"))
        .header(header::ORIGIN, base).header(header::COOKIE, admin)
        .json(&json!({"rules":[{"signal":signal,"field":"service_name","op":"eq","value":"gateway","retain_days":1}], "keep_only":keep}))
    };
    assert_eq!(
        mixed("logs").send().await?.status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(read(path, admin).await?["rules"], json!([]));
    mixed("traces").send().await?.error_for_status()?;
    assert_eq!(read(path, admin).await?["rules"][0]["signal"], "traces");
    put_keep(keep.clone()).send().await?.error_for_status()?;
    let mut too_long = keep.clone();
    too_long[0]["delete_others_after_days"] = json!(5);
    assert_eq!(
        put_keep(too_long).send().await?.status(),
        StatusCode::BAD_REQUEST
    );
    // A client unaware of keep lists must not silently strip protection.
    assert_eq!(
        put_rules(admin, json!([])).send().await?.status(),
        StatusCode::CONFLICT
    );
    assert_eq!(read(path, admin).await?["keep_only"], keep);
    put_keep(json!([])).send().await?.error_for_status()?;
    assert_eq!(read(path, admin).await?["keep_only"], json!([]));

    db.query("INSERT INTO observability.metrics_gauge (tenant_id, MetricName, ServiceName, TimeUnix, Value)
              VALUES ('default','demo.cpu','a',toDateTime64(?,9),3),
                     ('default','demo.cpu','b',toDateTime64(?,9),55),
                     ('other','demo.cpu','0',toDateTime64(?,9),555)")
        .bind(start).bind(start).bind(start).execute().await?;
    db.query(
        "INSERT INTO observability.metrics_sum (tenant_id, MetricName, TimeUnix, Value)
              VALUES ('default','demo_total',toDateTime64(?,9),10),
                     ('default','demo_total',toDateTime64(?,9),3),
                     ('default','demo_total',toDateTime64(?,9),33)",
    )
    .bind(start)
    .bind(start + 30)
    .bind(start + 60)
    .execute()
    .await?;
    let result = client
        .post(format!("{base}/api/v1/query/metric-previews"))
        .header(header::ORIGIN, base)
        .header(header::COOKIE, viewer)
        .json(&json!({"names":["demo.cpu","demo_total","absent"],
            "time_range":{"from":start.to_string(),"to":(start+60).to_string()}}))
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    let previews = &result["previews"];
    let cpu = previews["demo.cpu"].as_array().unwrap();
    assert_eq!(cpu.len(), 61);
    assert!(cpu.iter().all(|sample| sample[1] == "3"));
    assert_eq!(
        previews["demo_total"].as_array().unwrap().last().unwrap()[1],
        "0.55"
    );
    assert_eq!(previews["absent"], json!([]));
    Ok(())
}

async fn check_service_detail(
    client: &Client,
    base: &str,
    clickhouse: &str,
    viewer: &str,
) -> Result<()> {
    let db = clickhouse::Client::default().with_url(clickhouse);
    db.query(
        r#"INSERT INTO config_monitors (id, tenant_id, query_config, enabled, state, version, is_deleted)
           VALUES ('direct','default','{"service":"shop","filters":[{"field":"service_name","value":"shop"}]}',1,'alert',1,0),
                  ('filter','default','{"filters":[{"field":"ServiceName","value":"shop"}]}',1,'warn',1,0),
                  ('field','default','{"filters":[{"field":"service_name","value":"shop"}]}',1,'ok',1,0),
                  ('wrong','default','{"filters":[{"field":"host","value":"shop"}]}',1,'alert',1,0),
                  ('disabled','default','{"service":"shop"}',0,'warn',1,0),
                  ('other','frontend-other','{"service":"shop"}',1,'alert',1,0),
                  ('removed','default','{"service":"shop"}',1,'alert',1,0),
                  ('removed','default','{"service":"shop"}',1,'alert',2,1)"#,
    ).execute().await?;
    for (table, state) in [
        ("config_slos", "breaching"),
        ("config_anomaly_rules", "anomalous"),
    ] {
        db.query(&format!(
            "INSERT INTO {table} (id, tenant_id, service_name, enabled, state, version)
             VALUES ('matched','default','shop',1,'{state}',1),
                    ('disabled','default','shop',0,'{state}',1),
                    ('other','frontend-other','shop',1,'{state}',1),
                    ('different','default','cart',1,'{state}',1)"
        ))
        .execute()
        .await?;
    }
    let get = |path: &str| {
        client
            .get(format!("{base}/api/v1/services/{path}"))
            .header(header::COOKIE, viewer)
    };
    let read = async |path: &str| {
        get(path)
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await
    };
    let anonymous = client
        .get(format!("{base}/api/v1/services/signals?service=shop"))
        .send()
        .await?;
    assert_eq!(anonymous.status(), StatusCode::UNAUTHORIZED);
    for route in ["signals", "overview"] {
        assert_eq!(
            get(&format!("{route}?service=%20")).send().await?.status(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            get(&format!("{route}?service=shop"))
                .header("x-rush-tenant", "frontend-other")
                .send()
                .await?
                .status(),
            StatusCode::FORBIDDEN
        );
    }
    assert_eq!(
        read("signals?service=shop").await?,
        json!({
            "monitors": {"total":3, "alerting":1, "warning":1},
            "slos": {"total":1, "breaching":1},
            "anomaly_rules": {"total":1, "firing":1}
        })
    );

    // Only a client span fails, exercising the endpoint errors fallback.
    db.query(
        r#"INSERT INTO observability.spans
           (tenant_id, timestamp, service_name, trace_id, kind, duration_ns, http_method, http_path, http_status_code, attributes)
           VALUES ('default',now()-30,'shop','a','SPAN_KIND_SERVER',100000000,'GET','/pay',200,'{}'),
                  ('default',now()-30,'shop','a','SPAN_KIND_CLIENT',25000000,'POST','/charge',503,'{"db.system":"postgresql"}'),
                  ('default',now()-900,'shop','b','SPAN_KIND_SERVER',100000000,'GET','/old',500,'{}'),
                  ('frontend-other',now()-30,'shop','c','SPAN_KIND_SERVER',100000000,'GET','/other',500,'{}')"#,
    ).execute().await?;
    let empty = read("overview?service=missing").await?;
    assert_eq!(empty["meta"]["partial"], false);
    assert_eq!(empty["latency_histogram"]["total"], 0);
    assert_eq!(empty["endpoints"]["endpoints"], json!([]));
    let query = "service=shop&minutes=10&interval=10s";
    let overview = read(&format!("overview?{query}")).await?;
    assert_eq!(overview["meta"]["partial"], false, "{overview}");
    assert_eq!(overview["latency_histogram"]["total"], 2);
    assert_eq!(overview["endpoint_errors"]["groups"][0]["path"], "/charge");
    for (field, route) in [
        ("latency_histogram", "latency-histogram"),
        ("time_breakdown", "time-breakdown"),
        ("time_breakdown_timeseries", "time-breakdown/timeseries"),
        ("endpoints", "endpoints"),
        ("endpoint_errors", "errors"),
    ] {
        assert_eq!(
            overview[field],
            read(&format!("{route}?{query}")).await?,
            "{field}"
        );
    }
    Ok(())
}

async fn check_trace_funnels(
    client: &Client,
    base: &str,
    clickhouse: &str,
    admin: &str,
    viewer: &str,
) -> Result<()> {
    let start = time::OffsetDateTime::now_utc().unix_timestamp() - 60;
    let db = clickhouse::Client::default().with_url(clickhouse);
    // Offsets are in nanoseconds. Insert out of order and reuse trace IDs across tenants.
    db.query(
        "INSERT INTO observability.spans
         (tenant_id, trace_id, timestamp, span_id, parent_span_id, service_name, http_path, http_status_code, duration_ns)
         SELECT tenant, trace, fromUnixTimestamp64Nano(? + ns), span, parent,
                if(path = '/charge', 'payments', 'risk'), path, code, duration
         FROM values(
            'tenant String, trace String, ns UInt64, span String, parent String, path String, code UInt16, duration UInt64',
            ('default','retry',5,'c','','/check',0,0),
            ('default','retry',1,'a','','/check',0,0),
            ('default','retry',3,'b','','/charge',201,6),
            ('default','retry',6,'d','','/check',0,0),
            ('default','child',2,'a','','/charge',201,5),
            ('default','child',2,'b','a','/check',0,0),
            ('default','bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb',2,'a','','/charge',402,6),
            ('default','bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb',3,'b','','/check',0,0),
            ('default','late-response',2,'a','','/charge',201,8),
            ('default','late-response',3,'b','','/check',0,0),
            ('default','reversed',4,'a','','/charge',201,5),
            ('default','reversed',2,'b','','/check',0,0),
            ('default','collision',1,'a','','/charge',201,8),
            ('frontend-other','collision',3,'b','','/check',0,0),
            ('default','unrelated',3,'a','','/charge',201,6),
            ('default','unrelated',3,'b','','/check',0,0),
            ('default','skipped',2,'a','','/charge',201,4),
            ('default','orphan',3,'b','','/check',0,0),
            ('default','outside',0,'a','','/charge',201,6),
            ('default','outside',3,'b','','/check',0,0),
            ('default','',2,'a','','/charge',201,4),
            ('default','',3,'b','','/check',0,0)
         )",
    )
    .bind(start * 1_000_000_000)
    .execute()
    .await?;

    let post = |path: &str| {
        client
            .post(format!("{base}/api/v1/funnels{path}"))
            .header(header::ORIGIN, base)
            .header(header::COOKIE, admin)
    };
    let create = async |steps: Value| -> Result<String> {
        let created = post("")
            .json(&json!({"name":"Charge","steps":steps}))
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        Ok(created["id"].as_str().context("funnel ID")?.to_owned())
    };
    let run = async |id: &str| -> Result<Value> {
        let time = |ns| {
            time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(start) * 1_000_000_000 + ns)
                .unwrap()
                .format(&time::format_description::well_known::Rfc3339)
                .unwrap()
        };
        let result = post(&format!("/{id}/run"))
            .json(&json!({"from":time(1), "to":time(9)}))
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(result["ordered"], true);
        assert_eq!(result["funnel_id"], id);
        Ok(result)
    };
    let check = json!({"label":"Check","service_name":"risk","http_path_prefix":"/check"});
    let id = create(json!([
        {"label":"Start","service_name":"payments","http_path_prefix":"/charge"},
        check,
        {"label":"Approved","http_path_prefix":"/charge","min_status_code":200,"max_status_code":299}
    ])).await?;
    let result = run(&id).await?;
    assert_eq!(
        result["steps"],
        json!([
            {"label":"Start","count":8,"pct_of_first":100.0,"pct_of_prev":100.0,"drop_off":0},
            {"label":"Check","count":4,"pct_of_first":50.0,"pct_of_prev":50.0,"drop_off":4},
            {"label":"Approved","count":2,"pct_of_first":25.0,"pct_of_prev":50.0,"drop_off":2}
        ])
    );
    let query = &result["drop_off_query"];
    let drop_path = format!("/{id}/drop-offs");
    let lost = async |step: usize, cursor: &Value, limit: usize| -> Result<Value> {
        Ok(post(&drop_path)
            .json(&json!({"query":query,"step":step,"cursor":cursor,"limit":limit}))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    };
    let missed_check = lost(2, &Value::Null, 50).await?;
    let rows = missed_check["rows"].as_array().unwrap();
    assert_eq!(rows.len() as u64, result["steps"][1]["drop_off"]);
    assert_eq!(
        rows.iter()
            .map(|row| row["trace_id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["reversed", "unrelated", "skipped", "collision"]
    );
    assert!(missed_check["next_cursor"].is_null());

    // Both entries start at the same nanosecond. One response ends outside the window.
    let first = lost(3, &Value::Null, 1).await?;
    assert_eq!(first["rows"][0]["trace_id"], "late-response");
    let cursor = &first["next_cursor"];
    assert!(cursor.is_string());
    let second = lost(3, cursor, 1).await?;
    assert!(second["next_cursor"].is_null());
    let declined = &second["rows"][0];
    assert_eq!(declined["trace_id"], "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
    assert_eq!(declined["service_name"], "payments");
    assert_eq!(declined["http_status_code"], 402);
    assert_eq!(declined["http_path"], "/charge");
    let trace = client
        .get(format!(
            "{base}/api/v1/traces/{}",
            declined["trace_id"].as_str().unwrap()
        ))
        .header(header::COOKIE, admin)
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(trace["trace_id"], declined["trace_id"]);
    assert_eq!(trace["span_count"], 2);
    // The trace has two independent roots, which can arrive in either order.
    let entry = trace["spans"]
        .as_array()
        .context("missing trace spans")?
        .iter()
        .find(|span| span["span_id"] == declined["span_id"])
        .context("drop-off entry span missing from trace")?;
    assert_eq!(entry["http_path"], "/charge");
    assert_eq!(entry["http_status_code"], 402);
    let trace_path = format!("/{id}/traces");
    let step_query = &result["step_query"];
    // The entry span orders each list, including tied timestamps across pages.
    let declined_id = declined["trace_id"].as_str().unwrap();
    for (step, expected) in [
        (
            1usize,
            vec![
                "reversed",
                "unrelated",
                "retry",
                "skipped",
                "late-response",
                "child",
                declined_id,
                "collision",
            ],
        ),
        (2, vec!["retry", "late-response", "child", declined_id]),
        (3, vec!["retry", "child"]),
    ] {
        let mut ids = Vec::new();
        let mut next = Value::Null;
        loop {
            let page = post(&trace_path)
                .json(&json!({"query":step_query,"step":step,"limit":3,"cursor":next}))
                .send()
                .await?
                .error_for_status()?
                .json::<Value>()
                .await?;
            let rows = page["rows"].as_array().unwrap();
            assert!(!rows.is_empty() && rows.len() <= 3);
            ids.extend(
                rows.iter()
                    .map(|row| row["trace_id"].as_str().unwrap().to_owned()),
            );
            assert!(ids.len() <= expected.len());
            next = page["next_cursor"].clone();
            if next.is_null() {
                break;
            }
        }
        assert_eq!(ids.len() as u64, result["steps"][step - 1]["count"]);
        assert_eq!(ids, expected);
    }
    for body in [
        json!({"query":step_query,"step":0}),
        json!({"query":step_query,"step":4}),
        // A drop-off cursor is invalid even for the same step and time window.
        json!({"query":step_query,"step":3,"cursor":cursor}),
    ] {
        assert_eq!(
            post(&trace_path).json(&body).send().await?.status(),
            StatusCode::BAD_REQUEST
        );
    }
    for body in [
        json!({"query":query,"step":1}),
        json!({"query":query,"step":4}),
        json!({"query":query,"step":2,"cursor":cursor}),
        json!({"query":query,"step":3,"cursor":"bad"}),
    ] {
        assert_eq!(
            post(&drop_path).json(&body).send().await?.status(),
            StatusCode::BAD_REQUEST
        );
    }
    // A short, recent window cannot establish a loss, even for traces with
    // retries. Each transition must start with the previous ordered count.
    let explain_path = format!("/{id}/explain");
    for (step, reached) in [(2, 8), (3, 4)] {
        let report = post(&explain_path)
            .json(&json!({"query":query,"step":step}))
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(report["reached"], reached);
        assert_eq!(report["pending"], reached);
        assert_eq!(report["stalled"], 0);
        assert_eq!(report["associations"], json!([]));
    }
    let lists = [
        (&drop_path, query),
        (&trace_path, step_query),
        (&explain_path, query),
    ];
    for (path, query) in lists {
        let request = json!({"query":query,"step":2});
        assert_eq!(
            post(path)
                .header("x-rush-tenant", "frontend-other")
                .json(&request)
                .send()
                .await?
                .status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            client
                .post(format!("{base}/api/v1/funnels{path}"))
                .header(header::ORIGIN, base)
                .header(header::COOKIE, viewer)
                .json(&request)
                .send()
                .await?
                .status(),
            StatusCode::FORBIDDEN
        );
    }

    let list = async || -> Result<Value> {
        Ok(client
            .get(format!("{base}/api/v1/funnels"))
            .header(header::COOKIE, admin)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    };
    let original = list().await?;
    let edit = |cookie: &str| {
        client
            .put(format!("{base}/api/v1/funnels/{id}"))
            .header(header::ORIGIN, base)
            .header(header::COOKIE, cookie)
    };
    let changes = json!({"name":"Retry", "steps":[check, check]});
    assert_eq!(
        edit(viewer).json(&changes).send().await?.status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        edit(admin)
            .header("x-rush-tenant", "frontend-other")
            .json(&changes)
            .send()
            .await?
            .status(),
        StatusCode::NOT_FOUND
    );
    for invalid in [
        json!({"name":"  ","steps":[check,check]}),
        json!({"name":"Retry","steps":[check]}),
        json!({"name":"Retry","steps":vec![check.clone();11]}),
        json!({"name":"Retry","steps":[check,{"label":"Invalid","min_status_code":300,"max_status_code":200}]}),
    ] {
        assert_eq!(
            edit(admin).json(&invalid).send().await?.status(),
            StatusCode::BAD_REQUEST
        );
    }
    assert_eq!(list().await?, original);
    let saved = edit(admin)
        .json(&changes)
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(saved["id"], id);
    assert_eq!(saved["created_at"], original["funnels"][0]["created_at"]);
    assert_eq!(saved["name"], "Retry");
    assert_eq!(saved["steps"][1]["http_path_prefix"], "/check");
    assert_eq!(list().await?["funnels"], json!([saved]));
    // A report from before the edit cannot drill into a different definition.
    for (path, query) in lists {
        assert_eq!(
            post(path)
                .json(&json!({"query":query,"step":2}))
                .send()
                .await?
                .status(),
            StatusCode::CONFLICT
        );
    }
    // Only the retry trace has two distinct check events.
    let repeated = run(&id).await?;
    assert_eq!(repeated["steps"][1]["count"], 1);
    let empty_id = create(json!([{"label":"Missing","service_name":"absent"}, check])).await?;
    let empty = run(&empty_id).await?;
    assert_eq!(empty["steps"][0]["count"], 0);
    assert_eq!(empty["steps"][1]["count"], 0);
    assert_eq!(empty["steps"][1]["pct_of_first"], 0.0);
    Ok(())
}

async fn check_anomaly_evidence(
    client: &Client,
    base: &str,
    clickhouse: &str,
    viewer: &str,
) -> Result<()> {
    let db = clickhouse::Client::default().with_url(clickhouse);
    let now = time::OffsetDateTime::now_utc();
    let at = now.format(&time::format_description::well_known::Rfc3339)?;
    db.query(
        r#"INSERT INTO config_anomaly_events (id, tenant_id, metric, created_at)
           VALUES ('errors','default','requests_total{status_code="502"}',?),
                  ('private','frontend-other','requests_total{status_code="502"}',?),
                  ('cpu','default','cpu',?)"#,
    )
    .bind(&at)
    .bind(&at)
    .bind(&at)
    .execute()
    .await?;

    // The quiet service is older than every busy row, at the inclusive window edge.
    let quiet = "shop.v2?'s";
    let ts = now.unix_timestamp();
    for (table, columns, fields) in [
        (
            "logs",
            "Timestamp, ServiceName, TraceId, Body",
            "'evidence'",
        ),
        (
            "spans",
            "timestamp, service_name, trace_id, http_status_code, event_names, event_timestamps, event_attributes",
            "502, ['exception'], [at], ['{}']",
        ),
    ] {
        db.query(&format!(
            "INSERT INTO observability.{table} (tenant_id, {columns})
             WITH toDateTime({ts}) - number AS at
             SELECT 'default', at, 'busy', toString(number), {fields} FROM numbers(105)"
        ))
        .execute()
        .await?;
        db.query(&format!(
            "INSERT INTO observability.{table} (tenant_id, {columns})
             WITH toDateTime({ts} + delta) AS at
             SELECT tenant, at, if(name = 'quiet', ?, name), trace, {fields} FROM values(
                'tenant String, delta Int64, name String, trace String',
                ('default', -300, 'quiet', 'edge'),
                ('default', -301, 'quiet', 'old'),
                ('default', 301, 'quiet', 'future'),
                ('default', 0, 'excluded', 'unselected'),
                ('frontend-other', 0, 'quiet', 'foreign'))"
        ))
        .bind(quiet)
        .execute()
        .await?;
    }
    db.query("INSERT INTO observability.spans (tenant_id, timestamp, service_name, trace_id, http_status_code)
              VALUES ('default', ?, ?, 'wrong-code', 500)")
        .bind(ts).bind(quiet).execute().await?;
    let post = |id: &str| {
        client
            .post(format!("{base}/api/v1/anomaly-events/{id}/evidence"))
            .header(header::ORIGIN, base)
            .json(&json!({"services": ["busy", quiet]}))
    };
    assert_eq!(
        post("errors").send().await?.status(),
        StatusCode::UNAUTHORIZED
    );
    let read = |id: &str| post(id).header(header::COOKIE, viewer);
    assert_eq!(
        read("private").send().await?.status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        read("errors")
            .header("x-rush-tenant", "frontend-other")
            .send()
            .await?
            .status(),
        StatusCode::FORBIDDEN
    );
    let empty = read("cpu")
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(
        empty,
        json!({"logs": [], "spans": [], "meta": {"partial": false}})
    );
    let result = read("errors")
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(result["meta"]["partial"], false);
    for (signal, service, trace) in [
        ("logs", "ServiceName", "TraceId"),
        ("spans", "service_name", "trace_id"),
    ] {
        let rows = result[signal].as_array().context("missing evidence")?;
        assert_eq!(rows.len(), 101);
        assert_eq!(rows[0][trace], "0");
        assert_eq!(rows[99][trace], "99");
        assert_eq!(rows[100][trace], "edge");
        assert_eq!(rows[100][service], quiet);
    }
    assert_eq!(result["logs"][0]["Body"], "evidence");
    assert_eq!(result["spans"][0]["event_names"], json!(["exception"]));
    assert_eq!(
        result["spans"][0]["event_timestamps"][0],
        ts * 1_000_000_000
    );
    Ok(())
}

async fn check_rum_analytics(
    client: &Client,
    base: &str,
    clickhouse: &str,
    viewer: &str,
) -> Result<()> {
    use time::format_description::well_known::Rfc3339;

    let db = clickhouse::Client::default().with_url(clickhouse);
    db.query(
        "INSERT INTO observability.rum
         (tenant_id, Timestamp, AppName, Environment, SessionId, EventType, PagePath, Referrer, BrowserName, Country)
         VALUES
         ('default',now()-90,'shop','prod','a','pageview','/cart','https://search.test/','Chrome','CA'),
         ('default',now()-80,'shop','prod','a','pageview','/cart','','Chrome','CA'),
         ('default',now()-70,'shop','prod','a','pageview','/pay','','Chrome','CA'),
         ('default',now()-60,'shop','prod','b','pageview','/pay','','Firefox','US'),
         ('default',now()-50,'shop','prod','c','error','','','',''),
         ('default',now()-4000,'shop','prod','prev','pageview','/old','','',''),
         ('default',now()-30,'shop','prod','','pageview','/no-session','','',''),
         ('default',now()-30,'shop','dev','d','pageview','/dev','','',''),
         ('default',now()-30,'other','prod','e','pageview','/other','','',''),
         ('frontend-other',now()-30,'shop','prod','f','pageview','/foreign','','','')",
    ).execute().await?;
    db.query(
        "INSERT INTO observability.rum
         (tenant_id, Timestamp, AppName, Environment, EventType, PagePath, VitalName, VitalValue, VitalRating)
         VALUES ('default',now()-30,'shop','prod','web_vital','/cart','LCP',250,'good'),
                ('default',now()-30,'shop','dev','web_vital','/dev','LCP',999,'poor'),
                ('frontend-other',now()-30,'shop','prod','web_vital','/foreign','LCP',999,'poor')",
    ).execute().await?;

    let post = |path: &str, body: &Value| {
        client
            .post(format!("{base}/api/v1/rum/{path}"))
            .header(header::ORIGIN, base)
            .header(header::COOKIE, viewer)
            .json(body)
    };
    let read = async |path: &str, body: &Value| {
        post(path, body)
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await
    };
    let now = time::OffsetDateTime::now_utc();
    let mut body = json!({
        "app_name": "shop",
        "filters": [{"field": "Environment", "op": "=", "value": "prod"}],
        "time_range": { "from": (now - time::Duration::hours(1)).format(&Rfc3339)?, "to": now.format(&Rfc3339)? },
        "percentile": 90,
        "dimensions": ["path", "referrer_domain", "browser", "country"]
    });
    let batch = read("analytics/batch", &body).await?;
    assert_eq!(batch["meta"]["partial"], false, "{batch}");
    assert_eq!(batch["overview"], read("analytics/overview", &body).await?);
    assert_eq!(batch["overview"]["current"]["sessions"], 3);
    assert_eq!(batch["overview"]["current"]["page_views"], 4);
    assert_eq!(batch["overview"]["previous"]["sessions"], 1);
    assert_eq!(batch["breakdowns"]["path"][0]["value"], "/pay");
    assert_eq!(batch["breakdowns"]["path"][1]["page_views"], 2);
    let mut vitals = body.clone();
    vitals["group_by"] = json!("page_path");
    assert_eq!(batch["vitals"], read("vitals", &vitals).await?["vitals"]);
    assert_eq!(batch["percentile"], 90);
    assert_eq!(batch["vitals"].as_array().unwrap().len(), 1);
    assert_eq!(batch["vitals"][0]["PagePath"], "/cart");

    // Compare every supported dimension, including empty labels and repeated paths.
    for dimensions in [
        &["path", "referrer_domain", "browser", "country"][..],
        &["entry_page", "utm_source", "os", "language"],
        &["exit_page", "utm_medium", "device", "utm_campaign"],
        &["referrer"],
    ] {
        body["dimensions"] = json!(dimensions);
        let batch = read("analytics/batch", &body).await?;
        for dimension in dimensions {
            let mut single = body.clone();
            single["dimension"] = json!(dimension);
            let single = read("analytics/breakdown", &single).await?;
            assert_eq!(
                batch["breakdowns"][*dimension], single["rows"],
                "{dimension}"
            );
        }
    }
    body["dimensions"] = json!(["path", "country"]);
    body["breakdown_limit"] = json!(1);
    let limited = read("analytics/batch", &body).await?;
    for dimension in ["path", "country"] {
        assert_eq!(
            limited["breakdowns"][dimension].as_array().unwrap().len(),
            1
        );
    }
    assert_eq!(
        post("analytics/batch", &body)
            .header("x-rush-tenant", "frontend-other")
            .send()
            .await?
            .status(),
        StatusCode::FORBIDDEN
    );
    Ok(())
}

async fn check_rum_app_overview(
    client: &Client,
    base: &str,
    clickhouse: &str,
    viewer: &str,
) -> Result<()> {
    use time::format_description::well_known::Rfc3339;

    let db = clickhouse::Client::default().with_url(clickhouse);
    db.query(
        "INSERT INTO observability.rum
         (tenant_id, Timestamp, AppName, Environment, SessionId, UserId, EventType, PagePath, BrowserName, DurationMs)
         SELECT 'default', now()-100-number, 'store', 'prod', concat('visit-',toString(number)),
                'customer', 'pageview', concat('/page-',toString(number)), 'Chrome', 50
         FROM numbers(22) ARRAY JOIN range(toUInt32(number + 1)) AS visit",
    ).execute().await?;
    db.query(
        "INSERT INTO observability.rum
         (tenant_id, Timestamp, AppName, Environment, SessionId, EventType, ErrorFingerprint, ErrorMessage, VitalName, VitalValue)
         VALUES ('default',now()-50,'store','prod','visit-0','error','active','failed','',0),
                ('default',now()-45,'store','prod','visit-1','error','ignored','hidden','',0),
                ('default',now()-40,'store','prod','visit-0','web_vital','','','LCP',250),
                ('default',now()-30,'store','dev','dev','web_vital','','','LCP',999),
                ('default',now()-30,'other','prod','other','web_vital','','','LCP',999),
                ('frontend-other',now()-30,'store','prod','foreign','web_vital','','','LCP',999)",
    ).execute().await?;
    db.query(
        "INSERT INTO config_rum_issues (tenant_id, app_name, fingerprint, status, updated_at, version)
         VALUES ('default','store','ignored','ignored',now(),1),
                ('default','store','active','resolved',now()-90,1)",
    ).execute().await?;

    let post = |path: &str, body: &Value| {
        client
            .post(format!("{base}/api/v1/rum/{path}"))
            .header(header::ORIGIN, base)
            .header(header::COOKIE, viewer)
            .json(body)
    };
    let read = async |path: &str, body: &Value| {
        post(path, body)
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await
    };
    let now = time::OffsetDateTime::now_utc();
    let body = json!({
        "app_name": "store",
        "filters": [{"field": "Environment", "op": "=", "value": "prod"}],
        "time_range": { "from": (now - time::Duration::hours(1)).format(&Rfc3339)?, "to": now.format(&Rfc3339)? }
    });
    let overview = read("overview", &body).await?;
    assert_eq!(overview["meta"]["partial"], false, "{overview}");
    assert_eq!(overview["summary"], read("summary", &body).await?);
    assert_eq!(overview["summary"]["sessions"], 22);
    assert_eq!(overview["vitals"], read("vitals", &body).await?["vitals"]);
    assert_eq!(overview["vitals"][0]["p75"], 250.0);

    let mut single = body.clone();
    single["filters"]
        .as_array_mut()
        .unwrap()
        .push(json!({"field": "AppName", "op": "=", "value": "store"}));
    single["limit"] = json!(20);
    let pages = read("pages", &single).await?;
    assert_eq!(overview["pages"].as_array().unwrap().len(), 20);
    assert_eq!(overview["pages"], pages["pages"]);
    let sessions = read("sessions", &single).await?;
    assert_eq!(overview["sessions"].as_array().unwrap().len(), 20);
    assert_eq!(sessions["total"], 22);
    assert_eq!(overview["sessions"][0]["SessionId"], "visit-0");
    assert_eq!(overview["sessions"][0]["UserId"], "customer");
    assert!(overview.get("total").is_none());
    let errors = read("errors", &body).await?;
    assert_eq!(overview["errors"].as_array().unwrap().len(), 1);
    assert_eq!(overview["errors"][0]["fingerprint"], "active");
    assert!(overview["errors"][0].get("buckets").is_none());
    for (key, reference) in [("sessions", sessions), ("errors", errors)] {
        for (i, row) in overview[key].as_array().unwrap().iter().enumerate() {
            for (field, value) in row.as_object().unwrap() {
                assert_eq!(value, &reference[key][i][field], "{key}[{i}].{field}");
            }
        }
    }
    assert_eq!(
        post("overview", &body)
            .header("x-rush-tenant", "frontend-other")
            .send()
            .await?
            .status(),
        StatusCode::FORBIDDEN
    );
    let mut empty = body.clone();
    empty["app_name"] = json!("missing");
    let overview = read("overview", &empty).await?;
    assert_eq!(overview["meta"]["partial"], false);
    assert_eq!(overview["summary"]["sessions"], 0);
    for key in ["vitals", "pages", "errors", "sessions"] {
        assert_eq!(overview[key], json!([]));
    }
    empty["app_name"] = json!(" ");
    assert_eq!(
        post("overview", &empty).send().await?.status(),
        StatusCode::BAD_REQUEST
    );

    // Simulate an unavailable issue store in this disposable database only.
    db.query("RENAME TABLE config_rum_issues TO unavailable_issues")
        .execute()
        .await?;
    let partial = read("overview", &body).await;
    db.query("RENAME TABLE unavailable_issues TO config_rum_issues")
        .execute()
        .await?;
    let partial = partial?;
    assert_eq!(partial["meta"]["partial"], true);
    assert!(partial["errors"].is_null());
    assert_eq!(partial["summary"]["sessions"], 22);
    assert_eq!(partial["sessions"].as_array().unwrap().len(), 20);
    Ok(())
}

async fn check_app_vitals(
    client: &Client,
    base: &str,
    clickhouse: &str,
    viewer: &str,
) -> Result<()> {
    use time::format_description::well_known::Rfc3339;

    // The five standard vitals for 25 apps exceed the default 100-row list limit.
    let db = clickhouse::Client::default().with_url(clickhouse);
    db.query(
        "INSERT INTO observability.rum
         (tenant_id, Timestamp, AppName, EventType, VitalName, VitalValue, VitalRating)
         SELECT 'default', now() - 30, concat('app-', toString(number)), 'web_vital',
                arrayJoin(['LCP','CLS','INP','FCP','TTFB']), number + 1, 'good'
         FROM numbers(25)",
    )
    .execute()
    .await?;
    db.query(
        "INSERT INTO observability.rum
         (tenant_id, Timestamp, AppName, EventType, VitalName, VitalValue, VitalRating)
         VALUES ('other',now()-30,'app-0','web_vital','LCP',999,'poor'),
                ('default',now()-30,'app-0','pageview','LCP',999,'poor'),
                ('default',now()-7200,'app-0','web_vital','LCP',999,'poor')",
    )
    .execute()
    .await?;

    let now = time::OffsetDateTime::now_utc();
    let time_range = json!({
        "from": (now - time::Duration::hours(1)).format(&Rfc3339)?,
        "to": now.format(&Rfc3339)?,
    });
    let vitals = |body: Value| {
        client
            .post(format!("{base}/api/v1/rum/vitals"))
            .header(header::ORIGIN, base)
            .header(header::COOKIE, viewer)
            .json(&body)
    };
    let batch = vitals(json!({"time_range": time_range, "group_by": "app_name"}))
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(batch["percentile"], 75);
    let rows = batch["vitals"].as_array().unwrap();
    assert_eq!(rows.len(), 125);
    for app in ["app-0", "app-24"] {
        let single = vitals(json!({"time_range": time_range, "app_name": app}))
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        let mut matching: Vec<_> = rows
            .iter()
            .filter(|r| r["AppName"] == app)
            .cloned()
            .collect();
        assert_eq!(matching.len(), 5);
        for row in &mut matching {
            assert_eq!(row["good_pct"], 100.0);
            row.as_object_mut().unwrap().remove("AppName");
        }
        assert_eq!(single["vitals"], json!(matching));
    }
    let invalid =
        vitals(json!({"time_range": time_range, "group_by": "app_name", "percentile": 90}))
            .send()
            .await?;
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
    Ok(())
}

#[tokio::test]
#[ignore = "requires an empty disposable ClickHouse; starts the real API with isolated test-only secrets"]
async fn session_cookie_delivery_preserves_general_ingest_isolation() -> Result<()> {
    let clickhouse = std::env::var("RUSH_TEST_CLICKHOUSE_URL")?;
    let target = url::Url::parse(&clickhouse)?;
    anyhow::ensure!(
        target.scheme() == "http"
            && target.host_str().is_some_and(|host| host == "localhost"
                || host
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())),
        "test ClickHouse must be loopback HTTP"
    );
    let probe = Client::builder().timeout(Duration::from_secs(5)).build()?;
    let tables = probe.post(&clickhouse).body("SELECT count() FROM system.tables WHERE database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')").send().await?.error_for_status()?.text().await?;
    anyhow::ensure!(
        tables.trim() == "0",
        "refusing to bootstrap a nonempty ClickHouse; run the disposable fixture script"
    );

    let root = std::env::temp_dir().join(format!("rush-frontend-auth-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&root)?;
    let socket = std::net::TcpListener::bind("127.0.0.1:0")?;
    let port = socket.local_addr()?.port();
    drop(socket);
    let base = format!("http://127.0.0.1:{port}");
    let log = std::fs::File::create(root.join("api.log"))?;
    let password = format!("Example-Widget-{}!", uuid::Uuid::new_v4());
    let scrape = uuid::Uuid::new_v4().simple().to_string();
    let mut command = Command::new(env!("CARGO_BIN_EXE_rush-api"));
    command
        .current_dir(&root)
        .env_clear()
        .stdout(Stdio::from(log.try_clone()?))
        .stderr(Stdio::from(log));
    for (key, value) in [
        ("RUSH_ENVIRONMENT", "test"),
        ("RUSH_QUERY_API_METRICS_TOKEN", scrape.as_str()),
        ("RUSH_INSECURE_COOKIES", "true"),
        ("RUSH_ALLOW_INSECURE_TENANT_READS", "true"),
        ("RUSH_SSO_REPLAY_STORE", "local"),
        ("RUSH_INGEST_BATCH_ROWS", "1"),
        ("RUSH_CLICKHOUSE_ASYNC_INSERT", "false"),
        ("RUSH_RUN_REPLAYER", "false"),
        ("RUSH_RUN_SLO_ENGINE", "false"),
        ("RUSH_RUN_ANOMALY_ENGINE", "false"),
        ("RUSH_RUN_MONITOR_ENGINE", "false"),
        ("RUSH_RUN_SIEM_ENGINE", "false"),
        ("RUSH_RUN_TELEMETRY_QUALITY_ENGINE", "false"),
        ("INITIAL_ADMIN_PASSWORD", password.as_str()),
        ("RUST_LOG", "warn"),
    ] {
        command.env(key, value);
    }
    for key in [
        "RUSH_API_KEY_SECRET",
        "RUSH_SESSION_HMAC_SECRET",
        "RUSH_AUDIT_HMAC_SECRET",
        "RUSH_CONFIG_ENCRYPTION_KEY",
        "RUSH_SSO_TRANSACTION_SECRET",
    ] {
        command.env(key, uuid::Uuid::new_v4().to_string());
    }
    command
        .env("CLICKHOUSE_URL", &clickhouse)
        .env("RUSH_PORT", port.to_string())
        .env("RUSH_BASE_URL", &base)
        .env("TMPDIR", &root);
    let mut api = ApiProcess {
        child: command.spawn()?,
        root,
    };
    let client = Client::builder().timeout(Duration::from_secs(10)).build()?;
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        if let Some(status) = api.child.try_wait()? {
            anyhow::bail!(
                "isolated API exited {status}: {}",
                std::fs::read_to_string(api.root.join("api.log"))?
            );
        }
        if client
            .get(format!("{base}/healthz"))
            .send()
            .await
            .is_ok_and(|r| r.status().is_success())
        {
            break;
        }
        anyhow::ensure!(Instant::now() < deadline, "isolated API startup timeout");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let cookie = login(&client, &base, "admin", &password).await?;
    for path in ["/healthz", "/readyz"] {
        let body = client
            .get(format!("{base}{path}"))
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(body.as_object().unwrap().len(), 1);
        assert!(body["status"].is_string());
    }
    let diagnostics = format!("{base}/api/v1/system/diagnostics");
    assert_eq!(
        client.get(&diagnostics).send().await?.status(),
        StatusCode::UNAUTHORIZED
    );
    let detail = client
        .get(&diagnostics)
        .header(header::COOKIE, &cookie)
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(detail.headers()[header::CACHE_CONTROL], "no-store");
    let detail = detail.json::<Value>().await?;
    assert!(detail["audit"].is_object());
    assert!(detail["authentication"]["anonymous_ingest_tenants"].is_array());
    let metrics = format!("{base}/metrics");
    assert_eq!(
        client.get(&metrics).send().await?.status(),
        StatusCode::UNAUTHORIZED
    );
    let response = client
        .get(&metrics)
        .bearer_auth(&scrape)
        .send()
        .await?
        .error_for_status()?;
    assert!(response.text().await?.contains("rush_audit_degraded"));
    let payload = json!({"meta":{"app_name":"rush-ui","app_version":"1.2.3","environment":"test","page_path":"/logs/private-id?token=private-query","page_url":"https://private-host/logs?token=private-query","session_id":"private-session","user_id":"private-user"},"events":[{"event_type":"custom","event_name":"frontend_api_request","attributes":json!({"operation":"query","method":"POST","outcome":"success","count":1,"duration_ms_sum":42,"query":"private-query"}).to_string()}]});
    let request = |path: &str| {
        client
            .post(format!("{base}{path}"))
            .header(header::ORIGIN, &base)
            .header(header::COOKIE, &cookie)
    };
    for content_type in ["application/json", "text/plain;charset=UTF-8"] {
        let response = request("/api/v1/frontend/telemetry")
            .header(header::CONTENT_TYPE, content_type)
            .body(payload.to_string())
            .send()
            .await?;
        anyhow::ensure!(
            response.status() == StatusCode::OK,
            "frontend health request failed: {}",
            response.status()
        );
        assert_eq!(response.json::<Value>().await?["accepted"], 1);
    }
    assert_eq!(
        request("/api/v1/rum/ingest")
            .json(&payload)
            .send()
            .await?
            .status(),
        StatusCode::FORBIDDEN
    );
    for forged in ["", "rush_session=forged-session"] {
        assert_eq!(
            client
                .post(format!("{base}/api/v1/frontend/telemetry"))
                .header(header::ORIGIN, &base)
                .header(header::COOKIE, forged)
                .header("x-rush-credential-type", "session")
                .json(&payload)
                .send()
                .await?
                .status(),
            StatusCode::UNAUTHORIZED
        );
    }
    for content_type in ["application/json", "text/plain;charset=UTF-8"] {
        for origin in [Some("https://attacker.invalid"), None] {
            let mut forged = client
                .post(format!("{base}/api/v1/frontend/telemetry"))
                .header(header::COOKIE, &cookie)
                .header(header::CONTENT_TYPE, content_type)
                .body(payload.to_string());
            if let Some(origin) = origin {
                forged = forged.header(header::ORIGIN, origin);
            }
            assert_eq!(forged.send().await?.status(), StatusCode::FORBIDDEN);
        }
    }
    let other = request("/api/v1/tenants")
        .json(&json!({"name":"frontend-other"}))
        .send()
        .await?;
    anyhow::ensure!(other.status().is_success(), "create isolated tenant failed");
    assert_eq!(
        request("/api/v1/frontend/telemetry")
            .header("x-rush-tenant", "frontend-other")
            .json(&payload)
            .send()
            .await?
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        request("/api/v1/frontend/telemetry")
            .header(header::CONTENT_TYPE, "application/json")
            .body("x".repeat(64 * 1024 + 1))
            .send()
            .await?
            .status(),
        StatusCode::PAYLOAD_TOO_LARGE
    );
    anyhow::ensure!(
        client
            .put(format!("{base}/api/v1/groups/viewers/tenants"))
            .header(header::ORIGIN, &base)
            .header(header::COOKIE, &cookie)
            .json(&json!({"tenant_ids":["default"]}))
            .send()
            .await?
            .status()
            .is_success(),
        "grant isolated viewer default-tenant access failed"
    );
    let viewer_password = format!("Example-Viewer-{}!", uuid::Uuid::new_v4());
    let viewer = request("/api/v1/users")
        .json(&json!({"username":"frontendviewer", "password":viewer_password}))
        .send()
        .await?;
    anyhow::ensure!(
        viewer.status().is_success(),
        "create isolated viewer failed: {}",
        viewer.status()
    );
    let viewer_id = viewer.json::<Value>().await?["id"]
        .as_str()
        .context("viewer id")?
        .to_owned();
    let viewer_cookie = login(&client, &base, "frontendviewer", &viewer_password).await?;
    let viewer_request = || {
        client
            .post(format!("{base}/api/v1/frontend/telemetry"))
            .header(header::ORIGIN, &base)
            .header(header::COOKIE, &viewer_cookie)
            .json(&payload)
    };
    assert_eq!(viewer_request().send().await?.status(), StatusCode::OK);
    assert_eq!(
        viewer_request()
            .header("x-rush-tenant", "frontend-other")
            .send()
            .await?
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        client
            .post(format!("{base}/api/v1/rum/ingest"))
            .header(header::ORIGIN, &base)
            .header(header::COOKIE, &viewer_cookie)
            .json(&payload)
            .send()
            .await?
            .status(),
        StatusCode::FORBIDDEN
    );
    let set_default = |session: &str, value: &str| {
        client
            .put(format!("{base}/api/v1/settings/explore-default"))
            .header(header::ORIGIN, &base)
            .header(header::COOKIE, session)
            .json(&json!({"value":value}))
    };
    let feature_flags = |session: &str| {
        client
            .get(format!("{base}/api/v1/features"))
            .header(header::COOKIE, session)
    };
    assert_eq!(
        feature_flags(&viewer_cookie)
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?["explore_default"],
        "apm"
    );
    assert_eq!(
        set_default(&viewer_cookie, "logs").send().await?.status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        set_default(&cookie, "invalid").send().await?.status(),
        StatusCode::BAD_REQUEST
    );
    for view in ["rum", "apm", "logs"] {
        let result = set_default(&cookie, view)
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(result["explore_default"], view);
        let flags = feature_flags(&cookie)
            .header("x-rush-tenant", "frontend-other")
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(flags["explore_default"], view);
    }
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let count = probe.post(&clickhouse).body(
            "SELECT count() FROM observability.audit_events WHERE action = 'settings.update'
             AND resource_id = 'explore_default' AND outcome = 'success'
             AND JSONExtractString(changes, 'before') = 'apm' AND JSONExtractString(changes, 'after') = 'logs'"
        ).send().await?.error_for_status()?.text().await?;
        if count.trim() == "1" {
            break;
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "missing Explore default audit event"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let rum_setting = |enabled: bool| {
        client
            .put(format!("{base}/api/v1/settings/rum"))
            .header(header::ORIGIN, &base)
            .header(header::COOKIE, &cookie)
            .json(&json!({"enabled":enabled}))
    };
    anyhow::ensure!(
        rum_setting(false).send().await?.status().is_success(),
        "disable isolated RUM failed"
    );
    assert_eq!(
        viewer_request().send().await?.status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        set_default(&cookie, "rum").send().await?.status(),
        StatusCode::BAD_REQUEST
    );
    let features = client
        .get(format!("{base}/api/v1/features"))
        .header(header::COOKIE, &viewer_cookie)
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(features["rum"], false);
    assert_eq!(features["explore_default"], "logs");
    assert_eq!(features["export_max_rows"], 1000);
    anyhow::ensure!(
        rum_setting(true).send().await?.status().is_success(),
        "restore isolated RUM failed"
    );
    let rum_signal = |enabled: bool| {
        client
            .put(format!("{base}/api/v1/tenants/default/signals"))
            .header(header::ORIGIN, &base)
            .header(header::COOKIE, &cookie)
            .json(&json!({"rum":enabled}))
    };
    anyhow::ensure!(
        rum_signal(false).send().await?.status().is_success(),
        "disable isolated tenant RUM signal failed"
    );
    assert_eq!(viewer_request().send().await?.status(), StatusCode::OK);
    check_guest_access(&client, &base, &cookie, &viewer_cookie).await?;
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let count = probe
            .post(&clickhouse)
            .body(
                "SELECT count() FROM observability.audit_events WHERE action = 'settings.update'
             AND resource_id = 'guest_access' AND outcome = 'success'
             AND JSONExtractBool(changes, 'before', 'guest_access') != JSONExtractBool(changes, 'after', 'guest_access')",
            )
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?;
        if count.trim() == "2" {
            break;
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "missing guest policy audit events"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    check_frontend_reads(&client, &base, &clickhouse, &cookie, &viewer_cookie).await?;
    anyhow::ensure!(
        rum_signal(true).send().await?.status().is_success(),
        "restore isolated tenant RUM signal failed"
    );
    // Synchronous insertion lets this confirm actual sanitized delivery, not just HTTP acceptance.
    let rows=client.post(&clickhouse).body("SELECT tenant_id, AppName, AppVersion, Environment, PagePath, PageUrl, SessionId, UserId, EventName, Attributes FROM observability.rum FORMAT JSONEachRow").send().await?.error_for_status()?.text().await?;
    assert!(!rows.contains("private-"), "raw private data reached RUM");
    let rows = rows
        .lines()
        .map(serde_json::from_str::<Value>)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    assert_eq!(rows.len(), 3);
    for row in rows {
        assert_eq!(row["tenant_id"], "default");
        assert_eq!(row["AppName"], "rush-ui");
        assert_eq!(row["AppVersion"], "1.2.3");
        assert_eq!(row["Environment"], "test");
        assert_eq!(row["PagePath"], "/logs");
        let attrs: Value = serde_json::from_str(row["Attributes"].as_str().unwrap())?;
        assert_eq!(attrs["count"], 1);
        assert_eq!(attrs["duration_ms_sum"], 42);
    }
    check_trace_funnels(&client, &base, &clickhouse, &cookie, &viewer_cookie).await?;
    check_service_detail(&client, &base, &clickhouse, &viewer_cookie).await?;
    check_anomaly_evidence(&client, &base, &clickhouse, &viewer_cookie).await?;
    check_app_vitals(&client, &base, &clickhouse, &viewer_cookie).await?;
    check_rum_analytics(&client, &base, &clickhouse, &viewer_cookie).await?;
    check_rum_app_overview(&client, &base, &clickhouse, &viewer_cookie).await?;
    // Both sessions can read the saved rules, but only admins can change them.
    let policy_url = format!("{base}/api/v1/settings/password-policy");
    let policy = json!({
        "min_length": 64, "require_uppercase": true, "require_lowercase": true,
        "require_digit": true, "require_symbol": true,
    });
    let update_policy = |session: &str| {
        client
            .put(&policy_url)
            .header(header::ORIGIN, &base)
            .header(header::COOKIE, session)
            .json(&policy)
    };
    assert_eq!(
        client.get(&policy_url).send().await?.status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        update_policy(&viewer_cookie).send().await?.status(),
        StatusCode::FORBIDDEN
    );
    update_policy(&cookie).send().await?.error_for_status()?;
    let saved = client
        .get(&policy_url)
        .header(header::COOKIE, &viewer_cookie)
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(saved["policy"], policy);

    let reset = |new_password: &str| {
        client
            .put(format!("{base}/api/v1/users/{viewer_id}/password"))
            .header(header::ORIGIN, &base)
            .header(header::COOKIE, &cookie)
            .json(&json!({"password": new_password}))
    };
    assert_eq!(
        reset(&viewer_password).send().await?.status(),
        StatusCode::BAD_REQUEST
    );
    login(&client, &base, "frontendviewer", &viewer_password).await?;
    let replacement = format!(
        "New-Password-1!{}{}",
        uuid::Uuid::new_v4(),
        uuid::Uuid::new_v4()
    );
    reset(&replacement).send().await?.error_for_status()?;
    login(&client, &base, "frontendviewer", &replacement).await?;
    assert_eq!(
        viewer_request().send().await?.status(),
        StatusCode::UNAUTHORIZED
    );

    // Logging out revokes the exact cookie used by the next telemetry request.
    anyhow::ensure!(
        request("/api/v1/auth/logout")
            .send()
            .await?
            .status()
            .is_success(),
        "logout failed"
    );
    assert_eq!(
        request("/api/v1/frontend/telemetry")
            .json(&payload)
            .send()
            .await?
            .status(),
        StatusCode::UNAUTHORIZED
    );
    Ok(())
}
