use super::{RELEASE, Release};
use crate::AppState;

// Flux prefixes the applied commit with a ref and hash algorithm. Never use an
// attempted revision, a moving branch name or an application name on its own.
fn commit(revision: &str) -> Option<String> {
    if revision.contains(',') {
        return None;
    }
    let revision = revision.rsplit('@').next()?.trim();
    let hash = revision.strip_prefix("sha1:").unwrap_or(revision);
    ((7..=64).contains(&hash.len()) && hash.bytes().all(|b| b.is_ascii_hexdigit()))
        .then(|| hash.to_ascii_lowercase())
}

fn matches_image(image: &str, service: &str, version: &str) -> bool {
    let (tagged, digest) = image.split_once('@').unwrap_or((image, ""));
    let name = tagged.rsplit('/').next().unwrap_or_default();
    let (repository, tag) = name.split_once(':').unwrap_or((name, ""));
    !version.is_empty() && repository == service && (digest == version || tag == version)
}

pub(crate) async fn controller_marker(
    state: &AppState,
    tenant: &str,
    revision: &str,
    images: &[String],
) -> Option<String> {
    if images.is_empty() {
        return None;
    }
    let db = &state.config_db.client;
    let candidates = if let Some(hash) = commit(revision) {
        let sql = format!(
            "{RELEASE} AND length(commit_sha) BETWEEN 7 AND 64
            AND (startsWith(lower(commit_sha), ?) OR startsWith(?, lower(commit_sha))) LIMIT 101"
        );
        db.query(&sql)
            .bind(tenant)
            .bind(&hash)
            .bind(&hash)
            .fetch_all::<Release>()
            .await
    } else if revision
        .trim_start_matches('v')
        .starts_with(|c: char| c.is_ascii_digit())
        && revision.contains('.')
        && !revision.contains([',', '@', '/'])
    {
        // Helm can expose a deployed chart version instead of a commit. Require
        // the same exact version in the marker and the service's image.
        db.query(&format!("{RELEASE} AND version = ? LIMIT 101"))
            .bind(tenant)
            .bind(revision)
            .fetch_all::<Release>()
            .await
    } else {
        return None;
    }
    .map_err(|e| tracing::warn!(error=%e,"could not resolve deployed revision"))
    .ok()?;
    if candidates.len() > 100 {
        return None;
    }
    unique_deploy(&candidates, images)
}

fn unique_deploy(candidates: &[Release], images: &[String]) -> Option<String> {
    let mut matched = candidates.iter().filter(|r| {
        !r.environment.is_empty()
            && !r.version.is_empty()
            && images
                .iter()
                .any(|img| matches_image(img, &r.service_name, &r.version))
    });
    let first = matched.next()?;
    matched.next().is_none().then(|| first.id.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn applied_hash_and_version_are_exact() {
        assert_eq!(commit("main@sha1:ABC1234").as_deref(), Some("abc1234"));
        for invalid in ["main", "1234", "1234567, abcdef9", ""] {
            assert!(commit(invalid).is_none());
        }
        assert!(matches_image(
            "registry:5000/api:v2@sha256:abc",
            "api",
            "v2"
        ));
        assert!(matches_image("api@sha256:abc", "api", "sha256:abc"));
        assert!(!matches_image("api:v20", "api", "v2"));
        assert!(!matches_image("registry:5000/api", "api", "5000"));
    }

    #[test]
    fn duplicate_deployments_and_sidecar_tags_are_not_proof() {
        let marker = |id: &str| Release {
            id: id.into(),
            service_name: "api".into(),
            version: "v2".into(),
            environment: "prod".into(),
            commit_sha: "abc1234".into(),
            deployed_ms: 0,
        };
        let images = ["registry/team/api:v2".into()];
        assert_eq!(
            unique_deploy(&[marker("one")], &images).as_deref(),
            Some("one")
        );
        assert!(unique_deploy(&[marker("one"), marker("two")], &images).is_none());
        assert!(unique_deploy(&[marker("one")], &["sidecar:v2".into()]).is_none());
        assert!(unique_deploy(&[marker("one")], &[]).is_none());
    }
}
