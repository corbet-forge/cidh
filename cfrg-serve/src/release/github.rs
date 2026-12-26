//! The GitHub copy: draft release, assets one at a time, publish, read back.
use super::{
    api::{Api, Pacer, Payload},
    log, norm_text, result, written, CopyResult, Ctx, Primary, Stop, SUM_FILES,
};
use reqwest::Method;
use serde_json::{json, Value};
use std::path::Path;
use std::{collections::BTreeMap, sync::Arc};

fn http_error(what: &str, status: u16) -> CopyResult {
    result("failed", format!("{what} answered HTTP {status}"))
}

async fn asset_list(
    api: &Api,
    repo: &str,
    release_id: u64,
) -> Result<BTreeMap<String, Value>, Stop> {
    let mut far = BTreeMap::new();
    for page in 1..=5 {
        let (status, listing) = api
            .get_json(&format!(
                "/repos/{repo}/releases/{release_id}/assets?per_page=100&page={page}"
            ))
            .await?;
        let Some(Value::Array(items)) =
            listing.filter(|l| status == 200 && l.as_array().is_some_and(|a| !a.is_empty()))
        else {
            break;
        };
        for item in items {
            if let Some(name) = item["name"].as_str() {
                far.insert(name.to_owned(), item.clone());
            }
        }
    }
    Ok(far)
}

/// The bearer for the copy: a plain `github-token` if one is mounted, else the GitHub App's installation token for the
/// copy's owner (the App is installed per organisation; `github-app-id` and `github-app-key`). `None`: no credential at all.
async fn github_token(ctx: &Ctx, api: &str, repo: &str) -> Result<Option<String>, String> {
    if let Some(t) = ctx.creds.get("github_token") {
        return Ok(Some(t.to_owned()));
    }
    let (Some(id), Some(key)) = (
        ctx.creds.get("github_app_id"),
        ctx.creds.get("github_app_key"),
    ) else {
        return Ok(None);
    };
    let app_id: u64 = id
        .trim()
        .parse()
        .map_err(|_| "github-app-id is not a number".to_owned())?;
    let creds = cghb::relay::AppCredentials {
        app_id,
        private_key_pem: cghb::relay::Redacted::new(key),
    };
    let driver = cghb::relay::GithubRelay::new(&creds, api).map_err(|e| e.to_string())?;
    let target = cghb::relay::Repo::parse(repo).map_err(|e| e.to_string())?;
    let t = driver
        .installation_token(&target)
        .await
        .map_err(|e| e.to_string())?;
    Ok(Some(t.expose().to_owned()))
}

/// A token that cannot be had. A copy that does not exist yet (GitHub's 404: the App is installed on the owner, the
/// repository is not there) is a wait like a missing tag when the gate is to create it: the release is sent again once the
/// copy exists. When the gate's list, read whole, does not name it, there is nothing to wait for. Anything else fails.
fn token_failure(why: &str, list: Option<&Path>, copy: &str, source: &str) -> CopyResult {
    if !why.contains(cghb::relay::REPOSITORY_ABSENT) {
        return result("failed", why);
    }
    let waiting = "the GitHub copy does not exist yet; cfrg sends the hint again after it creates and pushes it";
    match list.map(|file| listed(file, copy, source)) {
        Some(Ok(false)) => result(
            "no_copy",
            "no GitHub copy, and the gate's list names none for this repository",
        ),
        Some(Err(unread)) => result("pending_tag", format!("{waiting}; {unread}")),
        None | Some(Ok(true)) => result("pending_tag", waiting),
    }
}

/// Whether the gate's configuration names the GitHub copy `copy`, or any copy fed from the forge repository `source`.
/// An error when the file is not there, not readable, not whole or lists nothing: that says nothing about the repository.
fn listed(file: &Path, copy: &str, source: &str) -> Result<bool, String> {
    let unread = |why: String| format!("the gate's list {} {why}", file.display());
    let bytes = std::fs::read(file).map_err(|e| unread(format!("could not be read: {e}")))?;
    let document: Value =
        serde_json::from_slice(&bytes).map_err(|e| unread(format!("is not whole: {e}")))?;
    let repos = document["repos"]
        .as_object()
        .filter(|repos| !repos.is_empty())
        .ok_or_else(|| unread("lists no repository".into()))?;
    let mirror = format!("/{source}.git").to_lowercase();
    Ok(repos.iter().any(|(name, entry)| {
        name.eq_ignore_ascii_case(copy)
            || entry["source"]
                .as_str()
                .is_some_and(|path| path.to_lowercase().ends_with(&mirror))
    }))
}

pub async fn sync(ctx: &Ctx, primary: &mut Primary, dry: bool) -> Result<CopyResult, Stop> {
    let gh = &ctx.cfg.github;
    let repo = ctx.cfg.copy_path("github", &primary.repo);
    let owner = repo.split('/').next().unwrap_or_default().to_owned();
    if !gh.orgs.iter().any(|o| o.eq_ignore_ascii_case(&owner)) {
        return Ok(result(
            "skipped",
            format!(
                "organisation {owner} is not enabled for release upload (config.json github.orgs)"
            ),
        ));
    }
    let token = match github_token(ctx, &gh.api, &repo).await {
        Ok(Some(t)) => t,
        Ok(None) => {
            return Ok(result(
                "blocked_ci",
                "no GitHub credential in this deployment",
            ))
        }
        Err(why) => {
            return Ok(token_failure(
                &why,
                gh.gate_config.as_deref(),
                &repo,
                &primary.repo,
            ))
        }
    };
    let bearer = format!("Bearer {token}");
    let headers = [
        ("accept", "application/vnd.github+json"),
        ("x-github-api-version", "2022-11-28"),
        ("authorization", bearer.as_str()),
    ];
    // One pacer for both hosts: the writes of a copy are spaced as a whole.
    let pacer = Arc::new(Pacer::new(gh.min_write_interval_s));
    let api = Api::new(
        ctx.public_client.clone(),
        &gh.api,
        &headers,
        Some(pacer.clone()),
    )?;
    let uploads = Api::new(
        ctx.public_client.clone(),
        &gh.uploads,
        &headers,
        Some(pacer),
    )?;

    let (status, info) = api.get_json(&format!("/repos/{repo}")).await?;
    if status == 404 {
        return Ok(result("no_copy", "no GitHub copy at this path"));
    }
    let Some(info) = info.filter(|_| status == 200) else {
        return Ok(result("failed", format!("GET repo -> HTTP {status}")));
    };
    if info["archived"].as_bool() == Some(true) {
        return Ok(result("skipped", "the copy is archived"));
    }
    if let Some(why) =
        cfrgf::visibility::refusal(primary.private, cfrgf::visibility::private_in(&info))
    {
        return Ok(result("refused", format!("{why}; nothing is written")));
    }
    if let Some(web) = &gh.web {
        let plain = Api::new(ctx.public_client.clone(), web, &[], None)?;
        let page = plain
            .call(Method::GET, &format!("/{owner}"), Payload::None, &[])
            .await?;
        if page.status == 404 {
            return Ok(result(
                "skipped",
                format!("organisation {owner} looks flagged (its page answers 404 while the API answers); automation stops there"),
            ));
        }
    }
    // The tag: never created here.
    let quoted = cidf::url::encode(&primary.tag);
    let (status, reference) = api
        .get_json(&format!("/repos/{repo}/git/ref/tags/{quoted}"))
        .await?;
    if status == 404 {
        return Ok(result(
            "pending_tag",
            "the tag is not on the GitHub copy yet; cfrg sends the hint again after it pushes it",
        ));
    }
    let reference = reference.unwrap_or(Value::Null);
    let mut commit = reference["object"]["sha"].as_str().map(str::to_owned);
    if reference["object"]["type"].as_str() == Some("tag") {
        if let Some(sha) = &commit {
            let (_, annotated) = api
                .get_json(&format!("/repos/{repo}/git/tags/{sha}"))
                .await?;
            commit = annotated.and_then(|t| t["object"]["sha"].as_str().map(str::to_owned));
        }
    }
    if let Some(expected) = &primary.commit {
        if commit.as_ref() != Some(expected) {
            return Ok(result(
                "failed",
                format!(
                    "the tag {} points at {} on the copy and at {expected} on the primary; tags are never moved",
                    primary.tag,
                    commit.as_deref().unwrap_or("nothing")
                ),
            ));
        }
    }
    // The release and its assets.
    let mut release: Option<Value> = None;
    for page in 1..=10 {
        let (status, listing) = api
            .get_json(&format!("/repos/{repo}/releases?per_page=100&page={page}"))
            .await?;
        let Some(Value::Array(items)) =
            listing.filter(|l| status == 200 && l.as_array().is_some_and(|a| !a.is_empty()))
        else {
            break;
        };
        release = items
            .into_iter()
            .find(|r| r["tag_name"].as_str() == Some(primary.tag.as_str()));
        if release.is_some() {
            break;
        }
    }
    let far = match release.as_ref().and_then(|r| r["id"].as_u64()) {
        Some(id) => asset_list(&api, &repo, id).await?,
        None => BTreeMap::new(),
    };
    let mut todo: Vec<(&str, String)> = Vec::new();
    for (name, size) in &primary.assets {
        let want = &primary.want[name];
        let Some(have) = far.get(name) else {
            todo.push(("upload", name.clone()));
            continue;
        };
        if have["state"].as_str() != Some("uploaded") {
            todo.push(("replace-stub", name.clone()));
            continue;
        }
        let digest = have["digest"].as_str().filter(|d| !d.is_empty());
        let expected = format!("sha256:{want}");
        if have["size"].as_u64() != Some(*size) || digest.is_some_and(|d| d != expected) {
            return Ok(result(
                "failed",
                format!("{name} exists on the copy with other content; assets are never replaced"),
            ));
        }
        if digest.is_none() {
            let id = have["id"].as_u64().unwrap_or(0);
            let (status, _, read) = api
                .download(
                    &format!("/repos/{repo}/releases/assets/{id}"),
                    None,
                    &[("accept", "application/octet-stream")],
                )
                .await?;
            if status != 200 || read != *want {
                return Ok(result(
                    "failed",
                    format!("{name} exists on the copy with other content (read back sha256 {read}); assets are never replaced"),
                ));
            }
        }
    }
    let meta_differs = release.as_ref().is_some_and(|r| {
        norm_text(r["body"].as_str().unwrap_or("")) != norm_text(primary.body())
            || r["name"].as_str().unwrap_or("") != primary.title()
            || (r["prerelease"].as_bool() == Some(true)) != primary.prerelease()
    });
    match &release {
        None => todo.insert(0, ("create-release", String::new())),
        Some(r) if r["draft"].as_bool() == Some(true) => todo.push(("publish", String::new())),
        Some(_) => {}
    }
    if meta_differs {
        todo.push(("update-notes", String::new()));
    }
    if todo.is_empty() {
        return Ok(written(
            result("in_sync", "release and all assets identical"),
            0,
        ));
    }
    if dry {
        let list: Vec<String> = todo
            .iter()
            .map(|(a, n)| format!("{a} {n}").trim().to_owned())
            .collect();
        return Ok(written(
            result("planned", format!("would write: {}", list.join(", "))),
            0,
        ));
    }
    // Gates before the first write (R6, R7): CI must be provably off on the copy.
    let (status, perms) = api
        .get_json(&format!("/repos/{repo}/actions/permissions"))
        .await?;
    // Fail closed with the real reason: an unreadable answer is never reported as "Actions is on".
    if status != 200 {
        return Ok(result(
            "blocked_ci",
            format!(
                "cannot read the Actions setting of the GitHub copy (HTTP {status}); R6/R7: nothing is written until CI is provably off there"
            ),
        ));
    }
    match perms.as_ref().and_then(|p| p["enabled"].as_bool()) {
        Some(false) => {}
        Some(true) => {
            return Ok(result(
                "blocked_ci",
                "Actions is on for the GitHub copy; R6/R7: nothing is written until CI is off there",
            ));
        }
        None => {
            return Ok(result(
                "blocked_ci",
                "cannot read the Actions setting of the GitHub copy (the answer has no `enabled` field); R6/R7: nothing is written until CI is provably off there",
            ));
        }
    }
    if let Err(Stop::Contract(error)) = primary.verify_all().await {
        return Ok(result(
            "failed",
            format!("the primary does not verify: {error}"),
        ));
    }
    let writes_before = api.writes() + uploads.writes();
    let created = release.is_none();
    let mut release = match release {
        Some(r) => r,
        None => {
            let body = json!({
                "tag_name": primary.tag, "name": primary.title(), "body": primary.body(),
                "draft": true, "prerelease": primary.prerelease()});
            let (status, made) = api
                .json(
                    Method::POST,
                    &format!("/repos/{repo}/releases"),
                    Some(&body),
                )
                .await?;
            let Some(made) = made.filter(|_| status == 201) else {
                return Ok(http_error("creating the release", status));
            };
            log(
                "github-release-created",
                json!({"repo": repo, "tag": primary.tag}),
            );
            made
        }
    };
    let id = release["id"].as_u64().unwrap_or(0);
    let work = tempfile::Builder::new()
        .prefix("release-upload-")
        .tempdir()
        .map_err(|e| Stop::Io(e.to_string()))?;
    for (action, name) in &todo {
        if *action != "upload" && *action != "replace-stub" {
            continue;
        }
        if *action == "replace-stub" {
            let stub = far[name]["id"].as_u64().unwrap_or(0);
            api.call(
                Method::DELETE,
                &format!("/repos/{repo}/releases/assets/{stub}"),
                Payload::None,
                &[],
            )
            .await?;
            log("github-stub-removed", json!({"repo": repo, "asset": name}));
        }
        let path = work.path().join("asset");
        primary.fetch(name, &path).await?;
        let size = tokio::fs::metadata(&path)
            .await
            .map_err(|e| Stop::Io(e.to_string()))?
            .len();
        let response = uploads
            .call(
                Method::POST,
                &format!(
                    "/repos/{repo}/releases/{id}/assets?name={}",
                    cidf::url::encode(name)
                ),
                Payload::File(&path, size),
                &[("content-type", "application/octet-stream")],
            )
            .await?;
        let sent: Value = if response.status == 201 {
            serde_json::from_slice(&response.body).unwrap_or(Value::Null)
        } else {
            Value::Null
        };
        let state_ok = sent["state"].is_null() || sent["state"].as_str() == Some("uploaded");
        let digest_ok = sent["digest"]
            .as_str()
            .filter(|d| !d.is_empty())
            .is_none_or(|d| d == format!("sha256:{}", primary.want[name]));
        if response.status != 201 || sent["size"].as_u64() != Some(size) || !state_ok || !digest_ok
        {
            return Ok(result(
                "failed",
                format!(
                    "uploading {name} answered HTTP {}, {} bytes, digest {}",
                    response.status,
                    sent["size"]
                        .as_u64()
                        .map_or("None".into(), |s| s.to_string()),
                    sent["digest"].as_str().unwrap_or("None")
                ),
            ));
        }
        log(
            "github-asset-uploaded",
            json!({"repo": repo, "asset": name, "bytes": size}),
        );
        let _ = tokio::fs::remove_file(&path).await;
    }
    if created || release["draft"].as_bool() == Some(true) {
        let (status, published) = api
            .json(
                Method::PATCH,
                &format!("/repos/{repo}/releases/{id}"),
                Some(&json!({"draft": false})),
            )
            .await?;
        let Some(published) = published.filter(|_| status == 200) else {
            return Ok(http_error("publishing the release", status));
        };
        release = published;
    }
    if meta_differs {
        let body = json!({"name": primary.title(), "body": primary.body(), "prerelease": primary.prerelease()});
        api.json(
            Method::PATCH,
            &format!(
                "/repos/{repo}/releases/{}",
                release["id"].as_u64().unwrap_or(id)
            ),
            Some(&body),
        )
        .await?;
    }
    let release_id = release["id"].as_u64().unwrap_or(id);
    verify(
        &api,
        primary,
        &repo,
        release_id,
        api.writes() + uploads.writes() - writes_before,
    )
    .await
}

async fn verify(
    api: &Api,
    primary: &Primary,
    repo: &str,
    release_id: u64,
    writes: u64,
) -> Result<CopyResult, Stop> {
    let far = asset_list(api, repo, release_id).await?;
    for (name, size) in &primary.assets {
        let want = format!("sha256:{}", primary.want[name]);
        let ok = far.get(name).is_some_and(|have| {
            have["state"].as_str() == Some("uploaded")
                && have["size"].as_u64() == Some(*size)
                && have["digest"]
                    .as_str()
                    .filter(|d| !d.is_empty())
                    .is_none_or(|d| d == want)
        });
        if !ok {
            return Ok(written(
                result(
                    "failed",
                    format!("read back: {name} is not on the copy as the primary has it"),
                ),
                writes,
            ));
        }
    }
    if let Some(sums) = primary
        .assets
        .keys()
        .find(|n| SUM_FILES.contains(&n.as_str()))
    {
        let id = far[sums]["id"].as_u64().unwrap_or(0);
        let (status, _, digest) = api
            .download(
                &format!("/repos/{repo}/releases/assets/{id}"),
                None,
                &[("accept", "application/octet-stream")],
            )
            .await?;
        if status != 200 || digest != primary.want[sums] {
            return Ok(written(
                result(
                    "failed",
                    format!("read back: {sums} on the copy differs from the primary's"),
                ),
                writes,
            ));
        }
    }
    let mut done = written(
        result("synced", "release and all assets identical, read back"),
        writes,
    );
    done.assets = Some(primary.assets.len());
    Ok(done)
}

#[cfg(test)]
mod token_tests {
    use super::token_failure;

    #[test]
    fn a_copy_that_does_not_exist_yet_waits_and_any_other_token_failure_fails() {
        let absent = format!("github api: {} (404)", cghb::relay::REPOSITORY_ABSENT);
        assert_eq!(
            token_failure(&absent, None, "o/r", "o/r").status,
            "pending_tag"
        );
        assert_eq!(
            token_failure("github-app-id is not a number", None, "o/r", "o/r").status,
            "failed"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_absent_copy_is_done_only_when_the_whole_list_does_not_name_it() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("gate-config.json");
        let absent = cghb::relay::REPOSITORY_ABSENT;
        let status = |why: &str, list: Option<&Path>| token_failure(why, list, "o/r", "o/r").status;
        std::fs::write(
            &file,
            r#"{"repos":{"o/other":{"source":"/state/src/o/other.git"}}}"#,
        )
        .unwrap();
        assert_eq!(status(absent, Some(&file)), "no_copy");
        assert_eq!(status(absent, None), "pending_tag");
        assert_eq!(status("something else", Some(&file)), "failed");
        for named in [
            r#"{"repos":{"O/R":{"source":"/state/src/x/y.git"}}}"#,
            r#"{"repos":{"o/renamed":{"source":"/state/src/o/r.git"}}}"#,
        ] {
            std::fs::write(&file, named).unwrap();
            assert_eq!(status(absent, Some(&file)), "pending_tag", "{named}");
        }
        for says_nothing in ["", "{", "{}", r#"{"repos":{}}"#] {
            std::fs::write(&file, says_nothing).unwrap();
            let answer = token_failure(absent, Some(&file), "o/r", "o/r");
            assert_eq!(answer.status, "pending_tag", "{says_nothing}");
            assert!(
                answer.detail.contains("the gate's list"),
                "{}",
                answer.detail
            );
        }
        let gone = dir.path().join("gone");
        assert_eq!(status(absent, Some(&gone)), "pending_tag");
    }
}
