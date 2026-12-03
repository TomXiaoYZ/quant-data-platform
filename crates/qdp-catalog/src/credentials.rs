//! 开放湖表短期最小权限只读凭据签发（`CredentialVendor`）：
//! 本地 `file://` 无凭据直通、AWS/MinIO STS `AssumeRole` 会话策略与 Google Cloud STS Downscoped CAB。

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use quick_xml::Reader;
use quick_xml::events::Event;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use url::{Url, form_urlencoded};

use crate::CatalogError;
use crate::sql_catalog::percent_decode_lossy;

/// 短期凭据硬上限：15 分钟（900 秒）。
pub const MAX_CREDENTIAL_TTL_SECS: u64 = 900;
/// 默认凭据有效期：15 分钟（满足 AWS/MinIO STS `>= 900s` 下限与 QDP `<= 900s` 上限）。
pub const DEFAULT_CREDENTIAL_TTL: Duration = Duration::from_secs(MAX_CREDENTIAL_TTL_SECS);
const HTTP_TIMEOUT: Duration = Duration::from_secs(10);
const GOOGLE_STS_ENDPOINT: &str = "https://sts.googleapis.com/v1/token";
const TOKEN_EXCHANGE_GRANT: &str = "urn:ietf:params:oauth:grant-type:token-exchange";
const ACCESS_TOKEN_TYPE: &str = "urn:ietf:params:oauth:token-type:access_token";

type HmacSha256 = Hmac<Sha256>;
fn sto(msg: &str) -> CatalogError {
    CatalogError::Storage(msg.into())
}
fn inv(msg: &str) -> CatalogError {
    CatalogError::InvalidArgument(msg.into())
}

/// 校验凭据 TTL 位于 `1..=900` 秒闭区间内。
pub fn validate_ttl(ttl: Duration) -> Result<u64, CatalogError> {
    let secs = ttl.as_secs();
    if secs == 0 || ttl > Duration::from_secs(MAX_CREDENTIAL_TTL_SECS) {
        return Err(inv("credential ttl must be in 1..=900 seconds"));
    }
    Ok(secs)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageScheme {
    LocalFile,
    S3,
    Gcs,
}

/// 经路径安全与 Confused-Deputy 一致性核验的规范表根路径。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedTableLocation {
    scheme: StorageScheme,
    bucket: Option<String>,
    prefix: String,
    canonical_uri: String,
}

impl ValidatedTableLocation {
    /// 核验 `TableMetadata.location()` 与数据库受信任 `metadata_location` 属于同一表根：
    /// 拒绝桶根、`.`/`..` 遍历（含百分号编码）、IAM/CEL 通配符与注入字符，
    /// 并要求 `trusted_metadata_location` 严格位于 `<table_location>/metadata/<file>` 之下。
    pub fn parse_and_verify(table_loc: &str, trusted_meta: &str) -> Result<Self, CatalogError> {
        let (tbl, meta) = (parse_uri(table_loc)?, parse_uri(trusted_meta)?);
        if tbl.scheme != meta.scheme || tbl.bucket != meta.bucket {
            return Err(sto("table location does not match metadata storage"));
        }
        let dir = format!("{}/metadata/", tbl.prefix);
        let file = meta
            .prefix
            .strip_prefix(&dir)
            .ok_or_else(|| sto("table location is not parent root of metadata"))?;
        if file.is_empty() || file.contains('/') {
            return Err(sto("metadata_location is not a direct metadata file"));
        }
        Ok(tbl)
    }

    pub fn scheme(&self) -> StorageScheme {
        self.scheme
    }
    pub fn bucket(&self) -> Option<&str> {
        self.bucket.as_deref()
    }
    pub fn prefix(&self) -> &str {
        &self.prefix
    }
    pub fn canonical_uri(&self) -> &str {
        &self.canonical_uri
    }
}

fn parse_uri(raw: &str) -> Result<ValidatedTableLocation, CatalogError> {
    let bad_chr = |s: &str| {
        s.chars().any(|c| {
            c.is_control()
                || matches!(
                    c,
                    '*' | '?' | '"' | '\'' | '\\' | '$' | '{' | '}' | '#' | '\0'
                )
        })
    };
    let dot_seg = |u: &str| {
        let p = u
            .split_once("://")
            .map_or(u, |(_, r)| r.find('/').map_or("", |i| &r[i..]));
        p.split(['/', '\\']).any(|s| s == "." || s == "..")
    };
    if raw.is_empty() || raw != raw.trim() || bad_chr(raw) {
        return Err(sto("storage uri contains forbidden characters"));
    }
    let decoded = percent_decode_lossy(raw);
    if bad_chr(&decoded) || dot_seg(&decoded) || dot_seg(raw) {
        return Err(sto("storage uri contains traversal or wildcard"));
    }
    let url = Url::parse(raw).map_err(|_| sto("invalid storage uri"))?;
    if url.query().is_some()
        || url.fragment().is_some()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(sto("storage uri must not contain query, fragment, or auth"));
    }
    let scheme = match url.scheme() {
        "file" => StorageScheme::LocalFile,
        "s3" => StorageScheme::S3,
        "gs" => StorageScheme::Gcs,
        _ => return Err(sto("unsupported storage scheme")),
    };
    let bucket = match scheme {
        StorageScheme::LocalFile => {
            if !matches!(url.host_str(), None | Some("" | "localhost")) || url.port().is_some() {
                return Err(sto("invalid host in file:// location"));
            }
            None
        }
        StorageScheme::S3 | StorageScheme::Gcs => {
            if raw.contains('%') || url.port().is_some() {
                return Err(sto("cloud uri must not contain percent-encoding or port"));
            }
            let b = url.host_str().ok_or_else(|| sto("missing bucket"))?;
            let bs = b.as_bytes();
            let ok = (3..=63).contains(&bs.len())
                && !b.contains("..")
                && !matches!(bs.first(), Some(b'.' | b'-'))
                && !matches!(bs.last(), Some(b'.' | b'-'))
                && bs
                    .iter()
                    .all(|c| matches!(c, b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_'));
            if !ok {
                return Err(sto("invalid bucket name"));
            }
            Some(b.to_owned())
        }
    };
    let decoded_path = percent_decode_lossy(url.path());
    let lead = decoded_path.strip_prefix('/').unwrap_or(&decoded_path);
    let trimmed = lead.strip_suffix('/').unwrap_or(lead);
    if trimmed.is_empty()
        || bad_chr(trimmed)
        || trimmed
            .split('/')
            .any(|s| s.is_empty() || s == "." || s == "..")
    {
        return Err(sto("table prefix must be non-empty and normalized"));
    }
    let canonical_uri = match (&scheme, &bucket) {
        (StorageScheme::LocalFile, _) => format!("file:///{trimmed}"),
        (StorageScheme::S3, Some(b)) => format!("s3://{b}/{trimmed}"),
        (StorageScheme::Gcs, Some(b)) => format!("gs://{b}/{trimmed}"),
        _ => return Err(sto("invalid storage uri")),
    };
    Ok(ValidatedTableLocation {
        scheme,
        bucket,
        prefix: trimmed.to_owned(),
        canonical_uri,
    })
}

/// 凭据签发请求（已通过双重准入与表根路径核验）。
#[derive(Debug, Clone)]
pub struct CredentialRequest {
    pub table_ident: String,
    pub location: ValidatedTableLocation,
    pub ttl: Duration,
}

/// 已签发的短期存储凭据；`Debug` 自动脱敏，绝不回显凭据值。
#[derive(Clone, PartialEq, Eq)]
pub struct VendedCredentials {
    pub prefix: String,
    pub config: BTreeMap<String, String>,
    pub expires_at_ms: Option<i64>,
}

impl fmt::Debug for VendedCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "VendedCredentials({}, [REDACTED])", self.prefix)
    }
}

#[async_trait]
pub trait CredentialVendor: Send + Sync {
    async fn vend(&self, request: &CredentialRequest) -> Result<VendedCredentials, CatalogError>;
}

/// 本地 `file://` 无凭据直通签发器。
#[derive(Debug, Default, Clone, Copy)]
pub struct LocalFsPassthroughVendor;

#[async_trait]
impl CredentialVendor for LocalFsPassthroughVendor {
    async fn vend(&self, req: &CredentialRequest) -> Result<VendedCredentials, CatalogError> {
        validate_ttl(req.ttl)?;
        if req.location.scheme() != StorageScheme::LocalFile {
            return Err(sto("local passthrough only supports file:// locations"));
        }
        Ok(VendedCredentials {
            prefix: req.location.canonical_uri().to_owned(),
            config: BTreeMap::new(),
            expires_at_ms: None,
        })
    }
}

/// 按存储协议（`file://` / `s3://` / `gs://`）路由至对应签发器；未配置协议 fail-closed。
#[derive(Default, Clone)]
pub struct SchemeRouterVendor {
    local: Option<Arc<dyn CredentialVendor>>,
    s3: Option<Arc<dyn CredentialVendor>>,
    gcs: Option<Arc<dyn CredentialVendor>>,
}

impl SchemeRouterVendor {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn with_local(mut self, v: Arc<dyn CredentialVendor>) -> Self {
        self.local = Some(v);
        self
    }
    pub fn with_s3(mut self, v: Arc<dyn CredentialVendor>) -> Self {
        self.s3 = Some(v);
        self
    }
    pub fn with_gcs(mut self, v: Arc<dyn CredentialVendor>) -> Self {
        self.gcs = Some(v);
        self
    }
}

#[async_trait]
impl CredentialVendor for SchemeRouterVendor {
    async fn vend(&self, req: &CredentialRequest) -> Result<VendedCredentials, CatalogError> {
        let v = match req.location.scheme() {
            StorageScheme::LocalFile => self.local.as_ref(),
            StorageScheme::S3 => self.s3.as_ref(),
            StorageScheme::Gcs => self.gcs.as_ref(),
        };
        v.ok_or_else(|| sto("no credential vendor for storage scheme"))?
            .vend(req)
            .await
    }
}

fn build_http_client(endpoint: &str) -> Result<Client, CatalogError> {
    let url = Url::parse(endpoint).map_err(|_| inv("invalid sts endpoint url"))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(inv("sts endpoint must use http or https"));
    }
    Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(HTTP_TIMEOUT)
        .build()
        .map_err(|_| sto("failed to initialize sts http client"))
}

/// AWS / MinIO STS `AssumeRole` 配置；`Debug` 脱敏长期密钥与会话令牌。
#[derive(Clone)]
pub struct S3StsConfig {
    pub sts_endpoint: String,
    pub region: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
    pub role_arn: String,
    pub role_session_prefix: String,
    pub s3_endpoint: Option<String>,
    pub path_style_access: bool,
}

impl fmt::Debug for S3StsConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("S3StsConfig([REDACTED])")
    }
}

/// 纯血 Rust AWS SigV4 STS `AssumeRole` 表前缀只读凭据签发器。
#[derive(Clone)]
pub struct S3StsCredentialVendor {
    config: S3StsConfig,
    http: Client,
}

impl S3StsCredentialVendor {
    pub fn new(config: S3StsConfig) -> Result<Self, CatalogError> {
        let reqs = [
            &config.sts_endpoint,
            &config.region,
            &config.access_key_id,
            &config.secret_access_key,
            &config.role_arn,
        ];
        if reqs.iter().any(|s| s.trim().is_empty()) {
            return Err(inv("s3 sts configuration fields must not be empty"));
        }
        let http = build_http_client(&config.sts_endpoint)?;
        Ok(Self { config, http })
    }
}

/// 构造仅授予目标表前缀对象只读与精确前缀列举的 IAM Session Policy（防兄弟目录前缀越界）。
pub fn build_s3_session_policy(bucket: &str, prefix: &str) -> String {
    json!({
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Action": ["s3:GetObject"],
                "Resource": [format!("arn:aws:s3:::{bucket}/{prefix}/*")]
            },
            {
                "Effect": "Allow",
                "Action": ["s3:ListBucket"],
                "Resource": [format!("arn:aws:s3:::{bucket}")],
                "Condition": {
                    "StringLike": { "s3:prefix": [format!("{prefix}/*"), format!("{prefix}/")] }
                }
            }
        ]
    })
    .to_string()
}

#[async_trait]
impl CredentialVendor for S3StsCredentialVendor {
    async fn vend(&self, req: &CredentialRequest) -> Result<VendedCredentials, CatalogError> {
        let ttl_secs = validate_ttl(req.ttl)?;
        if req.location.scheme() != StorageScheme::S3 {
            return Err(sto("s3 sts vendor only supports s3:// locations"));
        }
        let bucket = req.location.bucket().ok_or_else(|| sto("missing bucket"))?;
        let policy = build_s3_session_policy(bucket, req.location.prefix());
        let sess = sanitize_session_name(&self.config.role_session_prefix, &req.table_ident);
        let dur = ttl_secs.to_string();
        let body = form_urlencoded::Serializer::new(String::new())
            .extend_pairs([
                ("Action", "AssumeRole"),
                ("DurationSeconds", &dur),
                ("Policy", &policy),
                ("RoleArn", &self.config.role_arn),
                ("RoleSessionName", &sess),
                ("Version", "2011-06-15"),
            ])
            .finish();

        let now = Utc::now();
        let (amz_date, payload_hash, auth) = sign_sts_post(&self.config, &body, now)?;
        let mut call = self
            .http
            .post(&self.config.sts_endpoint)
            .header("content-type", "application/x-www-form-urlencoded")
            .header("x-amz-date", &amz_date)
            .header("x-amz-content-sha256", &payload_hash)
            .header("authorization", &auth)
            .body(body);
        if let Some(tok) = &self.config.session_token {
            call = call.header("x-amz-security-token", tok);
        }

        let resp = call
            .send()
            .await
            .map_err(|_| sto("s3 sts request failed"))?;
        if !resp.status().is_success() {
            return Err(sto("s3 sts upstream error"));
        }
        let xml = resp
            .text()
            .await
            .map_err(|_| sto("s3 sts body unreadable"))?;
        let (ak, sk, tok, raw_exp_ms) = parse_assume_role_xml(&xml)?;
        let req_ms = now.timestamp_millis();
        let max_ms = req_ms.saturating_add(i64::try_from(ttl_secs).unwrap_or(900) * 1_000);
        // 仅允许极小（5 秒）时钟抖动；若上游忽略 DurationSeconds 签发超期令牌则 fail-closed 拒发。
        if raw_exp_ms <= Utc::now().timestamp_millis() || raw_exp_ms > max_ms.saturating_add(5_000)
        {
            return Err(sto("s3 sts credential lifetime outside allowed ttl"));
        }
        let exp_ms = raw_exp_ms.min(max_ms);

        let mut cfg = BTreeMap::from([
            ("s3.access-key-id".into(), ak),
            ("s3.secret-access-key".into(), sk),
            ("s3.session-token".into(), tok),
            ("s3.session-token-expires-at-ms".into(), exp_ms.to_string()),
            ("s3.region".into(), self.config.region.clone()),
            ("client.region".into(), self.config.region.clone()),
        ]);
        if let Some(ep) = &self.config.s3_endpoint {
            cfg.insert("s3.endpoint".into(), ep.clone());
        }
        if self.config.path_style_access {
            cfg.insert("s3.path-style-access".into(), "true".into());
        }
        Ok(VendedCredentials {
            prefix: req.location.canonical_uri().to_owned(),
            config: cfg,
            expires_at_ms: Some(exp_ms),
        })
    }
}

fn sign_sts_post(
    cfg: &S3StsConfig,
    body: &str,
    now: DateTime<Utc>,
) -> Result<(String, String, String), CatalogError> {
    let url = Url::parse(&cfg.sts_endpoint).map_err(|_| sto("invalid sts endpoint"))?;
    let host = match (url.host_str(), url.port()) {
        (Some(h), Some(p)) => format!("{h}:{p}"),
        (Some(h), None) => h.to_owned(),
        _ => return Err(sto("missing sts host")),
    };
    let uri = if url.path().is_empty() {
        "/"
    } else {
        url.path()
    };
    let (amz_date, stamp) = (
        now.format("%Y%m%dT%H%M%SZ").to_string(),
        now.format("%Y%m%d").to_string(),
    );
    let payload_hash = hex::encode(Sha256::digest(body.as_bytes()));
    let mut hdrs = BTreeMap::from([
        ("content-type", "application/x-www-form-urlencoded"),
        ("host", host.as_str()),
        ("x-amz-content-sha256", payload_hash.as_str()),
        ("x-amz-date", amz_date.as_str()),
    ]);
    if let Some(tok) = &cfg.session_token {
        hdrs.insert("x-amz-security-token", tok.as_str());
    }
    let ch: String = hdrs
        .iter()
        .map(|(k, v)| format!("{k}:{}\n", v.trim()))
        .collect();
    let sh = hdrs.keys().copied().collect::<Vec<_>>().join(";");
    let cr = format!("POST\n{uri}\n\n{ch}\n{sh}\n{payload_hash}");
    let scope = format!("{stamp}/{}/sts/aws4_request", cfg.region);
    let s2s = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        hex::encode(Sha256::digest(cr.as_bytes()))
    );
    let k = hmac_sha256(
        format!("AWS4{}", cfg.secret_access_key).as_bytes(),
        stamp.as_bytes(),
    )?;
    let k = hmac_sha256(&k, cfg.region.as_bytes())?;
    let k = hmac_sha256(&k, b"sts")?;
    let k = hmac_sha256(&k, b"aws4_request")?;
    let sig = hex::encode(hmac_sha256(&k, s2s.as_bytes())?);
    let auth = format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={sh}, Signature={sig}",
        cfg.access_key_id
    );
    Ok((amz_date, payload_hash, auth))
}

fn hmac_sha256(key: &[u8], msg: &[u8]) -> Result<Vec<u8>, CatalogError> {
    let mut mac = HmacSha256::new_from_slice(key).map_err(|_| sto("hmac init failed"))?;
    mac.update(msg);
    Ok(mac.finalize().into_bytes().to_vec())
}

fn sanitize_session_name(prefix: &str, ident: &str) -> String {
    let p = if prefix.trim().is_empty() {
        "qdp"
    } else {
        prefix
    };
    let clean: String = format!("{p}-{ident}")
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '+' | '=' | ',' | '.' | '@' | '-' | '_') {
                c
            } else {
                '_'
            }
        })
        .take(64)
        .collect();
    if clean.len() < 2 {
        "qdp-ro".into()
    } else {
        clean
    }
}

fn parse_assume_role_xml(xml: &str) -> Result<(String, String, String, i64), CatalogError> {
    let (mut r, mut in_creds, mut tag) = (Reader::from_str(xml), false, None::<String>);
    let mut map: BTreeMap<String, String> = BTreeMap::new();
    loop {
        match r.read_event() {
            Ok(Event::Start(e)) => {
                let n = String::from_utf8_lossy(e.local_name().as_ref()).into_owned();
                if n == "Credentials" {
                    in_creds = true;
                } else if in_creds {
                    tag = Some(n);
                }
            }
            Ok(Event::End(e)) => {
                if e.local_name().as_ref() == b"Credentials" {
                    in_creds = false;
                }
                tag = None;
            }
            Ok(Event::Text(e)) if tag.is_some() => {
                let v = e.decode().map_err(|_| sto("invalid sts xml text"))?;
                if let Some(t) = &tag {
                    map.entry(t.clone()).or_default().push_str(&v);
                }
            }
            Ok(Event::CData(e)) if tag.is_some() => {
                let v = std::str::from_utf8(e.as_ref()).map_err(|_| sto("invalid sts cdata"))?;
                if let Some(t) = &tag {
                    map.entry(t.clone()).or_default().push_str(v);
                }
            }
            Ok(Event::GeneralRef(e)) if tag.is_some() => {
                let ch = match e.resolve_char_ref().map_err(|_| sto("invalid xml ref"))? {
                    Some(c) => c.to_string(),
                    None => {
                        let name = e.decode().map_err(|_| sto("invalid xml entity"))?;
                        quick_xml::escape::resolve_xml_entity(&name)
                            .ok_or_else(|| sto("unknown xml entity"))?
                            .to_owned()
                    }
                };
                if let Some(t) = &tag {
                    map.entry(t.clone()).or_default().push_str(&ch);
                }
            }
            Ok(Event::Eof) => break,
            Err(_) => return Err(sto("malformed s3 sts xml response")),
            _ => {}
        }
    }
    let mut take = |k: &str| {
        map.remove(k)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| sto("incomplete s3 sts credentials"))
    };
    let (ak, sk, tok, exp) = (
        take("AccessKeyId")?,
        take("SecretAccessKey")?,
        take("SessionToken")?,
        take("Expiration")?,
    );
    let ms = DateTime::parse_from_rfc3339(exp.trim())
        .map_err(|_| sto("invalid s3 sts expiration"))?
        .timestamp_millis();
    Ok((ak, sk, tok, ms))
}

/// Google Cloud STS Downscoped CAB Token 配置；`Debug` 自动脱敏基础 OAuth 令牌。
///
/// Google STS 下发的降权令牌继承源令牌实际生命周期（服务账号场景下返回 `expires_in`，
/// Cloud Identity / Workspace 用户场景下可能省略 `expires_in`）；调用方须提供短效源令牌，
/// 并在省略 `expires_in` 的场景下配置受信任的 `subject_token_expires_at` 以便强校 `<= 15m`。
#[derive(Clone)]
pub struct GcsDownscopedConfig {
    pub sts_endpoint: String,
    pub subject_token: String,
    pub subject_token_expires_at: Option<DateTime<Utc>>,
}

impl GcsDownscopedConfig {
    pub fn new(sts_endpoint: impl Into<String>, subject_token: impl Into<String>) -> Self {
        Self {
            sts_endpoint: sts_endpoint.into(),
            subject_token: subject_token.into(),
            subject_token_expires_at: None,
        }
    }
    pub fn google_sts(subject_token: impl Into<String>) -> Self {
        Self::new(GOOGLE_STS_ENDPOINT, subject_token)
    }
    pub fn with_subject_token_expires_at(mut self, expires_at: DateTime<Utc>) -> Self {
        self.subject_token_expires_at = Some(expires_at);
        self
    }
}

impl fmt::Debug for GcsDownscopedConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GcsDownscopedConfig([REDACTED])")
    }
}

/// 纯血 Rust Google Cloud STS Downscoped CAB 表前缀只读凭据签发器。
#[derive(Clone)]
pub struct GcsDownscopedVendor {
    config: GcsDownscopedConfig,
    http: Client,
}

impl GcsDownscopedVendor {
    pub fn new(config: GcsDownscopedConfig) -> Result<Self, CatalogError> {
        if config.sts_endpoint.trim().is_empty() || config.subject_token.trim().is_empty() {
            return Err(inv("gcs sts configuration fields must not be empty"));
        }
        let http = build_http_client(&config.sts_endpoint)?;
        Ok(Self { config, http })
    }
}

/// 构造精确限定对象前缀与对象列举前缀的 Google IAM Credential Access Boundary JSON。
pub fn build_gcs_cab_options(bucket: &str, prefix: &str) -> String {
    let expr = format!(
        "resource.name.startsWith('projects/_/buckets/{bucket}/objects/{prefix}/') \
         || api.getAttribute('storage.googleapis.com/objectListPrefix', '').startsWith('{prefix}/')"
    );
    json!({
        "accessBoundary": {
            "accessBoundaryRules": [{
                "availableResource": format!("//storage.googleapis.com/projects/_/buckets/{bucket}"),
                "availablePermissions": ["inRole:roles/storage.objectViewer"],
                "availabilityCondition": { "title": "qdp-table-prefix-readonly", "expression": expr }
            }]
        }
    })
    .to_string()
}

#[derive(Serialize)]
struct GcsStsReq<'a> {
    grant_type: &'static str,
    requested_token_type: &'static str,
    subject_token: &'a str,
    subject_token_type: &'static str,
    options: &'a str,
}

#[derive(Deserialize)]
struct GcsStsResp {
    access_token: String,
    expires_in: Option<u64>,
}

#[async_trait]
impl CredentialVendor for GcsDownscopedVendor {
    async fn vend(&self, req: &CredentialRequest) -> Result<VendedCredentials, CatalogError> {
        let ttl_secs = validate_ttl(req.ttl)?;
        if req.location.scheme() != StorageScheme::Gcs {
            return Err(sto("gcs vendor only supports gs:// locations"));
        }
        let bucket = req.location.bucket().ok_or_else(|| sto("missing bucket"))?;
        let options = build_gcs_cab_options(bucket, req.location.prefix());
        let payload = GcsStsReq {
            grant_type: TOKEN_EXCHANGE_GRANT,
            requested_token_type: ACCESS_TOKEN_TYPE,
            subject_token: &self.config.subject_token,
            subject_token_type: ACCESS_TOKEN_TYPE,
            options: &options,
        };
        let req_ms = Utc::now().timestamp_millis();
        let resp = self
            .http
            .post(&self.config.sts_endpoint)
            .json(&payload)
            .send()
            .await
            .map_err(|_| sto("gcs sts request failed"))?;
        if !resp.status().is_success() {
            return Err(sto("gcs sts upstream error"));
        }
        let body: GcsStsResp = resp
            .json()
            .await
            .map_err(|_| sto("malformed gcs sts resp"))?;
        if body.access_token.trim().is_empty() {
            return Err(sto("incomplete gcs sts token response"));
        }
        let max_ms = req_ms.saturating_add(i64::try_from(ttl_secs).unwrap_or(900) * 1_000);
        let exp_ms = match body.expires_in {
            Some(secs) => {
                if secs == 0 || secs > ttl_secs || secs > MAX_CREDENTIAL_TTL_SECS {
                    return Err(sto("gcs sts token lifetime exceeds allowed ttl"));
                }
                req_ms.saturating_add(i64::try_from(secs).unwrap_or(900) * 1_000)
            }
            None => {
                let src = self
                    .config
                    .subject_token_expires_at
                    .ok_or_else(|| sto("gcs sts omitted expires_in without trusted source exp"))?;
                let src_ms = src.timestamp_millis();
                if src_ms <= Utc::now().timestamp_millis() || src_ms > max_ms {
                    return Err(sto("gcs source token lifetime outside allowed ttl"));
                }
                src_ms
            }
        };
        let cfg = BTreeMap::from([
            ("gcs.oauth2.token".into(), body.access_token),
            ("gcs.oauth2.token-expires-at".into(), exp_ms.to_string()),
        ]);
        Ok(VendedCredentials {
            prefix: req.location.canonical_uri().to_owned(),
            config: cfg,
            expires_at_ms: Some(exp_ms),
        })
    }
}
