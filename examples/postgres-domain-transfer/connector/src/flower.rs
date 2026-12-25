//! Operator HTTP adapter. Retry only calls with a stable business identity
//! or idempotency key. A lost queue reply may already have acquired leases.
use anyhow::{Context, Result, ensure};
use reqwest::{Url, blocking::Client, redirect::Policy};
use serde_json::{Value, json};
use std::{
    env,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::sleep,
    time::{Duration, Instant, SystemTime},
};
use uuid::Uuid;

#[derive(Debug, thiserror::Error)]
#[error("{code}: {message}")]
pub struct FlowerError {
    pub code: String,
    pub message: String,
    pub retry_ms: u64,
    pub status: u16,
    pub refusal: bool,
}

impl FlowerError {
    pub fn transient(&self) -> bool {
        matches!(self.status, 429 | 502 | 503 | 504)
            || matches!(
                self.code.as_str(),
                "transport" | "invalid_response" | "forward" | "unavailable" | "overloaded"
            )
    }
    pub fn lost_claim(&self) -> bool {
        self.refusal
            && self.code == "INVALID_VALUE"
            && matches!(
                self.message.as_str(),
                "claim token mismatch" | "unknown queue item" | "claim lapsed on its last attempt"
            )
    }
}

pub struct Trace<'a> {
    pub path: &'a str,
    pub body: &'a Value,
    pub result: &'a Value,
    pub timing: &'a str,
    pub start: Instant,
    pub end: Instant,
}
pub type Observer = Arc<dyn Fn(Trace<'_>) + Send + Sync>;

#[derive(Clone)]
pub struct Flower {
    client: Client,
    url: String,
    token: String,
    subject: String,
    db: String,
    module: String,
    pub observer: Option<Observer>,
    route_missing: Arc<AtomicBool>,
    batch: Arc<AtomicBool>,
}

pub struct Claims {
    pub items: Vec<Value>,
    pub batch: bool,
}

fn hint_ms(header: &str) -> u64 {
    if header.bytes().all(|b| b.is_ascii_digit())
        && let Ok(seconds) = header.parse::<u64>()
    {
        return seconds.saturating_mul(1000);
    }
    httpdate::parse_http_date(header)
        .ok()
        .and_then(|d| d.duration_since(SystemTime::now()).ok())
        .map_or(0, |d| d.as_millis() as u64 + 1)
}

impl Flower {
    pub fn new(url: &str, subject: &str, token: &str) -> Result<Self> {
        let endpoint = Url::parse(url)?;
        ensure!(
            matches!(endpoint.scheme(), "http" | "https")
                && endpoint.host_str().is_some()
                && endpoint.username().is_empty()
                && endpoint.password().is_none()
                && endpoint.query().is_none()
                && endpoint.fragment().is_none(),
            "FLOWER_URL must be an HTTP(S) endpoint"
        );
        Ok(Self {
            client: Client::builder()
                .timeout(Duration::from_secs(30))
                .redirect(Policy::none())
                .http1_only()
                .build()?,
            url: url.trim_end_matches('/').into(),
            token: token.into(),
            subject: subject.into(),
            db: "deliveries".into(),
            module: "delivery".into(),
            route_missing: Arc::default(),
            batch: Arc::default(),
            observer: None,
        })
    }

    pub fn from_env(subject: &str, worker: bool) -> Result<Self> {
        let mut token = env::var("FLOWER_TOKEN").unwrap_or_default();
        if worker && let Ok(t) = env::var("FLOWER_WORKER_TOKEN") {
            token = t
        }
        let mut client = Self::new(
            &env::var("FLOWER_URL").unwrap_or_else(|_| "http://127.0.0.1:8080".into()),
            subject,
            &token,
        )?;
        if let Ok(db) = env::var("FLOWER_DB") {
            client.db = db
        }
        if let Ok(module) = env::var("FLOWER_MODULE") {
            client.module = module
        }
        Ok(client)
    }

    fn post(&self, path: &str, body: Value, replay: bool) -> Result<Value> {
        let payload = serde_json::to_vec(&body)?;
        let start = Instant::now();
        let send = || -> reqwest::Result<_> {
            let mut request = self
                .client
                .post(format!("{}{path}", self.url))
                .header("Content-Type", "application/json")
                .body(payload.clone());
            if !self.token.is_empty() {
                request = request.bearer_auth(&self.token)
            }
            let response = request.send()?;
            let get = |key: &str| {
                response
                    .headers()
                    .get(key)
                    .and_then(|s| s.to_str().ok())
                    .unwrap_or_default()
                    .to_owned()
            };
            Ok((
                response.status().as_u16(),
                get("Retry-After"),
                get("Server-Timing"),
                response.bytes()?,
            ))
        };
        let response = match send() {
            Err(e) if replay && !e.is_timeout() && !e.is_connect() => send(),
            first => first,
        };
        let (status, retry, timing, raw) = response.map_err(|e| {
            let message = format!("{e:?}");
            let code = if message.to_lowercase().contains("certificate") {
                "tls_certificate"
            } else {
                "transport"
            };
            FlowerError {
                code: code.into(),
                message,
                retry_ms: 0,
                status: 0,
                refusal: false,
            }
        })?;
        let result = serde_json::from_slice::<Value>(&raw).unwrap_or_default();
        let success = (200..300).contains(&status);
        if !success || result["ok"] != true {
            let refused = result["ok"] == false;
            let code = match result["code"].as_str() {
                Some(c) if refused => c.into(),
                _ if success => "invalid_response".into(),
                _ => match status {
                    429 => "overloaded".into(),
                    502..=504 => "unavailable".into(),
                    _ => format!("HTTP_{status}"),
                },
            };
            return Err(FlowerError {
                code,
                message: result["message"]
                    .as_str()
                    .map(String::from)
                    .unwrap_or_else(|| format!("unexpected HTTP {status} response at {path}")),
                retry_ms: hint_ms(&retry)
                    .max(result["retry_after_ms"].as_u64().unwrap_or_default()),
                status,
                refusal: status == 200 && refused,
            }
            .into());
        }
        if let Some(observer) = &self.observer {
            observer(Trace {
                path,
                body: &body,
                result: &result,
                timing: &timing,
                start,
                end: Instant::now(),
            })
        }
        Ok(result)
    }

    fn call(&self, path: &str, name: &str, args: Value, key: bool) -> Result<Value> {
        let mut body = json!({"db":self.db,"module":self.module,"name":name,"args":args,"principal":{"subject":self.subject}});
        if key {
            body["idempotency_key"] = json!(Uuid::new_v4().to_string())
        }
        let mut result = self.post(path, body, true)?;
        Ok(result
            .get_mut("value")
            .context("missing Flower value")?
            .take())
    }
    pub fn query(&self, name: &str, args: Value) -> Result<Value> {
        for attempt in 0..=5 {
            let reply = self.call("/v1/query", name, args.clone(), false);
            if attempt == 5
                || !reply.as_ref().is_err_and(|e| {
                    e.downcast_ref::<FlowerError>()
                        .is_some_and(|e| e.code == "stale_replica")
                })
            {
                return reply;
            }
            sleep(Duration::from_millis(10 << attempt))
        }
        unreachable!()
    }
    pub fn status(&self) -> Result<Value> {
        self.query("status", json!({}))
    }
    pub fn mutate(&self, name: &str, args: Value) -> Result<Value> {
        self.call("/v1/mutate", name, args, true)
    }
    pub fn mark(&self, id: &str, command: &str) -> Result<Value> {
        self.call(
            "/v1/mutate",
            "mark",
            json!({"id":id,"command_id":command}),
            false,
        )
    }

    pub fn batch_complete(&self) -> bool {
        self.batch.load(Ordering::Relaxed) && !self.route_missing.load(Ordering::Relaxed)
    }
    fn claims(&self, mut reply: Value) -> Result<Claims> {
        self.batch
            .store(reply["batch_complete"] == true, Ordering::Relaxed);
        let items = reply["items"].as_array_mut().ok_or_else(|| FlowerError {
            code: "invalid_response".into(),
            message: "queue response has no claims list".into(),
            status: 200,
            retry_ms: 0,
            refusal: false,
        })?;
        Ok(Claims {
            items: std::mem::take(items),
            batch: reply["batch_complete"] == true && !self.route_missing.load(Ordering::Relaxed),
        })
    }
    pub fn poll(&self, queue: &str, owner: &str, limit: usize, lease_ms: u64) -> Result<Claims> {
        self.claims(self.post(
            "/v1/queue/poll",
            json!({"db":self.db,"queue":queue,"owner":owner,"limit":limit,"lease_ms":lease_ms}),
            false,
        )?)
    }
    pub fn settle(
        &self,
        queue: &str,
        reports: &[Value],
        next: Option<&Value>,
        release: bool,
    ) -> Result<Claims> {
        let mut body = json!({"db":self.db,"queue":queue});
        let batch = reports.len() > 1;
        let action = if batch {
            body["claims"] = json!(reports);
            "complete-batch"
        } else {
            body["id"] = reports[0]["id"].clone();
            body["token"] = reports[0]["token"].clone();
            if release {
                body["delay_ms"] = json!(250);
                "release"
            } else {
                "complete"
            }
        };
        if let Some(next) = next {
            body["next"] = next.clone()
        }
        match self.post(&format!("/v1/queue/{action}"), body, false) {
            Ok(reply) if next.is_some() || batch => self.claims(reply),
            Ok(_) => Ok(Claims {
                items: vec![],
                batch: false,
            }),
            Err(mut e) => {
                if batch
                    && let Some(err) = e.downcast_mut::<FlowerError>()
                    && err.status == 404
                    && matches!(
                        err.code.to_ascii_lowercase().as_str(),
                        "http_404" | "not_found" | "route_not_found"
                    )
                {
                    self.route_missing.store(true, Ordering::Relaxed);
                    err.code = "unavailable".into()
                }
                Err(e)
            }
        }
    }
}
