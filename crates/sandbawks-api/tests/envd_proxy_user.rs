//! The user the E2B SDK asks for reaches envd (issue #67).
//!
//! Each test boots a real envd (filesystem and process services) in-process,
//! with a server-side interceptor that records the `authorization` metadata of
//! every RPC it receives, points a cached sandbox at it, and sends requests
//! through the proxy routers. The assertion is on what envd received, not on
//! what the gateway answered.
//!
//! The tests also pin that the Basic header is never a credential: it is
//! forwarded, but `X-Access-Token` (or a URL signature) is still what lets a
//! request in.

// tonic interceptors return `Result<_, Status>`, which clippy calls large.
#![allow(clippy::result_large_err)]

use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD};
use base64::Engine;
use envd::filesystem::FilesystemService;
use envd::process::ProcessService;
use envd::proto::filesystem::filesystem_server::FilesystemServer;
use envd::proto::process::process_server::ProcessServer;
use sandbawks_api::auth::FakeKeyStore;
use sandbawks_api::envd_auth::envd_access_token;
use sandbawks_api::routes::envd_proxy::{
    unauthenticated_streaming_router, unauthenticated_unary_router,
};
use sandbawks_api::AppState;
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::{Request as GrpcRequest, Status};
use tower::ServiceExt;

const NAMESPACE: &str = "team-acme";
const SANDBOX_ID: &str = "sbx-user";

/// `authorization` metadata of each RPC envd received, in order. `None` for an
/// RPC that carried none.
type Seen = Arc<Mutex<Vec<Option<String>>>>;

/// A running in-process envd and what it has seen.
struct FakeEnvd {
    addr: String,
    seen: Seen,
    root: tempfile::TempDir,
}

fn recorder(seen: Seen) -> impl FnMut(GrpcRequest<()>) -> Result<GrpcRequest<()>, Status> + Clone {
    move |req: GrpcRequest<()>| {
        let value = req
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        seen.lock().unwrap().push(value);
        Ok(req)
    }
}

async fn boot_envd() -> FakeEnvd {
    let root = tempfile::tempdir().unwrap();
    let seen: Seen = Arc::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let filesystem = FilesystemService::new(root.path().to_path_buf()).unwrap();
    let serve = Server::builder()
        .add_service(FilesystemServer::with_interceptor(
            filesystem,
            recorder(seen.clone()),
        ))
        .add_service(ProcessServer::with_interceptor(
            ProcessService::new(),
            recorder(seen.clone()),
        ))
        .serve_with_incoming(TcpListenerStream::new(listener));
    tokio::spawn(serve);
    FakeEnvd { addr, seen, root }
}

/// A gateway state whose [`SANDBOX_ID`] is running at `envd`'s address.
fn state_for(envd: &FakeEnvd) -> AppState {
    use sandbawks_types::{
        ResourceQuantity, ResourceRequests, Sandbox, SandboxSpec, SandboxStatus,
    };
    let state = AppState::for_test(NAMESPACE, Arc::new(FakeKeyStore::default()));
    let spec = SandboxSpec {
        template_ref: "tpl".to_owned(),
        runtime_class_name: None,
        resources: ResourceRequests {
            cpu: "1".parse::<ResourceQuantity>().unwrap(),
            memory: "512Mi".parse::<ResourceQuantity>().unwrap(),
            ephemeral_storage: None,
            cpu_limit: None,
            memory_limit: None,
        },
        timeout_seconds: 60,
        auto_pause: false,
        env: Default::default(),
        metadata: Default::default(),
        network_policy: None,
        desired_phase: None,
        snapshot_retention: None,
        pvc_retention: None,
        tolerations: None,
        node_selector: None,
        security_context: None,
        container_security_context: None,
        volumes: None,
        services: None,
        default_user: None,
        persistence_mode: None,
        volume_claim_templates: None,
        restore_from: None,
    };
    let mut sandbox = Sandbox::new(SANDBOX_ID, spec);
    sandbox.metadata.namespace = Some(NAMESPACE.to_owned());
    sandbox.status = Some(SandboxStatus {
        envd_address: Some(envd.addr.clone()),
        ..Default::default()
    });
    state.envd_cache.apply(&sandbox);
    state
}

fn token(state: &AppState) -> String {
    envd_access_token(&state.signing_key, NAMESPACE, SANDBOX_ID)
}

/// `Basic base64("<user>:")`, as the SDK builds it.
fn basic(user: &str) -> String {
    format!("Basic {}", STANDARD.encode(format!("{user}:")))
}

/// The user names envd's own parser reads out of what it received.
fn users_seen(envd: &FakeEnvd) -> Vec<Option<String>> {
    envd.seen
        .lock()
        .unwrap()
        .iter()
        .map(|v| v.as_deref().and_then(envd::user::basic_auth_username))
        .collect()
}

fn connect_envelope(payload: &[u8]) -> Vec<u8> {
    let mut framed = vec![0u8];
    framed.extend_from_slice(&u32::try_from(payload.len()).unwrap().to_be_bytes());
    framed.extend_from_slice(payload);
    framed
}

/// `process.Process/Start` for `true`, with the access token and an optional
/// Basic user.
async fn start_process(state: &AppState, user: Option<&str>, with_token: bool) -> StatusCode {
    let mut req = Request::builder()
        .method("POST")
        .uri("/process.Process/Start")
        .header("E2b-Sandbox-Id", SANDBOX_ID)
        .header("Content-Type", "application/connect+json");
    if with_token {
        req = req.header("X-Access-Token", token(state));
    }
    if let Some(user) = user {
        req = req.header("Authorization", basic(user));
    }
    let body = connect_envelope(br#"{"process":{"cmd":"true","args":[]}}"#);
    unauthenticated_streaming_router(state.clone())
        .oneshot(req.body(Body::from(body)).unwrap())
        .await
        .unwrap()
        .status()
}

#[tokio::test]
async fn process_start_forwards_the_basic_user() {
    let envd = boot_envd().await;
    let state = state_for(&envd);
    start_process(&state, Some("root"), true).await;
    assert_eq!(users_seen(&envd), vec![Some("root".to_owned())]);
    // Exactly the form envd reads: Basic base64("root:").
    assert_eq!(
        envd.seen.lock().unwrap().clone(),
        vec![Some("Basic cm9vdDo=".to_owned())]
    );
}

#[tokio::test]
async fn process_start_without_a_user_forwards_none() {
    let envd = boot_envd().await;
    let state = state_for(&envd);
    start_process(&state, None, true).await;
    assert_eq!(envd.seen.lock().unwrap().clone(), vec![None]);
}

/// The password half of the header is dropped: only the name reaches envd.
#[tokio::test]
async fn the_basic_password_is_not_forwarded() {
    let envd = boot_envd().await;
    let state = state_for(&envd);
    let req = Request::builder()
        .method("POST")
        .uri("/process.Process/Start")
        .header("E2b-Sandbox-Id", SANDBOX_ID)
        .header("Content-Type", "application/connect+json")
        .header("X-Access-Token", token(&state))
        .header(
            "Authorization",
            format!("Basic {}", STANDARD.encode("root:hunter2")),
        )
        .body(Body::from(connect_envelope(
            br#"{"process":{"cmd":"true"}}"#,
        )))
        .unwrap();
    unauthenticated_streaming_router(state)
        .oneshot(req)
        .await
        .unwrap();
    assert_eq!(
        envd.seen.lock().unwrap().clone(),
        vec![Some("Basic cm9vdDo=".to_owned())]
    );
}

/// The Basic header names a user and nothing else: without `X-Access-Token`
/// the request is `401` and never reaches envd, however it is dressed.
#[tokio::test]
async fn the_basic_header_is_not_a_credential() {
    let envd = boot_envd().await;
    let state = state_for(&envd);
    assert_eq!(
        start_process(&state, Some("root"), false).await,
        StatusCode::UNAUTHORIZED
    );
    // The access token as the Basic password, or as a Bearer token, doesn't
    // authenticate either.
    for value in [
        format!(
            "Basic {}",
            STANDARD.encode(format!("root:{}", token(&state)))
        ),
        format!("Bearer {}", token(&state)),
    ] {
        let req = Request::builder()
            .method("POST")
            .uri("/filesystem.Filesystem/MakeDir")
            .header("E2b-Sandbox-Id", SANDBOX_ID)
            .header("Content-Type", "application/json")
            .header("Authorization", value)
            .body(Body::from(r#"{"path":"/x"}"#))
            .unwrap();
        let status = unauthenticated_unary_router(state.clone())
            .oneshot(req)
            .await
            .unwrap()
            .status();
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }
    assert!(envd.seen.lock().unwrap().is_empty());
}

/// A unary filesystem RPC carries the user too.
#[tokio::test]
async fn unary_filesystem_rpc_forwards_the_basic_user() {
    let envd = boot_envd().await;
    let state = state_for(&envd);
    let dir = envd.root.path().join("made");
    for user in [Some("root"), None] {
        let mut req = Request::builder()
            .method("POST")
            .uri("/filesystem.Filesystem/MakeDir")
            .header("E2b-Sandbox-Id", SANDBOX_ID)
            .header("Content-Type", "application/json")
            .header("X-Access-Token", token(&state));
        if let Some(user) = user {
            req = req.header("Authorization", basic(user));
        }
        let body = format!(r#"{{"path":"{}"}}"#, dir.display());
        unauthenticated_unary_router(state.clone())
            .oneshot(req.body(Body::from(body)).unwrap())
            .await
            .unwrap();
    }
    assert_eq!(users_seen(&envd), vec![Some("root".to_owned()), None]);
}

/// `POST /files?username=` reaches envd's `WriteAll` as the same Basic form.
#[tokio::test]
async fn file_write_forwards_the_username_query_parameter() {
    let envd = boot_envd().await;
    let state = state_for(&envd);
    let file = envd.root.path().join("w.txt");
    for query in ["&username=root", ""] {
        let req = Request::builder()
            .method("POST")
            .uri(format!("/files?path={}{query}", file.display()))
            .header("E2b-Sandbox-Id", SANDBOX_ID)
            .header("Content-Type", "application/octet-stream")
            .header("X-Access-Token", token(&state))
            .body(Body::from("data"))
            .unwrap();
        unauthenticated_unary_router(state.clone())
            .oneshot(req)
            .await
            .unwrap();
    }
    assert_eq!(
        envd.seen.lock().unwrap().clone(),
        vec![Some("Basic cm9vdDo=".to_owned()), None]
    );
}

/// On `/files` the query parameter wins; with no parameter the Basic header is
/// read, as it is on Connect-RPC; with neither, envd gets no user.
#[tokio::test]
async fn files_query_username_beats_the_header() {
    let envd = boot_envd().await;
    let state = state_for(&envd);
    let file = envd.root.path().join("r.txt");
    for (query, header) in [
        ("&username=alice", Some("bob")),
        ("", Some("bob")),
        ("", None),
    ] {
        let mut req = Request::builder()
            .method("GET")
            .uri(format!("/files?path={}{query}", file.display()))
            .header("E2b-Sandbox-Id", SANDBOX_ID)
            .header("X-Access-Token", token(&state));
        if let Some(h) = header {
            req = req.header("Authorization", basic(h));
        }
        unauthenticated_unary_router(state.clone())
            .oneshot(req.body(Body::empty()).unwrap())
            .await
            .unwrap();
    }
    assert_eq!(
        users_seen(&envd),
        vec![Some("alice".to_owned()), Some("bob".to_owned()), None]
    );
}

/// A v1 signature as the SDK computes it, over `username` (empty when absent).
fn signature(path: &str, operation: &str, username: &str, token: &str, exp: i64) -> String {
    let raw = format!("{path}:{operation}:{username}:{token}:{exp}");
    format!(
        "v1_{}",
        STANDARD_NO_PAD.encode(Sha256::digest(raw.as_bytes()))
    )
}

/// A signed download URL needs no header; its `username` still reaches envd,
/// with and without one.
#[tokio::test]
async fn signed_file_url_forwards_the_signed_username() {
    let envd = boot_envd().await;
    let state = state_for(&envd);
    let file = envd.root.path().join("s.txt").display().to_string();
    let exp = chrono::Utc::now().timestamp() + 600;
    for username in ["root", ""] {
        let sig = signature(&file, "read", username, &token(&state), exp);
        let sig = sig.replace('+', "%2B").replace('/', "%2F");
        let user_q = if username.is_empty() {
            String::new()
        } else {
            format!("&username={username}")
        };
        let req = Request::builder()
            .method("GET")
            .uri(format!(
                "/files?path={file}{user_q}&signature={sig}&signature_expiration={exp}"
            ))
            .header("E2b-Sandbox-Id", SANDBOX_ID)
            .body(Body::empty())
            .unwrap();
        unauthenticated_unary_router(state.clone())
            .oneshot(req)
            .await
            .unwrap();
    }
    assert_eq!(
        envd.seen.lock().unwrap().clone(),
        vec![Some("Basic cm9vdDo=".to_owned()), None]
    );
}

/// A signed URL covers only its `username`. A recipient who adds a Basic header
/// of their own, without the access token, must not change who envd runs the
/// request as: the signed empty username stays "no user", for both upload and
/// download.
#[tokio::test]
async fn signed_url_ignores_an_unsigned_basic_header() {
    let envd = boot_envd().await;
    let state = state_for(&envd);
    let file = envd.root.path().join("o.txt").display().to_string();
    let exp = chrono::Utc::now().timestamp() + 600;
    for (method, operation) in [("POST", "write"), ("GET", "read")] {
        let sig = signature(&file, operation, "", &token(&state), exp);
        let sig = sig.replace('+', "%2B").replace('/', "%2F");
        let req = Request::builder()
            .method(method)
            .uri(format!(
                "/files?path={file}&signature={sig}&signature_expiration={exp}"
            ))
            .header("E2b-Sandbox-Id", SANDBOX_ID)
            .header("Authorization", basic("root"))
            .header("Content-Type", "application/octet-stream")
            .body(Body::from("data"))
            .unwrap();
        unauthenticated_unary_router(state.clone())
            .oneshot(req)
            .await
            .unwrap();
    }
    assert_eq!(envd.seen.lock().unwrap().clone(), vec![None, None]);
}

/// A signature that covers a non-empty `username` fixes the user to that name:
/// an unsigned Basic header naming someone else, with no access token, changes
/// nothing, for both upload and download.
#[tokio::test]
async fn signed_username_beats_a_conflicting_unsigned_basic_header() {
    let envd = boot_envd().await;
    let state = state_for(&envd);
    let file = envd.root.path().join("p.txt").display().to_string();
    let exp = chrono::Utc::now().timestamp() + 600;
    for (method, operation) in [("POST", "write"), ("GET", "read")] {
        let sig = signature(&file, operation, "alice", &token(&state), exp);
        let sig = sig.replace('+', "%2B").replace('/', "%2F");
        let req = Request::builder()
            .method(method)
            .uri(format!(
                "/files?path={file}&username=alice&signature={sig}&signature_expiration={exp}"
            ))
            .header("E2b-Sandbox-Id", SANDBOX_ID)
            .header("Authorization", basic("root"))
            .header("Content-Type", "application/octet-stream")
            .body(Body::from("data"))
            .unwrap();
        unauthenticated_unary_router(state.clone())
            .oneshot(req)
            .await
            .unwrap();
    }
    assert_eq!(
        users_seen(&envd),
        vec![Some("alice".to_owned()), Some("alice".to_owned())]
    );
}
