//! A loopback HTTP server for one verified web bundle.
//!
//! Core refuses a WebSocket from a page whose origin it does not trust, and
//! an app's own URL scheme or intercepted host is such an origin. A page
//! loaded from `http://127.0.0.1:<port>` has a loopback origin, which Core
//! trusts on any port, so it can reach the node.

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use parking_lot::Mutex;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::bundle::WebBundle;
use crate::error::MobileError;
use crate::runtime;
use crate::settings::bind_loopback;

struct Serving {
    /// Dropping it stops the server.
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

/// Serves a [`WebBundle`] on `127.0.0.1` until it is stopped or dropped.
///
/// iOS closes the listening sockets of a suspended app, so hosts stop the
/// server when the app goes to the background and start it when it returns, as
/// they do with the node. A start asks for the port the server had before, but
/// another app may have taken it: load the URL and rebuild the WebView bridge
/// for the origin that this start returned.
#[derive(uniffi::Object)]
pub struct BundleServer {
    bundle: Arc<WebBundle>,
    /// Held across a whole start or stop, so two never overlap.
    serving: tokio::sync::Mutex<Option<Serving>>,
    preferred_port: Mutex<Option<u16>>,
    origin: Mutex<Option<String>>,
}

impl BundleServer {
    async fn start_on_runtime(self: Arc<Self>) -> Result<String, MobileError> {
        let mut serving = self.serving.lock().await;
        if let (Some(_), Some(origin)) = (serving.as_ref(), self.origin()) {
            return Ok(origin);
        }
        let listener = bind_loopback(*self.preferred_port.lock()).map_err(MobileError::internal)?;
        listener
            .set_nonblocking(true)
            .map_err(MobileError::internal)?;
        let listener =
            tokio::net::TcpListener::from_std(listener).map_err(MobileError::internal)?;
        let port = listener.local_addr().map_err(MobileError::internal)?.port();

        let app = Router::new().fallback(respond).with_state(Site {
            bundle: self.bundle.clone(),
            hosts: [format!("127.0.0.1:{port}"), format!("localhost:{port}")].into(),
        });
        let (stop, stopped) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let served = axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    // An error means the server was dropped, which stops it too.
                    stopped.await.ok();
                })
                .await;
            if let Err(err) = served {
                tracing::warn!("the bundle server ended: {err}");
            }
        });
        *serving = Some(Serving { stop, task });
        let origin = format!("http://127.0.0.1:{port}");
        *self.preferred_port.lock() = Some(port);
        *self.origin.lock() = Some(origin.clone());
        Ok(origin)
    }

    async fn stop_on_runtime(self: Arc<Self>) -> Result<(), MobileError> {
        let mut serving = self.serving.lock().await;
        let Some(Serving { stop, mut task }) = serving.take() else {
            return Ok(());
        };
        *self.origin.lock() = None;
        drop(stop);
        // The port closes at once. A response still being read may finish, but
        // a client that stopped reading must not hold up the app.
        if tokio::time::timeout(Duration::from_secs(2), &mut task)
            .await
            .is_err()
        {
            task.abort();
        }
        Ok(())
    }
}

#[uniffi::export]
impl BundleServer {
    /// `preferred_port` is used for the first start when it is free.
    #[uniffi::constructor]
    pub fn new(bundle: Arc<WebBundle>, preferred_port: Option<u16>) -> Arc<Self> {
        Arc::new(Self {
            bundle,
            serving: tokio::sync::Mutex::new(None),
            preferred_port: Mutex::new(preferred_port),
            origin: Mutex::new(None),
        })
    }

    /// Start serving and return the origin, `http://127.0.0.1:<port>`. A
    /// repeated call while it runs returns the same one.
    pub async fn start(self: Arc<Self>) -> Result<String, MobileError> {
        runtime::run(self.start_on_runtime()).await
    }

    /// Stop serving. Stopping a stopped server does nothing.
    pub async fn stop(self: Arc<Self>) -> Result<(), MobileError> {
        runtime::run(self.stop_on_runtime()).await
    }

    /// The running server's origin, or `None` when it is stopped.
    pub fn origin(&self) -> Option<String> {
        self.origin.lock().clone()
    }

    /// The URL of the bundle's `index.html`, or `None` when it is stopped.
    pub fn index_url(&self) -> Option<String> {
        self.origin().map(|origin| format!("{origin}/index.html"))
    }
}

#[derive(Clone)]
struct Site {
    bundle: Arc<WebBundle>,
    /// The only `Host` values answered. A web page that points its own name at
    /// 127.0.0.1 (DNS rebinding) still sends that name.
    hosts: Arc<[String]>,
}

async fn respond(
    State(site): State<Site>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let host = headers.get(header::HOST).and_then(|h| h.to_str().ok());
    if !host.is_some_and(|host| site.hosts.iter().any(|h| h.eq_ignore_ascii_case(host))) {
        return StatusCode::MISDIRECTED_REQUEST.into_response();
    }
    if method != Method::GET && method != Method::HEAD {
        return (
            StatusCode::METHOD_NOT_ALLOWED,
            [(header::ALLOW, "GET, HEAD")],
        )
            .into_response();
    }
    let Some(file) = site.bundle.resolve(uri.path().to_owned()) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    // For a HEAD request the HTTP layer sends the headers and drops the body.
    (
        [
            (header::CONTENT_TYPE.as_str(), file.content_type),
            (header::CONTENT_LENGTH.as_str(), file.body.len().to_string()),
            (header::CACHE_CONTROL.as_str(), "no-store".into()),
            (header::X_CONTENT_TYPE_OPTIONS.as_str(), "nosniff".into()),
            ("x-content-sha256", file.sha256),
        ],
        Body::from(file.body),
    )
        .into_response()
}
