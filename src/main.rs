mod guest;
mod supervisor;
mod wire;

use std::{env, io, path::PathBuf, time::Duration};

use axum::{
    Extension, Router,
    body::to_bytes,
    extract::{Request, State},
    http::{Method, StatusCode, header, uri::Authority},
    response::{IntoResponse, Response},
    routing::{MethodFilter, get, on},
};
use hyper::server::conn::http1;
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use tokio::{
    net::{TcpListener, TcpStream},
    signal::unix::{SignalKind, signal},
    sync::watch,
    task::JoinSet,
    time::{Instant, timeout_at},
};
use wasmtime::{Result, bail, format_err};

use crate::supervisor::Queue;

const MAX_CONNECTIONS: usize = 32;
const MAX_MANAGEMENT_CONNECTIONS: usize = 4;
const READ_BUDGET: Duration = Duration::from_secs(2);
const CONNECTION_BUDGET: Duration = Duration::from_secs(8);
const WRITE_RESERVE: Duration = Duration::from_millis(500);

#[derive(Clone)]
struct App {
    queue: Queue,
    shutdown: watch::Receiver<bool>,
    host: Option<Authority>,
}

#[derive(Clone, Copy)]
struct RequestLimits {
    read_by: Instant,
    write_by: Instant,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut args = env::args_os().skip(1);
    if let Some(mode) = args.next() {
        let Some(path) = args.next() else {
            bail!("missing worker component")
        };
        if mode != "--wasm-worker" || args.next().is_some() {
            bail!("unexpected argument")
        }
        return guest::run(&PathBuf::from(path)).await;
    }
    let path = env::var_os("WASSSAN_COMPONENT")
        .map_or_else(|| PathBuf::from("/app/guest.wasm"), PathBuf::from);
    let listen = setting("WASSSAN_LISTEN")?.unwrap_or_else(|| "127.0.0.1:8080".into());
    let management =
        setting("WASSSAN_MANAGEMENT_LISTEN")?.unwrap_or_else(|| "127.0.0.1:8081".into());
    let host = setting("WASSSAN_HOST")?
        .map(|s| s.parse::<Authority>())
        .transpose()?;
    let listener = TcpListener::bind(listen).await?;
    let admin_listener = TcpListener::bind(management).await?;
    let executor = env::current_exe()?;
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let (closing, shutdown) = watch::channel(false);
    let (queue, supervisor) = Queue::new(shutdown.clone());
    let app = App {
        queue,
        shutdown,
        host,
    };
    let router = Router::new()
        .route(
            "/run",
            on(MethodFilter::GET.or(MethodFilter::POST), execute),
        )
        .with_state(app.clone());
    let admin = Router::new()
        .route("/healthz", get(|| async { StatusCode::NO_CONTENT }))
        .route("/readyz", get(ready))
        .route("/metrics", get(metrics))
        .with_state(app);
    let mut connections = JoinSet::new();
    let mut admin_connections = JoinSet::new();
    let lifecycle = supervisor.run(&executor, &path);
    tokio::pin!(lifecycle);
    eprintln!("Listening on {}", listener.local_addr()?);
    eprintln!("Management on {}", admin_listener.local_addr()?);
    let result = loop {
        tokio::select! {
            result = &mut lifecycle => return result.map_err(Into::into),
            _ = terminate.recv() => break Ok(()),
            _ = interrupt.recv() => break Ok(()),
            _ = connections.join_next(), if !connections.is_empty() => {},
            _ = admin_connections.join_next(), if !admin_connections.is_empty() => {},
            accepted = listener.accept(), if connections.len() < MAX_CONNECTIONS => {
                if let Err(err) = serve(&mut connections, &router, accepted) { break Err(err); }
            }
            accepted = admin_listener.accept(), if admin_connections.len() < MAX_MANAGEMENT_CONNECTIONS => {
                if let Err(err) = serve(&mut admin_connections, &admin, accepted) { break Err(err); }
            }
        }
    };
    closing.send_replace(true);
    drop(listener);
    drop(admin_listener);
    lifecycle.await?;
    while connections.join_next().await.is_some() {}
    while admin_connections.join_next().await.is_some() {}
    result.map_err(Into::into)
}

fn serve(
    connections: &mut JoinSet<()>,
    router: &Router,
    accepted: io::Result<(TcpStream, std::net::SocketAddr)>,
) -> io::Result<()> {
    let (stream, _) = match accepted {
        Ok(connection) => connection,
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::ConnectionReset
                    | io::ErrorKind::Interrupted
            ) =>
        {
            return Ok(());
        }
        Err(error) => return Err(error),
    };
    let now = Instant::now();
    let deadline = now + CONNECTION_BUDGET;
    let router = router.clone().layer(Extension(RequestLimits {
        read_by: now + READ_BUDGET,
        write_by: deadline - WRITE_RESERVE,
    }));
    connections.spawn(async move {
        let http = http1::Builder::new()
            .keep_alive(false)
            .max_buf_size(16 * 1024)
            .header_read_timeout(READ_BUDGET)
            .timer(TokioTimer::new())
            .serve_connection(TokioIo::new(stream), TowerToHyperService::new(router));
        let _ = timeout_at(deadline, http).await;
    });
    Ok(())
}

fn setting(name: &str) -> Result<Option<String>> {
    match env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => Err(format_err!("{name} must be UTF-8")),
    }
}

async fn ready(State(app): State<App>) -> StatusCode {
    if *app.shutdown.borrow() {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::NO_CONTENT
    }
}

async fn metrics(State(app): State<App>) -> String {
    let m = *app.queue.metrics.borrow();
    format!(
        "wasssan_worker_processes {}\nwasssan_worker_stopping {}\nwasssan_worker_starts_total {}\nwasssan_worker_reaps_total {}\nwasssan_waiting_requests {}\n",
        u8::from(m.alive),
        u8::from(m.stopping),
        m.started,
        m.reaped,
        app.queue.waiting()
    )
}

async fn execute(
    State(app): State<App>,
    Extension(limits): Extension<RequestLimits>,
    req: Request,
) -> Response {
    timeout_at(limits.write_by, invoke(app, req, limits.read_by))
        .await
        .unwrap_or_else(|_| StatusCode::GATEWAY_TIMEOUT.into_response())
}

async fn invoke(app: App, req: Request, read_by: Instant) -> Response {
    if *app.shutdown.borrow() {
        return unavailable();
    }
    if req.uri().authority().is_some() || req.uri().query().is_some() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let host = req
        .headers()
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<Authority>().ok());
    let allowed = host.as_ref().is_some_and(|actual| match app.host.as_ref() {
        Some(expected) => actual == expected,
        None => matches!(actual.host(), "localhost" | "127.0.0.1" | "[::1]"),
    });
    if !allowed {
        return StatusCode::MISDIRECTED_REQUEST.into_response();
    }
    let method = match *req.method() {
        Method::GET => wire::GET,
        Method::POST => wire::POST,
        _ => return StatusCode::METHOD_NOT_ALLOWED.into_response(),
    };
    let body = match timeout_at(read_by, to_bytes(req.into_body(), wire::BODY_LIMIT)).await {
        Ok(Ok(body)) => body,
        Ok(Err(error)) => {
            let status = if std::error::Error::source(&error)
                .is_some_and(<dyn std::error::Error>::is::<http_body_util::LengthLimitError>)
            {
                StatusCode::PAYLOAD_TOO_LARGE
            } else {
                StatusCode::BAD_REQUEST
            };
            return status.into_response();
        }
        Err(_) => return StatusCode::REQUEST_TIMEOUT.into_response(),
    };
    if Instant::now() >= read_by {
        return StatusCode::REQUEST_TIMEOUT.into_response();
    }
    if *app.shutdown.borrow() {
        return unavailable();
    }
    match app.queue.call(method, body).await {
        Ok((status, body)) => {
            (status, [(header::X_CONTENT_TYPE_OPTIONS, "nosniff")], body).into_response()
        }
        Err(StatusCode::SERVICE_UNAVAILABLE) => unavailable(),
        Err(status) => status.into_response(),
    }
}

fn unavailable() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [(header::RETRY_AFTER, "1")],
    )
        .into_response()
}
