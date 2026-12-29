use waki::{ErrorCode, Request, Response, handler};

#[handler]
fn serve(request: Request) -> Result<Response, ErrorCode> {
    let body = request.body().map_err(|_| ErrorCode::InternalError(None))?;
    #[cfg(feature = "probes")]
    if let Some(response) = probe(&body) {
        return response;
    }
    Response::builder()
        .body(if body.is_empty() {
            b"wasssan".to_vec()
        } else {
            body
        })
        .build()
}

#[cfg(feature = "probes")]
fn probe(body: &[u8]) -> Option<Result<Response, ErrorCode>> {
    use std::sync::atomic::{AtomicU32, Ordering};

    static CALLS: AtomicU32 = AtomicU32::new(0);
    if body == b"count" {
        let count = CALLS.fetch_add(1, Ordering::Relaxed);
        return Some(Response::builder().body(count.to_string()).build());
    }
    if body == b"reset-empty" {
        return Some(
            Response::builder()
                .status_code(205)
                .body(Vec::new())
                .build(),
        );
    }
    if body == b"reset-nonempty" {
        return Some(
            Response::builder()
                .status_code(205)
                .body(b"unexpected content".to_vec())
                .build(),
        );
    }
    if body == b"trap" {
        panic!("synthetic guest trap");
    }
    if body == b"large" {
        return Some(Response::builder().body(vec![0; 1024 * 1024 + 1]).build());
    }
    let port = std::str::from_utf8(body.strip_prefix(b"egress ")?)
        .ok()?
        .parse::<u16>()
        .ok()?;
    let endpoint = format!("http://127.0.0.1:{port}/");
    let denied = waki::Client::new()
        .get(&endpoint)
        .send()
        .err()
        .and_then(|error| error.downcast::<ErrorCode>().ok())
        .is_some_and(|error| matches!(error, ErrorCode::HttpRequestDenied));
    Some(
        Response::builder()
            .body(if denied { "denied" } else { "allowed" })
            .build(),
    )
}
