//! Optional, route-specific authorization before the HTTP 101 response.
use actix_http::ws;
use actix_web::{http::StatusCode, HttpRequest, HttpResponse};
use pyo3::prelude::*;
use pyo3_async_runtimes::TaskLocals;
use std::time::Duration;

/// `robyn.ws` ends a guard after 5 s. This is for an event loop that does not even get to that.
const LOOP_TIMEOUT: Duration = Duration::from_secs(6);

pub(super) struct Permit {
    pub protocol: String,
    pub identity: String,
}

fn reject(status: StatusCode) -> HttpResponse {
    HttpResponse::build(status).finish()
}

fn credentials(req: &HttpRequest, protocol: &str) -> Result<(String, String), StatusCode> {
    let headers = req.headers();
    if req.uri().query().is_some()
        || headers.contains_key("cookie")
        || headers.contains_key("origin")
        || headers.contains_key("sec-websocket-extensions")
        || ws::handshake(req.head()).is_err()
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    let single = |key: &'static str| {
        let mut values = headers.get_all(key);
        let value = values.next()?.to_str().ok()?;
        if values.next().is_some() || value.is_empty() || value.len() > 8192 {
            return None;
        }
        Some(value.to_owned())
    };
    if single("sec-websocket-protocol").as_deref() != Some(protocol) {
        return Err(StatusCode::BAD_REQUEST);
    }
    Ok((
        single("authorization").ok_or(StatusCode::UNAUTHORIZED)?,
        single("dpop").ok_or(StatusCode::UNAUTHORIZED)?,
    ))
}

pub(super) async fn authorize(
    req: &HttpRequest,
    connect: &crate::types::function_info::FunctionInfo,
    locals: &TaskLocals,
) -> Result<Option<Permit>, HttpResponse> {
    let settings = Python::attach(|py| {
        connect
            .kwargs
            .bind(py)
            .get_item("upgrade_guard")?
            .map(|item| item.extract::<(String, Py<PyAny>)>())
            .transpose()
    })
    .map_err(|_| reject(StatusCode::INTERNAL_SERVER_ERROR))?;
    let Some((protocol, guard)) = settings else {
        return Ok(None);
    };
    let (authorization, proof) = credentials(req, &protocol).map_err(reject)?;
    let future = Python::attach(|py| {
        let result = guard.bind(py).call1((authorization, proof))?;
        pyo3_async_runtimes::into_future_with_locals(locals, result)
    })
    .map_err(|_| reject(StatusCode::SERVICE_UNAVAILABLE))?;
    let reply = tokio::time::timeout(LOOP_TIMEOUT, future)
        .await
        .ok()
        .and_then(Result::ok)
        .and_then(|value| Python::attach(|py| value.extract::<(u16, String)>(py).ok()));
    match reply {
        Some((101, identity))
            if !identity.is_empty()
                && identity.len() <= 128
                && identity
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_') =>
        {
            Ok(Some(Permit { protocol, identity }))
        }
        Some((code @ (400 | 401 | 403 | 409 | 429 | 503), _)) => {
            let mut response = HttpResponse::build(StatusCode::from_u16(code).unwrap());
            if code == 429 {
                response.insert_header(("Retry-After", "60"));
            }
            Err(response.finish())
        }
        _ => Err(reject(StatusCode::SERVICE_UNAVAILABLE)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::test::TestRequest;

    fn handshake() -> TestRequest {
        TestRequest::get()
            .insert_header(("upgrade", "websocket"))
            .insert_header(("connection", "Upgrade"))
            .insert_header(("sec-websocket-version", "13"))
            .insert_header(("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ=="))
            .insert_header(("sec-websocket-protocol", "airley.connect.v2"))
            .insert_header(("authorization", "DPoP test"))
            .insert_header(("dpop", "test-proof"))
    }

    #[test]
    fn only_unambiguous_non_browser_handshakes_reach_the_guard() {
        let check = |req: TestRequest| credentials(&req.to_http_request(), "airley.connect.v2");
        assert!(check(handshake()).is_ok());
        for name in [
            "authorization",
            "dpop",
            "origin",
            "cookie",
            "sec-websocket-protocol",
        ] {
            assert!(check(handshake().append_header((name, "extra"))).is_err());
        }
        assert!(check(handshake().uri("/stream?access_token=invalid")).is_err());
        assert!(check(handshake().insert_header(("sec-websocket-protocol", "v1"))).is_err());
    }
}
