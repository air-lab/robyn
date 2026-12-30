use crate::executors::{
    execute_http_function, execute_startup_handler, run_hooks, AfterRequest, BeforeRequest,
};

use crate::routers::const_router::ConstRouter;
use crate::routers::Router;

use crate::routers::http_router::HttpRouter;
use crate::routers::{middleware_router::MiddlewareRouter, web_socket_router::WebSocketRouter};
use crate::run_to_end::RunToEnd;
use crate::shared_socket::SocketHeld;
use crate::types::cookie::Cookies;
use crate::types::function_info::{FunctionInfo, MiddlewareType};
use crate::types::headers::Headers;
use crate::types::peer::PeerSocket;
use crate::types::request::{
    route_path, BodyLimits, BodyShare, PyRequest, Request, SharedPayload,
};
use crate::types::response::{RefusedResponse, Response, ResponseType};
use crate::types::HttpMethod;
use crate::websockets::start_web_socket;

use std::cell::Cell;
use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering::{Relaxed, SeqCst};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use std::process::exit;
use std::{env, thread};

use actix_files::Files;
use actix_http::KeepAlive;
use actix_web::*;

use log::{debug, error};
use once_cell::sync::OnceCell;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::pycell::PyRef;
use pyo3_async_runtimes::TaskLocals;

const MAX_PAYLOAD_SIZE: &str = "ROBYN_MAX_PAYLOAD_SIZE";
const DEFAULT_MAX_PAYLOAD_SIZE: usize = 1_000_000; // 1Mb
const MAX_BUFFERED_SIZE: &str = "ROBYN_MAX_BUFFERED_SIZE";
const DEFAULT_MAX_BUFFERED_SIZE: usize = 128 * 1024 * 1024;
const MAX_BLOCKING_THREADS: usize = 512;

static STARTED: AtomicBool = AtomicBool::new(false);

/// Give this thread one Python thread state for its whole life. Without it every `Python::attach` of a
/// server thread makes a new thread state and destroys it again, several times per request.
fn keep_thread_state() {
    thread_local! {
        static KEPT: Cell<bool> = const { Cell::new(false) };
    }

    if !KEPT.replace(true) {
        // SAFETY: the interpreter runs while the server does. The state taken here is never released, so
        // `PyGILState_Ensure` finds it on every later call; `PyEval_SaveThread` only lets the GIL go.
        unsafe {
            pyo3::ffi::PyGILState_Ensure();
            pyo3::ffi::PyEval_SaveThread();
        }
    }
}

/// Read a byte size from the environment; `None` when the variable is not set.
fn size_from_env(name: &str) -> PyResult<Option<usize>> {
    let Ok(value) = env::var(name) else {
        return Ok(None);
    };

    value.trim().parse::<usize>().map(Some).map_err(|e| {
        PyValueError::new_err(format!("Failed to parse environment variable {name} - {e}"))
    })
}

/// Answer a refused body in the Airley error shape `{"message", "code"}`: 413 over the cap, 408 when
/// the client stalls, 503 when the memory for bodies is taken, 400 for a broken stream. Any other
/// parse failure stays a 500.
fn request_body_error_response(error: &actix_web::Error) -> Option<Response> {
    let (status_code, body): (u16, &[u8]) = match error.as_response_error().status_code() {
        actix_web::http::StatusCode::BAD_REQUEST => (
            400,
            br#"{"message":"Invalid request body","code":"INVALID_REQUEST_BODY"}"#,
        ),
        actix_web::http::StatusCode::PAYLOAD_TOO_LARGE => (
            413,
            br#"{"message":"Request body exceeds the configured limit","code":"PAYLOAD_TOO_LARGE"}"#,
        ),
        actix_web::http::StatusCode::REQUEST_TIMEOUT => (
            408,
            br#"{"message":"Request body arrives too slowly","code":"REQUEST_BODY_TIMEOUT"}"#,
        ),
        actix_web::http::StatusCode::SERVICE_UNAVAILABLE => (
            503,
            br#"{"message":"The server is reading too many large requests; try again shortly","code":"SERVER_BUSY"}"#,
        ),
        _ => return None,
    };

    // The rest of a refused body is only dropped (`RefusedResponse`): the connection closes after it.
    let mut headers = Headers::new(None);
    headers.set("content-type".to_string(), "application/json".to_string());
    headers.set("connection".to_string(), "close".to_string());

    if status_code == 503 {
        headers.set("retry-after".to_string(), "5".to_string());
    }

    Some(Response {
        status_code,
        response_type: "json".to_string(),
        headers,
        description: body.to_vec(),
        file_path: None,
        cookies: Cookies::new(),
    })
}

/// An answer given while a streamed body is still unread must close the connection, or the client
/// keeps sending into a server that no longer reads: a standard answer closes in stages
/// (`RefusedResponse`), a streamed answer closes when it ends.
fn close_unread_body(response: ResponseType, rest: &SharedPayload) -> ResponseType {
    match response {
        ResponseType::Standard(mut response) => {
            response
                .headers
                .set("connection".to_string(), "close".to_string());

            ResponseType::Refused(RefusedResponse {
                response,
                rest: rest.clone(),
            })
        }
        ResponseType::Streaming(mut response) => {
            response
                .headers
                .set("connection".to_string(), "close".to_string());

            ResponseType::Streaming(response)
        }
        refused @ ResponseType::Refused(_) => refused,
    }
}

#[derive(Clone)]
struct Directory {
    route: String,
    directory_path: String,
    show_files_listing: bool,
    index_file: Option<String>,
}

#[pyclass]
pub struct Server {
    router: Arc<HttpRouter>,
    const_router: Arc<ConstRouter>,
    websocket_router: Arc<WebSocketRouter>,
    middleware_router: Arc<MiddlewareRouter>,
    global_request_headers: Arc<Headers>,
    global_response_headers: Arc<Headers>,
    directories: Arc<RwLock<Vec<Directory>>>,
    startup_handler: Option<Arc<FunctionInfo>>,
    shutdown_handler: Option<Arc<FunctionInfo>>,
    excluded_response_headers_paths: Option<Vec<String>>,
}

#[pymethods]
impl Server {
    #[new]
    pub fn new() -> Self {
        Self {
            router: Arc::new(HttpRouter::new()),
            const_router: Arc::new(ConstRouter::new()),
            websocket_router: Arc::new(WebSocketRouter::new()),
            middleware_router: Arc::new(MiddlewareRouter::new()),
            global_request_headers: Arc::new(Headers::new(None)),
            global_response_headers: Arc::new(Headers::new(None)),
            directories: Arc::new(RwLock::new(Vec::new())),
            startup_handler: None,
            shutdown_handler: None,
            excluded_response_headers_paths: None,
        }
    }

    pub fn start(
        &mut self,
        _py: Python,
        socket: PyRef<SocketHeld>,
        workers: usize,
        client_timeout: u64,
    ) -> PyResult<()> {
        pyo3_log::init();

        static TASK_LOCALS: OnceCell<TaskLocals> = OnceCell::new();

        if STARTED
            .compare_exchange(false, true, SeqCst, Relaxed)
            .is_err()
        {
            return Ok(());
        }

        let raw_socket = socket.get_socket();

        let router = Arc::clone(&self.router);
        let const_router = Arc::clone(&self.const_router);
        let middleware_router = Arc::clone(&self.middleware_router);
        let web_socket_router = Arc::clone(&self.websocket_router);
        let global_request_headers = Arc::clone(&self.global_request_headers);
        let global_response_headers = Arc::clone(&self.global_response_headers);
        let directories = Arc::clone(&self.directories);

        let asyncio = _py.import("asyncio")?;
        let event_loop = asyncio.call_method0("new_event_loop")?;
        asyncio.call_method1("set_event_loop", (event_loop.clone(),))?;

        let startup_handler = self.startup_handler.clone();
        let shutdown_handler = self.shutdown_handler.clone();

        let excluded_response_headers_paths = self.excluded_response_headers_paths.clone();

        let _ = TASK_LOCALS.get_or_try_init(|| {
            Python::attach(|py| {
                pyo3_async_runtimes::TaskLocals::new(event_loop.clone().into()).copy_context(py)
            })
        });

        let max_payload_size = size_from_env(MAX_PAYLOAD_SIZE)?.unwrap_or(DEFAULT_MAX_PAYLOAD_SIZE);
        let max_buffered_size = size_from_env(MAX_BUFFERED_SIZE)?
            .unwrap_or(DEFAULT_MAX_BUFFERED_SIZE.max(max_payload_size));

        // Less than one largest body would refuse a valid request for ever, with an answer that says "try again".
        if max_buffered_size < max_payload_size {
            return Err(PyValueError::new_err(format!(
                "{MAX_BUFFERED_SIZE} must be at least {MAX_PAYLOAD_SIZE}"
            )));
        }

        // Zero turns the timeout off, as it does in actix.
        let client_timeout = Duration::from_secs(client_timeout);
        let body_limits = BodyLimits::new(
            max_payload_size,
            max_buffered_size,
            (!client_timeout.is_zero()).then_some(client_timeout),
        );

        thread::spawn(move || {
            actix_web::rt::System::new().block_on(async move {
                let task_locals = TASK_LOCALS.get().unwrap().clone();
                execute_startup_handler(startup_handler, &task_locals)
                    .await
                    .unwrap();

                if !middleware_router.has_any_middleware() {
                    const_router.bake_global_headers(&global_response_headers);
                }

                HttpServer::new(move || {
                    keep_thread_state();

                    let mut app = App::new();

                    let directories = directories.read().unwrap();

                    // this loop matches three types of directory serving
                    // 1. Serves a build folder. e.g. the build folder generated from yarn build
                    // 2. Shows file listing
                    // 3. Just serves the file without any redirection to sub links
                    for directory in directories.iter() {
                        let mut files = Files::new(&directory.route, &directory.directory_path)
                            // Use a routing-level guard (not method_guard) so an
                            // OPTIONS request falls THROUGH to the router instead of
                            // being answered by the file service. This lets an
                            // OPTIONS route / CORS preflight registered on a path
                            // under a static mount actually be reached (#1130).
                            // method_guard would short-circuit with a 4xx here.
                            .guard(guard::fn_guard(|ctx| {
                                ctx.head().method != actix_web::http::Method::OPTIONS
                            }))
                            .redirect_to_slash_directory();
                        if let Some(index_file) = &directory.index_file {
                            files = files.index_file(index_file);
                        } else if directory.show_files_listing {
                            files = files.show_files_listing();
                        } else {
                            // To serve regular files only, nothing else.
                            let directory_path = directory.directory_path.clone();
                            let directory_route = directory.route.clone();
                            // This guard allows request if it corresponds to a regular file.
                            files = files.guard(guard::fn_guard(move |ctx| {
                                let route = ctx.head().uri.path();
                                // Resolve the path by combining directory path and requested path
                                let full_path = std::path::Path::new(&directory_path).join(
                                    route
                                        .trim_start_matches(&directory_route)
                                        .trim_start_matches("/"),
                                );
                                // Check if the path exists and is a regular file (not dir/symlink)
                                if let Ok(metadata) = std::fs::metadata(&full_path) {
                                    metadata.is_file()
                                } else {
                                    false
                                }
                            }));
                        }
                        app = app.service(files);
                    }

                    app = app
                        .app_data(web::Data::new(Arc::clone(&router)))
                        .app_data(web::Data::new(Arc::clone(&const_router)))
                        .app_data(web::Data::new(Arc::clone(&middleware_router)))
                        .app_data(web::Data::new(Arc::clone(&global_request_headers)))
                        .app_data(web::Data::new(Arc::clone(&global_response_headers)))
                        .app_data(web::Data::new(excluded_response_headers_paths.clone()))
                        .app_data(web::Data::new(body_limits.clone()));

                    let web_socket_map = web_socket_router.get_web_socket_map();
                    for (elem, value) in (web_socket_map.read()).iter() {
                        let endpoint = elem.clone();
                        let path_params = value.clone();
                        let endpoint_for_closure = endpoint.clone();
                        app = app.route(
                            &endpoint,
                            web::get().to(move |stream: web::Payload, req: HttpRequest| {
                                let endpoint_copy = endpoint_for_closure.clone();
                                let task_locals = TASK_LOCALS.get().unwrap().clone();
                                start_web_socket(
                                    req,
                                    stream,
                                    path_params.clone(),
                                    task_locals,
                                    endpoint_copy.to_string(),
                                    max_payload_size,
                                )
                            }),
                        );
                    }

                    app.app_data(web::PayloadConfig::new(max_payload_size))
                        .default_service(web::route().to(
                            move |router: web::Data<Arc<HttpRouter>>,
                                  const_router: web::Data<Arc<ConstRouter>>,
                                  middleware_router: web::Data<Arc<MiddlewareRouter>>,
                                  payload: web::Payload,
                                  global_request_headers: web::Data<Arc<Headers>>,
                                  global_response_headers: web::Data<Arc<Headers>>,
                                  response_headers_exclude_paths: web::Data<
                                Option<Vec<String>>,
                            >,
                                  body_limits: web::Data<BodyLimits>,
                                  req: HttpRequest| async move {
                                // Fast path: const routes bypass request parsing, Python, and middleware
                                // Only safe when no middlewares are registered (checked dynamically via AtomicBool)
                                if !middleware_router.has_any_middleware() {
                                    if let Ok(http_method) =
                                        HttpMethod::from_actix_method(req.method())
                                    {
                                        if let Some(cached) = const_router
                                            .get_cached_route(&http_method, req.uri().path())
                                        {
                                            if let Some(ref excluded) =
                                                *response_headers_exclude_paths.get_ref()
                                            {
                                                if excluded.contains(&req.uri().path().to_owned()) {
                                                    return cached
                                                        .to_http_response_without_global_headers();
                                                }
                                            }
                                            return cached.to_http_response();
                                        }
                                    }
                                }

                                // Normal path: dynamic routes (and const routes when middlewares exist) require Python
                                let req_ref = req.clone();
                                let task_locals = TASK_LOCALS.get().unwrap().clone();
                                let request = pyo3_async_runtimes::tokio::scope_local(
                                    task_locals,
                                    async move {
                                        index(
                                            router,
                                            const_router,
                                            payload,
                                            middleware_router,
                                            global_request_headers,
                                            global_response_headers,
                                            response_headers_exclude_paths,
                                            req,
                                            &body_limits,
                                        )
                                        .await
                                    },
                                );
                                RunToEnd::new(request).await.respond_to(&req_ref)
                            },
                        ))
                })
                .on_connect(|connection, data| {
                    if let Some(socket) = PeerSocket::of(connection) {
                        data.insert(socket);
                    }
                })
                .keep_alive(KeepAlive::Os)
                .workers(workers)
                // actix gives each worker 512 / CPU cores threads, 10 on a 48-core machine. Files and
                // sync generators run on them; the threads are made on demand and end when idle.
                .worker_max_blocking_threads(MAX_BLOCKING_THREADS)
                .client_request_timeout(client_timeout)
                .listen(raw_socket.into())
                .unwrap()
                .run()
                .await
                .unwrap();
            });
        });

        let event_loop = event_loop.call_method0("run_forever");
        if event_loop.is_err() {
            if let Some(function) = shutdown_handler {
                if function.is_async {
                    let task_locals = TASK_LOCALS.get().unwrap().clone();

                    pyo3_async_runtimes::tokio::run_until_complete(
                        task_locals.event_loop(_py),
                        pyo3_async_runtimes::into_future_with_locals(
                            &task_locals,
                            function.handler.bind(_py).call0()?,
                        )
                        .unwrap(),
                    )
                    .unwrap();
                } else {
                    Python::attach(|py| function.handler.call0(py))?;
                }
            }

            exit(0);
        }
        Ok(())
    }

    pub fn add_directory(
        &mut self,
        route: String,
        directory_path: String,
        show_files_listing: bool,
        index_file: Option<String>,
    ) {
        self.directories.write().unwrap().push(Directory {
            route,
            directory_path,
            show_files_listing,
            index_file,
        });
    }

    /// Removes a new request header to our concurrent hashmap
    /// this can be called after the server has started.
    pub fn remove_header(&self, key: &str) {
        self.global_request_headers.headers.remove(key);
    }

    /// Removes a new response header to our concurrent hashmap
    /// this can be called after the server has started.
    pub fn remove_response_header(&self, key: &str) {
        self.global_response_headers.headers.remove(key);
    }

    pub fn apply_request_headers(&mut self, headers: &Headers) {
        self.global_request_headers = Arc::new(headers.clone());
    }

    pub fn apply_response_headers(&mut self, headers: &Headers) {
        self.global_response_headers = Arc::new(headers.clone());
    }

    pub fn set_response_headers_exclude_paths(
        &mut self,
        excluded_response_headers_paths: Option<Vec<String>>,
    ) {
        self.excluded_response_headers_paths = excluded_response_headers_paths;
    }

    /// Add a new route to the routing tables
    /// can be called after the server has been started
    pub fn add_route(
        &self,
        py: Python,
        route_type: &HttpMethod,
        route: &str,
        function: FunctionInfo,
        is_const: bool,
    ) {
        self._add_route(py, route_type, route, &function, is_const);
    }

    fn _add_route(
        &self,
        py: Python,
        route_type: &HttpMethod,
        route: &str,
        function: &FunctionInfo,
        is_const: bool,
    ) {
        let asyncio = py.import("asyncio").unwrap();
        let event_loop = asyncio.call_method0("get_event_loop").unwrap();

        if is_const {
            match self.const_router.add_route(
                py,
                route_type,
                route,
                function.clone(),
                Some(event_loop),
            ) {
                Ok(_) => (),
                Err(e) => {
                    log::debug!("Error adding const route {}", e);
                }
            }
        } else {
            match self
                .router
                .add_route(py, route_type, route, function.clone(), None)
            {
                Ok(_) => (),
                Err(e) => {
                    log::debug!("Error adding route {}", e);
                }
            }
        }
    }

    /// Add a new global middleware
    /// can be called after the server has been started
    pub fn add_global_middleware(&self, middleware_type: &MiddlewareType, function: FunctionInfo) {
        self.middleware_router
            .add_global_middleware(middleware_type, function)
            .unwrap();
    }

    /// Add a hook for the paths that match a route, for one method or, with `None`, every one
    /// can be called after the server has been started
    #[pyo3(signature = (middleware_type, route, function, http_method=None))]
    pub fn add_middleware_route(
        &self,
        middleware_type: &MiddlewareType,
        route: &str,
        function: FunctionInfo,
        http_method: Option<HttpMethod>,
    ) -> PyResult<()> {
        let route = format!("/{}", route.trim_start_matches('/'));

        self.middleware_router
            .add_path_hook(middleware_type, http_method, &route, function)
            .map_err(|e| PyValueError::new_err(format!("Invalid path of a hook {route} - {e}")))
    }

    /// Add a new web socket route to the routing tables
    /// can be called after the server has been started
    pub fn add_web_socket_route(
        &mut self,
        route: &str,
        connect_route: FunctionInfo,
        close_route: FunctionInfo,
        message_route: FunctionInfo,
    ) {
        self.websocket_router
            .add_websocket_route(route, connect_route, close_route, message_route);
    }

    /// Add a new startup handler
    pub fn add_startup_handler(&mut self, function: FunctionInfo) {
        self.startup_handler = Some(Arc::new(function));
    }

    /// Add a new shutdown handler
    pub fn add_shutdown_handler(&mut self, function: FunctionInfo) {
        self.shutdown_handler = Some(Arc::new(function));
    }
}

impl Default for Server {
    fn default() -> Self {
        Self::new()
    }
}

async fn index(
    router: web::Data<Arc<HttpRouter>>,
    const_router: web::Data<Arc<ConstRouter>>,
    payload: web::Payload,
    middleware_router: web::Data<Arc<MiddlewareRouter>>,
    global_request_headers: web::Data<Arc<Headers>>,
    global_response_headers: web::Data<Arc<Headers>>,
    excluded_response_headers_paths: web::Data<Option<Vec<String>>>,
    req: HttpRequest,
    body_limits: &BodyLimits,
) -> ResponseType {
    let refuse = |mut response: Response| {
        let is_excluded = excluded_response_headers_paths
            .get_ref()
            .as_ref()
            .is_some_and(|paths| paths.iter().any(|path| path == req.path()));

        if !is_excluded {
            response.headers.set_missing(&global_response_headers);
        }

        let hooks = middleware_router.get_global_middlewares(&MiddlewareType::AfterRequest);

        hooks_of_refusal(&req, &global_request_headers, hooks, response)
    };

    let Ok(http_method) = HttpMethod::from_actix_method(req.method()) else {
        return ResponseType::Standard(refuse(Response::method_not_allowed(None)).await);
    };

    // The route decides before the body is read whether its body streams (`BodyStreamPolicy`).
    let stream_limits = router.get_body_stream(&http_method, route_path(&req));

    // A buffered body is complete once the request is built; a streamed one only when its pump
    // read it to the end. Every answer that leaves it unread closes the connection.
    let mut body_complete = stream_limits.is_none();
    let finish = |response: ResponseType, body_complete: bool, body: &SharedPayload| {
        if body_complete {
            response
        } else {
            close_unread_body(response, body)
        }
    };

    // Every answer from the error branch below is given before the body was read to its end, so
    // it keeps the rest of the body and closes the connection in stages (`RefusedResponse`).
    let body = SharedPayload::new(payload);
    let body_share = BodyShare::default();

    req.extensions_mut().insert(body_share.clone());

    let (request, mut body_pump) = match Request::from_actix_request(
        &req,
        body.clone(),
        &global_request_headers,
        body_limits,
        &body_share,
        stream_limits.as_ref(),
    )
    .await
    {
        Ok(r) => r,
        Err(e) => {
            // A refused body is the client's error: keep it out of the error log so an
            // oversized-body flood cannot also flood the log.
            if let Some(response) = request_body_error_response(&e) {
                debug!("Refused request body for `{}`: {}", req.path(), e);

                // A hook may have made a new response, so the connection is told to close after them.
                return close_unread_body(ResponseType::Standard(refuse(response).await), &body);
            }

            error!("Failed to parse request for `{}`: {}", req.path(), e);

            let mut response = Response::internal_server_error(None);
            response
                .headers
                .set("connection".to_string(), "close".to_string());

            return ResponseType::Refused(RefusedResponse {
                response,
                rest: body,
            });
        }
    };

    // The path hooks of both kinds are those of the path that was asked for, also when a hook changes it.
    let asked_path = request.url.path.clone();
    let mut held_slot = None;

    // Allocate a single `contextvars.Context` for the full request lifecycle so
    // that writes made by a `before_request` hook are visible to the route
    // handler and to `after_request` hooks. asyncio copies the current context
    // for each task it creates, so without this shared object each phase would
    // see its own isolated snapshot (see issue #1380).
    //
    // This also provides per-request ContextVar isolation for sync handlers
    // (which run via `ctx.run(...)`): without a fresh context, a `ContextVar`
    // written inside a handler would persist in the worker thread's current
    // context and leak into the next request on that thread.
    let mut path = request.url.path.clone();
    let prepared = Python::attach(|py| -> PyResult<_> {
        Ok((crate::asyncio::new_context(py)?, request.into_python(py)?))
    });
    let (request_context, request) = match prepared {
        Ok(prepared) => prepared,
        Err(e) => {
            error!("Failed to hand the request for `{}` to Python: {}", path, e);
            return finish(
                ResponseType::Standard(Response::internal_server_error(None)),
                body_complete,
                &body,
            );
        }
    };

    // Before middleware
    let global_before = middleware_router.get_global_middlewares(&MiddlewareType::BeforeRequest);
    let route_before = middleware_router.get_path_hooks(
        &MiddlewareType::BeforeRequest,
        &http_method,
        &asked_path,
    );
    let mut before = BeforeRequest {
        request,
        answer: None,
    };

    if !global_before.is_empty() || route_before.is_some() {
        let (route_hooks, route_params) = route_before.unzip();
        let hooks = global_before
            .iter()
            .chain(route_hooks.iter().flatten().map(Arc::as_ref));
        let outcome = async {
            set_path_params(&before.request, route_params)?;
            run_hooks(hooks, &request_context, &mut before).await?;

            // A hook may have returned another request, and with it another path.
            Python::attach(|py| Ok(before.request.try_borrow(py)?.url.path.clone()))
        };

        path = match outcome.await {
            Ok(path) => path,
            Err(e) => {
                error!(
                    "Error executing before middleware for `{}`: {}",
                    path,
                    get_traceback(&e)
                );
                return finish(
                    ResponseType::Standard(Response::internal_server_error(None)),
                    body_complete,
                    &body,
                );
            }
        };
    }

    let BeforeRequest { request, answer } = before;

    let mut response = if let Some(r) = answer {
        ResponseType::Standard(r)
    } else if let Some(cached) = const_router.get_cached_route(&http_method, &path) {
        let mut resp = Response {
            status_code: cached.status.as_u16(),
            response_type: "text".to_string(),
            headers: Headers::new(None),
            description: cached.body.to_vec(),
            file_path: None,
            cookies: Cookies::new(),
        };
        for (k, v) in cached.headers.as_ref() {
            resp.headers.set(k.clone(), v.clone());
        }
        ResponseType::Standard(resp)
    } else if let Some((function, route_params)) = router.get_route(&http_method, &path) {
        let handler = async {
            set_path_params(&request, Some(route_params))?;

            execute_http_function(&request, &function, Some(&request_context)).await
        };
        let result = match body_pump.take() {
            // The pump reads the body in this task while the handler runs, the way actix expects a
            // body to be consumed. When the handler answers first, the pump is dropped and the
            // rest of the body stays unread. A finished pump keeps the route's concurrency slot
            // until the request ends.
            Some(pump) => {
                let handler = std::pin::pin!(handler);

                match futures_util::future::select(handler, pump).await {
                    futures_util::future::Either::Left((result, _unread)) => result,
                    futures_util::future::Either::Right((outcome, handler)) => {
                        body_complete = outcome.complete;
                        held_slot = Some(outcome);

                        handler.await
                    }
                }
            }
            None => handler.await,
        };

        match result {
            Ok(r) => r,
            Err(e) => {
                error!(
                    "Error executing route function for `{}`: {}",
                    path,
                    get_traceback(&e)
                );
                ResponseType::Standard(Response::internal_server_error(None))
            }
        }
    } else {
        ResponseType::Standard(Response::not_found(None))
    };

    let is_excluded = excluded_response_headers_paths
        .get_ref()
        .as_ref()
        .is_some_and(|paths| paths.contains(&path));

    if !is_excluded {
        response.headers_mut().set_missing(&global_response_headers);
    }

    // After middleware
    let global_after = middleware_router.get_global_middlewares(&MiddlewareType::AfterRequest);
    let route_after = middleware_router.get_path_hooks(
        &MiddlewareType::AfterRequest,
        &http_method,
        &asked_path,
    );

    if !global_after.is_empty() || route_after.is_some() {
        // A streamed answer has no body to hand to a hook; it passes as it is.
        if let ResponseType::Standard(standard) = response {
            let route_hooks = route_after.map(|(hooks, _)| hooks);
            let hooks = global_after
                .iter()
                .chain(route_hooks.iter().flatten().map(Arc::as_ref));

            response = match run_after_hooks(hooks, &request, &request_context, standard).await {
                Ok(response) => ResponseType::Standard(response),
                Err((e, last)) => {
                    let headers = last.map(|response| response.headers);
                    error!(
                        "Error executing after middleware for `{}`: {}",
                        path,
                        get_traceback(&e)
                    );
                    return finish(
                        ResponseType::Standard(Response::internal_server_error(headers.as_ref())),
                        body_complete,
                        &body,
                    );
                }
            };
        }
    }

    drop(held_slot);

    finish(response, body_complete, &body)
}

/// Run `after_request` hooks. An error comes with the response as the last good hook left it.
async fn run_after_hooks<'a>(
    hooks: impl Iterator<Item = &'a FunctionInfo>,
    request: &Py<PyRequest>,
    context: &Py<PyAny>,
    response: Response,
) -> Result<Response, (PyErr, Option<Response>)> {
    let response = Python::attach(|py| response.into_pyobject(py).map(Bound::unbind))
        .map_err(|e| (e, None))?;
    let mut after = AfterRequest { request, response };
    let ran = run_hooks(hooks, context, &mut after).await;
    let last = Python::attach(|py| after.response.extract::<Response>(py));

    match ran {
        Ok(()) => last.map_err(|e| (e, None)),
        Err(e) => Err((e, last.ok())),
    }
}

/// Give a refusal to the global `after_request` hooks, so that it is counted and carries the headers of every answer. They
/// see the head of the request only, and no hook ran before them. A hook that fails leaves the refusal as it was.
async fn hooks_of_refusal(
    req: &HttpRequest,
    global_request_headers: &Headers,
    hooks: Arc<Vec<FunctionInfo>>,
    response: Response,
) -> Response {
    if hooks.is_empty() {
        return response;
    }

    let refusal = response.clone();
    let request = Request::without_body(req, global_request_headers);
    let prepared = Python::attach(|py| -> PyResult<_> {
        Ok((crate::asyncio::new_context(py)?, request.into_python(py)?))
    });
    let outcome = match prepared {
        Ok((context, request)) => run_after_hooks(hooks.iter(), &request, &context, response).await,
        Err(e) => Err((e, None)),
    };

    outcome.unwrap_or_else(|(e, last)| {
        error!(
            "Error executing after middleware for `{}`: {}",
            req.path(),
            get_traceback(&e)
        );

        last.unwrap_or(refusal)
    })
}

/// Give the shared request the parameters of the route it matched; `None` leaves them as they are.
fn set_path_params(
    request: &Py<PyRequest>,
    params: Option<HashMap<String, String>>,
) -> PyResult<()> {
    let Some(params) = params else {
        return Ok(());
    };

    Python::attach(|py| {
        let params = params.into_pyobject(py)?.unbind();
        request.try_borrow_mut(py)?.path_params = params;

        Ok(())
    })
}

fn get_traceback(error: &PyErr) -> String {
    Python::attach(|py| -> String {
        if let Some(traceback) = error.traceback(py) {
            let msg = match traceback.format() {
                Ok(msg) => format!("\n{msg} {error}"),
                Err(e) => e.to_string(),
            };
            return msg;
        };

        error.value(py).to_string()
    })
}
