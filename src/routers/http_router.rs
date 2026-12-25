use parking_lot::RwLock;
use pyo3::{Bound, Python};
use std::collections::HashMap;
use std::sync::Arc;

use matchit::Router as MatchItRouter;

use anyhow::{Context, Result};

use crate::routers::Router;
use crate::types::function_info::{BodyStreamLimits, FunctionInfo};
use crate::types::HttpMethod;

// Shared, not cloned per request: a clone of the Python handles inside takes the GIL.
type RouteMap = RwLock<MatchItRouter<Arc<FunctionInfo>>>;

/// Contains the thread safe hashmaps of different routes
pub struct HttpRouter {
    routes: HashMap<HttpMethod, RouteMap>,
}

impl Router<(Arc<FunctionInfo>, HashMap<String, String>), HttpMethod> for HttpRouter {
    fn add_route<'py>(
        &self,
        _py: Python,
        route_type: &HttpMethod,
        route: &str,
        function: FunctionInfo,
        _event_loop: Option<Bound<'py, pyo3::PyAny>>,
    ) -> Result<()> {
        let table = self.routes.get(route_type).context("No relevant map")?;

        // try removing unwrap here
        table
            .write()
            .insert(route.to_string(), Arc::new(function))?;

        Ok(())
    }

    fn get_route(
        &self,
        route_method: &HttpMethod,
        route: &str,
    ) -> Option<(Arc<FunctionInfo>, HashMap<String, String>)> {
        let table = self.routes.get(route_method)?;

        let table_lock = table.read();

        // Trying route matching just once.
        if let Ok(res) = table_lock.at(route) {
            let mut route_params = HashMap::new();
            for (key, value) in res.params.iter() {
                route_params.insert(key.to_string(), value.to_string());
            }

            return Some((Arc::clone(res.value), route_params));
        }

        None
    }
}

impl HttpRouter {
    /// The streamed-body limits of the route `route` resolves to, read before the body is: the
    /// route decides whether its body streams. Clones no Python object, so it takes no GIL.
    pub fn get_body_stream(&self, route_method: &HttpMethod, route: &str) -> Option<BodyStreamLimits> {
        let table = self.routes.get(route_method)?;
        let table_lock = table.read();

        table_lock.at(route).ok()?.value.body_stream.clone()
    }

    pub fn new() -> Self {
        let mut routes = HashMap::new();
        routes.insert(HttpMethod::GET, RwLock::new(MatchItRouter::new()));
        routes.insert(HttpMethod::POST, RwLock::new(MatchItRouter::new()));
        routes.insert(HttpMethod::PUT, RwLock::new(MatchItRouter::new()));
        routes.insert(HttpMethod::DELETE, RwLock::new(MatchItRouter::new()));
        routes.insert(HttpMethod::PATCH, RwLock::new(MatchItRouter::new()));
        routes.insert(HttpMethod::HEAD, RwLock::new(MatchItRouter::new()));
        routes.insert(HttpMethod::OPTIONS, RwLock::new(MatchItRouter::new()));
        routes.insert(HttpMethod::CONNECT, RwLock::new(MatchItRouter::new()));
        routes.insert(HttpMethod::TRACE, RwLock::new(MatchItRouter::new()));
        Self { routes }
    }
}
