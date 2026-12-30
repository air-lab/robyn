use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};
use matchit::Router as MatchItRouter;

use crate::types::function_info::{FunctionInfo, MiddlewareType};
use crate::types::HttpMethod;

// Every list is shared, not cloned per request: a clone of the Python handles inside takes the GIL.
type Hooks = Arc<Vec<FunctionInfo>>;

/// A hook of the paths that match a template. The template is the only entry of a router of its own, so it matches
/// exactly the paths that a route written the same way does.
struct PathHook {
    /// `None` runs for every method.
    method: Option<HttpMethod>,
    template: MatchItRouter<()>,
    function: Arc<FunctionInfo>,
}

#[derive(Default)]
struct HooksOfType {
    global: RwLock<Hooks>,
    of_paths: RwLock<Vec<PathHook>>,
}

/// The hooks of a request: the global ones, then every one whose path matches, both in the order they were added.
/// One router for all paths gives a request the closest template only, so a hook of `/admin/settings` would take the
/// guard of `/admin/:id` away from that page.
pub struct MiddlewareRouter {
    hooks: HashMap<MiddlewareType, HooksOfType>,
    has_middleware: AtomicBool,
}

impl MiddlewareRouter {
    pub fn new() -> Self {
        Self {
            hooks: HashMap::from([
                (MiddlewareType::BeforeRequest, HooksOfType::default()),
                (MiddlewareType::AfterRequest, HooksOfType::default()),
            ]),
            has_middleware: AtomicBool::new(false),
        }
    }

    pub fn add_global_middleware(
        &self,
        middleware_type: &MiddlewareType,
        function: FunctionInfo,
    ) -> Result<()> {
        let hooks = self
            .hooks
            .get(middleware_type)
            .context("No relevant map")?;

        Arc::make_mut(&mut hooks.global.write().unwrap()).push(function);
        self.has_middleware.store(true, Ordering::Release);
        Ok(())
    }

    /// Add a hook for the paths that match `route`, and for one method or, with `None`, every one.
    pub fn add_path_hook(
        &self,
        middleware_type: &MiddlewareType,
        method: Option<HttpMethod>,
        route: &str,
        function: FunctionInfo,
    ) -> Result<()> {
        let hooks = self
            .hooks
            .get(middleware_type)
            .context("No relevant map")?;
        let mut template = MatchItRouter::new();

        template.insert(route, ())?;
        hooks.of_paths.write().unwrap().push(PathHook {
            method,
            template,
            function: Arc::new(function),
        });
        self.has_middleware.store(true, Ordering::Release);
        Ok(())
    }

    pub fn get_global_middlewares(&self, middleware_type: &MiddlewareType) -> Hooks {
        Arc::clone(&self.hooks[middleware_type].global.read().unwrap())
    }

    /// The hooks whose path matches, and the parameters under the names of all their templates; `None` when none does.
    pub fn get_path_hooks(
        &self,
        middleware_type: &MiddlewareType,
        method: &HttpMethod,
        path: &str,
    ) -> Option<(Vec<Arc<FunctionInfo>>, HashMap<String, String>)> {
        let mut functions = Vec::new();
        let mut params = HashMap::new();

        for hook in self.hooks[middleware_type].of_paths.read().unwrap().iter() {
            if hook.method.as_ref().is_some_and(|only| only != method) {
                continue;
            }

            if let Ok(matched) = hook.template.at(path) {
                let named = matched.params.iter();

                params.extend(named.map(|(name, value)| (name.to_string(), value.to_string())));
                functions.push(Arc::clone(&hook.function));
            }
        }

        (!functions.is_empty()).then_some((functions, params))
    }

    pub fn has_any_middleware(&self) -> bool {
        self.has_middleware.load(Ordering::Acquire)
    }
}
