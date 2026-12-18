use crate::context::prompts::TokenBudget;
use aelia_domain::{AppConfig, Locality, Modality, ProviderError, RouteConfig, RouteId};

pub struct InferenceRouter<'a> {
    config: &'a AppConfig,
}

pub struct SelectedRoute<'a> {
    pub id: RouteId,
    pub route: &'a RouteConfig,
    pub tokens: TokenBudget,
    pub deadline_ms: u64,
}

pub struct RouteSelection {
    pub id: RouteId,
    pub modality: Modality,
    pub allow_remote: bool,
    pub now_ms: u64,
    pub work_deadline_ms: u64,
    pub tool_reserve: u64,
    pub reasoning_reserve: u64,
}

impl<'a> InferenceRouter<'a> {
    pub fn new(config: &'a AppConfig) -> Self {
        Self { config }
    }

    pub fn select(&self, selection: RouteSelection) -> Result<SelectedRoute<'a>, ProviderError> {
        let RouteSelection {
            id,
            modality,
            allow_remote,
            now_ms,
            work_deadline_ms,
            tool_reserve,
            reasoning_reserve,
        } = selection;
        let route = self.config.engine.route(id);
        if !route.is_enabled() {
            return Err(ProviderError::Disabled);
        }
        if route.locality == Locality::Remote
            && (!self.config.core.allow_remote_egress || !allow_remote)
        {
            return Err(ProviderError::ScopeDenied);
        }
        if !route.modalities.contains(&modality)
            || route.provider.is_none()
            || route.model.is_none()
        {
            return Err(ProviderError::InvalidRequest);
        }
        let budget = TokenBudget {
            context: route.context_tokens.ok_or(ProviderError::InvalidRequest)?,
            output_reserve: route
                .max_output_tokens
                .ok_or(ProviderError::InvalidRequest)?,
            tool_reserve,
            reasoning_reserve,
        };
        if budget.input().is_none() {
            return Err(ProviderError::InvalidRequest);
        }
        let deadline_ms = work_deadline_ms.min(now_ms.saturating_add(route.deadline_ms));
        if deadline_ms <= now_ms {
            return Err(ProviderError::InvalidRequest);
        }
        Ok(SelectedRoute {
            id,
            route,
            tokens: budget,
            deadline_ms,
        })
    }
}
