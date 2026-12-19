//! Admission control for long-lived streams.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use axum::http::StatusCode;

use super::problem::Problem;

pub struct StreamLimits {
    max_total: usize,
    max_per_user: usize,
    open: Mutex<Open>,
}

#[derive(Default)]
struct Open {
    total: usize,
    per_user: HashMap<String, usize>,
}

/// Releases its place when the stream is dropped, however it ended.
pub struct StreamPermit {
    limits: Arc<StreamLimits>,
    user: Option<String>,
}

impl StreamLimits {
    pub fn new(max_total: usize, max_per_user: usize) -> Arc<Self> {
        Arc::new(Self { max_total, max_per_user, open: Mutex::default() })
    }

    pub fn admit(self: &Arc<Self>, user: Option<String>) -> Result<StreamPermit, Problem> {
        let mut open = self.open.lock().expect("stream limits lock");
        if open.total >= self.max_total {
            return Err(Problem::new(StatusCode::SERVICE_UNAVAILABLE, "this node is at capacity"));
        }
        if let Some(user) = &user {
            let count = open.per_user.entry(user.clone()).or_default();
            if *count >= self.max_per_user {
                return Err(Problem::new(StatusCode::TOO_MANY_REQUESTS, "too many open streams for this user"));
            }
            *count += 1;
        }
        open.total += 1;
        metrics::gauge!("sse_streams").set(open.total as f64);
        Ok(StreamPermit { limits: self.clone(), user })
    }

    pub fn total(&self) -> usize {
        self.open.lock().expect("stream limits lock").total
    }
}

impl Drop for StreamPermit {
    fn drop(&mut self) {
        let mut open = self.limits.open.lock().expect("stream limits lock");
        open.total -= 1;
        metrics::gauge!("sse_streams").set(open.total as f64);
        if let Some(user) = &self.user
            && let Some(count) = open.per_user.get_mut(user)
        {
            *count -= 1;
            if *count == 0 {
                open.per_user.remove(user);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn permits_are_returned_on_drop() {
        let limits = StreamLimits::new(3, 2);
        let user = || Some("rina".to_string());
        let held = [limits.admit(user()).unwrap(), limits.admit(user()).unwrap()];
        assert!(limits.admit(user()).is_err(), "per-user cap");
        let other = limits.admit(None).unwrap();
        assert!(limits.admit(None).is_err(), "node cap");
        drop((held, other));
        assert_eq!(limits.total(), 0);
        assert!(limits.open.lock().unwrap().per_user.is_empty());
        assert!(limits.admit(user()).is_ok());
    }
}
