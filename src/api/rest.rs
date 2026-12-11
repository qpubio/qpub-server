use axum::routing::get;
use axum::Router;

use super::health;

pub fn router() -> Router {
    Router::new().route("/health", get(health))
}
