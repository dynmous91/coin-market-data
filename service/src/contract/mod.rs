//! The machine-readable description of every endpoint, generated from the handlers and the types
//! they return.
//!
//! Handlers are registered together with their description, so an endpoint cannot be added without
//! one. `tests/api.rs` checks real answers against it and keeps `docs/openapi.json` up to date.

pub mod examples;

use utoipa::{
    OpenApi,
    openapi::{self, HeaderBuilder, ObjectBuilder, RefOr, Server, schema::Type},
};
use utoipa_swagger_ui::{Config, SwaggerUi};

use crate::{
    live::{self, Heartbeat, MarketMessage},
    ops,
};

pub const PATH: &str = "/openapi.json";

#[derive(OpenApi)]
#[openapi(
    info(
        title = "Market Data",
        description = "Live and past BTC and USDT prices from Indodax, Binance and Tokocrypto, \
            compared in rupiah.\n\n\
            - **Prices are strings**, so that no digit is lost. Parse them as decimals, not as \
            floating-point numbers.\n\
            - **No sign-in** is needed. Requests and streams are limited per address.\n\
            - **Times** are UTC in RFC 3339. Offsets are accepted in requests, but `+` must be \
            sent as `%2B`.\n\
            - **Null** means unknown or not applicable, as each field explains. It never means \
            zero.\n\
            - **Compatibility:** fields, reasons and error codes may be added to `v1`, so ignore \
            what you do not know. Removing or redefining one needs `v2`.\n\
            - **Retries:** every request only reads, so repeating it is safe. After 429 or 503, \
            wait for `Retry-After` seconds.\n\
            - **Support:** every public answer has an `X-Request-Id`. Quote it when reporting a \
            problem.\n\n\
            References such as FR-03 and AC-07 point to REQUIREMENTS.md. Limits and time limits \
            are the defaults in config/default.toml."
    ),
    tags(
        (name = live::LIVE, description = "Public. Prices now."),
        (name = live::HISTORY, description = "Public. Prices recorded since launch."),
        (name = ops::OPERATIONS, description = "Private port only; never expose it publicly."),
    ),
    // Sent inside the event stream, so no endpoint returns them as a body of their own.
    components(schemas(MarketMessage, Heartbeat)),
)]
struct Description;

pub fn openapi() -> openapi::OpenApi {
    let mut private = ops::routes().into_openapi();
    for path in private.paths.paths.values_mut() {
        path.servers = Some(vec![server("http://127.0.0.1:9090", "Private port, local")]);
    }
    let mut api = Description::openapi();
    api.info.license = None; // none is declared, and the default is an empty name
    api.security = Some(Vec::new());
    api.servers = Some(vec![server("http://127.0.0.1:8080", "Public port, local")]);
    let mut public = live::routes().into_openapi();
    let operations = public
        .paths
        .paths
        .values_mut()
        .filter_map(|p| p.get.as_mut());
    for response in operations.flat_map(|o| o.responses.responses.values_mut()) {
        if let RefOr::T(response) = response {
            let header = HeaderBuilder::new()
                .schema(Some(ObjectBuilder::new().schema_type(Type::String)))
                .description(Some("Identifies this request in the service's logs"));
            response
                .headers
                .insert("X-Request-Id".into(), RefOr::T(header.build()));
        }
    }
    api.merge(public);
    api.merge(private);
    api
}

fn server(url: &str, description: &str) -> Server {
    let mut server = Server::new(url);
    server.description = Some(description.to_owned());
    server
}

/// A page for developers. It describes private endpoints, so it belongs on the private port.
pub fn reference() -> SwaggerUi {
    let config = Config::default()
        // Read-only: requests from this page would cross to another port.
        .supported_submit_methods(Vec::<String>::new())
        .validator_url("none")
        .default_model_expand_depth(3);
    SwaggerUi::new("/docs").url(PATH, openapi()).config(config)
}
