use std::time::Duration;

use tracing::{debug, warn};

use super::headers::{IntoHeaderPairs, create_req_headers};
use super::options::{RequestCompression, RequestConfig};

pub const DEFAULT_USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) \
                                      AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 \
                                      Safari/537.36";

/// Provides metadata about an HTTP request
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct RequestMetadata {
    pub size:          u64,
    pub accept_ranges: bool,
    pub etag:          Option<String>,
}

impl From<&reqwest::Response> for RequestMetadata {
    fn from(response: &reqwest::Response) -> Self {
        let size = get_content_length(response).unwrap_or_default();
        let accept_ranges = check_range_support(response);
        let etag = read_etag(response);
        Self { size, accept_ranges, etag }
    }
}

/// Creates a reqwest client
///
/// # Errors
pub fn create_req_client<'a, T>(
    config: RequestConfig,
    headers: T,
    user_agent: Option<&str>,
    force_http1: bool,
) -> Result<reqwest::Client, reqwest::Error>
where
    T: IntoHeaderPairs<'a>,
{
    create_req_builder(config, headers, user_agent, force_http1).build()
}

/// Creates a reqwest client builder
///
/// # Errors
pub fn create_req_builder<'a, T>(
    config: RequestConfig,
    headers: T,
    user_agent: Option<&str>,
    force_http1: bool,
) -> reqwest::ClientBuilder
where
    T: IntoHeaderPairs<'a>,
{
    let http2_config = config.http2;
    let tls_config = config.tls;
    let keep_alive = config.keep_alive;
    let compression = config.compression;

    let headers = create_req_headers(headers);

    // Initialize client builder, restricting tls if set
    let mut client = if tls_config.disable_tls13 {
        reqwest::ClientBuilder::new().max_tls_version(reqwest::tls::Version::TLS_1_2)
    } else {
        reqwest::ClientBuilder::new()
    };

    // Use rustls or native tls
    client = if tls_config.native_tls { client.use_native_tls() } else { client.use_rustls_tls() };

    client = client
        .tcp_nodelay(true)
        .tcp_keepalive(keep_alive.keep_alive.map(Duration::from_secs))
        .user_agent(user_agent.unwrap_or(DEFAULT_USER_AGENT))
        .default_headers(headers);

    // Timeout
    if let Some(timeout) = config.timeout {
        warn!("Creating reqwest client w/ timeout ({timeout:?})");
        client = client.timeout(Duration::from_secs(timeout));
    }

    // Connection timeout
    if let Some(timeout) = config.connect_timeout {
        warn!("Creating reqwest client w/ connect_timeout ({timeout:?})");
        client = client.connect_timeout(Duration::from_secs(timeout));
    }

    // Read timeout
    if let Some(timeout) = config.read_timeout {
        warn!("Creating reqwest client w/ read_timeout ({timeout:?})");
        client = client.read_timeout(Duration::from_secs(timeout));
    }

    // Pool idle timeout
    if let Some(timeout) = config.pool_idle_timeout {
        debug!("Creating reqwest client w/ pool_idle_timeout ({timeout:?})");
        client = client.pool_idle_timeout(Duration::from_secs(timeout));
    }

    // Pool max idle per host
    if let Some(max) = config.pool_max_idle_per_host {
        debug!("Creating reqwest client w/ pool_max_idle_per_host ({max})");
        client = client.pool_max_idle_per_host(max);
    }

    if force_http1 {
        client = client.http1_only();
    } else {
        // HTTP2 options
        if http2_config.disable_adaptive_window {
            client = client.http2_adaptive_window(false);
        }

        if let Some(stream_window_size) = http2_config.initial_stream_window_size {
            client = client.http2_initial_stream_window_size(stream_window_size);
        }

        if let Some(conn_window_size) = http2_config.initial_connection_window_size {
            client = client.http2_initial_connection_window_size(conn_window_size);
        }

        if let Some(size) = http2_config.max_frame_size {
            client = client.http2_max_frame_size(size);
        }

        // Keep alive
        if let Some(keep_alive_while_idle) = keep_alive.keep_alive_while_idle {
            client = client.http2_keep_alive_while_idle(keep_alive_while_idle);
        }

        if let Some(keep_alive_interval) = keep_alive.keep_alive_interval {
            client = client.http2_keep_alive_interval(Duration::from_secs(keep_alive_interval));
        }

        if let Some(keep_alive_timeout) = keep_alive.keep_alive_timeout {
            client = client.http2_keep_alive_timeout(Duration::from_secs(keep_alive_timeout));
        }
    }

    // Compression
    client = match compression {
        RequestCompression::Gzip => client.gzip(true),
        RequestCompression::Brotli => client.brotli(true),
        RequestCompression::None => client,
    };

    client
}

/// Helper function to read a response for range request support
pub fn check_range_support(response: &reqwest::Response) -> bool {
    response
        .headers()
        .get(reqwest::header::ACCEPT_RANGES)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.contains("bytes"))
        || response.status() == reqwest::StatusCode::PARTIAL_CONTENT
}

/// Helper function to read ETAG
pub fn read_etag(response: &reqwest::Response) -> Option<String> {
    response
        .headers()
        .get(reqwest::header::ETAG)
        .and_then(|v| v.to_str().ok())
        .map(String::from)
}

/// Helper function to parse content length header manually
pub fn get_content_length_header(response: &reqwest::Response) -> Option<u64> {
    response
        .headers()
        .get(reqwest::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
}

/// Helper function to get content length
pub fn get_content_length(response: &reqwest::Response) -> Option<u64> {
    response
        .content_length()
        .filter(|c| *c > 0)
        .or_else(|| get_content_length_header(response))
        .or_else(|| {
            check_range_support(response)
                .then(|| {
                    response
                        .headers()
                        .get(reqwest::header::CONTENT_RANGE)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| v.split('/').nth(1))
                        .and_then(|v| v.parse::<u64>().ok())
                })
                .flatten()
        })
}
