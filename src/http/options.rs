#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
pub struct RequestConfig {
    #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Option::is_none"))]
    pub timeout:                Option<u64>,
    #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Option::is_none"))]
    pub connect_timeout:        Option<u64>,
    #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Option::is_none"))]
    pub read_timeout:           Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pool_idle_timeout:      Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pool_max_idle_per_host: Option<usize>,
    /// TLS options
    #[serde(default)]
    pub tls:                    TlsOptions,
    /// Compression options
    #[serde(default)]
    pub compression:            RequestCompression,
    /// HTTP2 options
    #[serde(default)]
    pub http2:                  Http2Options,
    /// Keep alive
    #[cfg_attr(feature = "serde", serde(default))]
    pub keep_alive:             KeepAliveOptions,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "snake_case"))]
pub enum RequestCompression {
    #[default]
    None,
    Gzip,
    Brotli,
}

#[derive(Debug, Clone, Default, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
pub struct Http2Options {
    #[cfg_attr(feature = "serde", serde(default))]
    pub disable_adaptive_window:        bool,
    #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Option::is_none"))]
    pub initial_stream_window_size:     Option<u32>,
    #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Option::is_none"))]
    pub initial_connection_window_size: Option<u32>,
    #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Option::is_none"))]
    pub max_frame_size:                 Option<u32>,
}

#[derive(Debug, Clone, Default, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
pub struct TlsOptions {
    #[cfg_attr(feature = "serde", serde(default))]
    pub disable_tls13: bool,
    #[cfg_attr(feature = "serde", serde(default))]
    pub native_tls:    bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
pub struct KeepAliveOptions {
    #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Option::is_none"))]
    pub keep_alive:            Option<u64>,
    #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Option::is_none"))]
    pub keep_alive_interval:   Option<u64>,
    #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Option::is_none"))]
    pub keep_alive_timeout:    Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub keep_alive_while_idle: Option<bool>,
}

impl Default for KeepAliveOptions {
    fn default() -> Self {
        Self {
            keep_alive:            Some(30),
            keep_alive_interval:   Some(60),
            keep_alive_timeout:    Some(15),
            keep_alive_while_idle: Some(true),
        }
    }
}

/// Configuration needed to create HTTP byte streams
#[derive(Clone, Debug)]
pub struct BytesStreamOptions {
    pub ident:       String,
    pub source:      String,
    pub client:      super::reader::HttpReader,
    pub buffer_size: usize,
}
