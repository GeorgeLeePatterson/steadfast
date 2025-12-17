use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use reqwest::Response;
use tracing::{Instrument, debug, error};

use super::helpers::{RequestMetadata, create_req_client};
use super::options::RequestConfig;
use crate::backoff::{Backoff, MAX_GLOBAL_RECOVERY_ATTEMPTS, wait_backoff};

#[derive(Clone, Debug)]
pub struct HttpOptions {
    pub config:  Box<RequestConfig>,
    pub headers: Arc<[(String, String)]>,
}

#[derive(Clone, Debug)]
pub struct HttpReader {
    options:    HttpOptions,
    ident:      String,
    client:     reqwest::Client,
    user_agent: Option<String>,
}

impl HttpReader {
    /// # Errors
    /// - Errors if the underlying client creation fails.
    pub fn try_new(
        ident: &str,
        options: HttpOptions,
        user_agent: Option<&str>,
    ) -> Result<Self, reqwest::Error> {
        let client =
            create_req_client(*options.config, options.headers.as_ref(), user_agent, false)?;
        Ok(Self {
            ident: ident.to_string(),
            options,
            client,
            user_agent: user_agent.map(ToString::to_string),
        })
    }

    #[must_use]
    pub fn new_with_client(ident: &str, options: HttpOptions, client: reqwest::Client) -> Self {
        Self { ident: ident.to_string(), options, client, user_agent: None }
    }

    // TODO: Remove
    pub fn ident(&self) -> &str { &self.ident }

    /// Helper function to add retries to a request.
    ///
    /// # Errors
    /// - Errors if the head request fails greater than 3 times.
    pub async fn retry_request<F, Fut>(&self, call: F) -> Result<Response, reqwest::Error>
    where
        F: Fn(u8) -> Fut,
        Fut: Future<Output = Result<Response, reqwest::Error>>,
    {
        let mut attempts = 0;
        loop {
            let error = match call(attempts).in_current_span().await {
                Ok(r) => return Ok(r),
                Err(error) => error,
            };

            if attempts > MAX_GLOBAL_RECOVERY_ATTEMPTS {
                return Err(error);
            }

            attempts += 1;

            let version = if attempts > 1 { Backoff::Slow } else { Backoff::default() };
            wait_backoff(attempts, Some(version), None, None).await;
        }
    }

    /// # Errors
    /// - Errors if the head request fails greater than 3 times.
    pub async fn try_head(&self, url: &str) -> Result<Response, reqwest::Error> {
        let ident = &self.ident;
        debug!(source = url, "{ident} sending HEAD request");

        match self.client.head(url).send().in_current_span().await {
            Ok(response) => match response.error_for_status() {
                Ok(r) => Ok(r),
                Err(error) => {
                    error!(source = url, ?error, "{ident} head response failed");
                    Err(error)
                }
            },
            Err(error) => {
                error!(source = url, ?error, "{ident} head request failed");
                Err(error)
            }
        }
    }

    /// Helper function to determine if a url supports range requests.
    ///
    /// # Errors
    pub async fn retry_head(&self, url: &str) -> Result<Response, reqwest::Error> {
        self.retry_request(async |attempt: u8| {
            debug!(source = url, attempt, "{} attempting HEAD request", self.ident);
            self.try_head(url).await
        })
        .await
    }

    /// Attempts to `get` the file at the given URL. Will retry on failure.
    ///
    /// # Errors
    /// - Errors if all retries fail.
    pub async fn try_get<F>(
        &self,
        url: &str,
        request: Option<F>,
    ) -> Result<Response, reqwest::Error>
    where
        F: Fn() -> reqwest::RequestBuilder,
    {
        let ident = &self.ident;

        // Fetch data from source
        let req = request.as_ref().map(|r| r()).unwrap_or(self.client.get(url));
        match req.send().in_current_span().await {
            Ok(response) => {
                let size = response.content_length().unwrap_or_default();
                debug!(source = url, size, "{ident} requested file");

                match response.error_for_status() {
                    Ok(r) => Ok(r),
                    Err(error) => {
                        error!(source = url, ?error, "{ident} get response failed");
                        Err(error)
                    }
                }
            }
            Err(error) => {
                error!(source = url, ?error, "{ident} get request failed");
                Err(error)
            }
        }
    }

    /// Helper function to determine if a url supports range requests.
    ///
    /// # Errors
    pub async fn retry_get<F>(
        &self,
        url: &str,
        request: Option<F>,
    ) -> Result<Response, reqwest::Error>
    where
        F: Fn() -> reqwest::RequestBuilder,
    {
        self.retry_request(async |attempt: u8| {
            debug!(source = url, attempt, "{} attempting GET request", self.ident);
            self.try_get(url, request.as_ref()).await
        })
        .await
    }

    /// Attempts to fetch range support information for a given URL.
    ///
    /// # Errors
    /// - Errors if the final attempt at range support fails.
    pub async fn try_force_range_support(
        &self,
        url: &str,
    ) -> Result<RequestMetadata, reqwest::Error> {
        debug!(source = url, "{} sending PARTIAL CONTENT request", self.ident);
        let response = self
            .try_get(url, Some(|| self.client.get(url).header(reqwest::header::RANGE, "bytes=0-1")))
            .await?;
        let metadata = RequestMetadata::from(&response);
        debug!(source = url, ?metadata, "{} range support confirmed", self.ident);
        Ok(metadata)
    }

    pub fn reset_with_backoff(
        mut self,
        sleep: tokio::time::Sleep,
        retries: u8,
        force_http1: bool,
    ) -> Pin<Box<dyn Future<Output = Self> + Send>> {
        Box::pin(async move {
            sleep.await;
            self.reset(retries, force_http1);
            self
        })
    }

    /// NOTE: If the underlying client creation fails, it will continue to use it's
    /// existing client.
    pub fn reset(&mut self, retries: u8, force_http1: bool) {
        let force_http1 = force_http1 || retries > MAX_GLOBAL_RECOVERY_ATTEMPTS;
        match create_req_client(
            *self.options.config,
            self.options.headers.as_ref(),
            self.user_agent.as_deref(),
            force_http1,
        ) {
            Ok(client) => self.client = client,
            Err(error) => error!(?error, "{} failed to reset HTTP client", self.ident),
        }
    }

    /// Checks if the content size exceeds the maximum allowed size.
    ///
    /// # Errors
    ///
    /// Errors if the content size exceeds the maximum allowed size.
    pub fn check_max_size(size: u64, max: Option<u64>) -> Result<(), std::io::Error> {
        // If size is greater than max size, return error
        if max.filter(|max| size > *max).is_some() {
            return Err(std::io::Error::other("Content size exceeds maximum allowed size"));
        }

        Ok(())
    }
}

impl std::ops::Deref for HttpReader {
    type Target = reqwest::Client;

    fn deref(&self) -> &Self::Target { &self.client }
}

impl std::ops::DerefMut for HttpReader {
    fn deref_mut(&mut self) -> &mut Self::Target { &mut self.client }
}
