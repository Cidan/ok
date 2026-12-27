//! Client for ok's trigram code search service (`ok.search.v1.Search`).

use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use futures::StreamExt as _;
use ok_proto::ok::search::v1 as spb;
use tonic::Status;

use crate::client::Conn;
use crate::client::Headers;
use crate::client::MAX_MESSAGE;
use crate::client::Svc;
use crate::client::connect;

pub type SearchServiceClient = spb::search_client::SearchClient<Svc>;

/// Reconnects hourly so renewed device certificates take effect.
const CONNECTION_AGE: Duration = Duration::from_secs(3600);

/// A cached, lazily opened gRPC client for `ok.search.v1.Search`.
#[derive(Clone)]
pub struct SearchClient {
    inner: Arc<Inner>,
}

struct Inner {
    endpoint: String,
    repository_id: i64,
    dev_principal: Option<String>,
    conn: tokio::sync::Mutex<Option<(Instant, Conn, Headers)>>,
}

impl SearchClient {
    pub fn new(endpoint: String, repository_id: i64, dev_principal: Option<String>) -> Self {
        Self {
            inner: Arc::new(Inner {
                endpoint,
                repository_id,
                dev_principal,
                conn: tokio::sync::Mutex::new(None),
            }),
        }
    }

    pub fn endpoint(&self) -> &str {
        &self.inner.endpoint
    }

    pub fn repository_id(&self) -> i64 {
        self.inner.repository_id
    }

    async fn client(&self) -> Result<SearchServiceClient, Status> {
        let mut guard = self.inner.conn.lock().await;
        if let Some((opened, channel, headers)) = guard.as_ref()
            && opened.elapsed() < CONNECTION_AGE
        {
            return Ok(spb::search_client::SearchClient::with_interceptor(
                channel.clone(),
                headers.clone(),
            )
            .max_decoding_message_size(MAX_MESSAGE)
            .max_encoding_message_size(MAX_MESSAGE));
        }
        let (channel, headers) =
            connect(&self.inner.endpoint, self.inner.dev_principal.as_deref()).await?;
        let headers = headers.for_repository(&self.inner.repository_id.to_string());
        *guard = Some((Instant::now(), channel.clone(), headers.clone()));
        Ok(
            spb::search_client::SearchClient::with_interceptor(channel, headers)
                .max_decoding_message_size(MAX_MESSAGE)
                .max_encoding_message_size(MAX_MESSAGE),
        )
    }

    /// Queries `SearchCandidates` on the store runtime.
    pub async fn candidates(
        &self,
        mut req: spb::SearchCandidatesRequest,
    ) -> Result<spb::SearchCandidatesResponse, Status> {
        if req.repository_id == 0 {
            req.repository_id = self.inner.repository_id;
        }
        let mut c = self.client().await?;
        c.search_candidates(req).await.map(|r| r.into_inner())
    }

    /// Queries `SearchMatches` and collects streamed responses.
    pub async fn matches(
        &self,
        mut req: spb::SearchMatchesRequest,
    ) -> Result<Vec<spb::SearchMatchesResponse>, Status> {
        if req.repository_id == 0 {
            req.repository_id = self.inner.repository_id;
        }
        let mut c = self.client().await?;
        let mut stream = c.search_matches(req).await?.into_inner();
        let mut out = Vec::new();
        while let Some(msg) = stream.next().await {
            out.push(msg?);
        }
        Ok(out)
    }

    /// Queries `GetIndexStatus` for this repository.
    pub async fn status(&self) -> Result<spb::GetIndexStatusResponse, Status> {
        let mut c = self.client().await?;
        c.get_index_status(spb::GetIndexStatusRequest {
            repository_id: self.inner.repository_id,
        })
        .await
        .map(|r| r.into_inner())
    }
}
