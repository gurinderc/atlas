//! Tonic gRPC server implementation for Atlas node synchronisation.

use std::net::SocketAddr;
use std::sync::Arc;

use tonic::transport::Server;
use tonic::{Request, Response, Status};

use crate::pb::node_sync_service_server::{NodeSyncService, NodeSyncServiceServer};
use crate::pb::{
    AckRequest, AckResponse, ExchangeOperationsRequest, ExchangeOperationsResponse,
    GetNodeInfoRequest, GetNodeInfoResponse, SyncRequest, SyncResponse, SyncStatusRequest,
    SyncStatusResponse,
};

/// Backend trait implemented by a node or sync engine to serve gRPC synchronisation RPCs.
#[tonic::async_trait]
pub trait NodeSyncBackend: Send + Sync + 'static {
    async fn get_node_info(&self, req: GetNodeInfoRequest) -> Result<GetNodeInfoResponse, Status>;

    async fn initiate_sync(&self, req: SyncRequest) -> Result<SyncResponse, Status>;

    async fn exchange_operations(
        &self,
        req: ExchangeOperationsRequest,
    ) -> Result<ExchangeOperationsResponse, Status>;

    async fn acknowledge_sync(&self, req: AckRequest) -> Result<AckResponse, Status>;

    async fn get_sync_status(&self, req: SyncStatusRequest) -> Result<SyncStatusResponse, Status>;
}

/// Tonic gRPC service wrapper delegating to a `NodeSyncBackend`.
#[derive(Clone)]
pub struct AtlasSyncGrpcService<B> {
    backend: Arc<B>,
}

impl<B> AtlasSyncGrpcService<B> {
    /// Wraps a `NodeSyncBackend` in a gRPC service handler.
    pub fn new(backend: Arc<B>) -> Self {
        Self { backend }
    }
}

#[tonic::async_trait]
impl<B: NodeSyncBackend> NodeSyncService for AtlasSyncGrpcService<B> {
    async fn get_node_info(
        &self,
        request: Request<GetNodeInfoRequest>,
    ) -> Result<Response<GetNodeInfoResponse>, Status> {
        let resp = self.backend.get_node_info(request.into_inner()).await?;
        Ok(Response::new(resp))
    }

    async fn initiate_sync(
        &self,
        request: Request<SyncRequest>,
    ) -> Result<Response<SyncResponse>, Status> {
        let resp = self.backend.initiate_sync(request.into_inner()).await?;
        Ok(Response::new(resp))
    }

    async fn exchange_operations(
        &self,
        request: Request<ExchangeOperationsRequest>,
    ) -> Result<Response<ExchangeOperationsResponse>, Status> {
        let resp = self
            .backend
            .exchange_operations(request.into_inner())
            .await?;
        Ok(Response::new(resp))
    }

    async fn acknowledge_sync(
        &self,
        request: Request<AckRequest>,
    ) -> Result<Response<AckResponse>, Status> {
        let resp = self.backend.acknowledge_sync(request.into_inner()).await?;
        Ok(Response::new(resp))
    }

    async fn get_sync_status(
        &self,
        request: Request<SyncStatusRequest>,
    ) -> Result<Response<SyncStatusResponse>, Status> {
        let resp = self.backend.get_sync_status(request.into_inner()).await?;
        Ok(Response::new(resp))
    }
}

/// Starts the Tonic gRPC server for `NodeSyncService` on `addr`.
pub async fn serve_node_sync<B: NodeSyncBackend>(
    addr: SocketAddr,
    backend: Arc<B>,
) -> Result<(), tonic::transport::Error> {
    let service = AtlasSyncGrpcService::new(backend);
    Server::builder()
        .add_service(NodeSyncServiceServer::new(service))
        .serve(addr)
        .await
}
