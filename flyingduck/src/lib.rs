pub mod engine;
pub mod server;
pub mod stream;

pub mod proto {
    tonic::include_proto!("flyingduck");
}
