fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_build::configure()
        .build_server(true)
        .build_client(true) // useful for testing
        .compile_protos(&["../proto/flyingduck.proto"], &["../proto"])?;
    Ok(())
}
