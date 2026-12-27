fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/worker_v2.proto");
    // Both sides are generated so the next round can wire a real gRPC server/client
    // without changing the wire schema. This crate does not start any transport yet.
    tonic_build::configure()
        .build_client(true)
        .build_server(true)
        .compile_protos(&["proto/worker_v2.proto"], &["proto"])?;
    Ok(())
}
