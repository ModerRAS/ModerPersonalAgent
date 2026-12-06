fn main() {
    println!("cargo:rerun-if-changed=proto/worker.proto");
    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(&["proto/worker.proto"], &["proto"])
        .expect("编译 Worker protobuf 失败");
}
