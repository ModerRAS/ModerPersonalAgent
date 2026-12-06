fn main() {
    println!("cargo:rerun-if-changed=../app/proto/worker.proto");
    tonic_build::configure()
        .build_server(false)
        .build_client(true)
        .compile_protos(&["../app/proto/worker.proto"], &["../app/proto"])
        .expect("编译 Worker protobuf 失败");
}
