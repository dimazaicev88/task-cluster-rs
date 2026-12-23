fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Берём встроенный бинарник protoc, чтобы сборка не зависела от
    // установленного в системе компилятора protobuf.
    let protoc = protoc_bin_vendored::protoc_bin_path()?;
    let protoc_include = protoc_bin_vendored::include_path()?;

    // Build scripts set process-wide tool paths before compilation starts.
    unsafe {
        std::env::set_var("PROTOC", protoc);
        std::env::set_var("PROTOC_INCLUDE", protoc_include);
    }

    println!("cargo:rerun-if-changed=proto/taskcluster/v1");
    tonic_prost_build::configure().compile_protos(
        &[
            "proto/taskcluster/v1/task_service.proto",
            "proto/taskcluster/v1/worker_service.proto",
        ],
        &["proto/taskcluster/v1"],
    )?;
    Ok(())
}
