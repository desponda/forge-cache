fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = "../../proto";
    println!("cargo:rerun-if-changed={root}");
    println!("cargo:rerun-if-changed=protocol");
    let descriptors = protox::compile(
        [
            "protocol/action_records.proto".to_owned(),
            "protocol/migration.proto".to_owned(),
            format!("{root}/google/bytestream/bytestream.proto"),
            format!("{root}/build/bazel/remote/execution/v2/remote_execution.proto"),
        ],
        [root, "protocol"],
    )?;
    tonic_prost_build::configure()
        .build_client(true)
        .bytes(".forge.actions.v1.Record.data")
        .bytes(".google.bytestream.ReadResponse.data")
        .bytes(".build.bazel.remote.execution.v2.BatchReadBlobsResponse.Response.data")
        .codec_path("crate::codec::BatchCodec")
        .generate_default_stubs(true)
        .include_file("api.rs")
        .compile_fds(descriptors)?;
    Ok(())
}
