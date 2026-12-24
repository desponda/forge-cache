fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = "../../proto";
    println!("cargo:rerun-if-changed={root}");
    let descriptors = protox::compile(
        [
            format!("{root}/google/bytestream/bytestream.proto"),
            format!("{root}/build/bazel/remote/execution/v2/remote_execution.proto"),
        ],
        [root],
    )?;
    tonic_prost_build::configure()
        .build_client(true)
        .bytes(".google.bytestream.ReadResponse.data")
        .bytes(".build.bazel.remote.execution.v2.BatchReadBlobsResponse.Response.data")
        .codec_path("crate::codec::BatchCodec")
        .generate_default_stubs(true)
        .include_file("api.rs")
        .compile_fds(descriptors)?;
    Ok(())
}
