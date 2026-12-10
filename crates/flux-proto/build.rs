fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/flux/v1/fork.proto");
    println!("cargo:rerun-if-changed=proto/temporal/api/workflowservice/v1/service.proto");
    println!("cargo:rerun-if-changed=proto/temporal/api/errordetails/v1/message.proto");

    let fds = protox::compile(
        [
            "proto/temporal/api/workflowservice/v1/service.proto",
            "proto/temporal/api/operatorservice/v1/service.proto",
            "proto/temporal/api/errordetails/v1/message.proto",
            "proto/temporal/api/sdk/v1/task_complete_metadata.proto",
            "proto/temporal/api/sdk/v1/user_metadata.proto",
            "proto/temporal/api/sdk/v1/workflow_metadata.proto",
            "proto/temporal/api/export/v1/message.proto",
            "proto/flux/v1/fork.proto",
        ],
        ["proto"],
    )?;

    let out_dir = std::path::PathBuf::from(std::env::var("OUT_DIR")?);
    std::fs::write(
        out_dir.join("file_descriptor_set.bin"),
        prost::Message::encode_to_vec(&fds),
    )?;

    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_fds(fds)?;

    Ok(())
}
