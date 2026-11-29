fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/rpc.proto");
    tonic_build::configure()
        .build_server(true)
        // The RPC Connect method collides with tonic's generated channel constructor.
        .build_transport(false)
        .compile_protos(&["proto/rpc.proto"], &["proto"])?;
    Ok(())
}
