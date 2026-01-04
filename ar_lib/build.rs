fn main() {
    prost_build::compile_protos(&["proto/ar.proto"], &["proto/"]).unwrap();
}
