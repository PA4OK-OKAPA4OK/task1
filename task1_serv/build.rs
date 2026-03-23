fn main() {
    prost_build::compile_protos(&["src/data.proto"], &["src/"]).unwrap();
}