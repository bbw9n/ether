//! cargo run -p ether-gen --example gen -- <kind> <out-dir> <file.ether>...
//! Generate from local declaration files, without a registry.
fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let sources: Vec<String> = args[2..].iter().map(|f| std::fs::read_to_string(f).unwrap()).collect();
    let decls = ether_catalog::decl::parse(&sources.iter().map(String::as_str).collect::<Vec<_>>()).unwrap();
    for (name, content) in ether_gen::generate(&args[0], &decls, &ether_gen::assign(&decls, &Default::default()).unwrap()).unwrap() {
        std::fs::write(std::path::Path::new(&args[1]).join(name), content).unwrap();
    }
}
