use std::{env, fs, path::PathBuf};
fn main() {
    println!("cargo:rerun-if-changed=migrations");
    let mut files: Vec<_> = fs::read_dir("migrations")
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|file| file.ends_with(".sql"))
        .collect();
    files.sort();
    let mut source = String::from("&[\n");
    for file in files {
        let (id, name) = file
            .trim_end_matches(".sql")
            .split_once('_')
            .expect("migration <id>_<description>.sql");
        let desc = name.replace('_', " ");
        source.push_str(&format!("({id:?}, {desc:?}, include_str!(concat!(env!(\"CARGO_MANIFEST_DIR\"), \"/migrations/{file}\"))),\n"));
    }
    source.push_str("]\n");
    fs::write(
        PathBuf::from(env::var_os("OUT_DIR").unwrap()).join("migrations.rs"),
        source,
    )
    .unwrap();
}
