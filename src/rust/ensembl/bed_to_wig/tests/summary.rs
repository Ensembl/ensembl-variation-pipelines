use std::{fs, process::Command};

#[test]
fn insertion_is_visible_at_the_first_base() {
    let dir = std::env::temp_dir().join(format!("wig-{}", std::process::id()));
    fs::create_dir_all(&dir).unwrap();
    let bed = dir.join("input.bed");
    let wig = dir.join("output.wig");
    fs::write(&bed, "1 0 0 id insertion A AT 1 intergenic_variant\n").unwrap();
    assert!(Command::new(env!("CARGO_BIN_EXE_bed_to_wig"))
        .arg(&bed)
        .arg(&wig)
        .status()
        .unwrap()
        .success());
    let result = fs::read_to_string(&wig).unwrap();
    assert!(result.contains("chrom=1"), "{result}");
    assert!(result.lines().any(|line| line.trim() == "1"), "{result}");
    fs::remove_file(bed).unwrap();
    fs::remove_file(wig).unwrap();
    fs::remove_dir(dir).unwrap();
}
