use super::*;
use crate::cluster::{packages::PackageFile, protocol};

fn fixture() -> (WorkerConfig, Transfer) {
    let mut config = WorkerConfig::new("PC01", "wss://master.test/ws/v1/workers", std::env::temp_dir().join(format!("forest-store-{}", protocol::identifier()))).unwrap();
    config.create_layout().unwrap();
    config.lifecycle.storage_roots.insert("library".into(), config.root.join("data-library"));
    config.validate().unwrap();
    let transfer = Transfer {
        recipe: Recipe { name:"document-model".into(), source:"custom-https".into(), revision:"1".into(), files:vec![PackageFile {path:"nested/weights.bin".into(), bytes:5, sha256:signing::sha256(b"model"), url:"https://repository.test/weights.bin".into()}] },
        storage_root:"library".into(), path:"custom/folder".into(), source:None, destination_ip:None, source_storage_root:None, source_path:None,
    };
    (config, transfer)
}

#[test]
fn atomic_package_records_absolute_path_and_recipe_in_both_local_stores() {
    let (config, transfer) = fixture();
    let mut journal = Journal::open(&config.root.join("state/operations.sqlite")).unwrap();
    let placement = prepare(&config, &transfer, "fetch-1").unwrap();
    assert_eq!(placement.staging.parent(), Some(config.root.join("data-library").as_path()));
    assert!(!placement.destination.exists());
    std::fs::create_dir_all(placement.staging.join("nested")).unwrap();
    std::fs::write(placement.staging.join("nested/weights.bin"), b"model").unwrap();
    let receipt = finish(&config, &transfer, placement, 5, &mut journal).unwrap();
    let expected = config.root.join("data-library/custom/folder");
    assert_eq!(receipt.resolved_path, expected.to_str().unwrap());
    assert_eq!(std::fs::read(expected.join("nested/weights.bin")).unwrap(), b"model");
    let local: Vec<Location> = serde_json::from_slice(&std::fs::read(config.root.join("state/model-locations.json")).unwrap()).unwrap();
    assert_eq!(local[0].recipe, transfer.recipe);
    let db = rusqlite::Connection::open(config.root.join("state/operations.sqlite")).unwrap();
    let persisted: String = db.query_row("SELECT receipt_json FROM model_locations", [], |row| row.get(0)).unwrap();
    assert_eq!(serde_json::from_str::<Location>(&persisted).unwrap().resolved_path, receipt.resolved_path);
    let repeated = prepare(&config, &transfer, "fetch-2").unwrap();
    assert!(repeated.existing);
    assert!(!repeated.staging.exists());
    drop(db); drop(journal);
    lifecycle_fs::remove_tree(&config.root).unwrap();
}

#[test]
fn corruption_collision_traversal_and_control_root_are_refused() {
    let (mut config, mut transfer) = fixture();
    let placement = prepare(&config, &transfer, "fetch-1").unwrap();
    std::fs::create_dir_all(placement.staging.join("nested")).unwrap();
    std::fs::write(placement.staging.join("nested/weights.bin"), b"wrong").unwrap();
    let mut journal = Journal::open(&config.root.join("state/operations.sqlite")).unwrap();
    assert!(finish(&config, &transfer, placement, 5, &mut journal).is_err());
    assert!(!config.root.join("data-library/custom/folder").exists());
    let dest = config.root.join("data-library/custom/folder");
    std::fs::create_dir_all(&dest).unwrap();
    std::fs::write(dest.join("unrelated.txt"), b"keep").unwrap();
    assert!(prepare(&config, &transfer, "fetch-2").is_err());
    assert_eq!(std::fs::read(dest.join("unrelated.txt")).unwrap(), b"keep");
    transfer.path = "../state".into();
    assert!(prepare(&config, &transfer, "fetch-3").is_err());
    config.lifecycle.storage_roots.insert("bad".into(), config.root.join("state/remote-models"));
    assert!(config.validate().is_err());
    drop(journal);
    lifecycle_fs::remove_tree(&config.root).unwrap();
}

#[cfg(unix)]
#[test]
fn package_destination_cannot_cross_a_symbolic_link() {
    let (config, transfer) = fixture();
    let root = config.root.join("data-library");
    std::fs::create_dir_all(&root).unwrap();
    std::os::unix::fs::symlink(config.root.join("state"), root.join("custom")).unwrap();
    assert!(prepare(&config, &transfer, "fetch-1").is_err());
    std::fs::remove_file(root.join("custom")).unwrap();
    lifecycle_fs::remove_tree(&config.root).unwrap();
}
