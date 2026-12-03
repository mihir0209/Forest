use super::{ApprovedWorkflow, ComfyUiConfig, WorkerConfig, read_json, verify_file};
use anyhow::{Context, Result, ensure};
use serde_json::json;
use std::{
    collections::HashSet,
    path::{Path, PathBuf},
};

pub(super) fn verify_runtime_tree(root: &Path, config: &ComfyUiConfig) -> Result<()> {
    let pins: std::collections::HashMap<_, _> = config
        .runtime_files
        .iter()
        .map(|file| (file.path.clone(), file.sha256.as_str()))
        .collect();
    let mut directories = vec![root.join("runtimes/ComfyUI")];
    let mut files = 0usize;
    while let Some(directory) = directories.pop() {
        crate::worker::config::reject_links(&directory)?;
        for entry in std::fs::read_dir(directory)? {
            let path = entry?.path();
            crate::worker::config::reject_links(&path)?;
            let relative = path.strip_prefix(root)?;
            let inside = relative.strip_prefix("runtimes/ComfyUI")?;
            let mutable = inside.components().next().is_some_and(|part| {
                ["input", "output", "temp", "user"]
                    .iter()
                    .any(|name| part.as_os_str() == *name)
            });
            if mutable {
                continue;
            }
            let metadata = std::fs::symlink_metadata(&path)?;
            if metadata.is_dir() {
                directories.push(path);
                continue;
            }
            ensure!(
                metadata.is_file(),
                "ComfyUI runtime contains a nonregular file"
            );
            ensure!(
                !relative.starts_with("runtimes/ComfyUI/models/checkpoints")
                    || !path.extension().is_some_and(|extension| [
                        "safetensors",
                        "ckpt",
                        "pt",
                        "pth",
                        "bin"
                    ]
                    .iter()
                    .any(|blocked| extension == *blocked)),
                "Default ComfyUI checkpoint search root must contain no weights"
            );
            files += 1;
            ensure!(files <= 100_000, "ComfyUI runtime tree exceeds file limit");
            let digest = pins
                .get(relative)
                .context("ComfyUI runtime contains an unapproved file")?;
            verify_file(root, relative, digest, true)?;
        }
    }
    for file in &config.runtime_files {
        verify_file(root, &file.path, &file.sha256, true)?;
    }
    Ok(())
}

pub fn verified_workflows(
    config: &WorkerConfig,
    managed: &[(crate::cluster::signing::SignedManifest, bool)],
) -> Result<Vec<ApprovedWorkflow>> {
    config.validate()?;
    let Some(comfy) = &config.comfyui else {
        return Ok(Vec::new());
    };
    verify_runtime_tree(&config.root, comfy)?;
    verify_file(
        &config.root,
        Path::new("runtimes/ComfyUI/python_embeded/python.exe"),
        &comfy.python_sha256,
        true,
    )?;
    verify_file(
        &config.root,
        Path::new("runtimes/ComfyUI/main.py"),
        &comfy.main_sha256,
        true,
    )?;
    verify_file(
        &config.root,
        Path::new("runtimes/ComfyUI/extra_model_paths.yaml"),
        &comfy.extra_paths_sha256,
        true,
    )?;
    let mut directories = config
        .comfyui
        .as_ref()
        .unwrap()
        .workflows
        .iter()
        .map(|workflow| {
            workflow
                .checkpoint
                .parent()
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/")
        })
        .collect::<Vec<_>>();
    directories.sort();
    directories.dedup();
    let expected_paths = json!({"forest":{"base_path":config.root.to_str().context("Worker root must be Unicode")?,"checkpoints":directories.join("\n")}});
    ensure!(
        read_json(
            &config.root.join("runtimes/ComfyUI/extra_model_paths.yaml"),
            262_144
        )? == expected_paths,
        "ComfyUI checkpoint search paths must exactly match approved model directories"
    );
    let mut names = HashSet::new();
    let mut result = Vec::new();
    for workflow in &comfy.workflows {
        ensure!(
            names.insert(workflow.checkpoint_name.clone())
                && workflow
                    .checkpoint
                    .file_name()
                    .and_then(|name| name.to_str())
                    == Some(workflow.checkpoint_name.as_str()),
            "Checkpoint name must uniquely identify its approved file"
        );
        let manifest = managed
            .iter()
            .find(|(signed, _)| {
                signed.manifest.model_id == workflow.model_id
                    && signed.manifest.version == workflow.version
                    && signed.manifest.runtime == "comfyui"
                    && signed.manifest.workload == workflow.workload
                    && signed.manifest.runtime_version == comfy.runtime_version
                    && signed
                        .manifest
                        .digest()
                        .is_ok_and(|digest| digest == workflow.manifest_sha256)
            })
            .context("ComfyUI workflow has no matching verified signed model manifest")?;
        let prefix = PathBuf::from("models")
            .join(&workflow.model_id)
            .join(&workflow.version);
        let mut allowed = HashSet::from([PathBuf::from("forest.manifest.json")]);
        for file in &manifest.0.manifest.files {
            let relative = Path::new(&file.path);
            ensure!(
                !relative.extension().is_some_and(|extension| [
                    "ckpt", "pt", "pth", "pickle", "pkl"
                ]
                .iter()
                .any(|blocked| extension == *blocked)),
                "Serialized ComfyUI model formats are forbidden"
            );
            verify_file(&config.root, &prefix.join(relative), &file.sha256, true)?;
            allowed.insert(relative.to_owned());
        }
        let mut directories = vec![config.root.join(&prefix)];
        while let Some(directory) = directories.pop() {
            for entry in std::fs::read_dir(directory)? {
                let path = entry?.path();
                crate::worker::config::reject_links(&path)?;
                if path.is_dir() {
                    directories.push(path);
                } else {
                    ensure!(
                        path.is_file()
                            && allowed.contains(path.strip_prefix(config.root.join(&prefix))?),
                        "Unapproved file in ComfyUI model directory"
                    );
                }
            }
        }
        ensure!(
            workflow.checkpoint.starts_with(&prefix),
            "ComfyUI checkpoint escaped its approved model version"
        );
        let relative = workflow.checkpoint.strip_prefix(&prefix)?;
        ensure!(
            manifest
                .0
                .manifest
                .files
                .iter()
                .any(|file| Path::new(&file.path) == relative
                    && file.sha256 == workflow.checkpoint_sha256),
            "Checkpoint is not a signed manifest file"
        );
        verify_file(
            &config.root,
            &workflow.template,
            &workflow.template_sha256,
            true,
        )?;
        verify_file(
            &config.root,
            &workflow.checkpoint,
            &workflow.checkpoint_sha256,
            true,
        )?;
        let template = read_json(&config.root.join(&workflow.template), 1_048_576)?;
        for node in [
            &workflow.prompt_node,
            &workflow.seed_node,
            &workflow.steps_node,
            &workflow.width_node,
            &workflow.height_node,
            &workflow.checkpoint_node,
        ] {
            ensure!(
                template
                    .get(node)
                    .and_then(|value| value["inputs"].as_object())
                    .is_some(),
                "Workflow node missing or malformed"
            );
        }
        result.push(workflow.clone());
    }
    Ok(result)
}
