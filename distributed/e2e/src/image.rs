// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The `prometheus-distributed` Docker image the containers run.

use std::path::{Path, PathBuf};

use testcontainers::runners::AsyncBuilder;
use testcontainers::{GenericBuildableImage, GenericImage};
use tokio::sync::OnceCell;

use crate::Result;

/// Environment variable naming a prebuilt `name:tag` image to run instead of building one,
/// for example in CI after `docker build -f distributed/e2e/Dockerfile -t <name:tag> .`.
pub const IMAGE_ENV: &str = "PROMETHEUS_E2E_IMAGE";

const IMAGE_NAME: &str = "prometheus-distributed-e2e";
const IMAGE_TAG: &str = "dev";

/// Workspace files and directories the Dockerfile builds from, relative to the workspace root.
///
/// Every workspace member must be in the build context for Cargo to load the workspace.
const BUILD_CONTEXT: &[&str] = &[
    "Cargo.toml",
    "Cargo.lock",
    "rust-toolchain.toml",
    "crates",
    "distributed",
    "monolith",
];

/// Returns the image to run the roles from.
///
/// The first call builds `distributed/e2e/Dockerfile` from this checkout, unless [`IMAGE_ENV`]
/// names an image. Later calls in the same process return the same image without building it
/// again. Docker's layer cache keeps a rebuild cheap when only a few crates changed.
pub async fn distributed_image() -> Result<GenericImage> {
    static IMAGE: OnceCell<GenericImage> = OnceCell::const_new();
    let image = IMAGE
        .get_or_try_init(|| async {
            match std::env::var(IMAGE_ENV) {
                Ok(image) => {
                    let (name, tag) = split_image(&image)?;
                    Ok(GenericImage::new(name, tag))
                }
                Err(_) => build().await,
            }
        })
        .await?;
    Ok(image.clone())
}

async fn build() -> Result<GenericImage> {
    let root = workspace_root();
    let image = BUILD_CONTEXT.iter().fold(
        GenericBuildableImage::new(IMAGE_NAME, IMAGE_TAG)
            .with_dockerfile(root.join("distributed/e2e/Dockerfile")),
        |image, path| image.with_file(root.join(path), *path),
    );
    Ok(image.build_image().await?)
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("distributed/e2e is two levels below the workspace root")
        .to_path_buf()
}

fn split_image(image: &str) -> Result<(String, String)> {
    // A registry port also has a colon, so only a colon after the last slash starts the tag.
    let name_start = image.rfind('/').map_or(0, |i| i + 1);
    match image[name_start..].rfind(':') {
        Some(i) => Ok((
            image[..name_start + i].to_owned(),
            image[name_start + i + 1..].to_owned(),
        )),
        None if !image.is_empty() => Ok((image.to_owned(), "latest".to_owned())),
        None => Err(format!("{IMAGE_ENV} must name an image").into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_image_references() {
        let split = |s| split_image(s).unwrap();
        assert_eq!(split("prom:dev"), ("prom".into(), "dev".into()));
        assert_eq!(split("prom"), ("prom".into(), "latest".into()));
        assert_eq!(
            split("localhost:5000/team/prom:1.2"),
            ("localhost:5000/team/prom".into(), "1.2".into())
        );
        assert_eq!(
            split("localhost:5000/prom"),
            ("localhost:5000/prom".into(), "latest".into())
        );
        assert!(split_image("").is_err());
    }

    #[test]
    fn build_context_exists() {
        let root = workspace_root();
        for path in BUILD_CONTEXT {
            assert!(root.join(path).exists(), "{path} is missing");
        }
        assert!(root.join("distributed/e2e/Dockerfile").is_file());
    }
}
