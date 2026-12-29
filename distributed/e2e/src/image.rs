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

use testcontainers::GenericImage;
use tokio::process::Command;
use tokio::sync::OnceCell;

use crate::Result;

/// Environment variable naming a prebuilt `name:tag` image to run instead of building one,
/// for example in CI after `docker build -f distributed/e2e/Dockerfile -t <name:tag> .`.
pub const IMAGE_ENV: &str = "PROMETHEUS_E2E_IMAGE";

const IMAGE_NAME: &str = "prometheus-distributed-e2e";
const IMAGE_TAG: &str = "dev";
/// How much of the end of a failed `docker build`'s output the error keeps.
const BUILD_LOG_TAIL_LINES: usize = 100;

/// Returns the image to run the roles from.
///
/// The first call builds `distributed/e2e/Dockerfile` from this checkout with `docker build`,
/// unless [`IMAGE_ENV`] names an image. Later calls in the same process return the same image
/// without building it again. Docker's layer cache keeps a rebuild cheap when only a few crates
/// changed.
///
/// Fails if the Docker environment asks for TLS, which the harness does not support.
pub async fn distributed_image() -> Result<GenericImage> {
    check_docker_env(
        std::env::var("DOCKER_HOST").ok().as_deref(),
        std::env::var("DOCKER_TLS_VERIFY").ok().as_deref(),
    )?;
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

/// testcontainers is built without TLS, so it would talk plain HTTP to a host that asks for TLS.
fn check_docker_env(docker_host: Option<&str>, tls_verify: Option<&str>) -> Result<()> {
    if docker_host.is_some_and(|host| host.starts_with("https://")) {
        return Err("DOCKER_HOST is https://, but the e2e harness does not support TLS".into());
    }
    // The Docker CLI turns TLS on for any non-empty value.
    if tls_verify.is_some_and(|v| !v.is_empty()) {
        return Err("DOCKER_TLS_VERIFY is set, but the e2e harness does not support TLS".into());
    }
    Ok(())
}

/// Builds the image with the `docker` CLI, which reads `.dockerignore` and Docker contexts and
/// streams only what is left of the workspace to the daemon.
async fn build() -> Result<GenericImage> {
    let root = workspace_root();
    let toolchain = std::fs::read_to_string(root.join("rust-toolchain.toml"))?;
    let rust_version = toolchain_channel(&toolchain)?;
    let output = Command::new("docker")
        .arg("build")
        .arg("--file")
        .arg(root.join("distributed/e2e/Dockerfile"))
        .arg("--build-arg")
        .arg(format!("RUST_VERSION={rust_version}"))
        .arg("--tag")
        .arg(format!("{IMAGE_NAME}:{IMAGE_TAG}"))
        .arg(&root)
        .kill_on_drop(true)
        .output()
        .await
        .map_err(|err| format!("running docker build: {err}"))?;
    if !output.status.success() {
        let log = String::from_utf8_lossy(&output.stderr);
        let lines: Vec<&str> = log.lines().collect();
        let tail = lines[lines.len().saturating_sub(BUILD_LOG_TAIL_LINES)..].join("\n");
        return Err(format!("docker build failed with {}:\n{tail}", output.status).into());
    }
    Ok(GenericImage::new(IMAGE_NAME, IMAGE_TAG))
}

/// The `channel` of `rust-toolchain.toml`, the Rust version the image builds with.
fn toolchain_channel(toolchain: &str) -> Result<&str> {
    toolchain
        .lines()
        .find_map(|line| {
            let value = line.trim().strip_prefix("channel")?.trim_start();
            value
                .strip_prefix('=')?
                .trim()
                .strip_prefix('"')?
                .strip_suffix('"')
        })
        .filter(|channel| !channel.is_empty())
        .ok_or_else(|| "rust-toolchain.toml has no `channel`".into())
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
    fn reads_the_toolchain_channel() {
        let toolchain = "[toolchain]\nchannel = \"1.2.3\"\nprofile = \"minimal\"\n";
        assert_eq!(toolchain_channel(toolchain).unwrap(), "1.2.3");
        assert!(toolchain_channel("[toolchain]\nprofile = \"minimal\"\n").is_err());
        assert!(toolchain_channel("channel = \"\"").is_err());

        let root = workspace_root();
        let toolchain = std::fs::read_to_string(root.join("rust-toolchain.toml")).unwrap();
        assert!(toolchain_channel(&toolchain).is_ok());
        assert!(root.join("distributed/e2e/Dockerfile").is_file());
    }

    #[test]
    fn rejects_docker_tls() {
        assert!(check_docker_env(None, None).is_ok());
        assert!(check_docker_env(Some("unix:///var/run/docker.sock"), Some("")).is_ok());
        assert!(check_docker_env(Some("tcp://docker:2375"), None).is_ok());
        assert!(check_docker_env(Some("https://docker:2376"), None).is_err());
        assert!(check_docker_env(Some("tcp://docker:2376"), Some("1")).is_err());
    }
}
