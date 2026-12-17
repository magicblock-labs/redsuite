use super::{archive, copy, download, download_asset, extract, revision, Manifest};
use crate::{
    components::{Agave, Runtime},
    root, run, runtime,
};
use anyhow::{ensure, Context, Result};
use std::{
    collections::BTreeMap,
    env, fs,
    path::{Path, PathBuf},
    process::Command,
};

const AGAVE_REPO: &str = "https://github.com/anza-xyz/agave";
const YELLOWSTONE_REPO: &str = "https://github.com/rpcpool/yellowstone-grpc";

pub(super) fn assemble(config: &runtime::Config, out: &Path) -> Result<()> {
    let (target, lib) = runtime::platform()?;
    let cache = env::var_os("REDSUITE_BUILD_CACHE")
        .map(PathBuf::from)
        .unwrap_or_else(|| root().join("target/package-cache"));
    let temp = tempfile::tempdir()?;
    let dir = temp.path().join(config.runtime_name()?);
    fs::create_dir(&dir)?;
    let pins = &config.pins;
    let agave_url = stage_agave(&pins.agave, target, &cache, &dir)?;
    stage_sbf(
        &pins.agave.sbf_version,
        target,
        &cache,
        &dir.join("agave/bin"),
    )?;
    let yellowstone_source = stage_yellowstone(pins, target, lib, &cache, &dir)?;

    download(
        &format!(
            "https://raw.githubusercontent.com/anza-xyz/agave/{}/LICENSE",
            pins.agave.revision
        ),
        &dir.join("licenses/Agave-LICENSE"),
    )?;
    copy(
        &root().join("LICENSE"),
        &dir.join("licenses/RedSuite-LICENSE"),
    )?;
    let manifest = Manifest {
        kind: "runtime".into(),
        platform: target.into(),
        inputs: BTreeMap::from([
            ("components".into(), toml::to_string(pins)?),
            ("agave_url".into(), agave_url),
            ("yellowstone_source".into(), yellowstone_source),
        ]),
        ..Default::default()
    };
    archive(&dir, out, &manifest)
}

fn stage_agave(agave: &Agave, target: &str, cache: &Path, dir: &Path) -> Result<String> {
    let tag = format!("v{}", agave.version);
    let url = format!("{AGAVE_REPO}/releases/download/{tag}/solana-release-{target}.tar.bz2");
    let tarball = cache.join(format!("agave-{}-{target}.tar.bz2", agave.revision));
    if prebuilt(&url, &tarball)? {
        extract(&tarball, dir)?;
        fs::rename(dir.join("solana-release"), dir.join("agave"))?;
        return Ok(url);
    }

    let source = dir.with_file_name("agave-build");
    clone_release(AGAVE_REPO, &tag, &agave.revision, &source)?;
    let build = cache.join(format!("agave-{}", agave.revision));
    let binaries = ["solana-test-validator", "solana", "solana-keygen"];
    run(cargo_build(&source, target, &build)
        .args(["-p", "agave-validator", "-p", "solana-cli", "-p", "solana-keygen"])
        .args(binaries.into_iter().flat_map(|name| ["--bin", name])))?;
    let release = build.join(target).join("release");
    let bin = dir.join("agave/bin");
    for name in binaries {
        copy(&release.join(name), &bin.join(name))?;
    }
    Ok(format!("{AGAVE_REPO}/tree/{}", agave.revision))
}

fn stage_sbf(version: &str, target: &str, cache: &Path, bin: &Path) -> Result<()> {
    let sbf = cache.join(format!("cargo-build-sbf-{version}-{target}"));
    // The standalone installer rejects an older bundled SBF binary ahead of ~/.cargo/bin.
    let cargo_bin = env::home_dir().context("locating the Cargo bin directory")?.join(".cargo/bin");
    let path = env::var_os("PATH").unwrap_or_default();
    let path = env::join_paths(std::iter::once(cargo_bin).chain(env::split_paths(&path)))?;
    run(Command::new("cargo")
        .args(["install", "cargo-build-sbf", "--locked", "--version"])
        .arg(format!("={version}"))
        .arg("--root")
        .arg(&sbf)
        .env("PATH", path))?;
    for name in ["cargo-build-sbf", "cargo-test-sbf"] {
        copy(&sbf.join("bin").join(name), &bin.join(name))?;
    }
    Ok(())
}

fn stage_yellowstone(
    pins: &Runtime,
    target: &str,
    lib: &str,
    cache: &Path,
    dir: &Path,
) -> Result<String> {
    let rev = &pins.yellowstone.revision;
    let tag = pins.yellowstone_tag();
    let source_url = format!("{YELLOWSTONE_REPO}/archive/{rev}.tar.gz");
    let source_archive = cache.join(format!("{rev}.tar.gz"));
    download(&source_url, &source_archive)?;
    extract(
        &source_archive,
        dir.parent().context("runtime staging directory")?,
    )?;
    let source = dir.with_file_name(format!("yellowstone-grpc-{rev}"));

    let url = format!("{YELLOWSTONE_REPO}/releases/download/{tag}/{lib}");
    let asset = cache.join(format!("yellowstone-{rev}-{lib}"));
    let plugin = if prebuilt(&url, &asset)? {
        asset
    } else {
        // The build script uses git describe and needs the tagged checkout.
        let checkout = dir.with_file_name("yellowstone-build");
        clone_release(YELLOWSTONE_REPO, &tag, rev, &checkout)?;
        let build = cache.join(format!("yellowstone-{rev}"));
        run(cargo_build(&checkout, target, &build).args(["-p", "yellowstone-grpc-geyser"]))?;
        build.join(target).join("release").join(lib)
    };
    copy(&plugin, &dir.join("yellowstone").join(lib))?;
    copy(&source_archive, &dir.join("sources/yellowstone.tar.gz"))?;
    copy(
        &source.join("LICENSE"),
        &dir.join("licenses/Yellowstone-LICENSE"),
    )?;
    Ok(source_url)
}

fn prebuilt(url: &str, path: &Path) -> Result<bool> {
    let available = download_asset(url, path)?;
    if !available {
        ensure!(cfg!(target_os = "macos"), "release asset not found: {url}");
        println!("No prebuilt asset at {url}; building from source");
    }
    Ok(available)
}

fn clone_release(repo: &str, tag: &str, rev: &str, source: &Path) -> Result<()> {
    run(Command::new("git")
        .args(["clone", "--depth", "1", "--branch", tag, repo])
        .arg(source))?;
    ensure!(
        revision(source)? == rev,
        "{repo} release {tag} does not match pinned revision {rev}"
    );
    Ok(())
}

fn cargo_build(source: &Path, target: &str, build: &Path) -> Command {
    let mut cargo = Command::new("cargo");
    cargo
        .args(["build", "--release", "--locked", "--target", target])
        .current_dir(source)
        .env_remove("RUSTUP_TOOLCHAIN")
        .env("RUSTFLAGS", "")
        .env("CARGO_TARGET_DIR", build);
    cargo
}
