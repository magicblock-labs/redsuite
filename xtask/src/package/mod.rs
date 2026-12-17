mod runtime_archive;

use crate::{root, run, runtime};
use anyhow::{ensure, Context, Result};
use clap::Subcommand;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    io::Read,
    path::{Path, PathBuf},
    process::Command,
};
#[derive(Subcommand)]
pub enum Task {
    Metadata,
    Runtime { out: PathBuf },
    Fixtures { source: PathBuf, out: PathBuf },
    Runner { binary: PathBuf, out: PathBuf },
}

#[derive(Default, Serialize)]
struct Manifest {
    kind: String,
    revision: String,
    platform: String,
    inputs: BTreeMap<String, String>,
}
fn output(c: &mut Command) -> Result<String> {
    let o = c.output().with_context(|| format!("starting {c:?}"))?;
    ensure!(
        o.status.success(),
        "{c:?}: {}",
        String::from_utf8_lossy(&o.stderr)
    );
    Ok(String::from_utf8(o.stdout)?.trim().into())
}
fn revision(source: &Path) -> Result<String> {
    output(Command::new("git").arg("-C").arg(source).args(["rev-parse", "HEAD"]))
}
fn sha(path: &Path) -> Result<String> {
    let mut f = fs::File::open(path).with_context(|| format!("reading {}", path.display()))?;
    let mut h = Sha256::new();
    let mut b = [0; 65536];
    loop {
        let n = f.read(&mut b)?;
        if n == 0 {
            break;
        }
        h.update(&b[..n]);
    }
    Ok(format!("{:x}", h.finalize()))
}
pub fn copy(from: &Path, to: &Path) -> Result<()> {
    fs::create_dir_all(to.parent().context("destination parent")?)?;
    fs::copy(from, to)
        .with_context(|| format!("copying {} to {}", from.display(), to.display()))?;
    Ok(())
}
pub fn download(url: &str, path: &Path) -> Result<()> {
    ensure!(download_asset(url, path)?, "release asset not found: {url}");
    Ok(())
}

fn download_asset(url: &str, path: &Path) -> Result<bool> {
    if path.is_file() {
        return Ok(true);
    }
    let parent = path.parent().context("download parent")?;
    fs::create_dir_all(parent)?;
    let temp = tempfile::tempdir_in(parent)?;
    let partial = temp.path().join("asset");
    let result = Command::new("curl")
        .args(["--fail", "--location", "--retry", "3", "--silent", "--show-error"])
        .args(["--write-out", "%{http_code}", "--output"])
        .arg(&partial)
        .arg(url)
        .output()
        .with_context(|| format!("downloading {url}"))?;
    if result.status.code() == Some(22) && result.stdout == b"404" {
        return Ok(false);
    }
    ensure!(
        result.status.success(),
        "downloading {url} failed ({}): {}",
        result.status,
        String::from_utf8_lossy(&result.stderr).trim()
    );
    fs::rename(partial, path)?;
    Ok(true)
}
pub fn extract(file: &Path, to: &Path) -> Result<()> {
    run(Command::new("tar").arg("-xf").arg(file).arg("-C").arg(to))
}
fn archive(dir: &Path, out: &Path, manifest: &Manifest) -> Result<()> {
    fs::write(
        dir.join("manifest.json"),
        serde_json::to_vec_pretty(manifest)?,
    )?;
    fs::create_dir_all(out)?;
    let name = dir.file_name().context("archive name")?;
    let filename = format!("{}.tar.gz", name.to_string_lossy());
    let dest = out.join(&filename);
    let tmp = dest.with_extension("partial");
    run(Command::new("tar")
        .arg("-czf")
        .arg(&tmp)
        .arg("-C")
        .arg(dir.parent().context("archive parent")?)
        .arg(name))?;
    fs::rename(tmp, &dest)?;
    fs::write(
        dest.with_extension("gz.sha256"),
        format!("{}  {filename}\n", sha(&dest)?),
    )?;
    println!("{}", dest.display());
    Ok(())
}
pub fn dispatch(task: Task) -> Result<()> {
    let config = runtime::Config::load()?;
    match task {
        Task::Metadata => {
            println!(
                "platform={}\nruntime_tag={}\nfixture_tag={}",
                runtime::platform()?.0,
                config.runtime_tag(),
                config.fixture_tag()
            );
        }
        Task::Runtime { out } => runtime_archive::assemble(&config, &out)?,
        Task::Fixtures { source, out } => assemble_fixtures(&config, &source, &out)?,
        Task::Runner { binary, out } => assemble_runner(&binary, &out)?,
    }
    Ok(())
}
fn assemble_fixtures(config: &runtime::Config, source: &Path, out: &Path) -> Result<()> {
    let source = fs::canonicalize(source)?;
    ensure!(
        output(Command::new("git").arg("-C").arg(&source).args([
            "status",
            "--porcelain",
            "--untracked-files=all"
        ]))?
        .is_empty(),
        "fixture source must be clean"
    );
    let rev = revision(&source)?;
    let tmp = tempfile::tempdir()?;
    let snapshot = tmp.path().join("source.tar");
    run(Command::new("git")
        .arg("-C")
        .arg(&source)
        .args(["archive", "--format=tar"])
        .arg(format!("--output={}", snapshot.display()))
        .arg(&rev))?;
    let build = tmp.path().join("build");
    fs::create_dir(&build)?;
    extract(&snapshot, &build)?;
    let runtime = runtime::acquire_runtime(config)?;
    let built = crate::fixtures::build(&build, &build.join("target/deploy"), Some(&runtime))?;
    let dir = tmp.path().join(config.fixture_name());
    fs::create_dir(&dir)?;
    for file in built {
        copy(&file, &dir.join(file.file_name().unwrap()))?;
    }
    let manifest = Manifest {
        kind: "fixtures".into(),
        revision: rev,
        inputs: BTreeMap::from([(
            "sbf".into(),
            output(Command::new(runtime.join("agave/bin/cargo-build-sbf")).arg("--version"))?,
        )]),
        ..Default::default()
    };
    copy(&root().join("LICENSE"), &dir.join("LICENSE"))?;
    archive(&dir, out, &manifest)
}

fn assemble_runner(binary: &Path, out: &Path) -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let dir = tmp.path().join(runtime::runner_name()?);
    copy(binary, &dir.join("bin/redsuite"))?;
    copy(
        &root().join("shared/components.toml"),
        &dir.join("components.toml"),
    )?;
    copy(&root().join("LICENSE"), &dir.join("LICENSE"))?;
    archive(
        &dir,
        out,
        &Manifest {
            kind: "runner".into(),
            revision: revision(root())?,
            platform: runtime::platform()?.0.into(),
            ..Default::default()
        },
    )
}
