//! Native repository fixture for kernel restart tests and host benchmarks.
//! The identity is fixed, while the profile binds the caller's lane and scope.
use crate::{
    checkpoint::Checkpoint,
    protocol::{Error, Grant, Id},
    repository::{native, Format, Mode, Profile, Repository},
    store::Runtime,
};
use serde_json::{json, Value};
use std::{path::Path, sync::Arc};

struct FixtureProfile {
    lane: Id,
    scope: String,
}
impl Profile for FixtureProfile {
    fn format(&self) -> Format {
        Format {
            name: "test.kernel".into(),
            version: 1,
        }
    }
    fn validate_checkpoint(&self, cp: &Checkpoint, _: &str) -> Result<(), String> {
        if cp.lane != self.lane || cp.scope != self.scope {
            return Err("fixture lane/scope mismatch".into());
        }
        Ok(())
    }
    fn metadata(&self, cp: &Checkpoint) -> Result<Value, String> {
        Ok(json!({"lane":cp.lane,"scope":cp.scope}))
    }
    fn validate_metadata(&self, metadata: &Value, _: &str) -> Result<(), String> {
        if metadata != &json!({"lane":self.lane,"scope":self.scope}) {
            return Err("fixture metadata mismatch".into());
        }
        Ok(())
    }
    fn list_metadata(&self, metadata: &Value) -> Result<Value, String> {
        Ok(metadata.clone())
    }
    fn metadata_changed(&self, _: &Checkpoint, _: &Checkpoint) -> bool {
        false
    }
    fn decode_legacy(&self, _: &[u8], _: &str) -> Result<Value, String> {
        Err("fixture has no legacy format".into())
    }
    fn legacy_list_metadata(&self, _: &[u8], _: &str) -> Result<Value, String> {
        Err("fixture has no legacy format".into())
    }
    fn checkpoint_for_import(&self, _: &Value) -> Result<Checkpoint, String> {
        Err("fixture has no legacy format".into())
    }
    fn validate_import(&self, _: &Value, _: &Checkpoint) -> Result<(), String> {
        Err("fixture has no legacy format".into())
    }
    fn audit_tool(&self, grant: &Grant) -> String {
        grant.call.name.clone()
    }
}

pub fn repository(
    anchor: &Path,
    relative: &Path,
    initial: Checkpoint,
) -> Result<Repository, Error> {
    repository_with_fs(anchor, relative, initial, native::NativeFs)
}
pub fn repository_with_fs<F: native::FsOps>(
    anchor: &Path,
    relative: &Path,
    initial: Checkpoint,
    fs: F,
) -> Result<Repository, Error> {
    let profile = Arc::new(profile(&initial));
    let repo = native::open_with_fs(anchor, relative, "kernel", profile, fs)?;
    if repo.mode()? == Mode::Absent {
        repo.create(initial)?;
    }
    Ok(repo)
}
pub fn open(directory: &Path, initial: Checkpoint) -> Result<Runtime, Error> {
    open_beneath(directory, Path::new(""), initial)
}
pub fn open_beneath(anchor: &Path, relative: &Path, initial: Checkpoint) -> Result<Runtime, Error> {
    repository(anchor, relative, initial)?.runtime()
}

pub fn profile(initial: &Checkpoint) -> impl Profile {
    FixtureProfile {
        lane: initial.lane.clone(),
        scope: initial.scope.clone(),
    }
}

pub fn copy_image(source: &Path, destination: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(destination.join(".runtime"))?;
    std::fs::copy(
        source.join(".runtime/kernel.session"),
        destination.join(".runtime/kernel.session"),
    )?;
    Ok(())
}
#[allow(clippy::expect_used)] // A broken fixture must fail its test.
pub fn read_checkpoint(directory: &Path, initial: &Checkpoint) -> Checkpoint {
    use crate::repository::envelope::{Body, Envelope};
    let bytes = std::fs::read(directory.join(".runtime/kernel.session")).expect("fixture image");
    let Body::Live(live) = Envelope::decode(bytes.as_slice(), &profile(initial))
        .expect("fixture decode")
        .body
    else {
        panic!("live fixture")
    };
    live.checkpoint.into_inner()
}
