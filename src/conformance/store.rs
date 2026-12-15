//! Link to the production State reducer. Only physical write/crash outcomes
//! are injected; import, fencing, cleanup guards and tombstones use real code.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use crate::protocol::{HistoryDisposition, Message};
use crate::{
    checkpoint::Checkpoint,
    edits::{AdmittedEdit, EditKind},
    protocol::Durability,
    repository::{
        envelope::{Body, Envelope, Live, SCHEMA},
        file_codec::Position,
        import_cleanup_permitted,
        profile::SourceCleanup,
        state::{CommitPlan, Mode, State as StoreState},
        ImportObserver, ImportStepper, Profile, Slots,
    },
    store::Lease,
};
use quint_connect::{switch, Driver, Result, State, Step};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::OpenOptions,
};

/// Conversion and observation of the host's real storage profile.
pub trait StoreFixture: Sized {
    const STATE_PATH: &'static [&'static str];
    const IMPORT_TRACE_LABEL: &'static str = "IMPORT_TRACE";
    type Profile: Profile;
    type Archive: StoreArchive<Self>;
    fn profile() -> Self::Profile;
    fn checkpoint(active: &BTreeSet<u64>) -> Checkpoint;
    fn legacy_bytes(source: &BTreeSet<u64>) -> Vec<u8>;
    fn payload(cp: &Checkpoint) -> BTreeSet<u64>;
    fn unequal(cp: &mut Checkpoint);
}
// Storage-profile fixture only: complete input records in one opaque namespace.
// This exercises the common store with chat and neutral profiles, not a proposed
// Sawyer archive codec. Branch/ordering/execution claims belong to edits traces.
const ARCHIVE: &str = "test.store.archive";
pub trait StoreArchive<F: StoreFixture> {
    fn archived_messages(cp: &Checkpoint) -> Vec<Message> {
        cp.host
            .get_inline(ARCHIVE)
            .map(|v| serde_json::from_value(v.clone()).unwrap())
            .unwrap_or_default()
    }

    fn seed(cp: &mut Checkpoint, inactive: &BTreeSet<u64>) {
        *cp.host.inline_mut(ARCHIVE).unwrap() =
            serde_json::to_value(F::checkpoint(inactive).messages).unwrap();
    }
    fn prepare(cp: &Checkpoint) -> AdmittedEdit {
        let mut host = F::checkpoint(&BTreeSet::new()).host;
        let mut archived = Self::archived_messages(cp);
        archived.extend(cp.messages.iter().cloned());
        if !archived.is_empty() {
            *host.inline_mut(ARCHIVE).unwrap() = serde_json::to_value(archived).unwrap();
        }
        AdmittedEdit {
            lane: cp.lane.clone(),
            scope: cp.scope.clone(),
            principal: "operator".into(),
            target: cp.edit_target(),
            kind: EditKind::Clear {
                disposition: HistoryDisposition::Preserve,
                branch_observations: Default::default(),
                sealed_inputs: vec![],
            },
            host,
        }
    }

    fn carry(before: &Checkpoint, after: &mut Checkpoint) {
        if let Some(archive) = before.host.get_inline(ARCHIVE) {
            *after.host.inline_mut(ARCHIVE).unwrap() = archive.clone();
        }
    }

    fn record(_: bool) {}
}

pub struct NeutralArchive;
impl<F: StoreFixture> StoreArchive<F> for NeutralArchive {}

mod file_codec {
    use super::*;
    pub use crate::repository::file_codec::frame;
    pub fn decode<F: StoreFixture>(
        bytes: &[u8],
    ) -> std::result::Result<crate::repository::file_codec::Decoded, crate::repository::CodecError>
    {
        crate::repository::file_codec::decode(bytes, &F::profile())
    }
    pub fn append<F: StoreFixture>(
        before: &Envelope,
        after: &Envelope,
        offset: usize,
    ) -> std::result::Result<Vec<u8>, crate::repository::CodecError> {
        crate::repository::file_codec::append(
            before,
            after,
            Position {
                revision: before.revision,
                snapshot_bytes: offset,
                valid_bytes: offset,
            },
            &F::profile(),
        )
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Image {
    kind: String,
    revision: u64,
    payload: BTreeSet<u64>,
    active: BTreeSet<u64>,
}
fn absent() -> Image {
    Image {
        kind: "absent".into(),
        revision: 0,
        payload: BTreeSet::new(),
        active: BTreeSet::new(),
    }
}

pub fn archived_payload<F: StoreFixture>(cp: &Checkpoint) -> BTreeSet<u64> {
    let mut archive = F::checkpoint(&BTreeSet::new());
    archive.messages = F::Archive::archived_messages(cp).into();
    F::payload(&archive)
}
fn project<F: StoreFixture>(image: &Envelope) -> Image {
    Image {
        kind: if matches!(image.body, Body::Deleted(_)) {
            "deleted"
        } else {
            "live"
        }
        .into(),
        revision: image.revision,
        payload: match &image.body {
            Body::Deleted(_) => BTreeSet::new(),
            Body::Live(live) => F::payload(&live.checkpoint)
                .union(&archived_payload::<F>(&live.checkpoint))
                .copied()
                .collect(),
        },
        active: match &image.body {
            Body::Deleted(_) => BTreeSet::new(),
            Body::Live(live) => F::payload(&live.checkpoint),
        },
    }
}
fn envelope<F: StoreFixture>(image: &Image) -> Option<Envelope> {
    match image.kind.as_str() {
        "absent" | "corrupt" => None,
        "live" => {
            let mut cp = F::checkpoint(&image.active);
            let inactive: BTreeSet<_> = image.payload.difference(&image.active).copied().collect();
            if !inactive.is_empty() {
                F::Archive::seed(&mut cp, &inactive);
            }
            Some(Envelope {
                changed_secs: 0,
                schema: SCHEMA,
                profile: F::profile().format(),
                identity: "chat".into(),
                revision: image.revision,
                body: Body::Live(Box::new(Live {
                    display: F::profile().metadata(&cp).unwrap(),
                    checkpoint: cp.into(),
                })),
            })
        }
        "deleted" => Some(Envelope {
            changed_secs: 0,
            schema: SCHEMA,
            profile: F::profile().format(),
            identity: "chat".into(),
            revision: image.revision,
            body: Body::Deleted(Default::default()),
        }),
        _ => panic!("image"),
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Frame {
    previous: u64,
    image: Image,
    shape: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct FileImage {
    base: Image,
    frames: Vec<Frame>,
}
#[derive(Clone)]
struct DiskFile {
    description: FileImage,
    bytes: Option<Vec<u8>>,
}
impl DiskFile {
    fn snapshot<F: StoreFixture>(image: Image) -> Self {
        let bytes = if image.kind == "corrupt" {
            Some(b"invalid snapshot".to_vec())
        } else {
            envelope::<F>(&image).map(|image| image.encode(&F::profile()).unwrap())
        };
        Self {
            description: FileImage {
                base: image,
                frames: vec![],
            },
            bytes,
        }
    }
    fn read<F: StoreFixture>(
        &self,
    ) -> std::result::Result<Option<Envelope>, crate::repository::RepositoryError> {
        self.bytes
            .as_ref()
            .map(|bytes| {
                file_codec::decode::<F>(bytes)
                    .map(|decoded| decoded.image)
                    .map_err(crate::repository::RepositoryError::from)
            })
            .transpose()
    }
    fn project<F: StoreFixture>(&self) -> Image {
        match self.read::<F>() {
            Ok(Some(image)) => project::<F>(&image),
            Ok(None) => absent(),
            Err(_) => Image {
                kind: "corrupt".into(),
                revision: 0,
                payload: [1].into(),
                active: [1].into(),
            },
        }
    }
    fn certify<F: StoreFixture>(&mut self) {
        if let Some(bytes) = &mut self.bytes {
            if let Ok(decoded) = file_codec::decode::<F>(bytes) {
                bytes.truncate(decoded.position.valid_bytes);
                // The fault description is a projection of injected bytes, not
                // a second reducer. A valid-prefix revision identifies retained
                // frames because the production decoder rejects gaps.
                self.description
                    .frames
                    .retain(|frame| frame.image.revision <= decoded.position.revision);
            }
        }
    }
    fn push(&mut self, frame: Frame, mut bytes: Vec<u8>) {
        // Mutate bytes only at the physical fault boundary. Prefix/checksum,
        // semantic validation, contiguous revisions and decoding are real code.
        match frame.shape.as_str() {
            "good" => {}
            "short" => bytes.truncate(bytes.len() / 2),
            "payload" => bytes[64] ^= 1,
            "prefix" => bytes[0] ^= 1,
            "zero" => bytes.fill(0),
            "semantic" => {
                bytes = file_codec::frame(
                    frame.previous,
                    frame.image.revision,
                    b"{}",
                    &[0; crate::repository::footer::SIZE],
                )
            }
            _ => panic!("unknown fault"),
        }
        self.bytes.as_mut().unwrap().extend(bytes);
        self.description.frames.push(frame);
    }
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Physical {
    visible: FileImage,
    durable: FileImage,
    method: String,
    phase: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Source {
    exists: bool,
    payload: BTreeSet<u64>,
    stable_exists: bool,
    stable_payload: BTreeSet<u64>,
    prefix: BTreeSet<u64>,
    complete: bool,
    valid: bool,
    initial_exists: bool,
    initial_payload: BTreeSet<u64>,
}
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct ImportAudit {
    id: u64,
    source: u64,
    open: bool,
    eligible: bool,
    complete: bool,
    checked: bool,
    equal: bool,
    input: BTreeSet<u64>,
    prefix: BTreeSet<u64>,
    image: Image,
}
impl Default for ImportAudit {
    fn default() -> Self {
        Self {
            id: 0,
            source: 0,
            open: false,
            eligible: false,
            complete: false,
            checked: false,
            equal: false,
            input: BTreeSet::new(),
            prefix: BTreeSet::new(),
            image: absent(),
        }
    }
}
impl ImportAudit {
    fn end(&mut self) {
        self.open = false;
        self.eligible = false;
    }
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Kernel {
    disk: Image,
    stable: Image,
    memory: Image,
    stage: Image,
    kind: String,
    mode: String,
    leases: BTreeSet<u64>,
    actor: u64,
    slot: u64,
    next_slot: u64,
    handles: BTreeSet<u64>,
    legacy: BTreeSet<u64>,
    stable_legacy: BTreeSet<u64>,
    temporary: BTreeSet<u64>,
    stable_temporary: BTreeSet<u64>,
    crashes: u64,
    legacy_valid: bool,
    render_equal: bool,
    physical: Physical,
    sources: BTreeMap<u64, Source>,
    selected: u64,
    call: ImportAudit,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(transparent)]
pub struct Observation {
    k: Kernel,
}
#[derive(Default)]
struct OtherSource {
    source: BTreeSet<u64>,
    stable_source: BTreeSet<u64>,
    source_bytes: Option<Vec<u8>>,
    stable_source_bytes: Option<Vec<u8>>,
    initial_source: BTreeSet<u64>,
    initial_source_bytes: Option<Vec<u8>>,
    valid: bool,
}
#[derive(serde::Serialize)]
struct SourceCleanupEvent {
    step: usize,
    source: u64,
    complete: bool,
    outcome: u64,
    following: Vec<String>,
}
pub struct StoreDriver<F: StoreFixture> {
    fixture: std::marker::PhantomData<F>,
    disk: DiskFile,
    stable: DiskFile,
    state: Option<StoreState>,
    memory: Image,
    stage: Image,
    staged: Option<Envelope>,
    plan: Option<CommitPlan>,
    method: String,
    phase: String,
    kind: String,
    crashes: u64,
    source: BTreeSet<u64>,
    stable_source: BTreeSet<u64>,
    source_bytes: Option<Vec<u8>>,
    stable_source_bytes: Option<Vec<u8>>,
    initial_source: BTreeSet<u64>,
    initial_source_bytes: Option<Vec<u8>>,
    // Retry-on traces retain an audit of actual parser/stage/commit/cleanup
    // observations. This is not a live guard and never authorizes an operation.
    call: ImportAudit,
    import: Option<ImportStepper>,
    observer: Option<ImportObserver>,
    selected: u64,
    other: OtherSource,
    trace_actions: BTreeMap<String, usize>,
    source_cleanup_outcomes: [usize; 3],
    source_cleanup_events: Vec<SourceCleanupEvent>,
    refusal_checks: BTreeMap<String, usize>,
    temps: BTreeSet<u64>,
    stable_temps: BTreeSet<u64>,
    actor: u64,
    leases: BTreeMap<u64, Lease>,
    slots: Slots,
    handles: BTreeSet<u64>,
    root: tempfile::TempDir,
    valid: bool,
    equal: bool,
}
impl<F: StoreFixture> Default for StoreDriver<F> {
    fn default() -> Self {
        Self::initial(absent(), [1].into(), BTreeSet::new(), true, true)
    }
}
impl<F: StoreFixture> StoreDriver<F> {
    fn initial(
        image: Image,
        source: BTreeSet<u64>,
        temps: BTreeSet<u64>,
        valid: bool,
        equal: bool,
    ) -> Self {
        let source_bytes = (!source.is_empty()).then(|| {
            if valid {
                F::legacy_bytes(&source)
            } else {
                b"invalid legacy bytes\n".to_vec()
            }
        });
        let parsed_valid = source_bytes
            .as_ref()
            .is_none_or(|bytes| F::profile().decode_legacy_source(bytes, "chat").is_ok());
        assert_eq!(
            parsed_valid, valid,
            "fixture parser validity differs from fault injection"
        );
        let disk = DiskFile::snapshot::<F>(image);
        let mut result = Self {
            fixture: std::marker::PhantomData,
            stable: disk.clone(),
            disk,
            state: None,
            memory: absent(),
            stage: absent(),
            staged: None,
            plan: None,
            method: "replace".into(),
            phase: String::new(),
            kind: String::new(),
            crashes: 0,
            stable_source: source.clone(),
            initial_source: source.clone(),
            initial_source_bytes: source_bytes.clone(),
            stable_source_bytes: source_bytes.clone(),
            source_bytes,
            call: ImportAudit::default(),
            trace_actions: BTreeMap::new(),
            source_cleanup_outcomes: [0; 3],
            source_cleanup_events: vec![],
            refusal_checks: BTreeMap::new(),
            import: None,
            observer: None,
            selected: 1,
            other: OtherSource {
                valid: true,
                ..Default::default()
            },
            source,
            stable_temps: temps.clone(),
            temps,
            actor: 0,
            leases: BTreeMap::new(),
            slots: Slots::default(),
            handles: BTreeSet::new(),
            root: tempfile::tempdir().unwrap(),
            valid,
            equal,
        };
        result.persist_sources();
        result
    }
    fn import_only() -> bool {
        F::profile().source_cleanup() == SourceCleanup::ImportCallOnly
    }
    fn source_path(&self, name: u64) -> std::path::PathBuf {
        self.root.path().join(format!("source-{name}.jsonl"))
    }
    fn persist_sources(&mut self) {
        for (name, bytes) in [
            (self.selected, &self.source_bytes),
            (3 - self.selected, &self.other.source_bytes),
        ] {
            let path = self.source_path(name);
            if let Some(bytes) = bytes {
                std::fs::write(path, bytes).unwrap();
            } else if path.exists() {
                std::fs::remove_file(path).unwrap();
            }
        }
    }
    fn select(&mut self, name: u64) {
        assert_eq!(self.actor, 0);
        if name == self.selected {
            return;
        }
        assert!(name == 1 || name == 2);
        macro_rules! swap {($($field:ident),*)=>{$(std::mem::swap(&mut self.$field,&mut self.other.$field);)*};}
        swap!(
            source,
            stable_source,
            source_bytes,
            stable_source_bytes,
            initial_source,
            initial_source_bytes,
            valid
        );
        self.selected = name;
    }
    fn end_import(&mut self) {
        self.import.take();
        self.call.end();
    }
    fn source_pair(image: Image, prefix: bool, later: bool) -> Self {
        let mut d = Self::initial(
            image,
            if prefix { [1, 99].into() } else { [1].into() },
            BTreeSet::new(),
            true,
            true,
        );
        let bytes = F::legacy_bytes(&[2].into());
        d.other = OtherSource {
            source: [2].into(),
            stable_source: [2].into(),
            source_bytes: Some(bytes.clone()),
            stable_source_bytes: Some(bytes.clone()),
            initial_source: [2].into(),
            initial_source_bytes: Some(bytes),
            valid: true,
        };
        if later {
            d.select(2);
        }
        d.persist_sources();
        d
    }
    fn import_ready() -> Self {
        let mut d = Self::source_pair(absent(), false, false);
        d.acquire(1).unwrap();
        d.open();
        d.stage_import().unwrap();
        d.commit(1);
        assert!(d.observer.as_ref().unwrap().observe().eligible);
        d
    }
    fn leftover(uncertain: bool) -> Self {
        let mut d = Self::import_ready();
        d.cleanup(false, if uncertain { 2 } else { 0 }).unwrap();
        d.end_import();
        d
    }
    fn source_observation(&self) -> Source {
        Self::observe_source(
            &self.source_bytes,
            &self.stable_source_bytes,
            &self.source,
            &self.stable_source,
            &self.initial_source_bytes,
            &self.initial_source,
            self.valid,
        )
    }
    fn observe_source(
        source_bytes: &Option<Vec<u8>>,
        stable_source_bytes: &Option<Vec<u8>>,
        source: &BTreeSet<u64>,
        stable_source: &BTreeSet<u64>,
        initial_source_bytes: &Option<Vec<u8>>,
        initial_source: &BTreeSet<u64>,
        valid: bool,
    ) -> Source {
        // The set is the fixture's abstract-byte labeling; actual import sees
        // the stored bytes through the production Profile decoder.
        for (bytes, payload) in [(source_bytes, source), (stable_source_bytes, stable_source)] {
            match bytes {
                Some(bytes) => {
                    assert_eq!(Some(bytes), initial_source_bytes.as_ref());
                    assert_eq!(payload, initial_source);
                }
                None => assert!(payload.is_empty()),
            }
        }
        let decoded = initial_source_bytes
            .as_ref()
            .map(|bytes| F::profile().decode_legacy_source(bytes, "chat"));
        let complete = decoded
            .as_ref()
            .and_then(|d| d.as_ref().ok())
            .is_none_or(|legacy| legacy.is_complete());
        let prefix = match decoded {
            Some(Ok(legacy)) => {
                F::payload(&F::profile().checkpoint_for_legacy(legacy.as_ref()).unwrap())
            }
            _ => initial_source.clone(),
        };
        Source {
            exists: source_bytes.is_some(),
            payload: source.clone(),
            stable_exists: stable_source_bytes.is_some(),
            stable_payload: stable_source.clone(),
            prefix,
            complete,
            valid,
            initial_exists: initial_source_bytes.is_some(),
            initial_payload: initial_source.clone(),
        }
    }
    fn other_observation(&self) -> Source {
        let o = &self.other;
        Self::observe_source(
            &o.source_bytes,
            &o.stable_source_bytes,
            &o.source,
            &o.stable_source,
            &o.initial_source_bytes,
            &o.initial_source,
            o.valid,
        )
    }
    fn stage_import(&mut self) -> Result {
        let legacy = self.current().legacy()?.unwrap();
        let checked = F::profile()
            .decode_legacy_source(self.source_bytes.as_ref().unwrap(), "chat")
            .is_ok();
        let complete = legacy.is_complete();
        let prefix = F::payload(&F::profile().checkpoint_for_legacy(legacy.as_ref()).unwrap());
        let mut cp = if Self::import_only() {
            F::profile().checkpoint_for_legacy(legacy.as_ref()).unwrap()
        } else {
            // Preserve retry-on fixtures' established lane normalization. The
            // import-only branch below runs the real scope/converter instead.
            F::checkpoint(&self.source)
        };
        if !self.equal {
            F::unequal(&mut cp);
        }
        let equal = F::profile()
            .validate_legacy_import(legacy.as_ref(), &cp)
            .is_ok();
        if Self::import_only() {
            let mut owner = ImportStepper::begin(self.current(), &F::profile())?;
            self.observer = Some(owner.observer()?);
            owner.stage(self.current(), &F::profile())?;
            self.import = Some(owner);
        } else {
            self.current().stage_import(cp, &F::profile())?;
        }
        self.capture("import", false);
        self.call = ImportAudit {
            id: self.call.id + 1,
            source: self.selected,
            open: true,
            eligible: false,
            complete,
            checked,
            equal,
            input: self.source.clone(),
            prefix,
            image: absent(),
        };
        Ok(())
    }
    fn current(&mut self) -> &mut StoreState {
        self.state.as_mut().unwrap()
    }
    fn acquire(&mut self, actor: u64) -> Result {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.root.path().join("lock"))?;
        self.leases.insert(actor, Lease::acquire(file)?);
        self.actor = actor;
        self.state = None;
        Ok(())
    }
    fn open(&mut self) {
        self.disk.certify::<F>();
        self.stable = self.disk.clone();
        self.method = "replace".into();
        self.phase.clear();
        let image = self.disk.read::<F>();
        let legacy = if matches!(image, Ok(None)) {
            std::fs::read(self.source_path(self.selected))
                .ok()
                .as_ref()
                .map(|bytes| F::profile().decode_legacy_source(bytes, "chat"))
        } else {
            None
        };
        self.memory = self.disk.project::<F>();
        self.state = Some(StoreState::open(
            "chat".into(),
            image,
            legacy,
            !self.source.is_empty(),
            !self.temps.is_empty(),
            &F::profile(),
        ));
        self.check_retention_refusals();
    }
    fn check_retention_refusals(&mut self) {
        if !Self::import_only() {
            return;
        }
        // The fixed Quint runs end in .fail(), not an enabled transition.
        // Check those guards at the same Open prefix, and also at every later
        // Open of these modes. Count probes separately from traced actions.
        let before = Observation::from_driver(self).unwrap();
        let image = self.current().image.clone();
        let clean = (self.current().source_clean, self.current().temps_clean);
        assert!(self.current().pending_image().is_none());
        let mode = self.current().mode;
        let reason = "session retention policy forbids erasure and deletion";
        if matches!(mode, Mode::Ready | Mode::Legacy | Mode::InvalidImage) {
            let error = self
                .current()
                .stage_delete(None, &F::profile())
                .unwrap_err();
            assert!(error.to_string().contains(reason), "{error}");
            let name = if mode == Mode::Ready {
                "sourceNoDeleteTest"
            } else {
                "sourceNoBrokenDeleteTest"
            };
            *self.refusal_checks.entry(name.into()).or_default() += 1;
        }
        if mode == Mode::Ready {
            let Body::Live(live) = &image.as_ref().unwrap().body else {
                panic!("live")
            };
            let mut cp = (*live.checkpoint).clone();
            let edit = AdmittedEdit {
                lane: cp.lane.clone(),
                scope: cp.scope.clone(),
                principal: "operator".into(),
                target: cp.edit_target(),
                kind: EditKind::erase(),
                host: F::checkpoint(&BTreeSet::new()).host,
            };
            if cp.edit(edit, Durability::RestartSafe).unwrap().changed {
                let error = self
                    .current()
                    .stage_checkpoint(cp, &F::profile())
                    .unwrap_err();
                assert!(error.to_string().contains(reason), "{error}");
                *self
                    .refusal_checks
                    .entry("sourceNoEraseTest".into())
                    .or_default() += 1;
            }
        }
        assert_eq!(self.current().image, image);
        assert_eq!(
            (self.current().source_clean, self.current().temps_clean),
            clean
        );
        assert!(self.current().pending_image().is_none());
        assert_eq!(Observation::from_driver(self).unwrap(), before);
    }
    fn refused_import(&mut self) {
        // This is a fixture wrapper around production conversion: construct a
        // valid candidate, then damage it. The production Profile, not a test
        // Profile, must detect the inequality against the real selected source.
        let mut cp = F::checkpoint(&self.source);
        if !self.equal {
            F::unequal(&mut cp);
        }
        let error = self.current().stage_import(cp, &F::profile()).unwrap_err();
        if Self::import_only() {
            let reason = if self.valid {
                assert!(!self.equal);
                assert!(
                    error
                        .to_string()
                        .contains("import changes the selected tree"),
                    "{error}"
                );
                "unequal_production_candidate"
            } else {
                assert!(F::profile()
                    .decode_legacy_source(self.source_bytes.as_ref().unwrap(), "chat")
                    .is_err());
                assert!(self.current().legacy().is_err());
                "invalid_production_source"
            };
            *self.refusal_checks.entry(reason.into()).or_default() += 1;
        }
        assert!(self.current().pending_image().is_none());
    }
    fn capture(&mut self, kind: &str, append: bool) {
        let position = append.then(|| Position {
            revision: self.memory.revision,
            snapshot_bytes: 2,
            valid_bytes: 2 + self.disk.description.frames.len(),
        });
        // 2 units for the base and 1 for each frame are the model's byte-size
        // abstraction. Native properties test the very same > comparison with
        // actual encoded byte lengths. The footer consequently carries a model-unit
        // end offset: footer bytes are outside model image state and recovery
        // never reads them (J113). No trace assertion or connect step calls the
        // list or decodes a footer. Physical offsets are covered by native
        // sequences and byte-prefix properties, not by this model projection.
        // No image, transition or footer is shadow-built or rewritten.
        let stamp = match self.current().timestamp_choice().unwrap() {
            crate::repository::state::TimestampChoice::Update => 0,
            crate::repository::state::TimestampChoice::Keep(seconds) => seconds,
        };
        let plan = self
            .current()
            .pending_plan(position, &F::profile(), stamp)
            .unwrap();
        self.staged = self.current().pending_image().cloned();
        self.stage = project::<F>(self.staged.as_ref().unwrap());
        self.kind = kind.into();
        self.phase.clear();
        self.method = match &plan {
            CommitPlan::Replace(_) => "replace",
            CommitPlan::Append { .. } => "append",
        }
        .into();
        self.plan = Some(plan);
    }
    fn clean_empty_paths(&mut self) {
        if self.source.is_empty() {
            self.current().cleaned_source(&Ok(()));
        }
        if self.temps.is_empty() {
            self.current().cleaned_temps(&Ok(()));
        }
    }
    fn stage_create(&mut self) -> Result {
        // The candidate is fixture data, never reconstructed from expected
        // model state. Do not use stage_write: it substitutes update in Ready.
        let cp = F::checkpoint(&BTreeSet::from([2]));
        self.current().stage_create(cp, &F::profile())?;
        self.capture("create", false);
        Ok(())
    }
    fn refused_create(&mut self) -> Result {
        let before = Observation::from_driver(self)?;
        let disk_bytes = self.disk.bytes.clone();
        let stable_bytes = self.stable.bytes.clone();
        let image = self.current().image.clone();
        let pending = self.current().pending_image().cloned();
        let mode = self.current().mode;
        let state_fields = {
            let state = self.current();
            (
                state.identity.clone(),
                state.source_clean,
                state.temps_clean,
                state.problem.clone(),
            )
        };
        assert!(self.plan.is_none());
        let error = self
            .current()
            .stage_create(F::checkpoint(&BTreeSet::from([2])), &F::profile())
            .expect_err("Create replaced an existing image or crossed a fence");
        if mode != Mode::Fenced {
            assert!(
                error.to_string().contains("first write cannot replace"),
                "{error}"
            );
        }
        assert_eq!(self.current().image, image);
        assert_eq!(self.current().pending_image(), pending.as_ref());
        let state = self.current();
        assert_eq!(
            (
                state.identity.clone(),
                state.source_clean,
                state.temps_clean,
                state.problem.clone()
            ),
            state_fields
        );
        assert_eq!(self.disk.bytes, disk_bytes);
        assert_eq!(self.stable.bytes, stable_bytes);
        assert!(self.plan.is_none());
        assert_eq!(Observation::from_driver(self)?, before);
        *self
            .refusal_checks
            .entry(format!("create_{mode:?}"))
            .or_default() += 1;
        Ok(())
    }
    fn stage_write(&mut self, append: bool) {
        self.stage_live_candidate(append, false);
    }
    fn stage_live_candidate(&mut self, append: bool, compacted: bool) {
        let mut active = self.memory.active.clone();
        active.insert(self.memory.revision + 2);
        let mut cp = F::checkpoint(&active);
        if let Some(Body::Live(live)) = self.current().image.as_ref().map(|i| &i.body) {
            F::Archive::carry(&live.checkpoint, &mut cp);
            if compacted {
                // Model the idle commit. It advances the durable cut without an event.
                use crate::context::{ContextView, ViewKind};
                let cut = live
                    .checkpoint
                    .context
                    .as_ref()
                    .map_or(1, |c| c.durable.cut + 1);
                if cp.context.is_none() {
                    cp.configure_context(vec![], 1).unwrap();
                }
                let context = cp.context.as_mut().unwrap();
                let view = ContextView {
                    cut,
                    summary: vec![cp.messages[0].clone()].into(),
                    kind: ViewKind::Compacted,
                    stamp: cp.messages.len(),
                };
                context.frontier = context.frontier.max(cut);
                context.view = view.clone();
                context.durable = view;
            }
        }
        if self.current().mode == Mode::Absent {
            self.current().stage_create(cp, &F::profile()).unwrap();
        } else {
            self.current().stage_checkpoint(cp, &F::profile()).unwrap();
        }
        self.capture("write", append);
    }
    fn preserve(&mut self, empty: bool, certified_position: bool) {
        let Body::Live(live) = &self.current().image.as_ref().unwrap().body else {
            panic!("live")
        };
        let mut cp = (*live.checkpoint).clone();
        let before = cp.clone();
        let request = F::Archive::prepare(&cp);
        let edited = cp.edit(request, Durability::RestartSafe).unwrap();
        assert_eq!(edited.changed, !empty);
        F::Archive::record(empty);
        if empty {
            assert_eq!(cp, before);
        } else {
            self.current().stage_checkpoint(cp, &F::profile()).unwrap();
            self.capture("preserve", certified_position);
        }
    }
    fn stage_erase(&mut self, delete: bool) {
        self.clean_empty_paths();
        if delete {
            self.current().stage_delete(None, &F::profile()).unwrap();
            self.capture("delete", false);
        } else {
            let Body::Live(live) = &self.current().image.as_ref().unwrap().body else {
                panic!("live")
            };
            let mut cp = (*live.checkpoint).clone();
            cp.edit(
                AdmittedEdit {
                    lane: cp.lane.clone(),
                    scope: cp.scope.clone(),
                    principal: "operator".into(),
                    target: cp.edit_target(),
                    kind: EditKind::erase(),
                    host: F::checkpoint(&BTreeSet::new()).host,
                },
                Durability::RestartSafe,
            )
            .unwrap();
            self.current().stage_checkpoint(cp, &F::profile()).unwrap();
            self.capture("clear", false);
        }
    }
    fn write_append(&mut self, shape: String) {
        let Some(CommitPlan::Append { bytes, .. }) = self.plan.take() else {
            panic!("append plan")
        };
        self.disk.push(
            Frame {
                previous: self.stage.revision - 1,
                image: self.stage.clone(),
                shape: shape.clone(),
            },
            bytes,
        );
        if shape == "good" {
            self.phase = "written".into();
        } else {
            assert!(self
                .current()
                .complete(Err("injected torn write".into()))
                .is_err());
            self.kind.clear();
            self.phase.clear();
            self.staged = None;
        }
    }
    fn flush_append(&mut self, outcome: u64) {
        assert_eq!(self.phase, "written");
        if outcome == 1 {
            self.stable = self.disk.clone();
            self.phase = "synced".into();
        } else {
            assert!(self
                .current()
                .complete(Err("injected flush failure".into()))
                .is_err());
            self.kind.clear();
            self.phase.clear();
            self.staged = None;
        }
    }
    fn acknowledge_append(&mut self) {
        assert_eq!(self.phase, "synced");
        self.current().complete(Ok(())).unwrap();
        self.memory = project::<F>(self.current().image.as_ref().unwrap());
        self.kind.clear();
        self.phase.clear();
        self.staged = None;
    }
    fn commit(&mut self, outcome: u64) {
        let Some(CommitPlan::Replace(bytes)) = self.plan.take() else {
            panic!("replacement plan")
        };
        let image = Envelope::decode(bytes.as_slice(), &F::profile()).unwrap();
        if self.kind == "import" {
            self.call.image = project::<F>(&image);
            self.call.open = outcome == 1;
            self.call.eligible = outcome == 1 && self.call.complete;
        }
        if outcome != 0 {
            self.disk = DiskFile::snapshot::<F>(project::<F>(&image));
            self.disk.bytes = Some(bytes);
        }
        let completion = if outcome == 1 {
            Ok(())
        } else {
            Err("injected replacement failure".into())
        };
        let result = if self.kind == "import" && Self::import_only() {
            let mut owner = self.import.take().unwrap();
            let result = owner.commit(|| self.current().complete(completion));
            if result.is_ok() {
                self.import = Some(owner);
            }
            result
        } else {
            self.current().complete(completion)
        };
        assert_eq!(result.is_ok(), outcome == 1);
        if outcome == 1 {
            self.stable = self.disk.clone();
            self.memory = project::<F>(self.current().image.as_ref().unwrap());
        } else {
            assert!(self
                .current()
                .stage_create(F::checkpoint(&BTreeSet::new()), &F::profile())
                .is_err());
        }
        self.staged = None;
        self.kind.clear();
        self.phase.clear();
    }
    fn crash(&mut self, keep: bool) {
        if keep {
            self.stable = self.disk.clone();
        } else {
            self.disk = self.stable.clone();
        }
        self.source = self.stable_source.clone();
        self.source_bytes = self.stable_source_bytes.clone();
        self.other.source = self.other.stable_source.clone();
        self.other.source_bytes = self.other.stable_source_bytes.clone();
        self.end_import();
        self.persist_sources();
        self.temps = self.stable_temps.clone();
        self.leases.clear();
        self.slots = Slots::default();
        self.handles.clear();
        self.actor = 0;
        self.state = None;
        self.kind.clear();
        self.staged = None;
        self.plan = None;
        self.method = "replace".into();
        self.phase.clear();
        self.crashes += 1;
    }
    fn cleanup(&mut self, temporary: bool, outcome: u64) -> Result {
        let result = if outcome == 1 {
            Ok(())
        } else {
            Err("injected cleanup failure".into())
        };
        if temporary {
            self.current().available()?;
            self.current().cleaned_temps(&result);
            if outcome == 1 {
                self.temps.clear();
                self.stable_temps.clear();
            }
        } else {
            self.current().may_clean_source()?;
            assert!(import_cleanup_permitted(
                F::profile().source_cleanup(),
                true,
                self.import.as_mut()
            ));
            self.current().cleaned_source(&result);
            if !Self::import_only() {
                self.call.eligible = false;
            }
            if outcome == 1 || (Self::import_only() && outcome == 2) {
                self.source.clear();
                self.source_bytes = None;
            }
            if outcome == 1 {
                self.stable_source.clear();
                self.stable_source_bytes = None;
            }
            self.persist_sources();
        }
        Ok(())
    }
    fn crash_keep_removal(&mut self, keep: bool) {
        if self.source_bytes.is_none() && self.stable_source_bytes.is_some() {
            self.stable_source_bytes = None;
            self.stable_source.clear();
        }
        if self.other.source_bytes.is_none() && self.other.stable_source_bytes.is_some() {
            self.other.stable_source_bytes = None;
            self.other.stable_source.clear();
        }
        self.crash(keep);
    }
    fn release(&mut self) {
        self.end_import();
        self.actor = 0;
        self.leases.clear();
        self.state = None;
        self.slots = Slots::default();
        self.handles.clear();
    }
    fn audit(&self) -> ImportAudit {
        let mut call = self.call.clone();
        if Self::import_only() {
            if let Some(observer) = &self.observer {
                let observed = observer.observe();
                call.open = observed.open;
                call.eligible = observed.eligible;
                call.complete = observed.complete;
            } else {
                call.open = false;
                call.eligible = false;
            }
        }
        call
    }
    fn written_seed(synced: bool) -> Self {
        let mut d = Self::initial(
            Image {
                kind: "live".into(),
                revision: 1,
                payload: [1].into(),
                active: [1].into(),
            },
            BTreeSet::new(),
            BTreeSet::new(),
            true,
            true,
        );
        d.acquire(1).unwrap();
        d.open();
        d.stage_write(true);
        d.write_append("good".into());
        if synced {
            d.flush_append(1);
        }
        d
    }
    fn large_seed() -> Self {
        let mut d = Self::written_seed(true);
        d.acknowledge_append();
        for _ in 0..2 {
            d.stage_write(true);
            d.write_append("good".into());
            d.flush_append(1);
            d.acknowledge_append();
        }
        // The model starts cold with no historical controls/owner, but exactly
        // this durable file. Reachability is separately pinned by its fixed run.
        let disk = d.disk.clone();
        let mut cold = Self::initial(
            disk.project::<F>(),
            BTreeSet::new(),
            BTreeSet::new(),
            true,
            true,
        );
        cold.disk = disk.clone();
        cold.stable = disk;
        cold
    }
    fn damaged_seed(kind: &str) -> Self {
        let mut d = Self::initial(
            Image {
                kind: "live".into(),
                revision: 1,
                payload: [1].into(),
                active: [1].into(),
            },
            if kind == "interior" {
                [1].into()
            } else {
                BTreeSet::new()
            },
            BTreeSet::new(),
            true,
            true,
        );
        let first = d.disk.read::<F>().unwrap().unwrap();
        let second = envelope::<F>(&Image {
            kind: "live".into(),
            revision: 2,
            payload: [1, 3].into(),
            active: [1, 3].into(),
        })
        .unwrap();
        let third = envelope::<F>(&Image {
            kind: "live".into(),
            revision: 3,
            payload: [1, 3, 4].into(),
            active: [1, 3, 4].into(),
        })
        .unwrap();
        if kind == "gap" {
            d.disk.push(
                Frame {
                    previous: 2,
                    image: project::<F>(&third),
                    shape: "good".into(),
                },
                file_codec::append::<F>(&second, &third, d.disk.bytes.as_ref().unwrap().len())
                    .unwrap(),
            );
        } else {
            d.disk.push(
                Frame {
                    previous: 1,
                    image: project::<F>(&second),
                    shape: if kind == "interior" {
                        "payload"
                    } else {
                        "semantic"
                    }
                    .into(),
                },
                file_codec::append::<F>(&first, &second, d.disk.bytes.as_ref().unwrap().len())
                    .unwrap(),
            );
            if kind == "interior" {
                d.disk.push(
                    Frame {
                        previous: 2,
                        image: project::<F>(&third),
                        shape: "good".into(),
                    },
                    file_codec::append::<F>(&second, &third, d.disk.bytes.as_ref().unwrap().len())
                        .unwrap(),
                );
            }
        }
        d.stable = d.disk.clone();
        d
    }
}
impl<F: StoreFixture> State<StoreDriver<F>> for Observation {
    fn from_driver(d: &StoreDriver<F>) -> Result<Self> {
        assert_eq!(
            std::fs::read(d.source_path(d.selected)).ok(),
            d.source_bytes
        );
        assert_eq!(
            std::fs::read(d.source_path(3 - d.selected)).ok(),
            d.other.source_bytes
        );
        let mode = if d.actor == 0 {
            "down"
        } else if let Some(state) = &d.state {
            match state.mode {
                Mode::Absent => "absent",
                Mode::Legacy => "legacy",
                Mode::Ready => "live",
                Mode::InvalidImage => "corrupt",
                Mode::Deleted => "deleted",
                Mode::Fenced => "fenced",
            }
        } else {
            "opening"
        };
        Ok(Self {
            k: Kernel {
                disk: d.disk.project::<F>(),
                stable: d.stable.project::<F>(),
                memory: d.memory.clone(),
                stage: d.stage.clone(),
                kind: d.kind.clone(),
                mode: mode.into(),
                actor: d.actor,
                slot: d.slots.current.unwrap_or(0),
                next_slot: d.slots.next,
                handles: d.handles.clone(),
                leases: d.leases.keys().copied().collect(),
                legacy: d.source.clone(),
                stable_legacy: d.stable_source.clone(),
                temporary: d.temps.clone(),
                stable_temporary: d.stable_temps.clone(),
                crashes: d.crashes,
                legacy_valid: d.valid,
                render_equal: d.equal,
                sources: [
                    (d.selected, d.source_observation()),
                    (3 - d.selected, d.other_observation()),
                ]
                .into(),
                selected: d.selected,
                call: d.audit(),
                physical: Physical {
                    visible: d.disk.description.clone(),
                    durable: d.stable.description.clone(),
                    method: d.method.clone(),
                    phase: d.phase.clone(),
                },
            },
        })
    }
}
impl<F: StoreFixture> Driver for StoreDriver<F> {
    type State = Observation;
    fn config() -> quint_connect::Config {
        quint_connect::Config {
            state: F::STATE_PATH,
            ..Default::default()
        }
    }
    #[allow(non_snake_case)]
    fn step(&mut self, step: &Step) -> Result {
        if !step.action_taken.starts_with("init") {
            let follow = match step.action_taken.as_str() {
                "Crash" | "CrashKeepSourceRemoval" | "Reload" | "EndImport" | "Release" => {
                    Some(step.action_taken.as_str())
                }
                "Open" if self.selected == 2 => Some("Open(B)"),
                _ => None,
            };
            if let Some(follow) = follow {
                for event in &mut self.source_cleanup_events {
                    event.following.push(follow.into());
                }
            }
            *self
                .trace_actions
                .entry(step.action_taken.clone())
                .or_default() += 1;
        }
        switch!(step{
            init=>*self=Self::default(),
            initPreserved=>*self=Self::initial(Image{kind:"live".into(),revision:2,payload:[1,3].into(),active:BTreeSet::new()},BTreeSet::new(),BTreeSet::new(),true,true),
            initLiveDirty=>*self=Self::initial(Image{kind:"live".into(),revision:1,payload:[1].into(),active:[1].into()},[1].into(),[1].into(),true,true),
            initDeletedDirty=>*self=Self::initial(Image{kind:"deleted".into(),revision:2,payload:BTreeSet::new(),active:BTreeSet::new()},[1].into(),[1].into(),true,true),
            initCorrupt=>*self=Self::initial(Image{kind:"corrupt".into(),revision:0,payload:[1].into(),active:[1].into()},[1].into(),BTreeSet::new(),true,true),
            initInvalidLegacy=>*self=Self::initial(absent(),[1].into(),BTreeSet::new(),false,true),
            initUnequalImport=>*self=Self::initial(absent(),[1].into(),BTreeSet::new(),true,false),
            initAbsent=>*self=Self::initial(absent(),BTreeSet::new(),BTreeSet::new(),true,true),
            initWritten=>*self=Self::written_seed(false),
            initSynced=>*self=Self::written_seed(true),
            initTailLarge=>*self=Self::large_seed(),
            initInteriorDamage=>*self=Self::damaged_seed("interior"),
            initGap=>*self=Self::damaged_seed("gap"),
            initInvalidFinal=>*self=Self::damaged_seed("semantic"),
            initFrom(image:Image,source:BTreeSet<u64>,temps:BTreeSet<u64>,valid:bool,equal:bool)=>*self=Self::initial(image,source,temps,valid,equal),
            initSources=>*self=Self::source_pair(absent(),false,false),
            initPrefixSource=>*self=Self::source_pair(absent(),true,false),
            initImageLaterSource=>*self=Self::source_pair(Image{kind:"live".into(),revision:1,payload:[1].into(),active:[1].into()},false,true),
            initCorruptLaterSource=>*self=Self::source_pair(Image{kind:"corrupt".into(),revision:0,payload:[1].into(),active:[1].into()},false,true),
            initImportReady=>*self=Self::import_ready(),
            initSourceLeftover=>*self=Self::leftover(false),
            initUncertainSource=>*self=Self::leftover(true),
            SelectSource(sourceName:u64)=>self.select(sourceName),
            EndImport=>self.end_import(),
            Release=>self.release(),
            Acquire(actor:u64)=>self.acquire(actor)?,
            RefusedAcquire(actor:u64)=>{assert!(!self.leases.contains_key(&actor));let file=OpenOptions::new().read(true).write(true).open(self.root.path().join("lock"))?;assert!(Lease::acquire(file).is_err());},
            Open=>self.open(),
            OpenFailure=>{self.end_import();self.state=Some(StoreState::open("chat".into(),Ok(None),None,!self.source.is_empty(),!self.temps.is_empty(),&F::profile()));self.current().begin_reload()?;},
            Bind=>{self.current().available()?;let slot=self.slots.acquire()?;self.handles.insert(slot);},
            DropBinding(slot:u64)=>{self.slots.release(slot);self.handles.remove(&slot);},
            RefusedHandleWrite(slot:u64)=>assert!(!self.slots.contains(slot)),
            HandleWrite(slot:u64)=>{assert!(self.slots.contains(slot));self.stage_write(false);},
            Reload(outcome:u64)=>{self.current().begin_reload()?;self.end_import();if outcome==1{self.slots.invalidate();self.open();}else{let payload=self.disk.project::<F>().payload;self.temps.extend(payload.iter().copied());self.stable_temps.extend(payload);}},
            StageImport=>self.stage_import()?,
            RefusedImport=>self.refused_import(),
            StageCreate=>self.stage_create()?,
            RefusedCreate=>self.refused_create()?,
            StageCompact=>self.stage_live_candidate(true,true),
            StageWrite=>self.stage_write(false),
            StageAppend(slot:u64)=>{if slot==0{assert!(self.slots.current.is_none());}else{assert!(self.slots.contains(slot));}self.stage_write(true);},
            WriteAppend(shape:String)=>self.write_append(shape),
            FlushAppend(outcome:u64)=>self.flush_append(outcome),
            AcknowledgeAppend=>self.acknowledge_append(),
            StagePreserve=>self.preserve(false, false),
            StageEligiblePreserve=>self.preserve(false, true),
            EmptyPreserve=>self.preserve(true, false),
            StageErase(choice:bool)=>self.stage_erase(choice),
            StageBrokenDelete=>{self.current().stage_delete(None, &F::profile())?;self.capture("delete-broken",false);},
            NoWriteErase(choice:bool)=>{self.clean_empty_paths();self.current().unchanged_erase(choice)?;},
            WriteTemporary=>{self.current().temporary_written();self.temps.extend(self.stage.payload.iter().copied());self.stable_temps=self.temps.clone();},
            Commit(outcome:u64)=>self.commit(outcome),
            Cleanup(choice:bool,outcome:u64)=>{
                if !choice {
                    self.source_cleanup_outcomes[outcome as usize]+=1;
                    if Self::import_only() {
                        let scope=self.observer.as_ref().unwrap().observe();
                        assert!(scope.open && scope.eligible && scope.complete);
                        assert_eq!(self.call.source,self.selected);
                        self.source_cleanup_events.push(SourceCleanupEvent {
                            step:self.trace_actions.values().sum(), source:self.selected,
                            complete:scope.complete, outcome, following:vec![],
                        });
                    }
                }
                self.cleanup(choice,outcome)?;
            },
            CrashKeepSourceRemoval(choice:bool)=>self.crash_keep_removal(choice),
            Crash(choice:bool)=>self.crash(choice),
            Idle=>{}
        })
    }
}

impl<F: StoreFixture> Drop for StoreDriver<F> {
    fn drop(&mut self) {
        // Test-only counts pin resource/configuration moves without observing footers.
        if !Self::import_only() && !self.trace_actions.is_empty() {
            use std::io::Write;
            let _ = writeln!(
                std::io::stderr(),
                "NEUTRAL_STORE_TRACE {}",
                serde_json::json!({"test":std::thread::current().name(), "actions":self.trace_actions,"refusal_checks":self.refusal_checks})
            );
        }
        if Self::import_only() && !self.trace_actions.is_empty() {
            use std::io::Write;
            let _ = writeln!(
                std::io::stderr(),
                "{} {}",
                F::IMPORT_TRACE_LABEL,
                serde_json::json!({"test":std::thread::current().name(),"actions":self.trace_actions,
                    "source_cleanup_outcomes":self.source_cleanup_outcomes,"source_cleanup_events":self.source_cleanup_events,"refusal_checks":self.refusal_checks})
            );
        }
    }
}
