//! Ordered, idempotent projection of committed kernel records into a host log.
//! The log owns its I/O and lineage checks. A checkpoint cursor is advisory:
//! an unsynced log suffix can disappear while that cursor survives a crash.
use crate::protocol::Id;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct DeliveryId {
    pub lane: Id,
    pub entry: Id,
}

impl DeliveryId {
    /// Injective string encoding for host formats that have one string ID.
    pub fn host_id(&self) -> String {
        format!(
            "runtime:{}:{}{}",
            self.lane.0.len(),
            self.lane.0,
            self.entry.0
        )
    }
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Record {
    pub id: DeliveryId,
    pub payload: Value,
}
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Observed {
    /// Only this lane's runtime records, in actual file order.
    pub records: Vec<Record>,
    pub truncated_tail: bool,
}
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum Decision {
    Next(Record),
    CaughtUp,
    RecoveryRequired,
    Conflict(String),
}

/// The source must come from a committed checkpoint, not speculative output.
/// Never use the cursor to infer that a host append survived a power loss.
pub fn next(committed: &[Record], observed: &Observed, _advisory_cursor: usize) -> Decision {
    if observed.truncated_tail {
        return Decision::RecoveryRequired;
    }
    let mut ids = BTreeSet::new();
    if committed
        .iter()
        .any(|r| r.id.lane.0.is_empty() || r.id.entry.0.is_empty() || !ids.insert(&r.id))
    {
        return Decision::Conflict("empty or repeated committed delivery identity".into());
    }
    if observed.records.len() > committed.len()
        || observed
            .records
            .iter()
            .zip(committed)
            .any(|(actual, expected)| actual != expected)
    {
        return Decision::Conflict("host log is not an ordered prefix of committed records".into());
    }
    committed
        .get(observed.records.len())
        .cloned()
        .map_or(Decision::CaughtUp, Decision::Next)
}

/// One writer/lease per log; implementors must not silently replace or repair
/// a torn tail. Unknown append results fence the Writer until an actual reread.
pub trait Log {
    fn observed(&self) -> Observed;
    /// Pure validation/reconstruction of the next committed entry. This must
    /// perform no external I/O. Existing records bypass it, so an upgraded
    /// codec need not reconstruct already delivered history.
    fn prepare(&mut self, _record: &Record) -> Result<(), String> {
        Ok(())
    }
    fn append(
        &mut self,
        record: &Record,
    ) -> impl std::future::Future<Output = Result<(), String>> + Send;
}
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    #[error("obsolete delivery writer")]
    StaleOwner,
    #[error("delivery writer requires reopen")]
    Fenced,
    #[error("host log requires explicit tail recovery")]
    RecoveryRequired,
    #[error("delivery conflict: {0}")]
    Conflict(String),
    #[error("host append failed; reopen required: {0}")]
    Write(String),
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Appended,
    AlreadyPresent,
}

/// A completed prefix and, if present, the first attempted record that failed.
/// A Write error has an unknown outcome even though it is outside `appended`.
#[derive(Debug, PartialEq, Eq)]
pub struct BatchOutcome {
    pub appended: std::ops::Range<usize>,
    pub failed: Option<(usize, Error)>,
}

/// A generation comes from the host's exclusive lease, never from a callback.
/// This object is deliberately not Clone; a caller serializes its append calls.
#[derive(Debug)]
pub struct Writer {
    owner: u64,
    cursor: usize,
    opened: bool,
    fenced: bool,
    recovery_prefix: Option<Vec<Record>>,
}
impl Writer {
    pub fn new(owner: u64, advisory_cursor: usize, observed: &Observed) -> Self {
        Self {
            owner,
            cursor: advisory_cursor,
            opened: true,
            fenced: observed.truncated_tail,
            recovery_prefix: observed.truncated_tail.then(|| observed.records.clone()),
        }
    }
    pub fn owner(&self) -> u64 {
        self.owner
    }
    pub fn cursor(&self) -> usize {
        self.cursor
    }
    pub fn is_open(&self) -> bool {
        self.opened
    }
    pub fn is_fenced(&self) -> bool {
        self.fenced
    }
    pub fn close(&mut self) {
        self.opened = false;
        self.fenced = true;
        self.recovery_prefix = None;
    }
    /// The caller reread the log under the replacement exclusive lease.
    pub fn reopen(&mut self, owner: u64, observed: &Observed) -> Result<(), Error> {
        if owner <= self.owner {
            return Err(Error::StaleOwner);
        }
        self.owner = owner;
        self.opened = true;
        self.fenced = observed.truncated_tail;
        self.recovery_prefix = observed.truncated_tail.then(|| observed.records.clone());
        Ok(())
    }
    /// Explicit recovery has produced and reread a clean log. This is not an
    /// instruction to truncate data; each host supplies its existing recovery UX.
    pub fn recovered(&mut self, observed: &Observed) -> Result<(), Error> {
        if !self.opened {
            return Err(Error::Fenced);
        }
        if observed.truncated_tail {
            return Err(Error::RecoveryRequired);
        }
        let prefix = self.recovery_prefix.as_ref().ok_or(Error::Fenced)?;
        if prefix != &observed.records {
            return Err(Error::Conflict(
                "tail recovery changed the complete prefix".into(),
            ));
        }
        self.fenced = false;
        self.recovery_prefix = None;
        Ok(())
    }
    pub fn reconcile(&self, committed: &[Record], observed: &Observed) -> Result<Decision, Error> {
        if !self.opened {
            return Err(Error::Fenced);
        }
        if observed.truncated_tail {
            return Ok(Decision::RecoveryRequired);
        }
        if self.fenced {
            return Err(Error::Fenced);
        }
        Ok(next(committed, observed, self.cursor))
    }
    pub async fn deliver<L: Log>(
        &mut self,
        owner: u64,
        committed: &[Record],
        log: &mut L,
        record: &Record,
    ) -> Result<Outcome, Error> {
        if owner != self.owner {
            return Err(Error::StaleOwner);
        }
        if !self.opened || self.fenced {
            return Err(Error::Fenced);
        }
        let observed = log.observed();
        let decision = self.reconcile(committed, &observed)?;
        match decision {
            Decision::RecoveryRequired => return Err(Error::RecoveryRequired),
            Decision::Conflict(reason) => return Err(Error::Conflict(reason)),
            _ => {}
        }
        if let Some(existing) = observed.records.iter().find(|r| r.id == record.id) {
            return if existing == record {
                Ok(Outcome::AlreadyPresent)
            } else {
                Err(Error::Conflict(
                    "same delivery identity has a different payload".into(),
                ))
            };
        }
        if decision != Decision::Next(record.clone()) {
            return Err(Error::Conflict(
                "record is not the next committed entry".into(),
            ));
        }
        self.append_next(log, record, observed.records.len())
            .await?;
        Ok(Outcome::Appended)
    }

    /// Reconcile once while holding exclusive access to the log, then append
    /// only its missing suffix. Each append retains its own prepare/fence/I/O
    /// boundary; dropping this future during any write leaves the same fence.
    /// The source cannot change, and no other writer may mutate the log during
    /// this borrow. This is the single-record protocol repeated, not a grouped
    /// atomic write or a promise that the whole suffix reaches the destination.
    pub async fn deliver_pending<L: Log>(
        &mut self,
        owner: u64,
        committed: &[Record],
        log: &mut L,
    ) -> Result<BatchOutcome, Error> {
        if owner != self.owner {
            return Err(Error::StaleOwner);
        }
        if !self.opened || self.fenced {
            return Err(Error::Fenced);
        }
        let observed = log.observed();
        match self.reconcile(committed, &observed)? {
            Decision::RecoveryRequired => return Err(Error::RecoveryRequired),
            Decision::Conflict(reason) => return Err(Error::Conflict(reason)),
            _ => {}
        }
        let start = observed.records.len();
        for (index, record) in committed.iter().enumerate().skip(start) {
            if let Err(error) = self.append_next(log, record, index).await {
                return Ok(BatchOutcome {
                    appended: start..index,
                    failed: Some((index, error)),
                });
            }
        }
        Ok(BatchOutcome {
            appended: start..committed.len(),
            failed: None,
        })
    }

    async fn append_next<L: Log>(
        &mut self,
        log: &mut L,
        record: &Record,
        index: usize,
    ) -> Result<(), Error> {
        log.prepare(record).map_err(Error::Conflict)?;
        // Set before awaiting: cancelling this future cannot authorize another
        // append after an unknown amount of data reached the host log.
        self.fenced = true;
        if let Err(error) = log.append(record).await {
            let observed = log.observed();
            self.recovery_prefix = observed.truncated_tail.then(|| observed.records.clone());
            return Err(Error::Write(error));
        }
        self.cursor = index + 1;
        self.fenced = false;
        Ok(())
    }
}
