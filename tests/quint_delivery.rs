//! The source is real committed Runtime admission. The destination is a byte
//! log that can lose unsynced data. Writer/next make all delivery decisions.
#![allow(clippy::unwrap_used, clippy::expect_used)]
#[path = "support/delivery_log.rs"]
mod delivery_log;
use delivery_log::FaultLog;
use futures::executor::block_on;
use quint_connect::{quint_run, switch, Driver, Result, State, Step};
use sawyer_runtime::{
    checkpoint::Checkpoint,
    delivery::{self, Decision, DeliveryId, Log, Outcome, Record, Writer},
    protocol::*,
    store::{Owner, Runtime, Store},
};
use serde::Deserialize;
use std::sync::{Arc, Mutex};

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Entry {
    id: u64,
    payload: u64,
}
fn entry(record: &Record) -> Entry {
    Entry {
        id: record.id.entry.0.parse().unwrap(),
        payload: record.payload.as_u64().unwrap(),
    }
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Kernel {
    events: Vec<Entry>,
    log: Vec<Entry>,
    stable: usize,
    tail: bool,
    cursor: usize,
    owner: u64,
    opened: bool,
    fenced: bool,
    plan: i64,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Write {
    record: Entry,
    #[serde(rename = "unsafe")]
    unsafe_write: bool,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Ghost {
    accepted: Vec<Entry>,
    writes: Vec<Write>,
    needs_reopen: bool,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Projection {
    #[serde(rename = "delivery_fixed::delivery_protocol::k")]
    k: Kernel,
    #[serde(rename = "delivery_fixed::delivery_protocol::g")]
    g: Ghost,
}
struct ImageStore(Arc<Mutex<Vec<u8>>>);
impl Store for ImageStore {
    fn durability(&self) -> Durability {
        Durability::RestartSafe
    }
    fn commit(&mut self, checkpoint: &Checkpoint) -> std::result::Result<(), Error> {
        *self.0.lock().unwrap() = serde_json::to_vec(checkpoint).unwrap();
        Ok(())
    }
}
struct DeliveryDriver {
    runtime: Runtime,
    owner: Option<Owner>,
    image: Arc<Mutex<Vec<u8>>>,
    writer: Writer,
    log: FaultLog,
    plan: Option<Decision>,
    accepted: Vec<Entry>,
    writes: Vec<Write>,
    needs_reopen: bool,
}
impl Default for DeliveryDriver {
    fn default() -> Self {
        let image = Arc::new(Mutex::new(vec![]));
        let runtime = Runtime::open(
            Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default()),
            Box::new(ImageStore(image.clone())),
        )
        .unwrap();
        let owner = runtime.claim().unwrap();
        let log = FaultLog::default();
        let writer = Writer::new(owner.token().generation(), 0, &log.observed());
        Self {
            runtime,
            owner: Some(owner),
            image,
            writer,
            log,
            plan: None,
            accepted: vec![],
            writes: vec![],
            needs_reopen: false,
        }
    }
}
impl DeliveryDriver {
    fn source(&self) -> Vec<Record> {
        let snapshot: Checkpoint = serde_json::from_slice(&self.image.lock().unwrap()).unwrap();
        snapshot
            .controls
            .iter()
            .map(|c| {
                let ControlKind::Steer(m) = &c.kind else {
                    panic!("steer")
                };
                let Content::Text(payload) = &m.content[0] else {
                    panic!("text")
                };
                Record {
                    id: DeliveryId {
                        lane: snapshot.lane.clone(),
                        entry: c.id.clone(),
                    },
                    payload: serde_json::json!(payload.parse::<u64>().unwrap()),
                }
            })
            .collect()
    }
    fn commit(&mut self, payload: u64) -> Result {
        let id = Id((self.source().len() + 1).to_string());
        self.runtime.admit(AdmittedControl {
            id: id.clone(),
            lane: Id("lane".into()),
            scope: "scope".into(),
            principal: "operator".into(),
            kind: ControlKind::Steer(
                Message {
                    id,
                    role: Role::User,
                    content: vec![Content::Text(payload.to_string())],
                    metadata: Default::default(),
                }
                .into(),
            ),
        })?;
        self.plan = None;
        Ok(())
    }
    fn reconcile(&mut self) -> Result {
        self.plan = Some(
            self.writer
                .reconcile(&self.source(), &self.log.observed())?,
        );
        Ok(())
    }
    fn append(&mut self, result: u64) -> Result {
        let Some(Decision::Next(record)) = self.plan.clone() else {
            anyhow::bail!("no actual next record")
        };
        self.log.result = result;
        let before = self.log.writes.len();
        let complete = self.log.complete_writes.len();
        let unsafe_write = self.needs_reopen || self.log.observed().truncated_tail;
        let source = self.source();
        // With one missing record, the batch API is exactly one spec Append.
        // Larger batches are covered by the sequential-equivalence property;
        // do not hide multiple durable appends in one trace step.
        let answer = if source.len() == self.log.observed().records.len() + 1 {
            block_on(
                self.writer
                    .deliver_pending(self.writer.owner(), &source, &mut self.log),
            )
            .and_then(|batch| match batch.failed {
                Some((_, error)) => Err(error),
                None => Ok(Outcome::Appended),
            })
        } else {
            block_on(
                self.writer
                    .deliver(self.writer.owner(), &source, &mut self.log, &record),
            )
        };
        for r in &self.log.writes[before..] {
            self.writes.push(Write {
                record: entry(r),
                unsafe_write,
            });
        }
        self.accepted
            .extend(self.log.complete_writes[complete..].iter().map(entry));
        match answer {
            Ok(Outcome::Appended) => anyhow::ensure!(result == 0),
            Err(delivery::Error::Write(_)) => self.needs_reopen = true,
            other => anyhow::bail!("unexpected append {other:?}"),
        }
        self.plan = None;
        Ok(())
    }
    fn replay(&mut self, owner: u64, index: usize, conflict: bool) -> Result {
        let mut record = self.source()[index].clone();
        if conflict {
            record.payload = serde_json::json!(1 - record.payload.as_u64().unwrap());
        }
        self.log.result = 0;
        let before = self.log.writes.len();
        let answer = block_on(
            self.writer
                .deliver(owner, &self.source(), &mut self.log, &record),
        );
        for r in &self.log.writes[before..] {
            self.writes.push(Write {
                record: entry(r),
                unsafe_write: self.needs_reopen,
            });
        }
        match answer {
            Ok(outcome) => {
                self.accepted.push(entry(&record));
                if outcome == Outcome::Appended {
                    self.plan = None;
                }
            }
            Err(
                delivery::Error::StaleOwner
                | delivery::Error::Fenced
                | delivery::Error::RecoveryRequired
                | delivery::Error::Conflict(_),
            ) => {}
            other => anyhow::bail!("unexpected replay {other:?}"),
        }
        Ok(())
    }
    fn crash(&mut self, keep: usize, torn: bool) {
        self.log.crash(keep, torn);
        self.writer.close();
        self.plan = None;
        drop(self.owner.take());
    }
    fn reopen(&mut self) -> Result {
        drop(self.owner.take());
        // Runtime's image is atomically committed; the independent destination
        // can lose a suffix. Reopen performs real kernel recovery and claim.
        let checkpoint = serde_json::from_slice(&self.image.lock().unwrap())?;
        self.runtime = Runtime::open(checkpoint, Box::new(ImageStore(self.image.clone())))?;
        let owner = self.runtime.claim()?;
        self.writer
            .reopen(owner.token().generation(), &self.log.observed())?;
        self.owner = Some(owner);
        self.needs_reopen = self.log.observed().truncated_tail;
        self.plan = if self.needs_reopen {
            Some(
                self.writer
                    .reconcile(&self.source(), &self.log.observed())?,
            )
        } else {
            None
        };
        Ok(())
    }
    fn recover(&mut self) -> Result {
        self.log.recover();
        self.writer.recovered(&self.log.observed())?;
        self.needs_reopen = false;
        self.plan = None;
        Ok(())
    }
}
impl State<DeliveryDriver> for Projection {
    fn from_driver(d: &DeliveryDriver) -> Result<Self> {
        let observed = d.log.observed();
        let plan = match &d.plan {
            None => -3,
            Some(Decision::RecoveryRequired) => -2,
            Some(Decision::Conflict(_)) => -1,
            Some(Decision::CaughtUp) => 0,
            Some(Decision::Next(r)) => r.id.entry.0.parse()?,
            Some(_) => anyhow::bail!("unexpected delivery decision"),
        };
        Ok(Self {
            k: Kernel {
                events: d.source().iter().map(entry).collect(),
                log: observed.records.iter().map(entry).collect(),
                stable: d.log.stable,
                tail: observed.truncated_tail,
                cursor: d.writer.cursor(),
                owner: d.writer.owner(),
                opened: d.writer.is_open(),
                fenced: d.writer.is_fenced(),
                plan,
            },
            g: Ghost {
                accepted: d.accepted.clone(),
                writes: d
                    .writes
                    .iter()
                    .map(|w| Write {
                        record: w.record.clone(),
                        unsafe_write: w.unsafe_write,
                    })
                    .collect(),
                needs_reopen: d.needs_reopen,
            },
        })
    }
}
impl Driver for DeliveryDriver {
    type State = Projection;
    fn step(&mut self, step: &Step) -> Result {
        switch!(step {
            init => *self = Self::default(),
            Commit(payload:u64) => self.commit(payload)?,
            Reconcile => self.reconcile()?,
            Append(result:u64) => self.append(result)?,
            Replay(owner:u64,index:usize,conflict:bool) => self.replay(owner,index,conflict)?,
            Sync => self.log.sync(),
            Crash(keep:usize,torn:bool) => self.crash(keep,torn),
            Reopen => self.reopen()?,
            Recover => self.recover()?,
            ReopenAfterError => self.reopen()?,
            Idle => {}
        })
    }
}
#[quint_run(
    spec = "specs/kernel/delivery.qnt",
    main = "delivery_fixed",
    max_samples = 256,
    max_steps = 40
)]
#[ignore = "needs the quint CLI; run by ci.yml"]
fn quint_delivery() -> impl Driver {
    DeliveryDriver::default()
}
