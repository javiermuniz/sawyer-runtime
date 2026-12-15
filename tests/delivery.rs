#![allow(clippy::unwrap_used, clippy::expect_used)]
#[path = "support/delivery_log.rs"]
mod delivery_log;
use delivery_log::FaultLog;
use futures::{executor::block_on, FutureExt};
use proptest::prelude::*;
use sawyer_runtime::{delivery::*, protocol::Id};

fn record(entry: &str, payload: u64) -> Record {
    Record {
        id: DeliveryId {
            lane: Id("lane".into()),
            entry: Id(entry.into()),
        },
        payload: serde_json::json!(payload),
    }
}

struct BatchLog {
    inner: FaultLog,
    calls: std::cell::Cell<usize>,
    next: usize,
    faults: Vec<u64>,
}
impl Log for BatchLog {
    fn observed(&self) -> Observed {
        self.calls.set(self.calls.get() + 1);
        self.inner.observed()
    }
    fn prepare(&mut self, _: &Record) -> Result<(), String> {
        if self.faults.get(self.next) == Some(&5) {
            Err("codec changed".into())
        } else {
            Ok(())
        }
    }
    async fn append(&mut self, record: &Record) -> Result<(), String> {
        self.inner.result = self.faults.get(self.next).copied().unwrap_or(0);
        self.next += 1;
        self.inner.append(record).await
    }
}
proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_batch_is_the_same_append_protocol(faults in prop::collection::vec(0u64..6,1..12),prefix in 0usize..12) {
        let records=(0..faults.len()).map(|i|record(&i.to_string(),i as u64)).collect::<Vec<_>>();
        let prefix=prefix.min(records.len());
        let make=||{
            let mut inner=FaultLog::default();
            for record in &records[..prefix] {block_on(inner.append(record)).unwrap();}
            BatchLog{inner,calls:Default::default(),next:prefix,faults:faults.clone()}
        };
        let mut batch_log=make();let mut single_log=make();
        let mut batch=Writer::new(1,prefix,&batch_log.observed());
        let mut single=Writer::new(1,prefix,&single_log.observed());
        batch_log.calls.set(0);
        let result=batch.deliver_pending(1,&records,&mut batch_log).now_or_never();
        let mut expected=Some(Ok(BatchOutcome{appended:prefix..prefix,failed:None}));
        for (index,record) in records.iter().enumerate().skip(prefix) {
            match single.deliver(1,&records,&mut single_log,record).now_or_never() {
                Some(Ok(Outcome::Appended))=>expected=Some(Ok(BatchOutcome{appended:prefix..index+1,failed:None})),
                Some(Err(error))=>{expected=Some(Ok(BatchOutcome{appended:prefix..index,failed:Some((index,error))}));break;},
                None=>{expected=None;break;},
                other=>panic!("unexpected {other:?}"),
            }
        }
        prop_assert_eq!(result,expected);
        prop_assert_eq!(&batch_log.inner.bytes,&single_log.inner.bytes);
        prop_assert_eq!(&batch_log.inner.writes,&single_log.inner.writes);
        prop_assert_eq!(batch.is_fenced(),single.is_fenced());
        prop_assert_eq!(batch.cursor(),single.cursor());
        prop_assert!(batch_log.calls.get()<=2,"one initial observation plus at most one after an unknown write");
    }
}
#[test]
fn recovery_cannot_bypass_an_unknown_write_fence() {
    let record = record("1", 0);
    let mut log = FaultLog {
        result: 1,
        ..Default::default()
    };
    let mut writer = Writer::new(1, 0, &log.observed());
    assert!(matches!(
        block_on(writer.deliver(1, std::slice::from_ref(&record), &mut log, &record)),
        Err(Error::Write(_))
    ));
    assert_eq!(writer.recovered(&log.observed()), Err(Error::Fenced));
    assert!(writer.is_fenced());
    writer.reopen(2, &log.observed()).unwrap();
    log.result = 0;
    assert_eq!(
        block_on(writer.deliver(2, std::slice::from_ref(&record), &mut log, &record)),
        Ok(Outcome::Appended)
    );
}
#[test]
fn unknown_complete_write_deduplicates_only_after_reread() {
    let record = record("1", 0);
    let source = std::slice::from_ref(&record);
    let mut log = FaultLog {
        result: 2,
        ..Default::default()
    };
    let mut writer = Writer::new(1, 0, &log.observed());
    assert!(matches!(
        block_on(writer.deliver(1, source, &mut log, &record)),
        Err(Error::Write(_))
    ));
    assert_eq!(
        block_on(writer.deliver(1, source, &mut log, &record)),
        Err(Error::Fenced)
    );
    writer.reopen(2, &log.observed()).unwrap();
    assert_eq!(
        block_on(writer.deliver(1, source, &mut log, &record)),
        Err(Error::StaleOwner)
    );
    assert_eq!(
        block_on(writer.deliver(2, source, &mut log, &record)),
        Ok(Outcome::AlreadyPresent)
    );
    assert_eq!(log.writes.len(), 1);
}
#[test]
fn cursor_survives_but_unsynced_log_suffix_does_not() {
    let records = vec![record("1", 0), record("2", 1)];
    let mut log = FaultLog::default();
    let mut writer = Writer::new(1, 0, &log.observed());
    block_on(writer.deliver(1, &records, &mut log, &records[0])).unwrap();
    log.sync();
    block_on(writer.deliver(1, &records, &mut log, &records[1])).unwrap();
    assert_eq!(writer.cursor(), 2);
    log.crash(1, false);
    writer.close();
    writer.reopen(2, &log.observed()).unwrap();
    assert_eq!(
        writer.reconcile(&records, &log.observed()).unwrap(),
        Decision::Next(records[1].clone())
    );
    block_on(writer.deliver(2, &records, &mut log, &records[1])).unwrap();
    assert_eq!(log.observed().records, records);
}
#[test]
fn partial_write_requires_explicit_prefix_preserving_recovery() {
    let records = vec![record("1", 0), record("2", 1)];
    let mut log = FaultLog::default();
    let mut writer = Writer::new(1, 0, &log.observed());
    block_on(writer.deliver(1, &records, &mut log, &records[0])).unwrap();
    log.result = 3;
    assert!(block_on(writer.deliver(1, &records, &mut log, &records[1])).is_err());
    assert_eq!(
        writer.recovered(&log.observed()),
        Err(Error::RecoveryRequired)
    );
    assert!(matches!(
        writer.recovered(&Observed::default()),
        Err(Error::Conflict(_))
    ));
    log.recover();
    writer.recovered(&log.observed()).unwrap();
    log.result = 0;
    block_on(writer.deliver(1, &records, &mut log, &records[1])).unwrap();
    assert_eq!(log.observed().records, records);
}
#[test]
fn dropped_append_future_leaves_writer_fenced() {
    let record = record("1", 0);
    let mut log = FaultLog {
        result: 4,
        ..Default::default()
    };
    let mut writer = Writer::new(1, 0, &log.observed());
    assert!(writer
        .deliver(1, std::slice::from_ref(&record), &mut log, &record)
        .now_or_never()
        .is_none());
    assert!(writer.is_fenced());
    assert_eq!(writer.recovered(&Observed::default()), Err(Error::Fenced));
    writer.reopen(2, &log.observed()).unwrap();
    log.recover();
    writer.recovered(&log.observed()).unwrap();
}
#[test]
fn changed_payload_and_out_of_order_record_are_rejected() {
    let records = vec![record("1", 0), record("2", 1)];
    let mut log = FaultLog::default();
    let mut writer = Writer::new(1, 0, &log.observed());
    assert!(matches!(
        block_on(writer.deliver(1, &records, &mut log, &records[1])),
        Err(Error::Conflict(_))
    ));
    block_on(writer.deliver(1, &records, &mut log, &records[0])).unwrap();
    assert!(matches!(
        block_on(writer.deliver(1, &records, &mut log, &record("1", 1))),
        Err(Error::Conflict(_))
    ));
    assert_eq!(log.writes.len(), 1);
}
proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_host_ids_are_injective(a in ".{0,30}", b in ".{0,30}", c in ".{0,30}", d in ".{0,30}") {
        let x = DeliveryId { lane: Id(a), entry: Id(b) };
        let y = DeliveryId { lane: Id(c), entry: Id(d) };
        prop_assert_eq!(x.host_id() == y.host_id(), x == y);
    }
}

#[test]
fn delivered_entries_bypass_codec_preparation_and_pending_conflicts_write_nothing() {
    struct CodecLog {
        records: Vec<Record>,
        preparations: usize,
        writes: usize,
    }
    impl Log for CodecLog {
        fn observed(&self) -> Observed {
            Observed {
                records: self.records.clone(),
                truncated_tail: false,
            }
        }
        fn prepare(&mut self, _: &Record) -> Result<(), String> {
            self.preparations += 1;
            Err("entry format changed".into())
        }
        async fn append(&mut self, _: &Record) -> Result<(), String> {
            self.writes += 1;
            Ok(())
        }
    }
    let records = vec![record("1", 0), record("2", 1)];
    let mut log = CodecLog {
        records: vec![records[0].clone()],
        preparations: 0,
        writes: 0,
    };
    let mut writer = Writer::new(1, 1, &log.observed());
    assert_eq!(
        block_on(writer.deliver(1, &records, &mut log, &records[0])),
        Ok(Outcome::AlreadyPresent)
    );
    assert_eq!(log.preparations, 0);
    assert_eq!(
        block_on(writer.deliver(1, &records, &mut log, &records[1])),
        Err(Error::Conflict("entry format changed".into()))
    );
    assert_eq!(log.preparations, 1);
    assert_eq!(log.writes, 0);
    assert!(!writer.is_fenced());
}
