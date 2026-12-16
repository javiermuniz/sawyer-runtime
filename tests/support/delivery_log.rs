//! A byte log with real serialization, independent of the delivery decisions.
#![allow(dead_code)]
use sawyer_runtime::delivery::{Log, Observed, Record};

#[derive(Default)]
pub struct FaultLog {
    pub bytes: Vec<u8>,
    pub stable: usize,
    pub result: u64,
    pub writes: Vec<Record>,
    pub complete_writes: Vec<Record>,
}
impl FaultLog {
    pub fn sync(&mut self) {
        self.stable = self.observed().records.len();
    }
    pub fn crash(&mut self, keep: usize, torn: bool) {
        let observed = self.observed();
        assert!(keep >= self.stable && keep <= observed.records.len());
        self.bytes.clear();
        for record in observed.records.iter().take(keep) {
            self.write_complete(record);
        }
        if torn {
            self.bytes.extend_from_slice(b"{\"id\":");
        }
    }
    pub fn recover(&mut self) {
        let records = self.observed().records;
        self.bytes.clear();
        for record in &records {
            self.write_complete(record);
        }
        self.sync();
    }
    fn write_complete(&mut self, record: &Record) {
        self.bytes.extend(serde_json::to_vec(record).unwrap());
        self.bytes.push(b'\n');
    }
}
impl Log for FaultLog {
    fn observed(&self) -> Observed {
        let mut observed = Observed::default();
        for line in self.bytes.split_inclusive(|b| *b == b'\n') {
            if line.last() != Some(&b'\n') {
                observed.truncated_tail = true;
                break;
            }
            match serde_json::from_slice(line) {
                Ok(record) => observed.records.push(record),
                Err(_) => {
                    observed.truncated_tail = true;
                    break;
                }
            }
        }
        observed
    }
    async fn append(&mut self, record: &Record) -> Result<(), String> {
        match self.result {
            1 => return Err("before write".into()),
            3 | 4 => {
                let bytes = serde_json::to_vec(record).unwrap();
                self.bytes.extend_from_slice(&bytes[..bytes.len() / 2]);
                self.writes.push(record.clone());
                if self.result == 4 {
                    futures::future::pending::<()>().await;
                }
                return Err("partial write".into());
            }
            _ => {
                self.write_complete(record);
                self.writes.push(record.clone());
                self.complete_writes.push(record.clone());
            }
        }
        if self.result == 2 {
            Err("written but answer lost".into())
        } else {
            Ok(())
        }
    }
}
