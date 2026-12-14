//! A model Store for the unit tests of Stream reads.

use super::manager::MIN_ASK_AGAIN;
use futures_util::future::BoxFuture;
use parking_lot::Mutex;
use prost::Message;
use rand::{RngExt, SeedableRng, rngs::StdRng};
use std::sync::atomic::{AtomicUsize, Ordering};
use temporalio_streams::{
    AppendError, CreateError, DescribeError, ReadError, StreamStore,
    proto::{
        AppendRecordsRequest, AppendRecordsResponse, ClientProducer, CreateStreamRequest,
        CreateStreamResponse, DescribeStreamRequest, DescribeStreamResponse, Producer,
        ReadRecordsRequest, ReadRecordsResponse, StreamRecord, producer::Kind,
    },
    record::field_len,
};

#[derive(Clone, Debug)]
pub(crate) struct Entry {
    /// When the entry appears, relative to the Store's start.
    pub(crate) at: std::time::Duration,
    pub(crate) record: StreamRecord,
}

/// What a model Store does with the next read.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Fault {
    /// The read fails with this error.
    Fails(ReadError),
    /// The Store never answers.
    Silent,
}

/// A Store whose reads can return a short page or fail. A read waits for a Record, unless a test
/// sets `ignores_wait`.
pub(crate) struct ModelStore {
    pub(crate) model: Mutex<Model>,
    start: tokio::time::Instant,
    /// The total encoded size, framing included, of the Records in all answers.
    pub(crate) answered: AtomicUsize,
}

pub(crate) struct Model {
    pub(crate) rng: StdRng,
    pub(crate) entries: Vec<Entry>,
    /// Returns the fault for each read, if any. Tests also check each request here.
    #[allow(clippy::type_complexity)]
    pub(crate) fault: Box<dyn FnMut(&mut StdRng, &ReadRecordsRequest) -> Option<Fault> + Send>,
    /// Each read answers immediately with whatever has arrived, like a Store that can't wait.
    pub(crate) ignores_wait: bool,
    /// The number of reads running now, and the most that ran at once.
    pub(crate) reading: (usize, usize),
    /// The offset of the last empty answer, and the time before which no read from that offset
    /// may arrive: `MIN_ASK_AGAIN` after the request, or the end of its wait if sooner.
    pub(crate) empty_until: Option<(Vec<u8>, tokio::time::Instant)>,
    /// The number of empty answers returned before the read's wait was up.
    pub(crate) answered_early: usize,
    pub(crate) violations: Vec<String>,
}

impl Model {
    /// Returns the model of a Stream with `entries`, whose reads get their faults from `fault`. Its
    /// Store honors each read's wait.
    pub(crate) fn new(
        seed: u64,
        entries: Vec<Entry>,
        fault: impl FnMut(&mut StdRng, &ReadRecordsRequest) -> Option<Fault> + Send + 'static,
    ) -> Self {
        Self {
            rng: StdRng::seed_from_u64(seed),
            entries,
            fault: Box::new(fault),
            ignores_wait: false,
            reading: (0, 0),
            empty_until: None,
            answered_early: 0,
            violations: vec![],
        }
    }
}

impl ModelStore {
    pub(crate) fn new(model: Model) -> Self {
        Self {
            model: Mutex::new(model),
            start: tokio::time::Instant::now(),
            answered: AtomicUsize::new(0),
        }
    }

    /// Returns the Records of the Stream after `offset`.
    pub(crate) fn records_after(&self, offset: &[u8]) -> Vec<StreamRecord> {
        self.came_after(offset, None)
    }

    /// Returns the Records of the Stream after `offset` that have arrived by now.
    pub(crate) fn records_came_after(&self, offset: &[u8]) -> Vec<StreamRecord> {
        self.came_after(offset, Some(tokio::time::Instant::now()))
    }

    fn came_after(&self, offset: &[u8], by: Option<tokio::time::Instant>) -> Vec<StreamRecord> {
        let model = self.model.lock();
        model
            .entries
            .iter()
            .filter(|entry| entry.record.offset.as_slice() > offset)
            .filter(|entry| by.is_none_or(|by| self.start + entry.at <= by))
            .map(|entry| entry.record.clone())
            .collect()
    }

    async fn read(
        &self,
        request: &ReadRecordsRequest,
        reading: &mut Reading<'_>,
    ) -> Result<ReadRecordsResponse, ReadError> {
        let asked = tokio::time::Instant::now();
        let (fault, ignores_wait) = {
            let mut model = self.model.lock();
            let Model {
                rng,
                fault,
                ignores_wait,
                empty_until,
                violations,
                ..
            } = &mut *model;
            if empty_until
                .as_ref()
                .is_some_and(|(offset, until)| *offset == request.after_offset && asked < *until)
            {
                violations.push("A read came too soon after an empty answer".to_string());
            }
            (fault(rng, request), *ignores_wait)
        };
        match fault {
            Some(Fault::Fails(error)) => return Err(error),
            Some(Fault::Silent) => {
                reading.waits = false;
                std::future::pending().await
            }
            None => {}
        }
        let wait = request.wait.map_or(std::time::Duration::ZERO, |wait| {
            std::time::Duration::try_from(wait).expect("The runtime checks the wait")
        });
        let until = asked
            + if ignores_wait {
                std::time::Duration::ZERO
            } else {
                wait
            };
        let after =
            |entry: &&Entry| entry.record.offset.as_slice() > request.after_offset.as_slice();
        // The read waits until an entry after its offset arrives or its wait ends.
        loop {
            let next = self
                .model
                .lock()
                .entries
                .iter()
                .find(after)
                .map(|entry| entry.at);
            match next.map(|at| self.start + at) {
                Some(at) if at <= tokio::time::Instant::now() => break,
                Some(at) if at < until => tokio::time::sleep_until(at).await,
                _ => {
                    tokio::time::sleep_until(until).await;
                    break;
                }
            }
        }
        let mut model = self.model.lock();
        let Model {
            rng,
            entries,
            empty_until,
            answered_early,
            ..
        } = &mut *model;
        let now = tokio::time::Instant::now();
        let later: Vec<&Entry> = entries.iter().filter(after).collect();
        let came = later
            .iter()
            .take_while(|entry| self.start + entry.at <= now)
            .count()
            .min(request.max_records.max(1) as usize);
        let mut take = if came == 0 {
            0
        } else {
            rng.random_range(1..=came)
        };
        let mut bytes = 0;
        for (at, entry) in later[..take].iter().enumerate() {
            bytes += field_len(entry.record.encoded_len());
            if at > 0 && request.max_bytes > 0 && bytes > request.max_bytes as usize {
                take = at;
                break;
            }
        }
        let page = &later[..take];
        let records: Vec<StreamRecord> = page.iter().map(|entry| entry.record.clone()).collect();
        let given: usize = records
            .iter()
            .map(|record| field_len(record.encoded_len()))
            .sum();
        self.answered.fetch_add(given, Ordering::Relaxed);
        *empty_until = records.is_empty().then(|| {
            (
                request.after_offset.clone(),
                asked + wait.min(MIN_ASK_AGAIN),
            )
        });
        *answered_early += usize::from(empty_until.is_some() && now < asked + wait);
        Ok(ReadRecordsResponse { records })
    }
}

/// Counts a model Store read while it runs. A caller that stops waiting before an answer due
/// within the read's wait is recorded as a violation.
struct Reading<'a> {
    model: &'a Mutex<Model>,
    waits: bool,
    answered: bool,
}

impl Drop for Reading<'_> {
    fn drop(&mut self) {
        let mut model = self.model.lock();
        model.reading.0 -= 1;
        if self.waits && !self.answered {
            let violation = "A caller stopped waiting for an answer within its wait".to_string();
            model.violations.push(violation);
        }
    }
}

impl StreamStore for ModelStore {
    fn create_stream<'a>(
        &'a self,
        _: &'a CreateStreamRequest,
        _: &'a str,
    ) -> BoxFuture<'a, Result<CreateStreamResponse, CreateError>> {
        unimplemented!("A model Store only reads")
    }

    fn append_records<'a>(
        &'a self,
        _: &'a AppendRecordsRequest,
        _: &'a str,
    ) -> BoxFuture<'a, Result<AppendRecordsResponse, AppendError>> {
        unimplemented!("A model Store only reads")
    }

    fn read_records<'a>(
        &'a self,
        request: &'a ReadRecordsRequest,
    ) -> BoxFuture<'a, Result<ReadRecordsResponse, ReadError>> {
        Box::pin(async move {
            {
                let mut model = self.model.lock();
                model.reading.0 += 1;
                model.reading.1 = model.reading.0.max(model.reading.1);
            }
            let mut reading = Reading {
                model: &self.model,
                waits: true,
                answered: false,
            };
            let answer = self.read(request, &mut reading).await;
            reading.answered = true;
            answer
        })
    }

    fn describe_stream<'a>(
        &'a self,
        _: &'a DescribeStreamRequest,
    ) -> BoxFuture<'a, Result<DescribeStreamResponse, DescribeError>> {
        unimplemented!("A model Store only reads")
    }
}

pub(crate) fn client() -> Producer {
    Producer {
        kind: Some(Kind::Client(ClientProducer {
            namespace: "n".to_string(),
            id: "a".to_string(),
        })),
    }
}
