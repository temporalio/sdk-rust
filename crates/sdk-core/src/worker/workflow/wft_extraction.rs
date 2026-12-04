use super::streams::{ReplayReads, StreamRecordsReq};
use crate::{
    abstractions::OwnedMeteredSemPermit,
    protosext::ValidPollWFTQResponse,
    worker::{
        WorkflowSlotKind,
        client::WorkerClient,
        workflow::{
            CacheMissFetchReq, HistoryUpdate, NextPageReq, PermittedWFT, UnstoredWftFailInfo,
            WftFailureKind, history_update::HistoryPaginator,
        },
    },
};
use futures_util::{FutureExt, Stream, StreamExt, stream, stream::PollNext};
use std::{future, sync::Arc};
use temporalio_common::protos::coresdk::WorkflowSlotInfo;
use tokio::runtime::Handle;
use tokio_util::task::AbortOnDropHandle;
use tracing::Span;

/// Transforms incoming validated WFTs and history fetching requests into [PermittedWFT]s ready
/// for application to workflow state
pub(super) struct WFTExtractor {}

pub(super) enum WFTExtractorOutput {
    NewWFT(PermittedWFT),
    FetchResult(
        PermittedWFT,
        // Field isn't read, but we need to hold on to it.
        #[allow(dead_code)] Arc<HistfetchRC>,
    ),
    NextPage {
        paginator: HistoryPaginator,
        update: FetchedPage,
        span: Span,
        rc: Arc<HistfetchRC>,
    },
    FailedFetch {
        run_id: String,
        err: tonic::Status,
        auto_reply_fail: Option<UnstoredWftFailInfo>,
    },
    PollerDead,
}

pub(crate) type WFTStreamIn = Result<
    (
        ValidPollWFTQResponse,
        OwnedMeteredSemPermit<WorkflowSlotKind>,
    ),
    tonic::Status,
>;
#[derive(derive_more::From, Debug)]
pub(super) enum HistoryFetchReq {
    Full(Box<CacheMissFetchReq>, Arc<HistfetchRC>),
    NextPage(Box<NextPageReq>, Arc<HistfetchRC>),
}
/// The result of a fetch that a completion waits for.
#[derive(derive_more::Debug)]
pub(super) enum FetchedPage {
    History(HistoryUpdate),
    /// The Records of the next read markers of the History that the run has.
    #[debug("StreamRecords")]
    StreamRecords(ReplayReads),
}
/// Used inside of `Arc`s to ensure we don't shutdown while there are outstanding fetches.
#[derive(Debug)]
pub(super) struct HistfetchRC {}

impl WFTExtractor {
    pub(super) fn build(
        client: Arc<dyn WorkerClient>,
        max_fetch_concurrency: usize,
        wft_stream: impl Stream<Item = WFTStreamIn> + Send + 'static,
        fetch_stream: impl Stream<Item = HistoryFetchReq> + Send + 'static,
        records_stream: impl Stream<Item = StreamRecordsReq> + Send + 'static,
        replay_read_runs: usize,
    ) -> impl Stream<Item = Result<WFTExtractorOutput, tonic::Status>> + Send + 'static {
        let fetch_client = client.clone();
        let wft_stream = wft_stream
            .map(move |stream_in| {
                let client = client.clone();
                async move {
                    match stream_in {
                        Ok((wft, permit)) => {
                            let run_id = wft.workflow_execution.run_id.clone();
                            let fail_info = UnstoredWftFailInfo {
                                task_token: wft.task_token.clone(),
                                workflow_id: wft.workflow_execution.workflow_id.clone(),
                                attempt: wft.attempt,
                                workflow_type: wft.workflow_type.clone(),
                                kind: WftFailureKind::for_history_fetch(wft.legacy_query.is_some()),
                            };
                            Ok(match HistoryPaginator::from_poll(wft, client).await {
                                Ok((pag, prep)) => WFTExtractorOutput::NewWFT(PermittedWFT {
                                    permit: permit.into_used(WorkflowSlotInfo {
                                        workflow_type: prep.workflow_type.clone(),
                                        is_sticky: prep.is_incremental(),
                                    }),
                                    work: prep,
                                    paginator: pag,
                                }),
                                Err(err) => WFTExtractorOutput::FailedFetch {
                                    run_id,
                                    err,
                                    auto_reply_fail: Some(fail_info),
                                },
                            })
                        }
                        Err(e) => Err(e),
                    }
                }
                // This is... unattractive, but lets us avoid boxing all the futs in the stream
                .left_future()
                .left_future()
            })
            .chain(stream::iter([future::ready(Ok(
                WFTExtractorOutput::PollerDead,
            ))
            .right_future()
            .left_future()]));

        let fetched = stream::select_with_strategy(
            wft_stream,
            fetch_stream.map(move |fetchreq: HistoryFetchReq| {
                let client = fetch_client.clone();
                async move {
                    Ok(match fetchreq {
                        // It's OK to simply drop the refcounters in the event of fetch
                        // failure. We'll just proceed with shutdown.
                        HistoryFetchReq::Full(req, rc) => {
                            let run_id = req.original_wft.work.execution.run_id.clone();
                            let fail_info = UnstoredWftFailInfo {
                                task_token: req.original_wft.work.task_token.clone(),
                                workflow_id: req.original_wft.work.execution.workflow_id.clone(),
                                attempt: req.original_wft.work.attempt,
                                workflow_type: req.original_wft.work.workflow_type.clone(),
                                kind: WftFailureKind::for_history_fetch(
                                    req.original_wft.work.legacy_query.is_some(),
                                ),
                            };
                            match HistoryPaginator::from_fetchreq(req, client).await {
                                Ok(r) => WFTExtractorOutput::FetchResult(r, rc),
                                Err(err) => WFTExtractorOutput::FailedFetch {
                                    run_id,
                                    err,
                                    auto_reply_fail: Some(fail_info),
                                },
                            }
                        }
                        HistoryFetchReq::NextPage(mut req, rc) => {
                            match req.paginator.extract_next_update().await {
                                Ok(update) => WFTExtractorOutput::NextPage {
                                    paginator: req.paginator,
                                    update: FetchedPage::History(update),
                                    span: req.span,
                                    rc,
                                },
                                Err(err) => WFTExtractorOutput::FailedFetch {
                                    run_id: req.paginator.run_id,
                                    err,
                                    auto_reply_fail: None,
                                },
                            }
                        }
                    })
                }
                .right_future()
            }),
            // Priority always goes to the fetching stream
            |_: &mut ()| PollNext::Right,
        )
        .buffer_unordered(max_fetch_concurrency);
        // Each read is a task of its own, so a slow Store blocks no History fetch and not the
        // thread of the runs. The limit on reads at the same time bounds the Records in memory.
        let handle = Handle::current();
        let records = records_stream
            .map(move |request| {
                let (run_id, auto_reply_fail, rc) = request.failure_context();
                let read = AbortOnDropHandle::new(handle.spawn(request.read()));
                read.map(move |output| {
                    // Shutdown must wait for delivery of a failed read even if the Store panics.
                    let _guard = rc;
                    Ok(
                        output.unwrap_or_else(|error| WFTExtractorOutput::FailedFetch {
                            run_id,
                            auto_reply_fail,
                            err: tonic::Status::internal(error.to_string()),
                        }),
                    )
                })
            })
            .buffer_unordered(replay_read_runs);
        stream::select(fetched, records)
    }
}
