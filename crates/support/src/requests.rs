//! A request accepted by a client gets one correlated terminal event while the sender is open.
//! Nautilus trims historical batches by row `ts_init`, so use event time for historical rows
//! only. The response retains completion time. Live and recovery traffic bypass this path.

use anyhow::Context;
use jiff::Timestamp;
use nautilus_common::{
    live::{get_runtime, sender::EventSender},
    messages::{
        DataEvent,
        data::{
            DataRequestFailed, DataResponse, InstrumentResponse, InstrumentsResponse,
            RequestInstrument, RequestInstruments,
        },
    },
};
use nautilus_core::{UUID4, UnixNanos, datetime::try_datetime_to_unix_nanos};
use nautilus_model::{
    identifiers::{ClientId, Venue},
    instruments::{Instrument, InstrumentAny},
};
use tokio_util::sync::CancellationToken;

pub fn bounds(
    start: Option<Timestamp>,
    end: Option<Timestamp>,
) -> anyhow::Result<(Option<UnixNanos>, Option<UnixNanos>)> {
    let start = start.map(try_datetime_to_unix_nanos).transpose()?;
    let end = end.map(try_datetime_to_unix_nanos).transpose()?;
    if let (Some(start), Some(end)) = (start, end) {
        anyhow::ensure!(start <= end, "request ends before it starts");
    }
    Ok((start, end))
}

pub fn instruments(
    request: RequestInstruments,
    fallback: ClientId,
    venue: Venue,
) -> anyhow::Result<impl FnOnce(Vec<InstrumentAny>, UnixNanos) -> anyhow::Result<DataResponse>> {
    anyhow::ensure!(
        request.venue.is_none_or(|v| v == venue),
        "wrong venue for {venue} instruments"
    );
    let (start, end) = bounds(request.start, request.end)?;
    Ok(move |rows, received| {
        Ok(DataResponse::Instruments(InstrumentsResponse::new(
            request.request_id,
            request.client_id.unwrap_or(fallback),
            venue,
            rows,
            start,
            end,
            received,
            request.params,
        )))
    })
}

pub fn instrument(
    request: RequestInstrument,
    fallback: ClientId,
) -> anyhow::Result<impl FnOnce(Vec<InstrumentAny>, UnixNanos) -> anyhow::Result<DataResponse>> {
    let id = request.single_instrument_id()?;
    let (start, end) = bounds(request.start, request.end)?;
    Ok(move |rows: Vec<InstrumentAny>, received| {
        let row = rows
            .into_iter()
            .find(|row| row.id() == id)
            .with_context(|| format!("unknown instrument {id}"))?;
        Ok(DataResponse::Instrument(Box::new(InstrumentResponse::new(
            request.request_id,
            request.client_id.unwrap_or(fallback),
            id,
            row,
            start,
            end,
            received,
            request.params,
        ))))
    })
}

pub fn submit<H, Fut>(
    request_id: UUID4,
    sender: &EventSender<DataEvent>,
    cancel: CancellationToken,
    http: &H,
    run: impl FnOnce(H) -> Fut + Send + 'static,
) -> anyhow::Result<()>
where
    H: Clone + Send + 'static,
    Fut: Future<Output = anyhow::Result<DataResponse>> + Send,
{
    anyhow::ensure!(!sender.is_closed(), "data event sender closed");
    let sender = sender.clone();
    let http = http.clone();
    get_runtime().spawn(async move {
        let result = tokio::select! {
            biased;
            () = cancel.cancelled() => Err(anyhow::anyhow!("session disconnected")),
            result = run(http) => result,
        };
        let event = match result.and_then(|mut response| {
            anyhow::ensure!(
                *response.correlation_id() == request_id,
                "wrong response ID"
            );
            align_history(&mut response);
            anyhow::ensure!(!cancel.is_cancelled(), "session disconnected");
            Ok(response)
        }) {
            Ok(response) => DataEvent::Response(response),
            Err(error) => DataEvent::RequestFailed(DataRequestFailed {
                request_id,
                reason: format!("{error:#}"),
                response: None,
            }),
        };
        if let Err(error) = sender.send(event) {
            log::warn!("could not deliver request {request_id}: {error}");
        }
    });
    Ok(())
}

fn align_history(response: &mut DataResponse) {
    match response {
        DataResponse::Trades(trades) => {
            for trade in trades.data.make_mut() {
                trade.ts_init = trade.ts_event;
            }
        }
        DataResponse::Bars(bars) => {
            for bar in bars.data.make_mut() {
                bar.ts_init = bar.ts_event;
            }
        }
        DataResponse::FundingRates(rates) => {
            for rate in rates.data.make_mut() {
                rate.ts_init = rate.ts_event;
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_common::messages::data::TradesResponse;
    use nautilus_model::identifiers::InstrumentId;
    use std::time::Duration;
    use tokio::{sync::mpsc, time::timeout};

    #[test]
    fn checked_inclusive_bounds() -> anyhow::Result<()> {
        let epoch = "1970-01-01T00:00:00Z".parse()?;
        let next = "1970-01-01T00:00:00.000000001Z".parse()?;
        let zero = Some(UnixNanos::default());
        assert_eq!(bounds(None, None)?, (None, None));
        assert_eq!(bounds(Some(epoch), None)?, (zero, None));
        assert_eq!(bounds(Some(epoch), Some(epoch))?, (zero, zero));
        assert!(bounds(Some(next), Some(epoch)).is_err());
        assert!(bounds(None, Some("1969-12-31T23:59:59Z".parse()?)).is_err());
        assert!(bounds(Some("3000-01-01T00:00:00Z".parse()?), None).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn cancellation_wins_over_a_concurrent_success() -> anyhow::Result<()> {
        let (sender, mut events) = mpsc::unbounded_channel();
        let cancel = CancellationToken::new();
        let id = UUID4::new();
        submit(
            id,
            &sender.into(),
            cancel.clone(),
            &(),
            move |()| async move {
                cancel.cancel();
                Ok(DataResponse::Trades(TradesResponse::new(
                    id,
                    ClientId::from("CLIENT"),
                    InstrumentId::from("TEST.SIM"),
                    Vec::new(),
                    None,
                    None,
                    UnixNanos::default(),
                    None,
                )))
            },
        )?;
        timeout(Duration::from_secs(3), async {
            let Some(DataEvent::RequestFailed(failed)) = events.recv().await else {
                anyhow::bail!("expected cancellation")
            };
            assert_eq!(failed.request_id, id);
            assert!(failed.response.is_none());
            assert!(events.recv().await.is_none());
            anyhow::Ok(())
        })
        .await?
    }

    #[test]
    fn closed_sender_rejects_submission() {
        let (sender, events) = mpsc::unbounded_channel();
        drop(events);
        assert!(
            submit(
                UUID4::new(),
                &sender.into(),
                CancellationToken::new(),
                &(),
                |()| std::future::pending()
            )
            .is_err()
        );
    }
}
