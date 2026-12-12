//! Ignored mainnet comparison using the actual feed parser, sync state and publication path.
//! Each view uses shards of five markets. Lead is finalized receive time minus tentative
//! receive time for the first delta of each shared (market, source block ID). This comparison
//! uses one process and a monotonic clock. Lifecycle branch-drop counts are per wire stream.

#![allow(
    clippy::arithmetic_side_effects,
    reason = "bounded live-test counters and millisecond conversion"
)]

use super::*;
use crate::config::KuruView;
use crate::http::KuruHttpClient;

struct Sample {
    market: crate::common::Address,
    block: [u8; 32],
    view: KuruView,
    at: Instant,
}

async fn observe(
    view: KuruView,
    listings: &[parse::Listing],
    seconds: u64,
    tx: mpsc::UnboundedSender<Sample>,
) -> anyhow::Result<(usize, usize)> {
    let specs = Specs::default();
    specs.write(|map| {
        for row in listings {
            map.insert(row.spec.id.symbol.to_string(), row.spec);
        }
    })?;
    let (sender, mut events) = mpsc::unbounded_channel();
    let config = KuruDataClientConfig {
        view,
        trade_view: view,
        ..KuruDataClientConfig::default()
    };
    let feed = Feed {
        http: crate::http::KuruHttpClient::new(
            &config.url_data,
            &config.url_gateway,
            config.io_timeout_secs,
        )?,
        config,
        specs,
        sender: EventSender::from(sender),
        cancel: CancellationToken::new(),
    };
    let mut socket = feed.open().await?;
    let demand: Demand = listings
        .iter()
        .flat_map(|row| {
            [
                ((Channel::Depth, row.spec.id), 1),
                ((Channel::Detail, row.spec.id), 2),
            ]
        })
        .collect();
    let mut conn = Connection::default();
    let mut streams = Streams::default();
    feed.sync(&mut socket, &demand, true, &mut conn, &mut streams)
        .await?;
    let deadline = sleep(Duration::from_secs(seconds));
    tokio::pin!(deadline);
    let (mut drops, mut publications, mut details) = (0, 0, 0);
    let mut anchors = HashMap::new();
    let (mut bridges, mut duplicates, mut gaps) = (0, 0, 0);
    loop {
        let effects = tokio::select! {
            () = &mut deadline => break,
            incoming = socket.next() => {
                match incoming.context("live comparison socket closed")?? {
                    Message::Binary(bytes) => {
                        let at = Instant::now();
                        let frame = parse::frame(&bytes)?;
                        if matches!(frame.body, Body::Book(_)) && conn.subs.get(&frame.sub).is_some_and(|sub| sub.key.0 == Channel::Depth) {
                            anchors.insert(frame.sub, frame.seq);
                        } else if matches!(frame.body, Body::Delta(_) | Body::Lifecycle(_))
                            && let Some(&cut) = anchors.get(&frame.sub) {
                            if frame.seq <= cut { duplicates += 1; }
                            else {
                                if frame.prev.is_none_or(|prev| prev <= cut) { bridges += 1; }
                                else { gaps += 1; println!("{} bridge gap: snapshot={cut} seq={} prev={:?}", view.suffix(), frame.seq, frame.prev); }
                                anchors.remove(&frame.sub);
                            }
                        }
                        if let Body::Lifecycle(event) = &frame.body
                            && event.drop_reason.is_some() { drops += 1; }
                        if matches!(frame.body, Body::Delta(_))
                            && let (Some(market), Some((_, block))) = (frame.market, frame.block) {
                                tx.send(Sample { market, block, view, at })?;
                            }
                        feed.binary(&bytes, &mut conn, &mut streams)
                    }
                    Message::Text(text) => feed.control(&text, &mut conn)?,
                    Message::Ping(_) => { socket.flush().await?; Vec::new() }
                    Message::Close(frame) => anyhow::bail!("comparison socket close {frame:?}"),
                    _ => Vec::new(),
                }
            }
        };
        feed.effects(&mut socket, effects, &mut conn, &mut streams)
            .await?;
        while let Ok(event) = events.try_recv() {
            match event {
                DataEvent::Data(Data::BookDeltas(_)) => publications += 1,
                DataEvent::Data(Data::Custom(_)) => details += 1,
                _ => {}
            }
        }
    }
    println!(
        "{} shard markets={} snapshot bridges={bridges} pre-cut duplicates={duplicates} bridge gaps={gaps} level-detail events={details}",
        view.suffix(),
        listings.len()
    );
    anyhow::ensure!(details > 0, "no live level details");
    anyhow::ensure!(
        gaps == 0,
        "tentative stream does not bridge finalized snapshot"
    );
    socket.close(None).await?;
    Ok((drops, publications))
}

fn report(
    samples: &HashMap<(crate::common::Address, [u8; 32]), [Option<Instant>; 3]>,
    index: usize,
) -> anyhow::Result<()> {
    let mut lead = Vec::new();
    for times in samples.values() {
        if let (Some(tentative), Some(finalized)) = (
            times.get(index).copied().flatten(),
            times.get(2).copied().flatten(),
        ) {
            let milliseconds = if finalized >= tentative {
                finalized.duration_since(tentative).as_secs_f64() * 1000.0
            } else {
                -tentative.duration_since(finalized).as_secs_f64() * 1000.0
            };
            lead.push(milliseconds);
        }
    }
    lead.sort_by(f64::total_cmp);
    let median = lead
        .get(lead.len() / 2)
        .context("no shared source blocks")?;
    println!(
        "{} lead vs finalized: paired blocks={}, median={median:.3} ms",
        if index == 0 { "proposed" } else { "voted" },
        lead.len()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires public Kuru mainnet for two minutes"]
async fn compare_proposed_voted_finalized() -> anyhow::Result<()> {
    let seconds = std::env::var("KURU_VIEW_SECS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(120);
    let config = KuruDataClientConfig::default();
    let http = KuruHttpClient::new(&config.url_data, &config.url_gateway, 10)?;
    let listings = http.markets().await?;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut tasks = Vec::new();
    for view in [KuruView::Proposed, KuruView::Voted, KuruView::Finalized] {
        for shard in listings.chunks(5) {
            let shard = shard.to_vec();
            let tx = tx.clone();
            tasks.push(tokio::spawn(async move {
                Ok::<_, anyhow::Error>((view, observe(view, &shard, seconds, tx).await?))
            }));
        }
    }
    drop(tx);
    let mut samples = HashMap::new();
    while let Some(sample) = rx.recv().await {
        let index = usize::from(sample.view.wire().saturating_sub(1));
        let times: &mut [Option<Instant>; 3] = samples
            .entry((sample.market, sample.block))
            .or_insert([None; 3]);
        if let Some(slot) = times.get_mut(index) {
            slot.get_or_insert(sample.at);
        }
    }
    let (mut drops, mut publications) = ([0; 3], [0; 3]);
    for task in tasks {
        let (view, (count, published)) = task.await??;
        let index = usize::from(view.wire().saturating_sub(1));
        if let Some(slot) = drops.get_mut(index) {
            *slot += count;
        }
        if let Some(slot) = publications.get_mut(index) {
            *slot += published;
        }
    }
    println!(
        "duration={seconds}s markets={} branchDrops[p,v,f]={drops:?} book publications[p,v,f]={publications:?}",
        listings.len()
    );
    report(&samples, 0)?;
    report(&samples, 1)?;
    assert!(publications.iter().all(|count| *count > 0));
    Ok(())
}
