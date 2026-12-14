use std::{
    any::Any,
    future::{pending, Future},
    num::{NonZeroU32, NonZeroU64, NonZeroUsize},
    time::Duration,
};

use futures_util::{stream::FuturesUnordered, StreamExt};
use tokio::{sync::watch, task, task::coop::cooperative, time};

use crate::transport::{rate::Pacer, NETWORK_TIMEOUT};

#[derive(Clone, Copy)]
pub enum Limit {
    Count(NonZeroU64),
    Duration(Duration),
}

pub struct Window {
    pub admitted: u64,
    pub outstanding: usize,
    pub generation: Duration,
    pub drain: Duration,
}

pub async fn execute<F, Job>(
    limit: Limit,
    rate: NonZeroU32,
    concurrency: NonZeroUsize,
    mut stop: watch::Receiver<bool>,
    mut job: F,
) -> Window
where
    F: FnMut(u64) -> Option<Job>,
    Job: Future<Output = ()>,
{
    let started = time::Instant::now();
    let (limit, deadline) = match limit {
        Limit::Count(count) => (count.get(), None),
        Limit::Duration(duration) => (u64::MAX, Some(started + duration)),
    };
    let stopped = async {
        tokio::select! {
            _ = stop.wait_for(|stop| *stop) => {}
            _ = async {
                match deadline {
                    Some(deadline) => time::sleep_until(deadline).await,
                    None => pending().await,
                }
            } => {}
        }
    };
    tokio::pin!(stopped);
    let mut pacer = Pacer::new(rate);
    let mut jobs = FuturesUnordered::new();
    let mut admitted = 0;
    'admit: while admitted < limit {
        let tick = pacer.wait();
        tokio::pin!(tick);
        loop {
            tokio::select! {
                biased;
                _ = &mut stopped => break 'admit,
                Some(()) = cooperative(jobs.next()), if !jobs.is_empty() => {},
                _ = &mut tick, if jobs.len() < concurrency.get() => break,
            }
        }
        // Tokio's timers round to their tick; do not admit after the actual cutoff.
        if deadline.is_some_and(|deadline| time::Instant::now() >= deadline) {
            break;
        }
        let Some(next) = job(admitted + 1) else { break };
        admitted += 1;
        jobs.push(next);
        task::consume_budget().await;
    }
    let drain_started = time::Instant::now();
    let _ = time::timeout(NETWORK_TIMEOUT, async {
        while cooperative(jobs.next()).await.is_some() {}
    })
    .await;
    Window {
        admitted,
        outstanding: jobs.len(),
        generation: drain_started.duration_since(started),
        drain: drain_started.elapsed(),
    }
}

pub(crate) fn panic_message(payload: Box<dyn Any + Send>) -> String {
    if let Some(text) = payload.downcast_ref::<&str>() {
        (*text).to_owned()
    } else if let Some(text) = payload.downcast_ref::<String>() {
        text.clone()
    } else {
        "non-string panic payload".to_owned()
    }
}
