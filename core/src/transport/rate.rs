use std::{num::NonZeroU32, time::Duration};

use tokio::time;

const TIMER_RESOLUTION: Duration = Duration::from_millis(1);
const RESYNC_SLACK: Duration = Duration::from_millis(5);

pub(crate) struct Pacer {
    interval: Duration,
    next: time::Instant,
}

impl Pacer {
    pub(crate) fn new(rate: NonZeroU32) -> Self {
        Self {
            interval: Duration::from_secs(1) / rate.get(),
            next: time::Instant::now(),
        }
    }

    pub(crate) async fn wait(&mut self) {
        let now = time::Instant::now();
        if self.next > now {
            if self.next - now >= TIMER_RESOLUTION {
                time::sleep_until(self.next).await;
            }
        } else if now - self.next > RESYNC_SLACK {
            self.next = now;
        }
        self.next += self.interval;
    }
}
