use std::os::fd::{AsFd, AsRawFd, RawFd};

use anyhow::{Context, Result};
use chrono::{DateTime, Local};
use croner::Cron;
use nix::sys::{
    time::TimeSpec,
    timerfd::{ClockId, Expiration, TimerFd, TimerFlags, TimerSetTimeFlags},
};
use tokio::io::{Interest, unix::AsyncFd};

struct Timer(TimerFd);

impl AsRawFd for Timer {
    fn as_raw_fd(&self) -> RawFd {
        self.0.as_fd().as_raw_fd()
    }
}

async fn sleep_until(timer: &AsyncFd<Timer>, time: DateTime<Local>) -> Result<()> {
    let at = TimeSpec::new(time.timestamp(), 0);
    let flags = TimerSetTimeFlags::TFD_TIMER_ABSTIME | TimerSetTimeFlags::TFD_TIMER_CANCEL_ON_SET;
    timer.get_ref().0.set(Expiration::OneShot(at), flags)?;
    timer
        .async_io(Interest::READABLE, |t| t.0.wait().map_err(std::io::Error::from))
        .await
        .context("timerfd read failed")
}

pub async fn every<F: Future<Output = ()>>(cron: Cron, job: impl Fn() -> F) -> Result<()> {
    let timer = TimerFd::new(ClockId::CLOCK_REALTIME, TimerFlags::TFD_NONBLOCK | TimerFlags::TFD_CLOEXEC)
        .context("cannot create timerfd")?;

    let timer = unsafe { AsyncFd::register_with_interest(Timer(timer), Interest::READABLE) }
        .map_err(std::io::Error::from)
        .context("cannot watch timerfd")?;
    loop {
        let next = cron.find_next_occurrence(&Local::now(), false)?;
        sleep_until(&timer, next).await?;

        if Local::now() >= next {
            job().await;
        }
    }
}
