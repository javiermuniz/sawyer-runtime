//! One bounded notification/reply/DELETE operation. No detached worker and no
//! payload queue. The connection owns this future independently of the tool.
use crate::http::state::SendSlot;
use std::future::Future;
use tokio::time::{sleep_until, Instant};

struct Finish(SendSlot);
impl Drop for Finish {
    fn drop(&mut self) {
        self.0.finish();
    }
}

/// Called once by the owner for each registered send. None means expired or
/// cleared. The guard exists before the first poll: dropping even an unpolled
/// delivery releases its network future and clears its registration.
pub(crate) fn deliver<F: Future>(
    slot: SendSlot,
    network: F,
) -> impl Future<Output = Option<F::Output>> {
    let finish = Finish(slot.clone());
    async move {
        let _finish = finish;
        tokio::pin!(network);
        let deadline = slot.deadline()?;
        if Instant::now() >= deadline || !slot.attempt() {
            return None;
        }
        loop {
            let deadline = slot.deadline()?;
            if Instant::now() >= deadline {
                return None;
            }
            tokio::select! {
                biased;
                _ = slot.changed() => {},
                _ = sleep_until(deadline) => return None,
                value = &mut network => return Some(value),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::http::{
        delivery::deliver,
        state::{Connection, Control, SendPhase, SendSlot},
    };
    use std::{
        future::Future,
        pin::Pin,
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        },
        task::{Context, Poll},
        time::Duration,
    };
    use tokio::time::{advance, Instant};

    struct PendingSend {
        polls: Arc<AtomicUsize>,
        drops: Arc<AtomicUsize>,
    }
    impl Future for PendingSend {
        type Output = ();
        fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            self.polls.fetch_add(1, Ordering::SeqCst);
            Poll::Pending
        }
    }
    impl Drop for PendingSend {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }
    fn pending() -> (PendingSend, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let polls = Arc::new(AtomicUsize::new(0));
        let drops = Arc::new(AtomicUsize::new(0));
        (
            PendingSend {
                polls: polls.clone(),
                drops: drops.clone(),
            },
            polls,
            drops,
        )
    }
    fn slots() -> Vec<SendSlot> {
        let deadline = Instant::now() + Duration::from_secs(1);
        let mut owner = Connection::new(0);
        let mut call = owner.register::<(), (), ()>().expect("call");
        assert!(call.permit(&owner));
        assert!(call.start(|| ()));
        assert!(call.register_reply(false, deadline));
        let reply = call.reply().clone();
        let cancel = call.abort(&owner, deadline).expect("cancel");
        owner.begin_close(deadline, &mut [] as &mut [&mut dyn Control], |_, _| {});
        vec![cancel, reply, owner.delete().clone()]
    }

    #[tokio::test(start_paused = true)]
    async fn cancel_reply_and_delete_expire_together_drop_futures_and_finish_slots() {
        let slots = slots();
        let mut tasks = Vec::new();
        for slot in &slots {
            let (network, polls, drops) = pending();
            tasks.push((tokio::spawn(deliver(slot.clone(), network)), polls, drops));
        }
        tokio::task::yield_now().await;
        for (task, polls, _) in &tasks {
            assert!(!task.is_finished());
            assert!(polls.load(Ordering::SeqCst) > 0);
        }
        advance(Duration::from_secs(1)).await;
        for (task, _, drops) in tasks {
            assert!(task.await.expect("delivery").is_none());
            assert_eq!(drops.load(Ordering::SeqCst), 1);
        }
        assert!(slots.iter().all(|slot| slot.phase() == SendPhase::None));
    }

    #[tokio::test(start_paused = true)]
    async fn owner_shortening_wakes_pending_send_and_keeps_one_absolute_bound() {
        let mut owner = Connection::new(0);
        let mut call = owner.register::<(), (), ()>().expect("call");
        assert!(call.permit(&owner));
        assert!(call.start(|| ()));
        assert!(call.register_reply(false, Instant::now() + Duration::from_secs(50)));
        let reply = call.reply().clone();
        let (network, _, drops) = pending();
        let task = tokio::spawn(deliver(reply.clone(), network));
        tokio::task::yield_now().await;
        owner.begin_close(
            Instant::now() + Duration::from_secs(1),
            &mut [&mut call as &mut dyn Control],
            |_, _| {},
        );
        advance(Duration::from_secs(1)).await;
        assert!(task.await.expect("shortened").is_none());
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert!(!reply.active());
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_an_unpolled_delivery_clears_registration_without_an_attempt() {
        let slot = slots().remove(0);
        let (network, polls, drops) = pending();
        let future = deliver(slot.clone(), network);
        drop(future);
        assert_eq!(polls.load(Ordering::SeqCst), 0);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert!(!slot.active());
    }

    #[tokio::test(start_paused = true)]
    async fn expired_before_first_poll_never_polls_network_and_drop_clears_active_send() {
        let slots = slots();
        advance(Duration::from_secs(1)).await;
        let (network, polls, drops) = pending();
        assert!(deliver(slots[0].clone(), network).await.is_none());
        assert_eq!(polls.load(Ordering::SeqCst), 0);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert!(!slots[0].active());

        let slot = self::slots().remove(0);
        let (network, _, drops) = pending();
        let mut future = Box::pin(deliver(slot.clone(), network));
        assert!(futures::poll!(&mut future).is_pending());
        drop(future);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert!(!slot.active());
    }
}
