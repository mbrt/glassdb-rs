use super::*;

use std::cell::Cell;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};

use futures::future::{self, BoxFuture, FutureExt};
use tokio::sync::Notify;
use tokio::sync::oneshot;

#[tokio::test]
async fn zero_and_one_input_give_their_outputs() {
    let empty = join_all_bounded(Vec::<future::Ready<usize>>::new(), NonZeroUsize::MIN).await;
    assert!(empty.is_empty());

    let one = join_all_bounded([future::ready(7)], NonZeroUsize::new(16).unwrap()).await;
    assert_eq!(one, [7]);
}

// A join that holds an input future by value is as large as that future.
// Nested joins then add the size of each level to the poll stack.
#[tokio::test]
async fn the_join_does_not_grow_with_its_futures() {
    async fn large(input: usize) -> usize {
        let buffer = [input as u8; 64 * 1024];
        tokio::task::yield_now().await;
        usize::from(buffer[0])
    }
    assert!(std::mem::size_of_val(&large(0)) >= 64 * 1024);

    for limit in [1, 16] {
        let joined = join_all_bounded(
            vec![large(1), large(2), large(3)],
            NonZeroUsize::new(limit).unwrap(),
        );
        assert!(std::mem::size_of_val(&joined) < 1024);
        assert_eq!(joined.await, [1, 2, 3]);
    }
}

#[tokio::test]
async fn maps_inputs_and_returns_stable_outputs() {
    for limit in [2, 3, 16] {
        let outputs = map_all_bounded(
            [3, 1, 2],
            NonZeroUsize::new(limit).unwrap(),
            |input| async move {
                tokio::task::yield_now().await;
                input * 2
            },
        )
        .await;

        assert_eq!(outputs, [6, 2, 4]);
    }
}

#[tokio::test]
async fn runs_every_input_and_returns_stable_outputs() {
    let (first_tx, first_rx) = oneshot::channel();
    let (second_tx, second_rx) = oneshot::channel();
    let (third_tx, third_rx) = oneshot::channel();
    let futures: Vec<BoxFuture<'static, Result<usize, usize>>> = vec![
        first_rx.map(|result| result.unwrap()).boxed(),
        second_rx.map(|result| result.unwrap()).boxed(),
        third_rx.map(|result| result.unwrap()).boxed(),
    ];
    let joined = tokio::spawn(join_all_bounded(futures, NonZeroUsize::new(2).unwrap()));

    second_tx.send(Err(2)).unwrap();
    tokio::task::yield_now().await;
    third_tx.send(Ok(3)).unwrap();
    first_tx.send(Ok(1)).unwrap();

    assert_eq!(joined.await.unwrap(), [Ok(1), Err(2), Ok(3)]);
}

#[tokio::test]
async fn completion_refills_the_bound_for_local_futures() {
    let admitted = Rc::new(Cell::new(0));
    let release = Arc::new(Notify::new());
    let inputs = (0..4)
        .map(|value| {
            let admitted = admitted.clone();
            let release = release.clone();
            async move {
                admitted.set(admitted.get() + 1);
                if value == 0 {
                    release.notified().await;
                }
                value
            }
        })
        .collect::<Vec<_>>();
    let mut joined = Box::pin(join_all_bounded(inputs, NonZeroUsize::new(2).unwrap()));

    assert!(futures::poll!(joined.as_mut()).is_pending());
    assert_eq!(admitted.get(), 4, "completed inputs refill the bound");
    release.notify_one();
    assert_eq!(joined.await, [0, 1, 2, 3]);
}

struct CountedFuture {
    polls: Arc<AtomicUsize>,
    drops: Arc<AtomicUsize>,
}

impl Future for CountedFuture {
    type Output = ();

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.polls.fetch_add(1, Ordering::SeqCst);
        Poll::Pending
    }
}

impl Drop for CountedFuture {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn limits_incomplete_futures_and_drops_all_inputs() {
    for count in [1, 2, 16, 17] {
        for known_length in [false, true] {
            let polls = Arc::new(AtomicUsize::new(0));
            let drops = Arc::new(AtomicUsize::new(0));
            let mut inputs = (0..count)
                .map(|_| CountedFuture {
                    polls: polls.clone(),
                    drops: drops.clone(),
                })
                .collect::<Vec<_>>()
                .into_iter();
            let inputs: Box<dyn Iterator<Item = CountedFuture>> = if known_length {
                Box::new(inputs)
            } else {
                Box::new(std::iter::from_fn(move || inputs.next()))
            };
            let mut joined = Box::pin(join_all_bounded(inputs, NonZeroUsize::new(16).unwrap()));

            assert!(futures::poll!(joined.as_mut()).is_pending());
            assert_eq!(polls.load(Ordering::SeqCst), count.min(16));

            drop(joined);
            assert_eq!(drops.load(Ordering::SeqCst), count);
        }
    }
}
