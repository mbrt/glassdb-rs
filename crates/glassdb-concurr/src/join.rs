//! Bounded future collection.

use std::future::Future;
use std::num::NonZeroUsize;

use futures::FutureExt;
use futures::stream::{FuturesUnordered, StreamExt};

/// Runs all supplied futures with bounded admission and returns stable outputs.
///
/// At most `limit` futures are incomplete at one time. Futures are admitted in
/// input order and are polled in the caller's task. Waiting futures continue to
/// consume the limit. Dropping this future drops admitted and stored futures.
pub async fn join_all_bounded<I>(
    futures: I,
    limit: NonZeroUsize,
) -> Vec<<I::Item as Future>::Output>
where
    I: IntoIterator,
    I::Item: Future,
{
    // This function holds no future by value. Each one stays in the iterator
    // until it moves to `join_all` or to the queue below, which keep it on the
    // heap. With a heap-backed iterator, such as a `Vec`, this future does not
    // grow with the futures that it runs. A future held by value would make
    // this future, and its poll frame in a debug build, as large as the
    // futures that it runs, which might overflow the stack.
    let mut remaining = futures.into_iter();
    // A complete batch needs no refill queue. For small batches, join_all also
    // stores futures together instead of allocating a queue entry per input.
    if remaining
        .size_hint()
        .1
        .is_some_and(|len| len <= limit.get())
    {
        return futures::future::join_all(remaining).await;
    }
    let mut outputs: Vec<Option<<I::Item as Future>::Output>> = Vec::new();
    let mut running = FuturesUnordered::new();
    loop {
        while running.len() < limit.get()
            && let Some(future) = remaining.next()
        {
            let position = outputs.len();
            outputs.push(None);
            running.push(future.map(move |output| (position, output)));
        }
        let Some((position, output)) = running.next().await else {
            break;
        };
        outputs[position] = Some(output);
    }
    outputs
        .into_iter()
        .map(|output| output.expect("an admitted future deposits its output"))
        .collect()
}

/// Applies `operation` to every input with bounded join semantics.
///
/// Inputs are mapped in input order. The returned futures follow
/// [`join_all_bounded`]'s admission, output-order, and cancellation rules.
pub fn map_all_bounded<I, F, Fut>(
    inputs: I,
    limit: NonZeroUsize,
    operation: F,
) -> impl Future<Output = Vec<Fut::Output>>
where
    I: IntoIterator,
    F: FnMut(I::Item) -> Fut,
    Fut: Future,
{
    join_all_bounded(inputs.into_iter().map(operation), limit)
}

#[cfg(test)]
mod tests;
