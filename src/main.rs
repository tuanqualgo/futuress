use std::{
    marker::PhantomPinned,
    pin::Pin,
    task::{Context, Poll},
};

use pin_project::pin_project;
use tokio::task::JoinHandle;

#[tokio::main]
async fn main() {
    println!("---");
    println!("foo():             {}", foo().await);
    println!("foo_desugared():   {}", foo_desugared().await);
    println!("---");
    println!("bar(10):           {}", bar(10).await);
    println!("bar_desugared(10): {}", bar_desugared(10).await);
    println!("---");
    println!("baz():             {}", baz().await);
    println!("baz_desugared():   {}", baz_desugared().await);
    println!("---");
}

// ---

async fn foo() -> i32 {
    69
}

fn foo_desugared() -> impl Future<Output = i32> {
    FooFuture
}

pub struct FooFuture;

impl Future for FooFuture {
    type Output = i32;

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        Poll::Ready(69)
    }
}

// ---

async fn bar(n: i32) -> i32 {
    let result = tokio::task::spawn_blocking(move || n * n).await.unwrap();
    result + 1
}

fn bar_desugared(n: i32) -> BarFuture {
    BarFuture {
        state: BarFutureState::Start { n },
    }
}

pub struct BarFuture {
    state: BarFutureState,
}

enum BarFutureState {
    Start { n: i32 },
    Computing { handle: JoinHandle<i32> },
    Done,
}

impl Future for BarFuture {
    type Output = i32;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        loop {
            let current_state = std::mem::replace(&mut this.state, BarFutureState::Done);
            match current_state {
                // Runs on the first poll, to set up the inner task, then the loop
                // immediately falls through to Computing within the same poll call.
                BarFutureState::Start { n } => {
                    let handle = tokio::task::spawn_blocking(move || n * n);
                    this.state = BarFutureState::Computing { handle };
                }

                BarFutureState::Computing { mut handle } => {
                    // Poll the JoinHandle to check if the blocking task has finished.
                    match Pin::new(&mut handle).poll(cx) {
                        // Pending: the task is still running so we return Pending as well.
                        // When a future returns Pending, it must have arranged for the Waker,
                        // which is wrapped in Context, to be called, so the executor
                        // knows to re-poll. JoinHandle::poll(cx) registers cx's Waker internally,
                        // so the executor will re-poll us when the task completes.
                        Poll::Pending => {
                            // Put the handle back and return Pending.
                            this.state = BarFutureState::Computing { handle };
                            return Poll::Pending;
                        }
                        // Ready: extract the result, perform our final calculation,
                        // transition to Done, and return Ready.
                        Poll::Ready(result) => {
                            this.state = BarFutureState::Done;
                            return Poll::Ready(result.unwrap() + 1);
                        }
                    }
                }

                BarFutureState::Done => {
                    panic!("Futures should not be polled once they've returned Ready");
                }
            }
        }
    }
}

// ---

async fn baz() -> usize {
    let data = tokio::fs::read_to_string("baz.txt").await.unwrap();
    let slice: &str = &data;
    tokio::fs::write("baz_len.txt", slice.len().to_string())
        .await
        .unwrap();
    slice.len()
}

fn baz_desugared() -> BazFuture {
    BazFuture {
        state: BazFutureState::Start,
    }
}

// makes BazFuture !Unpin,
// ensuring BazFuture is not moved once pinned
#[pin_project(!Unpin)]
pub struct BazFuture {
    state: BazFutureState,
}

enum BazFutureState {
    Start,
    Reading {
        handle: JoinHandle<String>,
    },
    Writing {
        data: String,
        // slice is a raw pointer into data
        // BazFuture is !Unpin, which means once it's pinned
        // (e.g. when the executor pins it before polling),
        // it won't be moved again, keeping this pointer valid
        slice: *const str,
        handle: JoinHandle<()>,
    },
    Done,
}

impl Future for BazFuture {
    type Output = usize;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        loop {
            let current_state = std::mem::replace(this.state, BazFutureState::Done);
            match current_state {
                // Runs on the first poll to set up the first task for reading to a string
                // then the loop falls through to Reading within the same poll call
                BazFutureState::Start => {
                    let handle =
                        tokio::task::spawn_blocking(|| std::fs::read_to_string("baz.txt").unwrap());
                    *this.state = BazFutureState::Reading { handle };
                }

                // Poll the JoinHandle to check if the reading task has finished
                BazFutureState::Reading { mut handle } => match Pin::new(&mut handle).poll(cx) {
                    Poll::Pending => {
                        // The task is still running, so we return Pending as well
                        *this.state = BazFutureState::Reading { handle };
                        return Poll::Pending;
                    }
                    Poll::Ready(result) => {
                        // The task is finished, so we extract the results to save the state.
                        // Then set up the second task for writing to a file
                        // Then the loop falls through to Writing within the same poll call
                        let data = result.unwrap();
                        let slice: *const str = &*data;
                        let len_str = data.len().to_string();
                        let handle = tokio::task::spawn_blocking(move || {
                            std::fs::write("baz_len.txt", len_str).unwrap()
                        });
                        *this.state = BazFutureState::Writing {
                            data,
                            slice,
                            handle,
                        };
                    }
                },

                // Poll the JoinHandle to check if the writing task has finished
                BazFutureState::Writing {
                    data,
                    slice,
                    mut handle,
                } => match Pin::new(&mut handle).poll(cx) {
                    // The task is still running, so we return Pending as well
                    Poll::Pending => {
                        *this.state = BazFutureState::Writing {
                            data,
                            slice,
                            handle,
                        };
                        return Poll::Pending;
                    }
                    // The task is finished, so we return Ready with the results from
                    // the previously saved state
                    Poll::Ready(result) => {
                        result.unwrap();
                        let s: &str = unsafe { &*slice };
                        let len = s.len();
                        *this.state = BazFutureState::Done;
                        return Poll::Ready(len);
                    }
                },

                BazFutureState::Done => {
                    panic!("Futures should not be polled once they've returned Ready");
                }
            }
        }
    }
}
