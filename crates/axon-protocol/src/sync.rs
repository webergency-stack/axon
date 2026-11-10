use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use webergency_stack_core::rt::Notify;

/// Zero-dependency cooperative cancellation token backed by `AtomicBool` and `Notify`.
#[derive(Clone, Default)]
pub struct CancellationToken {
    inner: Arc<(AtomicBool, Notify)>,
}

impl CancellationToken {
    pub fn new() -> Self {
        Self {
            inner: Arc::new((AtomicBool::new(false), Notify::new())),
        }
    }

    pub fn cancel(&self) {
        self.inner.0.store(true, Ordering::SeqCst);
        self.inner.1.notify_waiters();
    }

    pub fn is_cancelled(&self) -> bool {
        self.inner.0.load(Ordering::SeqCst)
    }

    pub async fn cancelled(&self) {
        struct CancelledFuture<'a> {
            token: &'a CancellationToken,
            notified: Option<Pin<Box<dyn Future<Output = ()> + Send + 'a>>>,
        }

        impl<'a> Future for CancelledFuture<'a> {
            type Output = ();

            fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
                if self.token.is_cancelled() {
                    return Poll::Ready(());
                }

                loop {
                    if self.notified.is_none() {
                        let token = self.token;
                        self.notified = Some(Box::pin(token.inner.1.notified()));
                    }

                    let fut = self.notified.as_mut().unwrap();
                    match fut.as_mut().poll(cx) {
                        Poll::Ready(()) => {
                            self.notified = None;
                            if self.token.is_cancelled() {
                                return Poll::Ready(());
                            }
                        }
                        Poll::Pending => {
                            if self.token.is_cancelled() {
                                return Poll::Ready(());
                            }
                            return Poll::Pending;
                        }
                    }
                }
            }
        }

        CancelledFuture {
            token: self,
            notified: None,
        }
        .await
    }
}
