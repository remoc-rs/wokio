//! Tests running against both the native and the web backend.

use std::time::Duration;
use wokio::{
    runtime::{Handle, HandleExt},
    sync::mpsc,
    task::{self, JoinSetExt, ThreadBound},
    time,
};

#[cfg(all(target_family = "wasm", feature = "web"))]
use wasm_bindgen_test::wasm_bindgen_test;

/// Whether the web backend is in use.
const WEB: bool = cfg!(all(target_family = "wasm", feature = "web"));

/// Whether the tests run in Node.js.
fn is_node() -> bool {
    #[cfg(all(target_family = "wasm", feature = "web"))]
    {
        use wasm_bindgen::JsValue;
        js_sys::eval("typeof process === 'object' && typeof process.versions?.node === 'string'")
            .ok()
            .and_then(|value| JsValue::as_bool(&value))
            .unwrap_or(false)
    }
    #[cfg(not(all(target_family = "wasm", feature = "web")))]
    false
}

#[cfg_attr(not(all(target_family = "wasm", feature = "web")), tokio::test)]
#[cfg_attr(all(target_family = "wasm", feature = "web"), wasm_bindgen_test)]
async fn spawn_and_join() {
    assert_eq!(task::spawn(async { 42 }).await.unwrap(), 42);
}

#[cfg_attr(not(all(target_family = "wasm", feature = "web")), tokio::test)]
#[cfg_attr(all(target_family = "wasm", feature = "web"), wasm_bindgen_test)]
async fn spawn_named() {
    assert_eq!(task::spawn_named("free function", async { 42 }).await.unwrap(), 42);
    assert_eq!(Handle::current().spawn_named("handle method", async { 43 }).await.unwrap(), 43);
}

#[cfg_attr(not(all(target_family = "wasm", feature = "web")), tokio::test)]
#[cfg_attr(all(target_family = "wasm", feature = "web"), wasm_bindgen_test)]
async fn abort_task() {
    let hnd = task::spawn(std::future::pending::<()>());
    hnd.abort();
    assert!(hnd.await.unwrap_err().is_cancelled());
}

/// Waits until the task of the handle has finished.
async fn wait_finished<T>(hnd: &task::JoinHandle<T>) {
    time::timeout(Duration::from_secs(10), async {
        while !hnd.is_finished() {
            time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("task did not finish");
}

#[cfg_attr(not(all(target_family = "wasm", feature = "web")), tokio::test)]
#[cfg_attr(all(target_family = "wasm", feature = "web"), wasm_bindgen_test)]
async fn join_handle_is_finished() {
    let (tx, rx) = wokio::sync::oneshot::channel::<()>();
    let mut hnd = task::spawn(async move { rx.await.unwrap() });
    time::sleep(Duration::from_millis(10)).await;
    assert!(!hnd.is_finished());

    tx.send(()).unwrap();
    wait_finished(&hnd).await;
    assert!(hnd.is_finished());

    // Remains finished after the result has been taken.
    (&mut hnd).await.unwrap();
    assert!(hnd.is_finished());
}

#[cfg_attr(not(all(target_family = "wasm", feature = "web")), tokio::test)]
#[cfg_attr(all(target_family = "wasm", feature = "web"), wasm_bindgen_test)]
async fn join_handle_is_finished_after_abort() {
    let hnd = task::spawn(std::future::pending::<()>());
    assert!(!hnd.is_finished());

    hnd.abort();
    wait_finished(&hnd).await;
    assert!(hnd.await.unwrap_err().is_cancelled());
}

#[cfg_attr(not(all(target_family = "wasm", feature = "web")), tokio::test)]
#[cfg_attr(all(target_family = "wasm", feature = "web"), wasm_bindgen_test)]
async fn sleep_elapses() {
    let start = time::Instant::now();
    time::sleep(Duration::from_millis(50)).await;
    assert!(start.elapsed() >= Duration::from_millis(50));
}

#[cfg_attr(not(all(target_family = "wasm", feature = "web")), tokio::test)]
#[cfg_attr(all(target_family = "wasm", feature = "web"), wasm_bindgen_test)]
async fn sleep_until_deadline() {
    let deadline = time::Instant::now() + Duration::from_millis(50);
    time::sleep_until(deadline).await;
    assert!(time::Instant::now() >= deadline);
}

#[cfg_attr(not(all(target_family = "wasm", feature = "web")), tokio::test)]
#[cfg_attr(all(target_family = "wasm", feature = "web"), wasm_bindgen_test)]
async fn timeout_expires_and_passes() {
    let res = time::timeout(Duration::from_millis(50), std::future::pending::<()>()).await;
    assert!(res.is_err());

    let err: std::io::Error = res.unwrap_err().into();
    assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);

    assert_eq!(time::timeout(Duration::from_millis(50), async { 42 }).await.unwrap(), 42);
}

/// A sleep longer than the maximum delay accepted by `setTimeout` must neither
/// fail nor fire early, but re-arm the timer instead.
#[cfg_attr(not(all(target_family = "wasm", feature = "web")), tokio::test)]
#[cfg_attr(all(target_family = "wasm", feature = "web"), wasm_bindgen_test)]
async fn very_long_sleep_does_not_fire() {
    assert!(time::timeout(Duration::from_millis(50), time::sleep(Duration::MAX)).await.is_err());
}

#[cfg_attr(not(all(target_family = "wasm", feature = "web")), tokio::test)]
#[cfg_attr(all(target_family = "wasm", feature = "web"), wasm_bindgen_test)]
async fn join_set_runs_tasks() {
    let (tx, mut rx) = mpsc::unbounded_channel();

    let _set = {
        let mut set = task::JoinSet::new();
        for i in 1..=3 {
            let tx = tx.clone();
            set.spawn_named("worker", async move {
                let _ = tx.send(i);
            });
        }
        set
    };
    drop(tx);

    let mut sum = 0;
    while let Some(i) = rx.recv().await {
        sum += i;
    }
    assert_eq!(sum, 6);
}

#[cfg_attr(not(all(target_family = "wasm", feature = "web")), tokio::test)]
#[cfg_attr(all(target_family = "wasm", feature = "web"), wasm_bindgen_test)]
async fn join_set_abort_all() {
    let (tx, rx) = wokio::sync::oneshot::channel::<()>();

    let mut set = task::JoinSet::new();
    set.spawn(async move {
        std::future::pending::<()>().await;
        drop(tx);
    });
    set.abort_all();

    // The sender is dropped together with the aborted task.
    assert!(rx.await.is_err());
}

#[cfg_attr(not(all(target_family = "wasm", feature = "web")), tokio::test)]
#[cfg_attr(all(target_family = "wasm", feature = "web"), wasm_bindgen_test)]
async fn timeout_at_expires_and_passes() {
    let deadline = time::Instant::now() + Duration::from_millis(50);
    assert!(time::timeout_at(deadline, std::future::pending::<()>()).await.is_err());
    assert!(time::Instant::now() >= deadline);

    let deadline = time::Instant::now() + Duration::from_millis(50);
    assert_eq!(time::timeout_at(deadline, async { 42 }).await.unwrap(), 42);
}

#[cfg_attr(not(all(target_family = "wasm", feature = "web")), tokio::test)]
#[cfg_attr(all(target_family = "wasm", feature = "web"), wasm_bindgen_test)]
async fn interval_ticks() {
    let mut interval = time::interval(Duration::from_millis(20));
    assert_eq!(interval.period(), Duration::from_millis(20));

    // The first tick completes immediately.
    let start = time::Instant::now();
    interval.tick().await;
    assert!(start.elapsed() < Duration::from_millis(20));

    interval.tick().await;
    interval.tick().await;
    assert!(start.elapsed() >= Duration::from_millis(40));
}

#[cfg_attr(not(all(target_family = "wasm", feature = "web")), tokio::test)]
#[cfg_attr(all(target_family = "wasm", feature = "web"), wasm_bindgen_test)]
async fn interval_at_starts_at_deadline() {
    let start = time::Instant::now() + Duration::from_millis(50);
    let mut interval = time::interval_at(start, Duration::from_millis(20));
    interval.tick().await;
    assert!(time::Instant::now() >= start);
}

/// A tick that was missed must not be made up for when skipping is configured,
/// which matters on the web because browsers throttle timers in background tabs.
#[cfg_attr(not(all(target_family = "wasm", feature = "web")), tokio::test)]
#[cfg_attr(all(target_family = "wasm", feature = "web"), wasm_bindgen_test)]
async fn interval_missed_tick_behavior() {
    let mut interval = time::interval(Duration::from_millis(20));
    interval.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    assert_eq!(interval.missed_tick_behavior(), time::MissedTickBehavior::Skip);

    interval.tick().await;

    // Miss several ticks.
    time::sleep(Duration::from_millis(100)).await;
    interval.tick().await;

    // The next tick must not complete immediately, as it would when bursting.
    let start = time::Instant::now();
    interval.tick().await;
    assert!(start.elapsed() >= Duration::from_millis(5));
}

#[cfg_attr(not(all(target_family = "wasm", feature = "web")), tokio::test)]
#[cfg_attr(all(target_family = "wasm", feature = "web"), wasm_bindgen_test)]
async fn interval_reset() {
    let mut interval = time::interval(Duration::from_millis(20));
    interval.tick().await;

    interval.reset_after(Duration::from_millis(60));
    let start = time::Instant::now();
    interval.tick().await;
    assert!(start.elapsed() >= Duration::from_millis(60));
}

#[cfg_attr(not(all(target_family = "wasm", feature = "web")), tokio::test)]
#[cfg_attr(all(target_family = "wasm", feature = "web"), wasm_bindgen_test)]
async fn interval_stream_ticks() {
    use futures::StreamExt;

    let mut stream = time::interval_stream(Duration::from_millis(10));
    for _ in 0..3 {
        assert!(stream.next().await.is_some());
    }
}

#[cfg_attr(not(all(target_family = "wasm", feature = "web")), tokio::test)]
#[cfg_attr(all(target_family = "wasm", feature = "web"), wasm_bindgen_test)]
async fn platform_capabilities() {
    // A browser prohibits blocking the main thread of a window, where browser
    // tests run, while Node.js allows blocking on every thread.
    assert_eq!(task::is_blocking_allowed(), !WEB || is_node());

    // Threads require a target with atomics support.
    assert_eq!(task::has_threads().await, !cfg!(all(target_family = "wasm", not(target_feature = "atomics"))));
}

/// Blocking tasks need threads and panics need unwinding, neither of which is
/// available on a WebAssembly target without thread support.
#[cfg(not(all(target_family = "wasm", feature = "web")))]
mod native {
    use super::*;

    #[tokio::test]
    async fn spawn_blocking() {
        assert_eq!(task::spawn_blocking(|| 42).await.unwrap(), 42);
        assert_eq!(task::spawn_blocking_named("blocking", || 43).await.unwrap(), 43);
        assert_eq!(Handle::current().spawn_blocking_named("blocking", || 44).await.unwrap(), 44);
    }

    #[tokio::test]
    async fn join_set_spawn_blocking_named() {
        let mut set = task::JoinSet::new();
        set.spawn_blocking_named("blocking", || 42);
        assert_eq!(set.join_next().await.unwrap().unwrap(), 42);
    }

    #[tokio::test]
    async fn panicking_task_yields_panic_payload() {
        let err = task::spawn(async { panic!("boom") }).await.unwrap_err();
        assert!(err.is_panic());
        assert_eq!(err.into_panic().downcast_ref::<&'static str>(), Some(&"boom"));
    }
}

wokio::task_local! {
    static GREETING: String;
}

#[cfg_attr(not(all(target_family = "wasm", feature = "web")), tokio::test)]
#[cfg_attr(all(target_family = "wasm", feature = "web"), wasm_bindgen_test)]
async fn yield_now() {
    task::yield_now().await;
    task::yield_now().await;
}

#[cfg_attr(not(all(target_family = "wasm", feature = "web")), tokio::test)]
#[cfg_attr(all(target_family = "wasm", feature = "web"), wasm_bindgen_test)]
async fn task_local() {
    GREETING
        .scope("hello".to_string(), async {
            task::yield_now().await;
            GREETING.with(|g| assert_eq!(g, "hello"));
        })
        .await;
}

#[cfg_attr(not(all(target_family = "wasm", feature = "web")), tokio::test)]
#[cfg_attr(all(target_family = "wasm", feature = "web"), wasm_bindgen_test)]
async fn unconstrained() {
    assert_eq!(task::unconstrained(async { 42 }).await, 42);
}

#[cfg_attr(not(all(target_family = "wasm", feature = "web")), tokio::test)]
#[cfg_attr(all(target_family = "wasm", feature = "web"), wasm_bindgen_test)]
async fn thread_bound_is_send_and_usable_on_home_thread() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<ThreadBound<std::rc::Rc<u32>>>();

    let mut tb = ThreadBound::new(std::rc::Rc::new(vec![1, 2, 3]));
    assert!(ThreadBound::is_usable(&tb));
    assert_eq!(tb.len(), 3);
    std::rc::Rc::make_mut(&mut tb).push(4);
    assert_eq!(**tb, vec![1, 2, 3, 4]);
    assert_eq!(*ThreadBound::into_inner(tb), vec![1, 2, 3, 4]);
}

#[cfg_attr(not(all(target_family = "wasm", feature = "web")), tokio::test)]
#[cfg_attr(all(target_family = "wasm", feature = "web"), wasm_bindgen_test)]
async fn thread_bound_future_can_be_spawned() {
    // A `!Send` future wrapped in `ThreadBound` satisfies the `Send` bound
    // required for spawning on native, and is polled from its home thread.
    let rc = std::rc::Rc::new(7u32);
    let fut = ThreadBound::new(async move { *rc + 1 });
    assert_eq!(task::spawn(fut).await.unwrap(), 8);
}
