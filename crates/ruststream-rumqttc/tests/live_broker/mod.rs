//! What the live tests of the broker examples share: the gate on the stand's addresses, a client
//! id no other run holds, a process that dies without a word, and the wait for a delivery the
//! test did not publish.
//!
//! A live test skips when its address is unset, which keeps `cargo test` usable on a machine with
//! no broker. The same skip in a job that stood a broker up is a lie, because a test that returns
//! before its first assertion reports `ok` like one that ran. Such a job sets
//! `RUSTSTREAM_REQUIRE_LIVE`, and under it every skip becomes a failure naming what it wanted.

#![allow(dead_code)]

use std::error::Error;
use std::fmt::Write;
use std::panic::Location;
use std::path::PathBuf;
use std::process;
use std::thread;
use std::time::Duration;

use ruststream::runtime::App;
use ruststream::testing::{TestApp, TestError};
use ruststream_rumqttc::MqttBroker;

/// The variable a job sets to say it stood a broker up, so skipping past it is a defect.
pub(crate) const REQUIRE_LIVE: &str = "RUSTSTREAM_REQUIRE_LIVE";

/// Whether this run is required to reach a live broker.
fn required() -> bool {
    std::env::var(REQUIRE_LIVE).is_ok_and(|value| !value.is_empty())
}

/// The value of `name`, or `None` to skip the test.
///
/// # Panics
///
/// Panics when [`REQUIRE_LIVE`] is set and `name` is not: a job that stood a broker up and then
/// lost its address is a broken job, and the tests behind it would pass without running.
pub(crate) fn url(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(value) if !value.is_empty() => Some(value),
        _ => {
            assert!(
                !required(),
                "{REQUIRE_LIVE} is set, so this suite must run, but {name} is unset or empty",
            );
            None
        }
    }
}

/// The password listener's address and the password of the stand's user `tester`, or `None` to
/// skip. The stand defines the password, and the run hands it over, so none is written here.
pub(crate) fn auth() -> Option<(String, String)> {
    let url = url("MQTT_TEST_AUTH_URL")?;
    let password = self::url("MQTT_TEST_AUTH_PASSWORD")?;
    Some((url, password))
}

/// The TLS listener's address and the directory of the stand's certificates, or `None` to skip.
pub(crate) fn tls() -> Option<(String, PathBuf)> {
    let url = url("MQTT_TEST_TLS_URL")?;
    let dir = self::url("MQTT_TEST_TLS_DIR")?;
    Some((url, PathBuf::from(dir)))
}

/// A client id this run alone holds: a second connection under one id takes the session over, and
/// other runs use the same stand at the same time.
///
/// The macros and the manual variant of an example run in one process under one name, so the id
/// also says which of them asked: otherwise the second variant inherits the session and the
/// retained messages the first one left.
#[track_caller]
pub(crate) fn client_id(name: &str) -> String {
    let variant = if Location::caller().file().contains("/manual/") {
        "manual-"
    } else {
        ""
    };
    format!("{name}-{variant}{}", process::id())
}

/// Starts the app `build` returns against the stand, then kills it: its runtime is dropped with
/// the connection open, so the server sees the connection close without a `DISCONNECT`, as it
/// does when a process crashes.
///
/// # Errors
///
/// Returns the error the start failed with.
pub(crate) fn crash<A, Build>(build: Build) -> Result<(), Box<dyn Error + Send + Sync>>
where
    A: App<State = ()>,
    Build: FnOnce() -> A + Send + 'static,
{
    // A runtime of its own, on a thread of its own: dropping a runtime inside another one panics.
    thread::spawn(move || -> Result<(), Box<dyn Error + Send + Sync>> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()?;
        let tb = runtime.block_on(TestApp::start_live(build()))?;
        drop(tb);
        drop(runtime);
        Ok(())
    })
    .join()
    .map_err(|_| "the crashing service panicked")?
}

/// Waits until the subscription `name` received at least `count` deliveries.
///
/// For deliveries the test did not publish (a retained message, a session redelivery, a will):
/// the harness does not know they are coming, so it does not wait for them.
///
/// # Errors
///
/// Returns the error [`TestApp::advance`] fails with.
///
/// # Panics
///
/// Panics when they have not arrived after about ten seconds.
pub(crate) async fn expect_received(
    tb: &TestApp<()>,
    name: &str,
    count: usize,
) -> Result<(), TestError> {
    let received = || {
        let broker = tb.broker::<MqttBroker>();
        broker.subscriber(name).received_raw().len()
    };
    wait(tb, || received() >= count).await?;
    let got = received();
    assert!(
        got >= count,
        "subscriber {name:?} received {got} of {count} deliveries"
    );
    Ok(())
}

/// [`expect_received`] for one payload, where how many deliveries come before it is not fixed.
///
/// # Errors
///
/// Returns the error [`TestApp::advance`] fails with.
///
/// # Panics
///
/// Panics when it has not arrived after about ten seconds.
pub(crate) async fn expect_payload(
    tb: &TestApp<()>,
    name: &str,
    payload: &[u8],
) -> Result<(), TestError> {
    let received = || {
        let broker = tb.broker::<MqttBroker>();
        broker.subscriber(name).received_raw()
    };
    let arrived = || received().iter().any(|one| one.as_ref() == payload);
    wait(tb, arrived).await?;
    assert!(
        arrived(),
        "subscriber {name:?} never received {:?}, only {:?}",
        String::from_utf8_lossy(payload),
        received()
    );
    Ok(())
}

/// Lets the stand's time pass until `done`, for about ten seconds at most.
async fn wait(tb: &TestApp<()>, done: impl Fn() -> bool) -> Result<(), TestError> {
    for _ in 0..100 {
        if done() {
            break;
        }
        tb.advance(Duration::from_millis(100)).await?;
    }
    Ok(())
}

/// Every byte of `password` percent-encoded, the most a URL may encode a password.
pub(crate) fn percent_encoded(password: &str) -> String {
    password.bytes().fold(String::new(), |mut encoded, byte| {
        // Writing into a `String` cannot fail.
        let _ = write!(encoded, "%{byte:02X}");
        encoded
    })
}
