//! The service of `examples/mqtt_asyncapi.rs` without the macros: the handlers are named types,
//! the descriptors are mounted with `map_source`, and `main` is written by hand. The tests read
//! the same document.
//!
//! ```text
//! cargo run --example manual_mqtt_asyncapi --features asyncapi -- asyncapi gen
//! cargo test --example manual_mqtt_asyncapi --features asyncapi,testing
//! ```

// A plain build compiles the service; the tests that use it exist only in the test build.
#![cfg_attr(not(test), allow(dead_code, unused_imports))]

use std::env;
use std::future::{Future, ready};
use std::process::ExitCode;
use std::time::Duration;

use ruststream::runtime::cli::run_main;
// The derive and the value a publish transform reads share the name in different namespaces: the
// prelude carries the macro `ruststream::Outgoing`, and this is the type `runtime::Outgoing`.
use ruststream::runtime::{Names, Outgoing, PublishContext};
use ruststream::schemars::JsonSchema;
use ruststream_rumqttc::prelude::*;
use serde::{Deserialize, Serialize};

// --8<-- [start:messages]
/// What every device publishes; a subscription reads it.
#[derive(Debug, Deserialize, Serialize, Outgoing, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
struct Telemetry {
    device: String,
    temperature: f64,
}

/// What the service publishes through its slot when a device runs hot.
#[derive(Debug, Serialize, Outgoing, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
#[outgoing(name = "alerts/overheat")]
struct Alert {
    device: String,
}
// --8<-- [end:messages]

/// The answer to a ping; the request decides where it goes.
#[derive(Debug, Serialize, Outgoing, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
struct Pong {
    device: String,
}

#[derive(OutSlot)]
#[publishes(Alert)]
struct Alerts;

/// Raises an alert through its slot when a device runs hot.
struct Collect;

impl<Entry> Handle<Telemetry, (), Outs<(Entry,)>> for Collect
where
    Entry: OutEntry<Alerts, Wire: Publisher>,
{
    async fn handle(
        &self,
        telemetry: &Telemetry,
        outs: &Outs<(Entry,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        if telemetry.temperature > 30.0 {
            let alert = Alert {
                device: telemetry.device.clone(),
            };
            if let Err(err) = outs.get(Alerts).message(&alert).publish().await {
                tracing::warn!(subscription = "devices/+/telemetry", error = %err, "alert not published");
                // The session is persistent, so the server keeps the unacknowledged reading and
                // sends it again when the session resumes. On a clean start it would be lost.
                return Err(HandlerOutcome::retry());
            }
        }
        Ok(())
    }
}

/// Answers a ping with the device it came from.
struct Answer;

impl Handle<Telemetry, Pong> for Answer {
    fn handle(
        &self,
        ping: &Telemetry,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<Pong, HandlerOutcome>> {
        ready(Ok(Pong {
            device: ping.device.clone(),
        }))
    }
}

// --8<-- [start:operations]
/// The fleet, read at `QoS` 2 as a member of `workers`.
fn fleet() -> MqttFilter {
    MqttFilter::new("devices/+/telemetry")
        .qos(Qos::ExactlyOnce)
        .shared("workers")
}
// --8<-- [end:operations]

// --8<-- [start:replies]
/// Answers on the topic the request names in its response topic, the `reply-to` header, with the
/// request's correlation data.
#[derive(Clone, Copy)]
struct ToResponseTopic;

impl<C, Options> PublishTransform<ForReply<C>, Options> for ToResponseTopic {
    type Destination = Names;

    fn apply(
        &self,
        out: &mut Outgoing<'_>,
        _options: &mut Option<Options>,
        cx: &PublishContext<'_, C>,
    ) {
        if let Some(topic) = cx.headers().reply_to() {
            out.set_name(topic.to_owned());
        }
        if let Some(id) = cx.headers().correlation_id() {
            out.headers_mut().insert("correlation-id", id.to_owned());
        }
    }
}
// --8<-- [end:replies]

// --8<-- [start:server]
/// The production server, with a persistent session and a last will.
fn broker(password: &str) -> MqttBroker {
    MqttBroker::new("mqtt://mqtt.internal:1883", "telemetry-svc")
        .credentials("telemetry-svc", password)
        .keep_alive(Duration::from_secs(30))
        .clean_start(false)
        .session_expiry(Duration::from_hours(1))
        .last_will(
            "devices/svc/status",
            b"offline".to_vec(),
            Qos::AtLeastOnce,
            true,
        )
}
// --8<-- [end:server]

// --8<-- [start:app]
fn service(broker: MqttBroker) -> impl App<State = ()> {
    // A request without a response topic is answered on `devices/dev42/pong`.
    let answer = subscriber("devices/dev42/ping", Answer)
        .map_source(|_| MqttTopic::new("devices/dev42/ping"));
    RustStream::new(AppInfo::new("telemetry", "1.0.0")).with_broker_labeled("mqtt", broker, |b| {
        b.include(
            subscriber("devices/+/telemetry", Collect)
                .build()
                .map_source(|_| fleet()),
        )
        .out(Alerts, Publish::default().retain(true))
        .out_retry(Publish::default())
        .to("devices/retry/telemetry")
        .include(answer.reply().to("devices/dev42/pong").build())
        .out_reply(Publish::default())
        .transform(ToResponseTopic)
    })
}

fn app() -> impl App<State = ()> {
    let password = env::var("MQTT_PASSWORD").unwrap_or_default();
    service(broker(&password))
}
// --8<-- [end:app]

// What `#[ruststream::app]` writes: the command line on a multi-threaded Tokio runtime.
fn main() -> ExitCode {
    run_main(app)
}

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::hash::{BuildHasher, Hasher, RandomState};

    use ruststream::asyncapi::build_spec;
    #[cfg(feature = "testing")]
    use ruststream::runtime::{Outgoing, Reads, SlotContext};
    #[cfg(feature = "testing")]
    use ruststream::testing::TestApp;
    #[cfg(feature = "testing")]
    use ruststream_rumqttc::prelude::*;
    use serde_json::{Value, json};

    #[cfg(feature = "testing")]
    use super::{Alerts, Collect, Telemetry, fleet};
    use super::{broker, service};

    /// A secret made up at run time, so none is written into the source.
    fn made_up_secret() -> String {
        RandomState::new().build_hasher().finish().to_string()
    }

    fn document(password: &str) -> Result<Value, Box<dyn Error>> {
        Ok(serde_json::from_str(
            &build_spec(&service(broker(password))).to_json()?,
        )?)
    }

    #[cfg(feature = "testing")]
    #[tokio::test]
    async fn the_answer_carries_the_requests_correlation_data() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(service(broker(&made_up_secret()))).await?;
        let mut request = HeaderMap::new();
        request.insert("reply-to", "consoles/c1/responses");
        request.insert("correlation-id", "q-17");

        tb.broker::<MqttBroker>()
            .message(&Telemetry {
                device: "dev42".to_owned(),
                temperature: 21.5,
            })
            .with_headers(request)
            .to("devices/dev42/ping")
            .publish()
            .await?;

        tb.broker::<MqttBroker>()
            .published::<Value>("consoles/c1/responses")
            .assert_called_once()
            .with_header("correlation-id", "q-17");
        tb.shutdown().await?;
        Ok(())
    }

    /// Gives every alert a header MQTT cannot carry, so the publisher refuses the publish.
    #[cfg(feature = "testing")]
    #[derive(Clone, Copy)]
    struct Unsendable;

    #[cfg(feature = "testing")]
    impl<Options> PublishTransform<ForSlot, Options> for Unsendable {
        type Destination = Reads;

        fn apply(
            &self,
            out: &mut Outgoing<'_>,
            _options: &mut Option<Options>,
            _cx: &SlotContext<'_>,
        ) {
            out.headers_mut().insert("x-raw", vec![0xff]);
        }
    }

    #[cfg(feature = "testing")]
    #[tokio::test]
    async fn an_unpublished_alert_leaves_the_reading_with_the_server() -> Result<(), Box<dyn Error>>
    {
        let app = RustStream::new(AppInfo::new("telemetry", "1.0.0")).with_broker(
            broker(&made_up_secret()),
            |b| {
                b.include(
                    subscriber("devices/+/telemetry", Collect)
                        .build()
                        .map_source(|_| fleet()),
                )
                .out(Alerts, Publish::default())
                .transform(Unsendable)
                .out_retry(Publish::default())
                .to("devices/retry/telemetry")
            },
        );
        let tb = TestApp::start(app).await?;

        tb.broker::<MqttBroker>()
            .message(&Telemetry {
                device: "dev42".to_owned(),
                temperature: 31.5,
            })
            .to("devices/dev42/telemetry")
            .publish()
            .await?;

        tb.broker::<MqttBroker>()
            .subscriber("devices/+/telemetry")
            .assert_called_once()
            .settled(HandlerOutcome::retry());
        tb.broker::<MqttBroker>()
            .published::<Value>("devices/retry/telemetry")
            .assert_not_called();
        tb.shutdown().await?;
        Ok(())
    }

    #[test]
    fn every_part_of_the_document_speaks_mqtt() -> Result<(), Box<dyn Error>> {
        let spec = document(&made_up_secret())?;

        for bindings in [
            &spec["servers"]["mqtt"]["bindings"],
            &spec["operations"]["receive_devices___telemetry"]["bindings"],
            &spec["components"]["messages"]["Telemetry"]["bindings"],
        ] {
            assert_eq!(bindings["mqtt"]["bindingVersion"], "0.2.0", "{bindings}");
        }
        Ok(())
    }

    #[test]
    fn the_server_reports_the_session_the_client_opens() -> Result<(), Box<dyn Error>> {
        let spec = document(&made_up_secret())?;
        let server = &spec["servers"]["mqtt"];

        assert_eq!(server["host"], "mqtt.internal:1883");
        assert_eq!(server["protocol"], "mqtt");
        assert_eq!(server["protocolVersion"], "5");
        assert_eq!(
            server["bindings"]["mqtt"],
            json!({
                "bindingVersion": "0.2.0",
                "clientId": "telemetry-svc",
                "cleanSession": false,
                "keepAlive": 30,
                "sessionExpiryInterval": 3600,
                "maximumPacketSize": 1_048_576,
                "lastWill": { "topic": "devices/svc/status", "qos": 1, "retain": true },
            })
        );
        Ok(())
    }

    #[test]
    fn the_document_carries_no_credential() -> Result<(), Box<dyn Error>> {
        let password = made_up_secret();
        let text = document(&password)?.to_string();

        assert!(!text.contains(&password), "{text}");
        assert!(
            !text.contains("offline"),
            "the will's payload stays out: {text}"
        );
        Ok(())
    }

    #[test]
    fn each_operation_reports_its_quality_of_service() -> Result<(), Box<dyn Error>> {
        let spec = document(&made_up_secret())?;
        let operations = &spec["operations"];

        assert_eq!(
            operations["receive_devices___telemetry"]["bindings"]["mqtt"],
            json!({ "bindingVersion": "0.2.0", "qos": 2 })
        );
        assert_eq!(
            operations["send_devices___telemetry_alerts_overheat"]["bindings"]["mqtt"],
            json!({ "bindingVersion": "0.2.0", "qos": 1, "retain": true })
        );
        Ok(())
    }

    #[test]
    fn each_message_reports_the_properties_it_rides() -> Result<(), Box<dyn Error>> {
        let spec = document(&made_up_secret())?;
        let messages = &spec["components"]["messages"];

        let read = &messages["Telemetry"]["bindings"]["mqtt"];
        assert_eq!(read["correlationData"]["type"], "string");
        assert_eq!(read["responseTopic"]["type"], "string");
        for published in ["Alert", "Pong"] {
            let binding = &messages[published]["bindings"]["mqtt"];
            assert_eq!(binding["correlationData"]["type"], "string", "{published}");
            assert!(binding["responseTopic"].is_null(), "{published}: {binding}");
        }
        Ok(())
    }

    #[test]
    fn a_reply_named_per_request_points_at_the_response_topic() -> Result<(), Box<dyn Error>> {
        let spec = document(&made_up_secret())?;

        assert_eq!(
            spec["operations"]["receive_devices_dev42_ping"]["reply"]["address"]["location"],
            "$message.header#/reply-to"
        );
        Ok(())
    }
}
