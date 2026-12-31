//! [`MqttPublisher`], its [`MqttPublish`] policy, and the per-message settings.

// Without the `testing` feature a link has one variant, so a `match` on it has a single arm; the
// match stays so that the in-process arm has its place when the feature is on.
#![cfg_attr(
    not(feature = "testing"),
    allow(clippy::infallible_destructuring_match)
)]

use std::fmt;
use std::future::{Future, ready};

use rumqttc::v5::mqttbytes::valid_topic;
use rumqttc::v5::{ClientError, Request};
#[cfg(feature = "asyncapi")]
use ruststream::asyncapi::Bindings;
use ruststream::runtime::{PublishBuilder, PublishSink};
use ruststream::{
    BytesMut, OutgoingMessage, PairError, PublishMessageError, PublishOutcome, PublishPolicy,
    Publisher, Take,
};

#[cfg(feature = "asyncapi")]
use crate::asyncapi;
use crate::broker::{ConnectedMqttBroker, CoreCell, Link};
use crate::error::MqttError;
use crate::filter::Qos;
use crate::message::{is_mqtt_text, to_wire_properties};

/// Refuses a topic no server takes, before any I/O.
///
/// The client's send-path error cannot say why a request failed, so the topic is validated here; a
/// remaining failure unambiguously means the connection is gone. The client passes an empty topic
/// through, and a server answers that packet by closing the session, which would take every other
/// message in flight with it.
pub(crate) fn check_topic(topic: &str) -> Result<(), MqttError> {
    let reason = if topic.is_empty() {
        "an MQTT topic must not be empty"
    } else if !valid_topic(topic) {
        "not a valid MQTT topic (wildcards are subscribe-only)"
    } else if !is_mqtt_text(topic) {
        "not a valid MQTT topic (it carries a control character or a Unicode non-character)"
    } else {
        return Ok(());
    };
    Err(MqttError::Publish {
        topic: topic.to_owned(),
        reason: reason.to_owned(),
    })
}

/// The single send path: every publishing form resolves to a `QoS` and a retain flag, and the
/// wire work happens here once.
///
/// A refusal hands the message back. Every check runs before the payload leaves the message, and
/// a client whose event loop has gone returns the PUBLISH packet it could not queue, whose payload
/// is still the buffer this call froze; only a payload something else came to share stays behind.
async fn send<'msg>(
    cell: &CoreCell,
    qos: Qos,
    retain: bool,
    msg: OutgoingMessage<'msg, BytesMut>,
) -> PublishOutcome<'msg, MqttError, Take> {
    let checked = cell.get().ok_or(MqttError::NotConnected).and_then(|core| {
        core.shared.ensure_open()?;
        check_topic(msg.name())?;
        Ok((core, to_wire_properties(&msg)?))
    });
    let (core, properties) = match checked {
        Ok(checked) => checked,
        Err(error) => return Err(PublishMessageError::with_message(error, msg)),
    };
    let (topic, payload, headers) = msg.into_parts();
    let payload = payload.freeze();
    let client = match &core.link {
        Link::Wire(client) => client,
        #[cfg(feature = "testing")]
        Link::InProcess(bus) => {
            bus.publish(&core.shared, topic, qos, retain, payload, properties);
            return Ok(());
        }
    };
    let outcome = match properties {
        Some(properties) => {
            client
                .publish_bytes_with_properties(topic, qos.to_client(), retain, payload, properties)
                .await
        }
        None => {
            client
                .publish_bytes(topic, qos.to_client(), retain, payload)
                .await
        }
    };
    outcome.map_err(|refused| {
        let error = MqttError::Publish {
            topic: topic.to_owned(),
            reason: "the mqtt connection task has shut down".to_owned(),
        };
        match unsent_payload(refused) {
            Some(payload) => PublishMessageError::with_message(
                error,
                OutgoingMessage::assembled(topic, payload, headers),
            ),
            None => PublishMessageError::new(error),
        }
    })
}

/// The payload of the PUBLISH packet a client could not queue, as the buffer it was frozen from.
fn unsent_payload(refused: ClientError) -> Option<BytesMut> {
    match refused {
        ClientError::Request(Request::Publish(publish))
        | ClientError::TryRequest(Request::Publish(publish)) => publish.payload.try_into_mut().ok(),
        ClientError::Request(_) | ClientError::TryRequest(_) => None,
    }
}

/// Publishes messages to MQTT topics through the shared connection.
///
/// The publish is queued into the client session, so `Ok` means "owned by the session", not
/// "broker confirmed". For `QoS` 1/2 the client keeps the message until the broker acknowledges
/// it, across reconnects: a resumed session retransmits it, and a new session sends it again,
/// where it may arrive twice. Buildable before `connect` and usable until `shutdown`; afterwards
/// every publish reports [`MqttError::NotConnected`].
///
/// A refused publish hands its message back: the error's
/// [`into_message`](ruststream::PublishMessageError::into_message) returns the topic, payload
/// and headers as they were published, so a service can send them again or set them aside.
///
/// Headers are sent as MQTT 5 user properties, so non-Rust peers see plain MQTT messages. The
/// `content-type`, `reply-to` and `correlation-id` headers take the matching first-class
/// properties (content type, response topic, correlation data), in both directions, and a
/// message with no headers carries no properties at all. A textual content type
/// (`application/json`, any `text/` subtype, any `+json` vendor type) sets the payload format
/// indicator to 1, and every other one to 0. A header name or value that is not text an MQTT
/// string carries refuses the publish with [`MqttError::Publish`]; the correlation data is binary
/// on the wire and takes any bytes.
///
/// # Examples
///
/// Nothing writes the media type for a service: a reply, a deferred retry copy and a plain
/// publish carry the headers something put on them. A service whose peers read the content type
/// property sets it once at the mount site, through a publish transform over the position:
///
/// ```
/// # mod demo {
/// use ruststream::runtime::{Outgoing, Reads};
/// use ruststream_rumqttc::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// /// States the media type of every message this position sends, which is what fills the content
/// /// type property and decides the payload format indicator. It reads nothing about the delivery,
/// /// so it is generic over the position and mounts on any of them.
/// #[derive(Clone, Copy)]
/// struct Json;
///
/// impl<K: ContextKind, Options> PublishTransform<K, Options> for Json {
///     type Destination = Reads;
///
///     fn apply(&self, out: &mut Outgoing<'_>, _options: &mut Option<Options>, _cx: &K::View<'_>) {
///         out.headers_mut().insert("content-type", "application/json");
///     }
/// }
///
/// #[derive(Deserialize)]
/// struct Telemetry {
///     device: String,
///     temperature: f64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "devices/state")]
/// struct DeviceState {
///     device: String,
///     hot: bool,
/// }
///
/// #[subscriber(MqttFilter::new("devices/+/telemetry"), reply)]
/// async fn track(telemetry: &Telemetry) -> DeviceState {
///     DeviceState { device: telemetry.device.clone(), hot: telemetry.temperature > 30.0 }
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("states", "0.1.0")).with_broker(
///         MqttBroker::new("mqtt://localhost:1883", "states-svc"),
///         |b| {
///             // Every reply now carries the content type property and the payload format
///             // indicator 1, so a peer reads the body as UTF-8 JSON.
///             b.include(track)
///                 .out_reply(Publish::default())
///                 .transform(Json)
///                 .out_retry(Publish::default())
///                 .to("devices/retry/telemetry")
///         },
///     )
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Clone)]
pub struct MqttPublisher {
    cell: CoreCell,
    qos: Qos,
    retain: bool,
}

impl fmt::Debug for MqttPublisher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MqttPublisher")
            .field("qos", &self.qos)
            .field("retain", &self.retain)
            .finish_non_exhaustive()
    }
}

impl MqttPublisher {
    pub(crate) fn new(cell: CoreCell, qos: Qos, retain: bool) -> Self {
        Self { cell, qos, retain }
    }
}

impl Publisher for MqttPublisher {
    /// The client keeps the payload: a PUBLISH packet is queued into the session, which holds
    /// the `Bytes` until the broker acknowledges it.
    type Payload = Take;

    type Error = MqttError;
    type Options = MqttPublishOptions;

    async fn publish<'msg>(
        &self,
        msg: OutgoingMessage<'msg, BytesMut>,
        options: Option<&Self::Options>,
    ) -> PublishOutcome<'msg, MqttError, Take> {
        let (qos, retain) = MqttPublishOptions::resolve(options, self.qos, self.retain);
        send(&self.cell, qos, retain, msg).await
    }
}

/// The two arguments MQTT carries on every PUBLISH packet, as one message asked for them.
///
/// This is [`Publisher::Options`] for every publisher this crate hands out. An argument left
/// unset keeps what the [`MqttPublish`] policy fixed at the mount site, so a call carries only
/// what it changed, and a path with no call site at all - a reply, the runtime's deferred
/// redelivery - carries nothing and publishes entirely under the policy.
///
/// A service writes [the steps](MqttPublishSteps) rather than this type; it is named in a test
/// asserting what a publish carried (`with_options`) and in the
/// `Out<impl Publisher<Options = MqttPublishOptions>, Marker>` bound of a handler body that takes
/// one.
///
/// # Examples
///
/// ```
/// # #[cfg(feature = "testing")]
/// # mod demo {
/// use std::error::Error;
///
/// use ruststream::testing::TestApp;
/// use ruststream_rumqttc::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize, Serialize, Outgoing)]
/// struct Telemetry {
///     temperature: f64,
/// }
///
/// #[derive(Outgoing, Serialized)]
/// #[outgoing(name = "devices/dev42/state")]
/// struct DeviceState(Vec<u8>);
///
/// #[derive(OutSlot)]
/// #[publishes(DeviceState)]
/// struct States;
///
/// #[subscriber("devices/dev42/telemetry")]
/// async fn announce(
///     telemetry: &Telemetry,
///     Out(states): Out<impl Publisher<Options = MqttPublishOptions>, States>,
/// ) -> HandlerOutcome {
///     let state: &[u8] = if telemetry.temperature > 30.0 { b"hot" } else { b"ok" };
///     if states.message(&DeviceState(state.to_vec())).retain(true).publish().await.is_err() {
///         // A late copy would overwrite a newer state, and the next reading replaces this one.
///         return HandlerOutcome::drop();
///     }
///     HandlerOutcome::ack()
/// }
///
/// pub fn app() -> impl App {
///     RustStream::new(AppInfo::new("states", "0.1.0")).with_broker(
///         MqttBroker::new("mqtt://localhost:1883", "states-svc"),
///         |b| {
///             b.include(announce).out(States, Publish::default())
///         },
///     )
/// }
///
/// pub async fn the_state_is_published_retained() -> Result<(), Box<dyn Error>> {
///     let tb = TestApp::start(app()).await?;
///
///     tb.broker::<MqttBroker>()
///         .message(&Telemetry { temperature: 31.5 })
///         .to("devices/dev42/telemetry")
///         .publish()
///         .await?;
///
///     tb.out::<States>()
///         .assert_called_once()
///         .with_raw(b"hot")
///         .with_options(&MqttPublishOptions::default().retain(true));
///     tb.shutdown().await?;
///     Ok(())
/// }
/// # }
/// # #[cfg(feature = "testing")]
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// #     tokio::runtime::Builder::new_multi_thread()
/// #         .enable_all()
/// #         .build()?
/// #         .block_on(demo::the_state_is_published_retained())
/// # }
/// # #[cfg(not(feature = "testing"))]
/// # fn main() {}
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[must_use]
pub struct MqttPublishOptions {
    qos: Option<Qos>,
    retain: Option<bool>,
}

impl MqttPublishOptions {
    /// Sends this one message at `qos` instead of the policy's.
    pub const fn qos(mut self, qos: Qos) -> Self {
        self.qos = Some(qos);
        self
    }

    /// Sends this one message retained (or explicitly not retained), whatever the policy declares.
    ///
    /// A retained message is the last one the broker keeps per topic and hands to each new
    /// subscriber on a matching filter; publishing an empty payload retained clears it.
    pub const fn retain(mut self, retain: bool) -> Self {
        self.retain = Some(retain);
        self
    }

    /// Resolves one call's arguments over the defaults its publisher was paired with.
    pub(crate) fn resolve(options: Option<&Self>, qos: Qos, retain: bool) -> (Qos, bool) {
        let options = options.copied().unwrap_or_default();
        (options.qos.unwrap_or(qos), options.retain.unwrap_or(retain))
    }
}

/// The per-message steps of an MQTT publish, on the publish builder itself.
///
/// Both arguments MQTT carries on a PUBLISH packet are reopened at the call site:
/// `out.message(&state).retain(true).publish()`. The steps sit on the builder rather than
/// wrapping the publisher, so the publish still leaves through the mount site's own entry - with
/// the codec that entry named, and attributed to the slot it belongs to.
///
/// The bound is on the sink's [options type](Publisher::Options), so these steps appear on a
/// builder over an MQTT publisher and on no other broker's. A handler body that takes one imports
/// this crate's prelude and bounds its slot with
/// `Out<impl Publisher<Options = MqttPublishOptions>, Marker>`; everywhere else - a startup hook,
/// a test - the steps are already there on the builder the publisher hands out.
///
/// # Examples
///
/// ```
/// # mod demo {
/// use ruststream::runtime::PublishError;
/// use ruststream_rumqttc::MqttError;
/// use ruststream_rumqttc::prelude::*;
/// use serde::Deserialize;
///
/// #[derive(Deserialize)]
/// struct Telemetry {
///     device: String,
///     temperature: f64,
/// }
///
/// /// An MQTT state is bytes on the wire rather than an encoded model, so the type carries its own
/// /// bytes and no codec runs on them; the `{device}` segment becomes a setter the call fills in.
/// #[derive(Outgoing, Serialized)]
/// #[outgoing(name = "devices/{device}/state")]
/// struct DeviceState(Vec<u8>);
///
/// #[derive(OutSlot)]
/// #[publishes(DeviceState)]
/// struct States;
///
/// /// The reading is one of many; the state it puts the device in is what a service joining later
/// /// must see. So the state is published retained, and only the state.
/// #[subscriber(MqttFilter::new("devices/+/telemetry").qos(Qos::AtLeastOnce))]
/// async fn announce_state(
///     telemetry: &Telemetry,
///     Out(states): Out<impl Publisher<Options = MqttPublishOptions>, States>,
/// ) -> HandlerOutcome {
///     let state = if telemetry.temperature > 30.0 { "hot" } else { "ok" };
///     if states
///         .message(&DeviceState(state.as_bytes().to_vec()))
///         .retain(true)
///         .to()
///         .device(&telemetry.device)
///         .publish()
///         .await
///         .is_err()
///     {
///         // A late copy would overwrite a newer state, and the next reading replaces this one.
///         return HandlerOutcome::drop();
///     }
///     HandlerOutcome::ack()
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("retained", "0.1.0")).with_broker(
///         MqttBroker::new("mqtt://localhost:1883", "retained-example"),
///         |b| {
///             // The policy publishes plain; this one announcement is retained and exactly once,
///             // so a subscriber that joins later still sees the device online. The hook runs once
///             // the broker is connected, so the announcement cannot race it.
///             b.after_startup(
///                 Publish::default(),
///                 async move |publisher| -> Result<(), PublishError<MqttError>> {
///                     publisher
///                         .message(&DeviceState(b"online".to_vec()))
///                         .retain(true)
///                         .qos(Qos::ExactlyOnce)
///                         .to()
///                         .device("dev42")
///                         .publish()
///                         .await
///                 },
///             )
///             // The mount site fixes what every publish through the slot takes; the handler's
///             // step is what one message changes.
///             .include(announce_state)
///             .out(States, Publish::default().qos(Qos::AtLeastOnce))
///             // A filter names no single topic, so the mount names where a retry copy would go.
///             .out_retry(Publish::default())
///             .to("devices/retry/telemetry")
///         },
///     )
/// }
/// # }
/// # fn main() {}
/// ```
pub trait MqttPublishSteps {
    /// Sends this one message at `qos` instead of the publisher's own.
    #[must_use]
    fn qos(self, qos: Qos) -> Self;

    /// Sends this one message retained (or explicitly not retained), whatever the publisher's
    /// policy declares.
    #[must_use]
    fn retain(self, retain: bool) -> Self;
}

impl<Sink, Body, Enc, Hdrs, Dest> MqttPublishSteps for PublishBuilder<Sink, Body, Enc, Hdrs, Dest>
where
    Sink: PublishSink<Options = MqttPublishOptions>,
{
    fn qos(mut self, qos: Qos) -> Self {
        self.options_mut()
            .get_or_insert_with(MqttPublishOptions::default)
            .qos = Some(qos);
        self
    }

    fn retain(mut self, retain: bool) -> Self {
        self.options_mut()
            .get_or_insert_with(MqttPublishOptions::default)
            .retain = Some(retain);
        self
    }
}

/// The publish policy for [`MqttPublisher`]: quality of service and the retain flag as pure
/// declaration, paired with the connected broker by the runtime after `connect`.
///
/// # Examples
///
/// ```
/// # mod demo {
/// use ruststream_rumqttc::{MqttBroker, MqttFilter, MqttPublish, Qos};
/// use ruststream::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize)]
/// struct Telemetry {
///     device: String,
///     temperature: f64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "devices/state")]
/// struct DeviceState {
///     device: String,
///     hot: bool,
/// }
///
/// #[subscriber(MqttFilter::new("devices/+/telemetry"), reply)]
/// async fn track(telemetry: &Telemetry) -> DeviceState {
///     DeviceState { device: telemetry.device.clone(), hot: telemetry.temperature > 30.0 }
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("states", "0.1.0")).with_broker(
///         MqttBroker::new("mqtt://localhost:1883", "states-svc"),
///         |b| {
///             // Every reply is retained, so a dashboard that starts later reads the last state.
///             b.include(track)
///                 .out_reply(MqttPublish::default().qos(Qos::ExactlyOnce).retain(true))
///                 .out_retry(MqttPublish::default())
///                 .to("devices/retry/telemetry")
///         },
///     )
/// }
/// # }
/// # fn main() {}
/// ```
#[derive(Debug, Clone, Copy, Default)]
#[must_use]
pub struct MqttPublish {
    qos: Qos,
    retain: bool,
}

impl MqttPublish {
    /// Sets the delivery quality of service. Defaults to [`Qos::AtLeastOnce`].
    pub fn qos(mut self, qos: Qos) -> Self {
        self.qos = qos;
        self
    }

    /// Publishes messages as retained: the broker keeps the last one per topic and hands it
    /// to new (non-shared) subscribers.
    pub fn retain(mut self, retain: bool) -> Self {
        self.retain = retain;
        self
    }
}

impl MqttPublish {
    pub(crate) fn into_publisher(self, cell: CoreCell) -> MqttPublisher {
        MqttPublisher::new(cell, self.qos, self.retain)
    }
}

impl PublishPolicy<ConnectedMqttBroker> for MqttPublish {
    type Live = MqttPublisher;

    fn pair(
        self,
        connected: &ConnectedMqttBroker,
    ) -> impl Future<Output = Result<Self::Live, PairError>> {
        ready(Ok(connected.publisher_with(self)))
    }

    /// What every packet this policy sends carries: the quality of service and the retain flag,
    /// which the `mqtt` binding puts on the operation.
    #[cfg(feature = "asyncapi")]
    fn operation_bindings(&self, _channel: &str) -> Bindings {
        asyncapi::send_operation(self.qos, self.retain)
    }

    /// The MQTT 5 properties every message this policy sends is mapped through.
    ///
    /// The destination the mount site resolved is not read here, nor on the operation: the `mqtt`
    /// binding has no field that names one. The Response Topic property is the requester's to
    /// set, so a message a service sends describes none, and where a reply goes is the
    /// operation's `reply` object.
    #[cfg(feature = "asyncapi")]
    fn message_bindings(&self, _channel: &str) -> Bindings {
        asyncapi::publish_message()
    }

    /// The crate answers a request through the Response Topic property, which arrives as the
    /// `reply-to` header, so that is where a client reads the address of its answer.
    #[cfg(feature = "asyncapi")]
    fn reply_address_location(&self) -> Option<&'static str> {
        Some(asyncapi::REPLY_ADDRESS_LOCATION)
    }
}

#[cfg(test)]
mod tests {
    use rumqttc::v5::mqttbytes::QoS;
    use rumqttc::v5::mqttbytes::v5::Publish;
    use ruststream::runtime::PublishExt;
    use ruststream::{Outgoing, Serialized};

    use super::*;
    use crate::broker::MqttBroker;

    /// A topic a server would close the connection on is refused before the packet is queued.
    #[test]
    fn a_topic_with_a_control_character_is_refused() {
        assert!(check_topic("devices/a\nb").is_err());
        assert!(check_topic("devices/\u{fdd0}").is_err());
        assert!(check_topic("devices/zürich").is_ok());
    }

    /// The packet is made of the buffer the publish wrote, not of a copy of it, and a client
    /// that cannot queue the packet gives that same buffer back for the refusal to return.
    #[test]
    fn a_refused_packet_gives_back_the_buffer_that_was_handed_in() {
        let body = BytesMut::from(&br#"{"id":7}"#[..]);
        let written_at = body.as_ptr();
        let packet = Publish::new("orders", QoS::AtLeastOnce, body.freeze(), None);

        let unsent = unsent_payload(ClientError::Request(Request::Publish(packet)))
            .expect("the refused packet still owns the only handle to its payload");

        assert_eq!(
            unsent.as_ptr(),
            written_at,
            "the refusal must return the buffer the publish wrote, not a copy of it",
        );
        assert_eq!(&unsent[..], br#"{"id":7}"#);
    }

    /// A payload something else shares cannot become a buffer again, so the refusal carries none.
    #[test]
    fn a_shared_payload_stays_with_its_other_owner() {
        let payload = BytesMut::from(&b"shared"[..]).freeze();
        let packet = Publish::new("orders", QoS::AtLeastOnce, payload.clone(), None);

        assert!(unsent_payload(ClientError::TryRequest(Request::Publish(packet))).is_none());
        assert_eq!(&payload[..], b"shared", "the other owner keeps the bytes");
    }

    fn publisher() -> MqttPublisher {
        MqttBroker::new("mqtt://localhost:1883", "arguments").publisher()
    }

    /// A payload that carries its own bytes, so a builder can be assembled without a codec in
    /// the picture: what these tests read is the options the steps wrote, not an encoding.
    #[derive(Outgoing, Serialized)]
    #[outgoing(name = "devices/dev42/state")]
    struct DeviceState(Vec<u8>);

    fn state() -> DeviceState {
        DeviceState(b"online".to_vec())
    }

    #[test]
    fn a_call_that_names_nothing_publishes_entirely_under_the_policy() {
        assert_eq!(
            MqttPublishOptions::resolve(None, Qos::AtLeastOnce, false),
            (Qos::AtLeastOnce, false),
            "a reply and a deferred redelivery arrive here with no call site at all"
        );
    }

    #[test]
    fn a_named_argument_wins_and_an_unnamed_one_keeps_the_policy_value() {
        let options = MqttPublishOptions::default().retain(true);
        assert_eq!(
            MqttPublishOptions::resolve(Some(&options), Qos::ExactlyOnce, false),
            (Qos::ExactlyOnce, true),
            "the quality of service the call left alone is still the policy's"
        );
    }

    #[test]
    fn the_steps_compose_in_either_order() {
        let publisher = publisher();
        let state = state();
        let expected = MqttPublishOptions::default()
            .qos(Qos::ExactlyOnce)
            .retain(true);

        let mut forward = publisher.message(&state).qos(Qos::ExactlyOnce).retain(true);
        assert_eq!(*forward.options_mut(), Some(expected));

        let mut reversed = publisher.message(&state).retain(true).qos(Qos::ExactlyOnce);
        assert_eq!(*reversed.options_mut(), Some(expected));
    }

    #[test]
    fn a_builder_no_step_touched_carries_no_options() {
        let publisher = publisher();
        let state = state();
        let mut plain = publisher.message(&state);
        assert_eq!(
            *plain.options_mut(),
            None,
            "nothing to resolve means the policy is the whole answer"
        );
    }

    #[tokio::test]
    #[allow(deprecated)] // The subject is `Publisher::publish`, the trait method itself.
    async fn a_publish_before_connect_reports_the_missing_connection() {
        let publisher = publisher();
        let msg = OutgoingMessage::new("devices/dev42/state", b"online".as_slice());
        let error = publisher
            .publish(msg, Some(&MqttPublishOptions::default().retain(true)))
            .await
            .expect_err("nothing is connected yet");
        assert!(matches!(error.error(), MqttError::NotConnected));
    }
}
