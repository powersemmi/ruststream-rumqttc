// The harness macros generate the group module, its items and the paths between them, and a
// benchmark function takes its setup value by value because the harness owns the drop; the
// crate's lints are written for the library surface, not for generated benchmark scaffolding.
// The generated measured section holds the harness's perf lock until it ends, on purpose.
#![allow(
    missing_docs,
    unused_qualifications,
    unreachable_pub,
    clippy::must_use_candidate,
    clippy::needless_pass_by_value,
    clippy::significant_drop_tightening
)]
//! Replying: a delivery at `QoS` 1 is decoded and acknowledged, and the value the handler returns
//! is encoded and handed to this crate's publisher under its default policy, which sends the
//! PUBLISH to the topic the reply type declares.

mod common;

use std::hint::black_box;

use common::{Latch, MESSAGES, Order, Pending};
use gungraun::{library_benchmark, library_benchmark_group, main};
use ruststream_rumqttc::prelude::*;
use serde::Serialize;

/// A reply with a destination of its own: the mount site adds nothing to it.
#[derive(Debug, Serialize, Outgoing)]
#[outgoing(name = "bench/confirmations")]
struct Confirmation {
    id: u64,
}

#[subscriber(MqttTopic::new("bench/orders").qos(Qos::AtLeastOnce), reply)]
async fn confirm(order: &Order, ctx: &mut Context<'_, (), Latch>) -> Confirmation {
    ctx.state().arrived();
    Confirmation {
        id: black_box(order.id),
    }
}

fn app(messages: usize) -> Pending {
    common::pending(messages, |b| b.include(confirm))
}

// The allocations are the client's as much as the crate's, and a few of them move with how the
// socket's reads split, so the floor is the highest count of three runs plus one percent, stated
// over a thousand deliveries.
#[library_benchmark]
#[bench::first(args = (app(1)), config = common::config_every(10_295, 1_000, 73, 1))]
#[bench::base(args = (app(MESSAGES)), config = common::config_every(10_295, 1_000, 73, MESSAGES))]
#[bench::twice(args = (app(2 * MESSAGES)), config = common::config_every(10_295, 1_000, 73, 2 * MESSAGES))]
fn service(app: Pending) {
    common::start_and_drain(app);
}

library_benchmark_group!(name = reply_group; benchmarks = service);
main!(library_benchmark_groups = reply_group);
