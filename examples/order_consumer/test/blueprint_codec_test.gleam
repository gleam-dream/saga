//// One JSON Blueprint codec serves a saga checkpoint codec through
//// `codec.new`, which takes the two conversions of text.

import gleam/result
import gleam/time/duration
import json/blueprint/codec as blueprint
import json/blueprint/value
import saga
import saga/codec
import saga/durable
import saga/execution
import saga/storage/memory

pub type Order {
  Order(id: String, quantity: Int)
}

fn order_blueprint() -> blueprint.Codec(Order) {
  use <- blueprint.record
  use id <- blueprint.field("id", blueprint.string(), get: fn(o: Order) { o.id })
  use quantity <- blueprint.field(
    "quantity",
    blueprint.int(),
    get: fn(o: Order) { o.quantity },
  )
  blueprint.build(fn(row) { Order(id: id(row), quantity: quantity(row)) })
}

fn order_codec() -> codec.Codec(Order) {
  codec.new(
    "order-1",
    fn(order) {
      blueprint.encode_json(order_blueprint(), order)
      |> result.map_error(blueprint.describe_encode_error)
    },
    fn(text) {
      blueprint.decode_json_with_limits(
        order_blueprint(),
        text,
        value.unlimited(),
      )
      |> result.map_error(blueprint.describe_decode_error)
    },
  )
}

pub fn blueprint_codec_saves_a_durable_input_test() {
  let text = codec.text()
  let workflow =
    saga.define("blueprint", fn(input) {
      saga.perform(
        input,
        saga.step("ship", fn(order: Order) { Ok(order) })
          |> durable.recoverable(
            version: "1",
            input: order_codec(),
            output: order_codec(),
            resolve: fn(_, _) { durable.MaybeSent },
          ),
      )
    })
  let persistence =
    durable.new(
      workflow,
      input: order_codec(),
      output: order_codec(),
      error: text,
      undo_error: text,
    )
  let assert Ok(store) = memory.start()
  let assert Ok(run) =
    durable.start_or_reconnect(
      persistence,
      memory.storage(store),
      id: "blueprint",
      input: Order("o-1", 2),
    )
  let assert Ok(execution.Completed(Order("o-1", 2))) =
    durable.drive(run, timeout: duration.seconds(5))
  memory.stop(store)
}
