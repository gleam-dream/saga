import gleam/erlang/process.{type Subject}
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/time/duration
import gleeunit/should
import saga
import saga/codec
import saga/durable
import saga/execution
import saga/storage/memory
import saga/telemetry
import sinal
import sinal/correlation.{type Correlation}
import support/probe
import support/stores

pub type DemoError {
  Boom
}

pub type DemoUndoError {
  UndoBoom
}

/// A small process that records emitted event names in emission order, so
/// tests can assert an exact sequence without a shared mutable list.
type Collector {
  Collector(subject: Subject(CollectorMessage))
}

type CollectorMessage {
  Record(name: String)
  Snapshot(reply: Subject(List(String)))
}

fn new_collector() -> Collector {
  let ready = process.new_subject()
  process.spawn(fn() {
    let subject = process.new_subject()
    process.send(ready, subject)
    collector_loop(subject, [])
  })
  let assert Ok(subject) = process.receive(ready, 1000)
  Collector(subject)
}

fn collector_loop(
  subject: Subject(CollectorMessage),
  acc: List(String),
) -> Nil {
  let message = process.receive_forever(subject)
  case message {
    Record(name) -> collector_loop(subject, list.append(acc, [name]))
    Snapshot(reply) -> {
      process.send(reply, acc)
      collector_loop(subject, acc)
    }
  }
}

fn record(collector: Collector, name: String) -> Nil {
  process.send(collector.subject, Record(name))
}

fn events(collector: Collector) -> List(String) {
  process.call(collector.subject, 1000, Snapshot)
}

fn all_subscriptions(collector: Collector) -> sinal.SubscriptionPlan {
  sinal.subscriptions([
    sinal.subscription(telemetry.run_started(), fn(_m, _d) {
      record(collector, "run_start")
    }),
    sinal.subscription(telemetry.run_stopped(), fn(m, d) {
      record(collector, "run_stop:" <> outcome_kind_string(d.outcome))
      record(collector, "undo_failures:" <> int.to_string(m.undo_failures))
    }),
    sinal.subscription(telemetry.step_started(), fn(_m, d) {
      record(collector, "step_start:" <> d.step)
    }),
    sinal.subscription(telemetry.step_stopped(), fn(_m, d) {
      record(
        collector,
        "step_stop:" <> d.step <> ":" <> attempt_kind_string(d.result),
      )
    }),
    sinal.subscription(telemetry.compensation_stopped(), fn(_m, d) {
      record(
        collector,
        "compensate_stop:" <> d.step <> ":" <> decision_kind_string(d.decision),
      )
    }),
    sinal.subscription(telemetry.undo_stopped(), fn(_m, d) {
      record(
        collector,
        "undo_stop:" <> d.step <> ":" <> undo_kind_string(d.result),
      )
    }),
  ])
}

fn outcome_kind_string(kind: telemetry.OutcomeKind) -> String {
  case kind {
    telemetry.OutcomeCompleted -> "completed"
    telemetry.OutcomeCompletedWithUnknownEffects -> "completed_unknown"
    telemetry.OutcomeFailed -> "failed"
    telemetry.OutcomeCancelled -> "cancelled"
    telemetry.OutcomeUnresolved -> "unresolved"
  }
}

fn attempt_kind_string(kind: telemetry.AttemptKind) -> String {
  case kind {
    telemetry.AttemptSucceeded -> "succeeded"
    telemetry.AttemptFailed -> "failed"
    telemetry.AttemptUnknown -> "unknown"
    telemetry.AttemptCrashed -> "crashed"
    telemetry.AttemptTimedOut -> "timed_out"
    telemetry.AttemptInterrupted -> "interrupted"
  }
}

fn decision_kind_string(kind: telemetry.DecisionKind) -> String {
  case kind {
    telemetry.DecisionRetry -> "retry"
    telemetry.DecisionContinue -> "continue"
    telemetry.DecisionAbort -> "abort"
    telemetry.DecisionHold -> "hold"
    telemetry.DecisionCrashed -> "crashed"
    telemetry.DecisionTimedOut -> "timed_out"
  }
}

fn undo_kind_string(kind: telemetry.UndoKind) -> String {
  case kind {
    telemetry.UndoUndone -> "undone"
    telemetry.UndoFailedKind -> "failed"
    telemetry.UndoCrashedKind -> "crashed"
    telemetry.UndoTimedOutKind -> "timed_out"
  }
}

/// A completed run emits `run_start`, one `step_start`/`step_stop` pair per
/// step, and `run_stop:completed`.
pub fn observation_events_test() {
  let collector = new_collector()
  let workflow =
    saga.define("obs_completed", fn(input) {
      input |> saga.perform(saga.step("s", fn(x: Int) { Ok(x) }))
    })

  let assert Ok(sinal.SubscriptionCompletion(Ok(execution.Completed(0)), [])) =
    sinal.with_subscriptions(all_subscriptions(collector), fn() {
      execution.run(workflow, 0, execution.config())
    })

  events(collector)
  |> should.equal([
    "run_start", "step_start:s", "step_stop:s:succeeded", "run_stop:completed",
    "undo_failures:0",
  ])
}

/// A failed run with a completed step whose undo fails: `run_stop:failed`
/// is emitted, and the undo's outcome is observed via `undo_stop`.
pub fn observation_events_failed_with_undo_failure_test() {
  let collector = new_collector()
  let workflow =
    saga.define("obs_failed", fn(input) {
      let a =
        input
        |> saga.perform(
          saga.step("a", fn(x: Int) { Ok(x) })
          |> saga.undo(fn(_undo) { Error(UndoBoom) }),
        )
      a |> saga.perform(saga.step("b", fn(_x: Int) { Error(Boom) }))
    })

  let assert Ok(sinal.SubscriptionCompletion(Ok(result), [])) =
    sinal.with_subscriptions(all_subscriptions(collector), fn() {
      execution.run(workflow, 0, execution.config())
    })
  let assert execution.Failed(_cause, _settlement) = result

  let recorded = events(collector)
  list.contains(recorded, "run_stop:failed") |> should.be_true
  list.contains(recorded, "undo_stop:a:failed") |> should.be_true
  list.contains(recorded, "undo_failures:1") |> should.be_true
  list.contains(recorded, "step_stop:b:failed") |> should.be_true
}

/// A cancelled run reports the failed undo in its terminal measurements.
pub fn observation_events_cancelled_test() {
  let collector = new_collector()
  let gate = probe.new_gate()
  let workflow =
    saga.define("obs_cancelled", fn(input) {
      input
      |> saga.perform(
        saga.step("reserved", fn(x: Int) { Ok(x) })
        |> saga.undo(fn(_undo) { Error(UndoBoom) }),
      )
      |> saga.perform(
        saga.step("blocked", fn(x: Int) {
          probe.enter(gate)
          Ok(x)
        }),
      )
    })

  let config =
    execution.config()
    |> execution.with_settle_timeout(duration.milliseconds(0))

  let assert Ok(sinal.SubscriptionCompletion(_work_result, [])) =
    sinal.with_subscriptions(all_subscriptions(collector), fn() {
      probe.with_run(workflow, 0, config, fn(exec) {
        let assert Ok(_pid) = probe.wait_entered(gate, 10_000)
        execution.cancel(exec)
        let assert Ok(execution.Cancelled(_reason, _settlement)) =
          execution.await(exec, duration.seconds(10))
        Nil
      })
    })

  let recorded = events(collector)
  list.contains(recorded, "run_stop:cancelled") |> should.be_true
  list.contains(recorded, "undo_stop:reserved:failed") |> should.be_true
  list.contains(recorded, "undo_failures:1") |> should.be_true
}

/// A step-timeout kill with a `compensate` decider attached still emits its
/// own `step_stop:<name>:timed_out` for the killed attempt — distinct from
/// the decider's own `compensate_stop` event — and with the killed attempt's
/// real elapsed duration (close to its configured `timeout`), not the near-0
/// duration of the (much faster) decider that runs afterwards.
pub fn step_timeout_with_decider_emits_step_stopped_test() {
  let gate = probe.new_gate()
  let durations = process.new_subject()
  let counter = probe.new_counter()

  let subscriptions =
    sinal.subscriptions([
      sinal.subscription(telemetry.step_stopped(), fn(m, d) {
        case d.result {
          telemetry.AttemptTimedOut ->
            process.send(durations, #(d.step, m.duration))
          _ -> Nil
        }
      }),
    ])

  let workflow =
    saga.define("wf", fn(input) {
      input
      |> saga.perform(
        saga.step("flaky", fn(x: Int) {
          probe.counter_enter(counter)
          case probe.total_entries(counter) {
            1 -> {
              probe.enter(gate)
              Ok(x)
            }
            _ -> Ok(x)
          }
        })
        |> saga.timeout(duration.milliseconds(50))
        |> saga.compensate(max_attempts: 2, with: fn(failed) {
          let saga.FailedAttempt(failure: failure, ..) = failed

          case failure {
            saga.TimedOut -> saga.Retry
            _ -> panic as "expected TimedOut"
          }
        }),
      )
    })

  let assert Ok(sinal.SubscriptionCompletion(Ok(_result), [])) =
    sinal.with_subscriptions(subscriptions, fn() {
      execution.run(workflow, 0, execution.config())
    })

  let assert Ok(#(step, duration)) = process.receive(durations, 1000)
  step |> should.equal("flaky")
  // The killed attempt was blocked on `gate` for at least its 50ms
  // `timeout` before being killed; a near-0 duration here would mean the
  // event was (wrongly) emitted using the decider's own much-faster
  // duration instead of the killed attempt's real elapsed time.
  { duration >= 40 } |> should.be_true
}

/// The plain (no `compensate` decider) step-timeout path also reports the
/// killed attempt's real elapsed duration, not a near-0 duration from a
/// freshly-taken timestamp overwriting the original `started_at`.
pub fn step_timeout_without_decider_reports_real_duration_test() {
  let gate = probe.new_gate()
  let durations = process.new_subject()

  let subscriptions =
    sinal.subscriptions([
      sinal.subscription(telemetry.step_stopped(), fn(m, d) {
        case d.result {
          telemetry.AttemptTimedOut ->
            process.send(durations, #(d.step, m.duration))
          _ -> Nil
        }
      }),
    ])

  let workflow =
    saga.define("wf", fn(input) {
      input
      |> saga.perform(
        saga.step("blocked", fn(x: Int) {
          probe.enter(gate)
          Ok(x)
        })
        |> saga.timeout(duration.milliseconds(50)),
      )
    })

  let assert Ok(sinal.SubscriptionCompletion(Ok(_result), [])) =
    sinal.with_subscriptions(subscriptions, fn() {
      execution.run(workflow, 0, execution.config())
    })

  let assert Ok(#(step, duration)) = process.receive(durations, 1000)
  step |> should.equal("blocked")
  { duration >= 40 } |> should.be_true
}

/// A raising Sinal handler is isolated by Sinal itself (it is detached, and
/// the failure is reported through `on_failure`, never re-raised into the
/// coordinator) — the run's outcome is unaffected.
pub fn raising_handler_does_not_change_outcome_test() {
  let workflow =
    saga.define("obs_raising", fn(input) {
      input |> saga.perform(saga.step("s", fn(x: Int) { Ok(x) }))
    })

  let raising_subscription =
    sinal.subscription(telemetry.run_started(), fn(_m, _d) {
      panic as "boom in handler"
    })

  let assert Ok(sinal.SubscriptionCompletion(Ok(execution.Completed(0)), _)) =
    sinal.with_subscriptions(sinal.subscriptions([raising_subscription]), fn() {
      execution.run(workflow, 0, execution.config())
    })
}

/// `execution.with_correlation` reaches every event of the run, and a local
/// run carries no durable execution id.
pub fn correlation_reaches_every_event_test() {
  let seen = process.new_subject()
  let assert Ok(order) = correlation.from_string("order-42")
  let workflow =
    saga.define("correlated", fn(input) {
      input
      |> saga.perform(
        saga.step("a", fn(x: Int) { Ok(x) })
        |> saga.undo(fn(_undo) { Ok(Nil) }),
      )
      |> saga.perform(saga.step("b", fn(_x: Int) { Error(Boom) }))
    })
  let plan =
    sinal.subscriptions([
      sinal.subscription(telemetry.run_started(), fn(_m, d) {
        process.send(seen, #("run_start", d.correlation, d.execution))
      }),
      sinal.subscription(telemetry.run_stopped(), fn(_m, d) {
        process.send(seen, #("run_stop", d.correlation, d.execution))
      }),
      sinal.subscription(telemetry.step_started(), fn(_m, d) {
        process.send(seen, #("step_start", d.correlation, d.execution))
      }),
      sinal.subscription(telemetry.step_stopped(), fn(_m, d) {
        process.send(seen, #("step_stop", d.correlation, d.execution))
      }),
      sinal.subscription(telemetry.undo_stopped(), fn(_m, d) {
        process.send(seen, #("undo_stop", d.correlation, d.execution))
      }),
    ])
  let config = execution.config() |> execution.with_correlation(order)
  let assert Ok(sinal.SubscriptionCompletion(Ok(execution.Failed(..)), [])) =
    sinal.with_subscriptions(plan, fn() { execution.run(workflow, 1, config) })
  let received = drain(seen, [])
  list.map(received, fn(event) { event.0 })
  |> should.equal([
    "run_start", "step_start", "step_stop", "step_start", "step_stop",
    "undo_stop", "run_stop",
  ])
  list.all(received, fn(event) { event.1 == order && event.2 == None })
  |> should.be_true
}

/// `execution.kind` gives
/// `CompletedWithUnknownEffects` its own kind, as `run_stop` does.
pub fn outcome_kind_is_shared_with_run_stop_test() {
  let kinds = process.new_subject()
  let attempts = probe.new_counter()
  let workflow =
    saga.define("kinds", fn(input) {
      input
      |> saga.perform(
        saga.step("flaky", fn(x: Int) {
          probe.counter_enter(attempts)
          case probe.total_entries(attempts) {
            1 -> panic as "first attempt crashes"
            _ -> Ok(x)
          }
        })
        |> saga.compensate(max_attempts: 2, with: fn(_failed) { saga.Retry }),
      )
    })
  let plan =
    sinal.subscriptions([
      sinal.subscription(telemetry.run_stopped(), fn(_m, d) {
        process.send(kinds, #(d.outcome, d.correlation))
      }),
    ])
  let assert Ok(sinal.SubscriptionCompletion(Ok(outcome), [])) =
    sinal.with_subscriptions(plan, fn() {
      execution.run(workflow, 1, execution.config())
    })
  let assert execution.CompletedWithUnknownEffects(1, [_]) = outcome
  execution.kind(outcome)
  |> should.equal(telemetry.OutcomeCompletedWithUnknownEffects)
  let assert Ok(#(kind, _correlation)) = process.receive(kinds, 1000)
  kind |> should.equal(telemetry.OutcomeCompletedWithUnknownEffects)
  telemetry.outcome_kind_name(execution.kind(outcome))
  |> should.equal("completed_with_unknown_effects")
}

pub fn describe_cause_names_the_step_and_its_error_test() {
  let address =
    saga.StepAddress(scope: ["checkout"], name: "charge", occurrence: 1)
  let describe = fn(error: String) { "HTTP " <> error }
  execution.describe_cause(execution.StepFailed(address, "500"), describe)
  |> should.equal("step checkout/charge returned an error: HTTP 500")
  execution.describe_cause(
    execution.RetryLimitReached(address, saga.Returned("503")),
    error: describe,
  )
  |> should.equal(
    "step checkout/charge used its whole attempt budget; the last attempt returned an error: HTTP 503",
  )
  execution.describe_cause(execution.StepTimedOut(address), describe)
  |> should.equal("step checkout/charge timed out")
  execution.describe_cause(execution.DeadlineExceeded, describe)
  |> should.equal("the run passed its deadline")
}

fn drain(
  subject: Subject(#(String, Correlation, Option(String))),
  acc: List(#(String, Correlation, Option(String))),
) -> List(#(String, Correlation, Option(String))) {
  case process.receive(subject, 0) {
    Ok(event) -> drain(subject, [event, ..acc])
    Error(Nil) -> list.reverse(acc)
  }
}

/// How the first attempt of `s` ends.
type Ending {
  ReturnsError
  ReturnsUnknown
  Crashes
  TimesOut
}

/// Sends the attempt, decision and undo events of a run to `log`, in
/// emission order, leaving out the attempt of the `reserve` step.
fn event_log(log: Subject(String)) -> sinal.SubscriptionPlan {
  let note = fn(step, text, attempt) {
    case step {
      "reserve" -> Nil
      _ -> process.send(log, text <> " #" <> int.to_string(attempt))
    }
  }
  sinal.subscriptions([
    sinal.subscription(telemetry.step_started(), fn(_m, d) {
      note(d.step, "start", d.attempt)
    }),
    sinal.subscription(telemetry.step_stopped(), fn(_m, d) {
      note(d.step, "stop " <> attempt_kind_string(d.result), d.attempt)
    }),
    sinal.subscription(telemetry.compensation_stopped(), fn(_m, d) {
      note(d.step, "decide " <> decision_kind_string(d.decision), d.attempt)
    }),
    sinal.subscription(telemetry.undo_stopped(), fn(_m, d) {
      process.send(log, "undo " <> d.step)
    }),
  ])
}

fn logged(log: Subject(String), acc: List(String)) -> List(String) {
  case process.receive(log, 0) {
    Ok(event) -> logged(log, [event, ..acc])
    Error(Nil) -> list.reverse(acc)
  }
}

/// `reserve`, which can be undone, then `s`, whose first attempt ends as
/// `ending` and whose second one succeeds.
fn decided_workflow(
  ending: Ending,
  max_attempts: Int,
  decide: fn() -> saga.Recovery(Int, DemoError, DemoUndoError),
) -> saga.Workflow(Int, Int, DemoError, DemoUndoError) {
  let step =
    saga.effect("s", fn(x: Int, key) {
      case saga.attempt_number(key), ending {
        1, ReturnsError | 1, ReturnsUnknown -> Error(Boom)
        1, Crashes -> panic as "the attempt crashes"
        1, TimesOut -> {
          process.sleep_forever()
          Ok(x)
        }
        _, _ -> Ok(x)
      }
    })
    |> saga.unknown_when(fn(_error) { ending == ReturnsUnknown })
    |> saga.compensate(max_attempts:, with: fn(_failed) { decide() })
  let step = case ending {
    TimesOut -> step |> saga.timeout(duration.milliseconds(50))
    _ -> step
  }
  saga.define("decided", fn(input) {
    input
    |> saga.perform(
      saga.step("reserve", fn(x: Int) { Ok(x) })
      |> saga.undo(fn(_undo) { Ok(Nil) }),
    )
    |> saga.perform(step)
  })
}

fn decided_events(
  ending: Ending,
  max_attempts: Int,
  decide: fn() -> saga.Recovery(Int, DemoError, DemoUndoError),
) -> List(String) {
  let log = process.new_subject()
  let config =
    execution.config()
    |> execution.with_cleanup_timeout(duration.milliseconds(200))
  let assert Ok(sinal.SubscriptionCompletion(Ok(_outcome), [])) =
    sinal.with_subscriptions(event_log(log), fn() {
      execution.run(decided_workflow(ending, max_attempts, decide), 0, config)
    })
  logged(log, [])
}

/// The events of a run cancelled, with no settle window, while its decider
/// is still running.
fn interrupted_decision_events(ending: Ending) -> List(String) {
  let log = process.new_subject()
  let gate = probe.new_gate()
  let workflow =
    decided_workflow(ending, 2, fn() {
      probe.enter(gate)
      saga.Retry
    })
  let config =
    execution.config()
    |> execution.with_settle_timeout(duration.milliseconds(0))
  let assert Ok(sinal.SubscriptionCompletion(Nil, [])) =
    sinal.with_subscriptions(event_log(log), fn() {
      probe.with_run(workflow, 0, config, fn(run) {
        let assert Ok(_pid) = probe.wait_entered(gate, 10_000)
        execution.cancel(run)
        let assert Ok(execution.Cancelled(..)) =
          execution.await(run, duration.seconds(10))
        Nil
      })
    })
  logged(log, [])
}

/// The first attempt sends one `step_stopped` that says how it ended, then
/// its decision sends one `compensation_stopped`, whatever is decided.
fn assert_one_stop_per_attempt(
  ending: Ending,
  stop: String,
  after_last_retry after_last_retry: List(String),
) -> Nil {
  [
    #("retry", decided_events(ending, 2, fn() { saga.Retry })),
    #("retry with no attempts left", {
      decided_events(ending, 1, fn() { saga.Retry })
    }),
    #("continue", {
      decided_events(ending, 2, fn() { saga.Continue(7, saga.NoUndo) })
    }),
    #("abort", decided_events(ending, 2, fn() { saga.Abort(Boom) })),
    #("hold", decided_events(ending, 2, fn() { saga.Hold })),
    #("decider crashes", {
      decided_events(ending, 2, fn() { panic as "the decider crashes" })
    }),
    #("decider times out", {
      decided_events(ending, 2, fn() {
        process.sleep_forever()
        saga.Retry
      })
    }),
    #("decider killed by the settle window", {
      interrupted_decision_events(ending)
    }),
  ]
  |> should.equal([
    #("retry", [
      "start #1",
      stop,
      "decide retry #1",
      "start #2",
      "stop succeeded #2",
    ]),
    #("retry with no attempts left", [
      "start #1",
      stop,
      "decide retry #1",
      ..after_last_retry
    ]),
    #("continue", ["start #1", stop, "decide continue #1"]),
    #("abort", ["start #1", stop, "decide abort #1", "undo reserve"]),
    #("hold", ["start #1", stop, "decide hold #1"]),
    #("decider crashes", ["start #1", stop, "decide crashed #1"]),
    #("decider times out", ["start #1", stop, "decide timed_out #1"]),
    #("decider killed by the settle window", [
      "start #1",
      stop,
      "undo reserve",
    ]),
  ])
}

pub fn a_returned_error_sends_one_stop_before_its_decision_test() -> Nil {
  assert_one_stop_per_attempt(ReturnsError, "stop failed #1", after_last_retry: [
    "undo reserve",
  ])
}

pub fn an_unknown_error_sends_one_stop_before_its_decision_test() -> Nil {
  assert_one_stop_per_attempt(
    ReturnsUnknown,
    "stop unknown #1",
    after_last_retry: [],
  )
}

pub fn a_crash_sends_one_stop_before_its_decision_test() -> Nil {
  assert_one_stop_per_attempt(Crashes, "stop crashed #1", after_last_retry: [])
}

pub fn a_timeout_sends_one_stop_before_its_decision_test() -> Nil {
  assert_one_stop_per_attempt(
    TimesOut,
    "stop timed_out #1",
    after_last_retry: [],
  )
}

/// A stop reports the attempt's own duration, never the decider's.
pub fn a_stop_reports_the_attempt_duration_not_the_decider_test() -> Nil {
  let durations = process.new_subject()
  let workflow =
    saga.define("durations", fn(input) {
      input
      |> saga.perform(
        saga.step("slow", fn(_x: Int) -> Result(Int, DemoError) {
          process.sleep(60)
          Error(Boom)
        })
        |> saga.compensate(max_attempts: 1, with: fn(_failed) {
          saga.Abort(Boom)
        }),
      )
    })
  let plan =
    sinal.subscriptions([
      sinal.subscription(telemetry.step_stopped(), fn(m, _d) {
        process.send(durations, m.duration)
      }),
    ])
  let assert Ok(sinal.SubscriptionCompletion(Ok(execution.Failed(..)), [])) =
    sinal.with_subscriptions(plan, fn() {
      execution.run(workflow, 0, execution.config())
    })
  let assert Ok(duration) = process.receive(durations, 1000)
  { duration >= 50 } |> should.be_true
}

/// An attempt's stop is sent before its decider can run: while the handler of
/// `step_stopped` holds the coordinator, no decider has started.
pub fn a_stop_is_sent_before_the_decider_starts_test() -> Nil {
  [ReturnsError, ReturnsUnknown, Crashes, TimesOut]
  |> list.map(fn(ending) {
    let deciders = probe.new_counter()
    let started = process.new_subject()
    let workflow =
      decided_workflow(ending, 1, fn() {
        probe.counter_enter(deciders)
        saga.Abort(Boom)
      })
    let plan =
      sinal.subscriptions([
        sinal.subscription(telemetry.step_stopped(), fn(_m, d) {
          case d.step {
            "s" -> {
              process.sleep(50)
              process.send(started, probe.total_entries(deciders))
            }
            _ -> Nil
          }
        }),
      ])
    let assert Ok(sinal.SubscriptionCompletion(Ok(_outcome), [])) =
      sinal.with_subscriptions(plan, fn() {
        execution.run(workflow, 0, execution.config())
      })
    process.receive(started, 0)
  })
  |> should.equal([Ok(0), Ok(0), Ok(0), Ok(0)])
}

/// A drive that resumes an interrupted decision reports the decision only:
/// the drive that ran the attempt already sent its stop.
pub fn a_resumed_decision_sends_no_second_stop_test() -> Nil {
  let log = process.new_subject()
  let owner = process.new_subject()
  let gate = probe.new_gate()
  let text = codec.text()
  let step =
    saga.step("s", fn(_input: String) -> Result(String, String) {
      panic as "the attempt crashes"
    })
    |> saga.compensate(max_attempts: 2, with: fn(_failed) {
      probe.enter(gate)
      saga.Retry
    })
    |> durable.restore_undo(fn(_undo) { saga.NoUndo })
    |> durable.resolve_compensation(fn(input, _key) {
      Some(saga.Continue(input <> "!", saga.NoUndo))
    })
    |> durable.recoverable("1", text, text, fn(_, _) { durable.MaybeSent })
  let workflow = saga.define("resumed", fn(input) { saga.perform(input, step) })
  let persistence = durable.new(workflow, text, text, text, text)
  let assert Ok(store) = memory.start()
  let backend = stores.watched(memory.storage(store), owner)
  let assert Ok(run) =
    durable.start_or_reconnect(persistence, backend, id: "resumed", input: "x")
  let result = process.new_subject()

  let assert Ok(sinal.SubscriptionCompletion(events, [])) =
    sinal.with_subscriptions(event_log(log), fn() {
      process.spawn_unlinked(fn() {
        process.send(result, durable.drive(run, timeout: duration.seconds(10)))
      })
      let assert Ok(runner) = process.receive(owner, 1000)
      let assert Ok(_decider) = probe.wait_entered(gate, 10_000)
      process.kill(runner)
      let assert Ok(Error(durable.RunnerLost)) = process.receive(result, 1000)
      let first = logged(log, [])
      let assert Ok(execution.CompletedWithUnknownEffects("x!", [_])) =
        durable.drive(run, timeout: duration.seconds(10))
      #(first, logged(log, []))
    })
  memory.stop(store)
  events
  |> should.equal(#(["start #1", "stop crashed #1"], ["decide continue #1"]))
}
