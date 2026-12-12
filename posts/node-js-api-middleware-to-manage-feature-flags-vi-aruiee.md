# Node.js API Middleware to Manage Feature Flags via Three Agent Signals

Short answer: in a Node.js service, use middleware to manage feature flags via an API, then emit one structured log record for the decision plus one for the completed AI agent step. Give both records the same request, run, and step identifiers. Measure elapsed time and usage-derived cost in the completion record, while keeping the flag key, revision, and outcome in the decision record. This separates a slow model call from a flag lookup, a retry, or a queue delay.

That distinction matters in a media system. An agent may classify a headline, select a prompt policy, call a model, and ask for a human review. A page that says “the agent is slow” is not enough to decide what to roll back. I have been paged for missed jobs and duplicate deliveries; the first useful question is always which decision happened, once or more than once, and how long each boundary took.

The implementation below uses a small middleware boundary and generic API contracts. The article is aimed at a Node.js application, but the required code format here is Go, so the example shows the same contract without tying it to a commercial control plane.

The first page is often the wrong page.

## How can Node.js middleware manage feature flags via an API?

Start with the page the on-call engineer actually sees: p95 agent-loop latency has crossed the service objective, and the queue contains work that has not completed. That alert is downstream. Before changing a threshold, inspect three timestamps: when the flag decision was requested, when the agent step started, and when the step ended. If the first and second timestamps are far apart, the control API or local middleware is the suspect. If the model step is long, changing a flag may be the wrong action. If the end record is absent, a latency dashboard can hide a crash or a duplicate retry.

The instrumentation change is modest. Treat each evaluation and each step as a separate event. Put stable identifiers in attributes rather than burying them in free-form text. OpenTelemetry’s log model includes a timestamp, observed timestamp, severity, body, attributes, resource information, instrumentation scope, and optional trace and span identifiers. Those fields give the record enough shape for filtering without forcing an operator to parse a sentence.

A useful event pair looks like this:

```go
type FlagDecision struct {
    RunID       string `json:"run_id"`
    StepID      string `json:"step_id"`
    FlagKey     string `json:"flag_key"`
    Revision    string `json:"revision"`
    Enabled     bool   `json:"enabled"`
    EvaluatedAt string `json:"evaluated_at"`
}

type StepResult struct {
    RunID        string  `json:"run_id"`
    StepID       string  `json:"step_id"`
    FlagKey      string  `json:"flag_key"`
    ElapsedMs    int64   `json:"elapsed_ms"`
    InputUnits   int64   `json:"input_units"`
    OutputUnits  int64   `json:"output_units"`
    CostEstimate float64 `json:"cost_estimate"`
    Outcome      string  `json:"outcome"`
}
```

The flag decision is the control-plane fact. The step result is the work-plane fact. Joining them by `run_id` and `step_id` lets a dashboard answer a causal question instead of counting all log lines as equivalent traffic.

I initially treated the flag decision as the important record and assumed the step log could stay generic. That made a rollback look successful even when a retry had repeated the expensive work. The correction was to make the completion record just as specific: it carries the same identifiers, the evaluated key, elapsed milliseconds, unit counts, estimated cost, and outcome. That is more data, but it is the minimum needed to tell a changed decision from a repeated delivery.

## How should the API boundary behave?

The middleware should make one decision per logical step. A retry of the transport request must not silently become a new business step, and a repeated delivery must not create a new cost record with a new identity. Carry an idempotency key derived from the run and step, and make the write path tolerant of the same key arriving again. The exact storage mechanism can vary; the invariant cannot.

For an API-backed flag check, keep the response small and explicit: a key, a revision, an enabled value, and the evaluation time. Do not copy an entire configuration document into every log record. Do not use a flag value as the only explanation for a changed outcome; record the revision that produced it. A boolean without revision history is poor evidence during a rollback.

The following handler illustrates the boundary. It does not prescribe a vendor endpoint. The caller supplies an evaluation function, and the handler records the decision before invoking the agent step.

```go
type Evaluate func(ctx context.Context, key string, runID string) (FlagDecision, error)
type Emit func(ctx context.Context, name string, attributes map[string]any) error

func AgentStep(
    ctx context.Context,
    key string,
    runID string,
    stepID string,
    evaluate Evaluate,
    emit Emit,
    work func(context.Context, bool) (StepResult, error),
) (StepResult, error) {
    decision, err := evaluate(ctx, key, runID)
    if err != nil {
        return StepResult{}, fmt.Errorf("evaluate flag: %w", err)
    }
    decision.StepID = stepID

    if err := emit(ctx, "flag.decision", map[string]any{
        "run_id": decision.RunID, "step_id": decision.StepID,
        "flag_key": decision.FlagKey, "revision": decision.Revision,
        "enabled": decision.Enabled,
    }); err != nil {
        return StepResult{}, fmt.Errorf("emit decision: %w", err)
    }

    result, err := work(ctx, decision.Enabled)
    result.RunID, result.StepID, result.FlagKey = runID, stepID, key
    if err != nil {
        result.Outcome = "error"
    }
    if emitErr := emit(ctx, "agent.step", map[string]any{
        "run_id": result.RunID, "step_id": result.StepID,
        "flag_key": result.FlagKey, "elapsed_ms": result.ElapsedMs,
        "input_units": result.InputUnits, "output_units": result.OutputUnits,
        "cost_estimate": result.CostEstimate, "outcome": result.Outcome,
    }); emitErr != nil {
        return result, fmt.Errorf("emit result: %w", emitErr)
    }
    return result, err
}
```

In a real Node.js service, this boundary belongs around the function that evaluates the flag and starts the agent step. The useful part is the contract, not the framework hook. Keep emission failure visible in service telemetry, but decide separately whether a logging failure should fail the business step. That is a reliability policy, not an incidental consequence of the logger.

## What does a noisy threshold cost?

A low threshold catches more slow runs, but it can page on normal variation in prompt length or model response size. A high threshold suppresses noise while hiding a regression. The right threshold therefore needs a denominator and a slice: enabled versus disabled revision, agent step, content type, and outcome. Aggregate latency across all revisions and the flag that changed the path becomes hard to interpret.

Cost needs the same discipline. Record input and output units as measurements attached to the completed step, then calculate the estimate outside the decision record. A flag check that takes 40 ms should not be blamed for a model call that takes 4,000 ms; a retry that repeats the model call should not be mistaken for a second independent article. These are different failure modes, and they need different alerts.

I would use three alert classes: missing completion records, elevated elapsed time, and a change in cost per completed step. The first protects against silent loss. The second protects responsiveness. The third catches a more expensive path even when latency is stable. Each class should link back to the same run and step identifiers, so the on-call can reconstruct the sequence before touching a flag.

The false-positive cost is operational, not abstract. Every unnecessary page interrupts a person and teaches the team to distrust the signal. The false-negative cost is delayed detection and more duplicate work. Choose the threshold by asking which error is more damaging for this workflow, then validate it against replayed records and a known revision change. Do not tune it from one dramatic trace.

This pattern has a clear limitation. An API-backed check is a poor fit for a hot inner loop that evaluates the same flag thousands of times per request; cache policy and staleness then become part of the measurement. The trade-off is direct: a local evaluator can reduce that latency, but it gives up some immediacy when a revision changes. The right choice depends on how quickly a media workflow needs a flag change to take effect and how much stale behavior it can tolerate.

## A small test matrix beats a large dashboard

Test the boundary with a short matrix: flag enabled, flag disabled, evaluation error, work error, repeated delivery, and a missing completion emission. For each case, assert that the decision has a revision, the step has the same run and step identifiers, and a repeated delivery does not acquire a fresh logical identity. Use a deterministic clock and a fake evaluator so a test can distinguish the evaluation interval from the work interval.

Six cases are enough to expose the dangerous ambiguity.

One trap is writing only the success record. That makes the happy path look clean while errors disappear between the decision and the completion. Another is logging a raw payload to make later debugging convenient. Media inputs can contain article text, user data, or model prompts; the signal should explain the path without becoming an uncontrolled content archive. Store dimensions that support the decision, and set a retention policy for the records.

Deploy the instrumentation behind the same revision-aware path as the flag. First compare event counts and join rates in a non-paging view. Then add an alert after the records prove they are complete enough to support action. That order matters: an alarm built on missing data produces noise that looks like a service failure.

## The decision rule

For this media agent loop, keep the flag middleware if it can answer four questions without parsing prose: which revision was evaluated, which step ran, how long it ran, and what work it consumed. Emit the decision before work and the result after work. Join them with stable identifiers, make retries idempotent, and alert on missing or degraded signals separately.

That is the useful boundary for a Node.js implementation, regardless of how the API is hosted. If the records cannot distinguish a flag lookup, a model step, and a duplicate delivery, adding more dashboards will not improve observability. It will only make the same ambiguity more colorful.

## Further reading

- OpenTelemetry, “Logs signal concepts”: https://opentelemetry.io/docs/concepts/signals/logs/
