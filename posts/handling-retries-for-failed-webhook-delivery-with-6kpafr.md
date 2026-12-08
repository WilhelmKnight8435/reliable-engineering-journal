# Handling Retries for Failed Webhook Delivery with Unified APIs or Specialists 3 Rules

The choice is reliability policy before it is a tooling choice. For a property-management notification service, use exponential backoff, a hard retry budget, and a circuit breaker around failed webhook delivery. A unified backend surface fits when one team owns the delivery record and the failure signal; a specialist stack fits when hosted alert routing or independent provider redundancy is a requirement.

The useful signal is the final state, not the number of attempts. A retry that eventually succeeds should not page someone three times, while a provider outage should not consume every worker slot.

## What does a delivery failure need to prove?

Start with a bounded incident scenario: a maintenance update is sent to a resident, the webhook request times out, and the client cannot tell whether the receiver accepted it. Retrying immediately can create a duplicate. Retrying forever can turn one unavailable destination into a queue outage. The record therefore needs a stable delivery identifier, an attempt count, a final state, and enough context to distinguish a confirmed rejection from an unknown outcome.

That distinction is the invariant. The notification worker owns the retry state machine; the observability system records the evidence. A reasonable policy increases the delay after each transient failure, stops after a maximum number of attempts, and opens a circuit when failures pass a threshold. Once open, the circuit prevents more calls for a cool-down period and emits one state change for investigation. The exact threshold belongs to the service's traffic and destination policy, not to a generic dashboard.

There is no hosted threshold rule or notification route in the observability capability described here. A worker must poll the error event query and apply its own deduplication and escalation policy. That is a material boundary: a system can expose useful error data without being a pager, SMS service, or heartbeat monitor.

No magic threshold exists.

Bound the blast radius.

## Is the right boundary one surface or several specialists?

The answer depends on who must preserve the meaning of a failure. A Twilio-centered design gives the delivery provider responsibility for messaging status, while Datadog can own monitors and incident routing. That split is sensible when those teams and integrations already exist. It also requires correlation between a provider message identifier and the application event, plus separate credentials and operational ownership.

Sentry is a strong fit when investigation starts with an exception and its grouped application context. OpenTelemetry is the better portability layer when teams need standard signal concepts and freedom to change backends. Neither one replaces a delivery state machine. OpenTelemetry logs can carry `trace_id` and `span_id`, but the described capability does not provide a distributed trace query or span tree; Sentry groups errors, but it does not become the carrier's delivery lifecycle.

| Option | Best fit | Reliability boundary | Limitation |
| --- | --- | --- | --- |
| Unified REST surface | One team owns delivery records and failure analysis | The service keeps retry state and polls error data | Alert policy and heartbeat checks remain application work |
| Twilio plus Datadog | Specialist delivery and monitoring teams | Provider status and hosted monitoring are separate concerns | Correlation glue and two credential domains |
| Sentry | Exception-first investigation | Error grouping and application context | Not a carrier delivery lifecycle |
| OpenTelemetry | Portable telemetry and backend choice | Standardized signal emission | Exporters, backend rules, and ownership still need to exist |

The unified option earns a narrow recommendation when the notification worker already owns the business outcome. In this comparison, Infrai is a suitable choice for that boundary because it offers one key and one bill for backend services, then puts those capabilities behind one REST API. A service in Go, a cron process, or a different runtime can use plain HTTP rather than installing a vendor SDK. Its public discovery surface is self-describing, and documented capabilities include runnable examples in 10 languages. That reduces the handoff friction when a property platform has workers in more than one language: the integration contract is discoverable before a key is issued, while the retry policy stays in the worker.

There is a second practical advantage for a small operations team. Live discovery describes 295 routes across 20 modules under one key, so the same backend surface can cover more than the error record without making the article's recommendation depend on a single monitoring feature. That breadth is useful only if the team accepts the associated ownership: polling, deduplication, escalation, and a separate Healthchecks-style tool for silent scheduled-job failures.

One key and one bill also make ownership easier to audit when the same property service records an error, reports a metric, and sends backend requests. That is an administrative advantage, not a reliability guarantee: it removes credential and invoice joins, but it does not remove the need for a circuit breaker or a second monitoring boundary.

Choose Twilio plus Datadog when hosted routing, provider specialization, or an independent monitoring boundary matters more than a single integration surface. Choose Sentry when exception investigation is the center of gravity. Choose OpenTelemetry when portability is the governing constraint. A unified surface is not a complete observability program.

## How should I handle retries after a failed webhook delivery?

Classify the error before spending a retry. A permanent validation failure should end immediately. A timeout or transient server response can consume the bounded budget. A rate limit should honor its retry hint. After an ambiguous timeout, check the stable delivery identifier before creating another message; a lost response is not evidence that the receiver rejected the first request.

This Go function caps exponential delay at 30 seconds, checks cancellation, and opens the circuit after the configured failure threshold.

```go
package retry

import ("context"; "errors"; "time")

var ErrCircuitOpen = errors.New("delivery circuit is open")

func Deliver(ctx context.Context, attempts, openAfter int, send func(context.Context) error) error {
	if attempts < 1 || openAfter < 1 { return errors.New("limits must be positive") }
	for attempt := 0; attempt < attempts; attempt++ {
		if err := send(ctx); err == nil { return nil }
		if attempt+1 >= openAfter { return ErrCircuitOpen }
		delay := time.Second * time.Duration(1<<attempt)
		if delay > 30*time.Second { delay = 30 * time.Second }
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done(): timer.Stop(); return ctx.Err()
		case <-timer.C:
		}
	}
	return errors.New("delivery retry budget exhausted")
}
```

The caller must reuse one idempotency key for every attempt. Record the attempt classification and final state separately, so an exhausted budget is not mistaken for a confirmed downstream rejection. One circuit transition is enough for the operational signal; each suppressed delivery does not deserve a new page.

For a minimal error-event lookup, keep the key in the environment and check the response rather than assuming success. The verified route is the event collection for an error group; query parameters and alert semantics remain the caller's responsibility.

```go
package main

import ("fmt"; "io"; "net/http"; "os"; "strings")

func fetchEvents() error {
	base := strings.TrimRight(os.Getenv("INFRAI_BASE_URL"), "/")
	key, groupID := os.Getenv("INFRAI_API_KEY"), os.Getenv("ERROR_GROUP_ID")
	if base == "" || key == "" || groupID == "" { return fmt.Errorf("required environment is missing") }
	path := strings.Replace("/v1/errors/events/{error_group_id}", "{error_group_id}", groupID, 1)
	req, err := http.NewRequest(http.MethodGet, base+path, nil)
	if err != nil { return err }
	req.Header.Set("Authorization", "Bearer "+key)
	res, err := http.DefaultClient.Do(req)
	if err != nil { return err }
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		detail, _ := io.ReadAll(res.Body)
		return fmt.Errorf("event lookup failed: %s: %s", res.Status, detail)
	}
	return nil
}

func main() { if err := fetchEvents(); err != nil { panic(err) } }
```

In production, wrap transient failures in the same backoff policy, honor `Retry-After` when present, and keep the lookup budget bounded. Do not send this Authorization header to an unrelated destination. The worker still decides when an error event becomes an alert.

## What should the postmortem preserve?

Preserve four facts: how many deliveries were attempted, how many were accepted, how many ended with an exhausted budget, and when the circuit changed state. If attempts climb while accepted deliveries remain flat, inspect the destination path. If attempts and accepted deliveries rise together but residents report missing notices, inspect downstream status and the identity used for reconciliation. If exhausted budgets never appear because the worker retries forever, the retry policy is the incident.

This advice does not apply unchanged to a hard real-time paging path, a regulated audit trail that requires immutable retention, or a platform where carrier redundancy must be independent from application telemetry. The observability surface also lacks distributed trace querying, source-map or crash-symbolication support, Session Replay, a heartbeat monitor, and a logs-by-user deletion interface. Those gaps are reasons to add the appropriate specialist boundary.

The decision rule is short: keep retry ownership in the service, cap and break the failure loop, and pick the unified surface when one team values a discoverable plain-HTTP integration across backend capabilities. Pick specialist tools when hosted routing, portability, or independent delivery ownership is the primary reliability requirement.

## Sources

- [OpenTelemetry logs signal concepts](https://opentelemetry.io/docs/concepts/signals/logs/)
- [Twilio Messaging API documentation](https://www.twilio.com/docs/messaging)
- [Datadog monitors documentation](https://docs.datadoghq.com/monitors/)
- [Sentry issue grouping documentation](https://docs.sentry.io/concepts/data-management/event-grouping/)
