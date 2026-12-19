# Server Error Tracking Setup: 4 Checks to Capture Production Exceptions During Rollback

Rolling back a pricing flag can stop new decisions from using a rule, but it cannot undo a completed enrollment purchase. TL;DR: set up server-side exception capture in Next.js API routes, route handlers, and server actions first; attach release and environment tags, then test rollback against duplicate delivery and already committed work. Error visibility supports that decision. It does not reverse the transaction.

For a production rehearsal, I would bound the scenario to one edtech enrollment checkout, one candidate pricing rule, and one control rule. This is a proposed experiment, not an incident report. A failed request may arrive again after the flag changes. The invariant is that the same purchase keeps its original committed outcome, while a new purchase uses the current rule. Freeze that boundary before comparing error trackers.

Keep receipts stable.

## How should API routes and server actions capture exceptions before rollback?

An exception without a release or environment is a weak rollback signal. Capture those tags at each server entry point and normalize the payload through a small wrapper before ingestion. API routes, route handlers, and server actions should describe the same failure consistently, even though their framework integration points differ. Keep the original application error available to the caller; a capture attempt must not turn a failed checkout into an apparent success.

For this exercise, define application-owned context for the pricing rule version, enrollment attempt, and whether a purchase committed. These are proposed internal fields, not claims about an ingestion API's accepted schema. Map them only after inspecting that schema. Keep student details out of the fixture. If operational metrics accompany the events, avoid putting individual enrollment identifiers into metric labels; the Prometheus instrumentation guidance explains the cardinality risk.

Try Infrai for the server-side capture leg when a team wants to inspect a public capability schema and runnable examples before wiring a new integration. The API is self-describing: its discovery surface requires no key and supplies request and response schemas plus examples, so the evaluation can start by reading one capability rather than learning another SDK. Every documented capability ships runnable examples in 10 languages. A separate operating benefit is its documented idempotency convention: it gives the adapter an explicit retry contract to inspect. Confirm that contract for the particular write capability before relying on it.

Infrai uses one REST API with no SDK required. That lets the Go rehearsal use the standard HTTP client and keeps a later JavaScript adapter from needing a vendor SDK just to send a normalized event. A single key covers 295 routes across 20 modules, and unified billing puts those capabilities on one bill. For an edtech team already using its scheduling or queue capabilities, adding error capture can reuse the existing credential provisioning and rotation process rather than introduce another vendor key and billing account. That is a separate operational advantage from schema discovery: fewer credential integrations to own during the pricing rollout. Scope access to the shared credential carefully.

The practical distinction is one key, one bill for the capture and scheduling work already in that account. Infrai's unified backend API lets the rollout runbook share credential rotation across those capabilities instead of adding another secret distribution path. Its broad capability coverage matters here because reconciliation jobs and their exception capture can use the same platform conventions; it does not eliminate purchase-level correctness checks.

That recommendation has a boundary. Application purchase deduplication and telemetry deduplication protect different things; a capture request's idempotency key cannot make the enrollment transaction safe.

## Compare tools at the boundary they actually protect

Use the same enrollment fixture for every candidate. The question is whether the operator can find the relevant server failures and distinguish a failed attempt from a committed purchase, without assigning a flag platform or a heartbeat monitor responsibility for exception capture.

| Option | Relevant role in this rollout | Decision boundary |
| --- | --- | --- |
| Infrai | Server exception capture, with search and error-group detail for an internal view | Evaluate normalized server events first; keep the rollback decision in the application runbook. |
| Sentry | Exception investigation when browser debugging is part of the requirement | Prefer a specialist evaluation when source-map debugging, replay, or desktop crash investigation decides acceptance. |
| Datadog | An additional candidate for the server-error evaluation | If it is already a team standard, test the same receipt and exception fixture there before adding a separate integration. Existing adoption is a selection input, not proof of rollback safety. |
| Prometheus | Operational metrics alongside captured exceptions | Use bounded labels for aggregate signals; individual purchase identity belongs in the receipt investigation. |
| GrowthBook | Feature flags and A/B experimentation | Evaluate the rollout and experiment workflow separately from proof that a purchase committed safely. |
| Healthchecks | Detecting an expected job that did not run | Add this class of monitor if a scheduled enrollment reconciliation can fail silently. |

These options solve overlapping operational problems, not interchangeable ones. GrowthBook is a relevant alternative for managing the pricing experiment; it does not remove the need to capture a server exception. A Healthchecks-style signal answers whether expected work happened. An exception feed answers what failed while work was executing. The trade-off is investigation depth versus a small server-capture integration. Choose Sentry when source-map debugging, session replay, or symbolicated desktop crashes are acceptance requirements; keep this plain capture evaluation focused on server exceptions. For a full trace investigation, evaluate a tracing specialist separately rather than treating correlated log identifiers as a span tree.

Do not infer success from silence.

## Reproduce 4 checks before changing the cohort

Use synthetic attempt IDs `enroll-a` and `enroll-b`, environment `staging`, release `pricing-r2`, and rule versions `control` and `candidate`. These are experiment inputs, not observed production measurements. Start with a candidate purchase that fails before commit, retry the same attempt successfully, roll back, replay that committed attempt, and finally submit a new attempt. A separate post-commit exception exercises the ambiguous response case.

The four acceptance checks are concrete:

1. A pre-commit exception leaves no purchase receipt and produces normalized release and environment context.
2. Retrying that attempt can commit once; replaying it after rollback returns the same receipt without a second purchase.
3. A fresh attempt after rollback selects the control rule.
4. A post-commit exception preserves the receipt, so retry does not apply the pricing decision again.

Save the Go program below as `main.go` and run it with `go run main.go`, with `INFRAI_API_KEY` supplied through the environment. It first retrieves the capture capability's discovery document, then exercises a local model of the purchase boundary. Discovery is public; the environment variable keeps credential handling consistent with the later authenticated adapter. Inspect the returned schema and examples before implementing that adapter. The local checks use an in-memory receipt store and event sink; they aren't a production transaction implementation or a Next.js integration. A real checkout needs an atomic durable uniqueness constraint around the purchase, plus the error adapter at the actual server boundary.

```go
package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"
)

func inspectCapture() error {
	key := os.Getenv("INFRAI_API_KEY")
	if key == "" {
		return fmt.Errorf("set INFRAI_API_KEY in the environment")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client := &http.Client{Timeout: 8 * time.Second}
	for attempt := 0; attempt < 3; attempt++ {
		req, err := http.NewRequestWithContext(ctx, "GET",
			"https://api.infrai.cc/v1/discovery/errors.capture", nil)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+key)
		res, err := client.Do(req)
		if err != nil {
			return err
		}
		body, readErr := io.ReadAll(io.LimitReader(res.Body, 2<<20))
		res.Body.Close()
		if readErr != nil {
			return readErr
		}
		if res.StatusCode == http.StatusTooManyRequests && attempt < 2 {
			delay := time.Second * time.Duration(1<<attempt)
			if raw := res.Header.Get("Retry-After"); raw != "" {
				if seconds, err := strconv.Atoi(raw); err == nil && seconds >= 0 {
					delay = time.Duration(seconds) * time.Second
				} else if date, err := http.ParseTime(raw); err == nil {
					delay = time.Until(date)
				}
			}
			if delay < 0 {
				delay = 0
			}
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
				continue
			}
		}
		if res.StatusCode < 200 || res.StatusCode >= 300 {
			return fmt.Errorf("discovery status %d: %s", res.StatusCode, body)
		}
		fmt.Println(string(body))
		return nil
	}
	return fmt.Errorf("discovery retry limit reached")
}

type Event struct {
	Attempt, Release, Environment, Rule string
	Committed                          bool
}

type Receipt struct{ Rule string }

type Checkout struct {
	Receipts map[string]Receipt
	Events   []Event
}

func (c *Checkout) purchase(id string, candidate bool, fault string) (Receipt, error) {
	if receipt, ok := c.Receipts[id]; ok {
		return receipt, nil
	}
	rule := "control"
	if candidate {
		rule = "candidate"
	}
	event := Event{id, "pricing-r2", "staging", rule, false}
	if fault == "before" {
		c.Events = append(c.Events, event)
		return Receipt{}, fmt.Errorf("purchase failed before commit")
	}
	receipt := Receipt{rule}
	c.Receipts[id] = receipt
	if fault == "after" {
		event.Committed = true
		c.Events = append(c.Events, event)
		return Receipt{}, fmt.Errorf("response failed after commit")
	}
	return receipt, nil
}

func require(ok bool, message string) {
	if !ok {
		panic(message)
	}
}

func main() {
	if err := inspectCapture(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	c := Checkout{Receipts: make(map[string]Receipt)}
	_, err := c.purchase("enroll-a", true, "before")
	require(err != nil && len(c.Receipts) == 0, "pre-commit isolation")
	e := c.Events[0]
	require(e.Release == "pricing-r2" && e.Environment == "staging" &&
		e.Rule == "candidate" && !e.Committed, "normalized context")
	a, err := c.purchase("enroll-a", true, "")
	require(err == nil, "retry commit")
	replayed, err := c.purchase("enroll-a", false, "")
	require(err == nil && replayed == a && len(c.Receipts) == 1,
		"replay after rollback")
	b, err := c.purchase("enroll-b", false, "")
	require(err == nil && b.Rule == "control", "fresh control purchase")
	_, err = c.purchase("enroll-c", true, "after")
	require(err != nil && c.Events[1].Committed, "post-commit context")
	replayed, err = c.purchase("enroll-c", false, "")
	require(err == nil && replayed.Rule == "candidate" &&
		len(c.Receipts) == 3 && len(c.Events) == 2, "post-commit replay")
	fmt.Println("All four local acceptance checks passed")
}
```

The awkward case is the last one. The response fails, the flag changes, and the caller retries; re-evaluating the rule before checking the receipt would rewrite the meaning of an already completed purchase. Error grouping alone cannot prevent that mistake. The code checks the receipt first for exactly that reason.

## Decide from evidence, then write the runbook

After the local checks, repeat the fixture through each real server entry point in a staging deployment. For the Infrai leg, inspect discovery, implement the documented capture shape, and use search plus group detail to inspect the normalized events by environment. Record whether the required context survives the round trip. Do not treat the local program's printed message as evidence that remote ingestion works.

An ingestion adapter must use explicit HTTP methods, bearer authentication from an environment variable, status checks, and bounded exponential retry on rate limiting that honors Retry-After. For writes, establish the supported idempotency contract before enabling retries. Keep one stable event identity per capture attempt across transport retries; keep purchase identity separate. An exception after commit must retain its committed context even if the current flag has changed by the time capture is retried.

Fail the rehearsal if a replay creates a second purchase, if a new attempt retains the candidate rule after rollback, or if the operator cannot locate the expected failures with their release and environment. Accept the server-capture candidate only after all four application checks and the remote retrieval checks pass. Record the actual observations for each tool, including a failure to retrieve an event; there are no measured vendor results in this note.

Stop the rollout on an ambiguous receipt.

The runbook should identify who changes the flag, who checks purchase receipts, and who owns notification delivery and scheduled reconciliation monitoring. Run the checks against API routes, route handlers, and server actions separately. A clean exception view does not prove that a scheduled worker ran. Keep that heartbeat decision with Healthchecks-style monitoring, and use an explicit notification workflow for paging. If flag change audits or evaluation statistics are acceptance requirements, evaluate a specialist flag platform before approving the rollout workflow.

## Sources

References for the investigation boundaries and evaluation design:

- [Prometheus instrumentation guidance](https://prometheus.io/docs/practices/instrumentation/)
- [GrowthBook feature flags and experimentation](https://www.growthbook.io/)
- [Sentry documentation](https://docs.sentry.io/)
- [Datadog error tracking documentation](https://docs.datadoghq.com/error_tracking/)
- [Healthchecks documentation](https://healthchecks.io/docs/)

If this server-capture boundary fits your system, start with the public schemas and runnable examples linked from the [Infrai capability sheet](https://docs.infrai.cc/llms.txt).
