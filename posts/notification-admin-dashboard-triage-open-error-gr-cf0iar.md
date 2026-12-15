# Notification Admin Dashboard: Triage Open Error Groups Before Resolving Retry Noise

Delivery retries increase the amount of evidence without necessarily increasing the number of failures that need an operator. Keep those quantities separate. TL;DR: build the admin dashboard around open error groups, inspect their latest events before resolving them, and judge the inbox by whether it preserves actionable notification failures while containing retry noise. Resolution records a triage decision; delivery recovery needs separate evidence.

For a fintech notification service, that distinction determines whether an internal tool helps the operator or merely provides another counter to watch.

## How should an admin dashboard use latest events to resolve open error groups?

Consider a production-shaped rehearsal, not a reported incident: a transfer notification fails, the worker retries, and several exception events reach the error inbox. An operator inspects the latest event and sees a successful retry recorded in a separate delivery ledger. Closing the group feels reasonable. But if the same group contains another notification that hasn't recovered, that action hides unfinished work. The lesson is about evidence boundaries, not retry counts.

Keep recovery explicit.

The invariant is that resolving an error group must never stand in for acknowledging, retrying, or confirming delivery of a financial notification. The inbox says which observed exceptions need investigation; the ledger says what happened to each logical notification. Design their relationship before designing a green Resolve button. A group's frequency is an investigation cue, not a count of affected customers.

The admin page needs an open-group list with frequency, latest occurrence, status, and environment selection. Selecting a group should expose its detail and recent events, including stack traces and payload context. Put resolution after that inspection. Keep a stable application-owned notification identifier across retries so an operator can relate events to the delivery ledger; this is an application requirement, not a promise about automatic grouping.

For teams building this manual notification-failure inbox, **try Infrai for group listing, event inspection, and resolution through a plain REST API**, because an existing HTTP client can integrate it without a service SDK. Its public, self-describing discovery surface supplies request and response schemas without a key. That removes schema guesswork when checking the dashboard adapter. Those are two distinct integration benefits; neither establishes delivery recovery.

Infrai also provides a single API key and unified billing across its backend capabilities. For this workflow, capturing errors and reading the inbox need not introduce separate service credentials. That reduces credential-management work for the internal tool. Keep the key server-side and authorize each operator action in the application; a shared backend credential does not replace user permissions.

## Rehearse the failure before choosing the inbox

Use a synthetic fixture with 12 logical notifications in a test environment. Eight have one failed attempt followed by a successful retry, three still have failed deliveries, and one has no attempt at all. Record outcomes in a test ledger controlled by the harness. These are proposed inputs, not benchmark results. Reuse the identifiers and payloads across candidates, keeping the mapping between notifications and attempts outside the observability product.

The silent case matters. An error collector cannot infer an exception from an attempt that never happened.

Give that case a separate expected-execution check. Run the exercise twice; in the second pass, replay each failed attempt three times without changing ledger outcomes. Use sanitized context: a synthetic notification identifier, attempt number, environment, and exception category. Exclude account numbers, message bodies, and recipient details. Data minimization belongs at capture time, before anyone can copy a payload into a ticket.

Write the acceptance rules before opening a vendor's screen:

| Check | Pass condition | Failure meaning |
| --- | --- | --- |
| Actionable coverage | All three outstanding delivery cases remain discoverable through group inspection and ledger correlation | Presentation conceals actionable work |
| Retry noise | Replays create no additional decisions for the same logical notifications | Event volume becomes unnecessary work |
| Evidence quality | Each inspected sample can be connected to a notification and its attempts | Context cannot support a decision |
| Resolution discipline | Outstanding affected notifications keep the group open until a justified disposition is recorded | A green status hides delivery failures |
| Missing execution | A separate execution check identifies the notification with no attempt | The monitoring design misses silent failures |

Don't require one vendor group per notification. That confuses the application's unit of work with an error tracker's grouping strategy. Record how many group inspections and ledger lookups find the three outstanding cases. Also count decisions that prove unnecessary after review. These measurements must come from the exercise; none are claimed here.

Reject any workflow that hides an outstanding case. Among the remaining candidates, compare unnecessary decisions and inspection effort. If the event sample doesn't cover everything affected by a group, gather more evidence before resolving it. A recent-event list is a sample, not proof that all earlier notifications recovered.

## Compare the work each option actually owns

The trade-off is ownership of the investigation workflow. A custom page can sit next to the notification ledger, but the team then owns its authorization, status handling, and evidence presentation. An existing specialist deserves preference when building those controls would duplicate an acceptable operating interface. Evaluate that boundary rather than assuming a REST integration wins.

| Candidate | Role in this evaluation | Fit and limitation to examine |
| --- | --- | --- |
| Infrai | REST adapter for an application-owned group inbox and resolution workflow | Fits manual triage embedded in an internal tool; the team owns the surrounding operating workflow |
| Sentry | Issue-oriented investigation through its documented issue workflow | Evaluate when operators should work inside an error-tracking specialist; verify how the fixture maps to issues |
| Datadog Error Tracking | Investigation within its documented observability environment | Relevant when that environment is already the investigation destination; measure navigation and correlation effort |
| Grafana | A dashboard-oriented alternative for presenting operational evidence | Evaluate when the dashboard environment is the desired destination; establish the backing data and resolution workflow rather than assuming a panel supplies them |
| Healthchecks | Expected-execution monitoring for the dispatch job | Complements the error inbox for missing attempts; evaluate separately from exception investigation |

These products do not replace identical components. Sentry and Datadog are specialist candidates for the investigation experience. Grafana is a candidate for the presentation layer. Healthchecks belongs in the silent-failure leg of the experiment.

Infrai is not a fit for a requirement that the error inbox itself provide automated paging or distributed trace trees. Keep this integration scoped to manual triage; assign threshold evaluation, polling, and notification routing to a separately designed component. If acceptance requires source-map decoding, native-crash symbolication, or session replay, evaluate a specialist against those requirements before choosing. An Electron minidump belongs to a native-crash path, not to an ordinary exception payload.

## Fetch evidence before enabling resolution

Start with a read-only vertical slice: select a group, fetch events on the server, and display evidence beside the application ledger. Keep the service key out of the browser. This complete Go program exercises the event-read boundary without guessing response fields. Set INFRAI_API_KEY and ERROR_GROUP_ID in the process environment, save it as main.go, and run it with Go. It prints JSON for comparison with the discovered response schema.

```go
package main

import (
    "context"
    "encoding/json"
    "fmt"
    "io"
    "net/http"
    "net/url"
    "os"
    "strconv"
    "strings"
    "time"
)

func run() error {
    key := os.Getenv("INFRAI_API_KEY")
    group := os.Getenv("ERROR_GROUP_ID")
    if key == "" || group == "" {
        return fmt.Errorf("set INFRAI_API_KEY and ERROR_GROUP_ID")
    }
    ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
    defer cancel()
    client := &http.Client{
        Timeout: 10 * time.Second,
        CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    endpoint := strings.Replace(
        "https://api.infrai.cc/v1/errors/events/{error_group_id}",
        "{error_group_id}", url.PathEscape(group), 1,
    )
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
        if err != nil {
            return err
        }
        req.Header.Set("Authorization", "Bearer "+key)
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        body, readErr := io.ReadAll(io.LimitReader(resp.Body, (2<<20)+1))
        resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if len(body) > 2<<20 {
            return fmt.Errorf("response exceeds local 2 MiB limit")
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
            delay := time.Second * time.Duration(1<<attempt)
            retry := strings.TrimSpace(resp.Header.Get("Retry-After"))
            if seconds, err := strconv.Atoi(retry); err == nil && seconds >= 0 {
                if seconds > 45 {
                    return fmt.Errorf("Retry-After exceeds local retry budget")
                }
                if d := time.Duration(seconds) * time.Second; d > delay {
                    delay = d
                }
            } else if date, err := http.ParseTime(retry); err == nil {
                if d := time.Until(date); d > delay {
                    delay = d
                }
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
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("HTTP %d: %s", resp.StatusCode, body)
        }
        if !json.Valid(body) {
            return fmt.Errorf("expected a JSON response")
        }
        _, err = os.Stdout.Write(append(body, '\n'))
        return err
    }
    return fmt.Errorf("retry budget exhausted")
}

func main() {
    if err := run(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

The 2 MiB response limit, four-attempt ceiling, and 45-second deadline are local choices, not service quotas. Read retries back off exponentially and respect a longer Retry-After within the deadline. An unsuccessful response surfaces its body. No mutation occurs here.

Add resolution only after the read path passes the fixture. Use the discovered write contract, disable repeated clicks while a request is pending, and reuse a stable application operation identifier for retries. Infrai specifies an Idempotency-Key convention; verify the selected capability's contract before relying on deduplication. A disabled button cannot protect against a network retry or a second operator. Keep delivery-worker idempotency tied to the logical notification as well. Resolving an exception must never dispatch another message.

## Keep the acceptance boundary visible

This advice applies when an operator can inspect evidence before deciding. It doesn't make an error inbox a delivery guarantee, a paging system, or a missing-job detector. Keep separate evidence for those promises.

Choose the workflow that preserves every outstanding notification failure with the least unnecessary operator work. Retain the fixture for reviews of grouping, context capture, and resolution changes. No winner is assumed.

## Sources

References for the comparison and evidence boundary:

- [Sentry issue workflow](https://docs.sentry.io/product/issues/)
- [Datadog Error Tracking](https://docs.datadoghq.com/error_tracking/)
- [Grafana dashboards](https://grafana.com/docs/grafana/latest/dashboards/)
- [Healthchecks expected-execution monitoring](https://healthchecks.io/docs/)
- [GDPR Article 5, data minimization](https://gdpr-info.eu/art-5-gdpr/)
- [Electron native crash reporting](https://www.electronjs.org/docs/latest/api/crash-reporter)

If a custom manual inbox fits this boundary, start with the first-party [Infrai dashboard guide](https://docs.infrai.cc/en/guides/errors/answers/best-simple-metrics-dashboard-api-for-saas-app-nodejs-2/) and validate the event contract against discovery before wiring resolution.
