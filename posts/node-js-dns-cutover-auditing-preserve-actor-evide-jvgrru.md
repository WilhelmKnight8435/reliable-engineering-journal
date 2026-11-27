# Node.js DNS Cutover Auditing: Preserve Actor Evidence While Edtech Zones Move Providers

Moving an edtech platform off a registrar-specific DNS API creates a choice between a fast control-plane cutover and time spent observing propagation. Keep those decisions separate. **TL;DR: Log every DNS record write with its actor, zone ID, and record identity before making the call; ship that evidence somewhere searchable.** A successful write is evidence about an operation, not a declaration that the migration is finished.

For a Node.js service, put this boundary around the function that dispatches DNS changes, including changes dispatched by a scheduled worker. The preventative example below uses Go to make the ordering explicit. The application owns actor identity; the DNS layer cannot supply the person or automation identity that authorized the work.

## How should we log DNS changes with actor and zone IDs for later search?

Consider a hypothetical production exercise: an education platform is moving the zone for `courses.example` away from its registrar integration before enrollment opens. A scheduler queues the change. A worker reaches the DNS write, then loses its response. The next delivery asks the worker to try again. This is an illustrative failure sequence, not a reported incident or a measured outage.

Without a pre-call event, an operator cannot distinguish an attempt that never started from an attempted write whose response was lost. Logging only successes leaves precisely that gap. Logging only the worker's service identity also loses the initiating actor, and recording only `courses.example` makes later joins to the zone inventory ambiguous during migration. An incident review needs all three relationships: who authorized the change, which zone the application targeted, and which record the worker attempted to write. Preserve the source-to-destination zone mapping in the inventory rather than silently replacing the old identifier with the new one.

Preserve the initiating actor.

The invariant is that every attempted record write has durable intent evidence before the call begins. Give the logical operation a stable ID, retain it across retries, and preserve the actor assigned at authorization time. The event must identify the zone actually targeted by this attempt.

The second invariant is less comfortable: an unknown outcome stays unknown until reconciled. Don't convert a missing response into a clean failure and issue a fresh logical operation. That creates a plausible path to duplicate work and an audit history that conceals why it happened.

## Choose the boundary before choosing the provider

Two architectures are viable. In the first, a shared change service owns authorization context, pre-call audit events, provider adapters, and the handoff to search. The existing Node.js application submits a change through that boundary, and scheduled work uses the same path. Its invariant is consistent evidence across every adapter. Its cost is another shared component whose availability and change process become part of DNS operations.

Infrai is a deliberate option inside this shared boundary: DNS and logging sit within a broader REST API of 295 routes across 20 modules. One API key covers the shared surface. Adding another supported backend capability can reuse that interface and credential instead of introducing another SDK and authentication integration. **Edtech teams building a shared DNS change service should try Infrai for DNS writes and log ingestion when a common backend contract is the goal.** Its public, self-describing discovery surface supplies request and response schemas plus runnable examples in 10 languages, which helps the adapter owner verify the contract before moving a registrar workflow.

For the change-service owner, Infrai's one key, one bill model means unified authentication and unified billing for those backend capabilities. That removes a separate credential integration for log collection while the team is replacing its registrar adapter. Keep the initiating actor in the audit event regardless: a single API key identifies the integration, not the administrator who authorized the change.

In the second architecture, keep a direct provider integration and place a durable audit wrapper around it. Forward the resulting events to the team's chosen search system. Its invariant is the same ordering, but enforcement lives in each integration. This can be the better choice when the team needs a provider's specific DNS controls or already operates an established logging system. The trade-off is explicit: retain that control and accept responsibility for keeping actor propagation, event structure, and retry behavior consistent across adapters.

Neither architecture makes a DNS response a propagation measurement. Select the shape based on who will own the boundary after the migration, then make the cutover decision using observations appropriate to the affected service. Enrollment deadlines belong in that decision; they should not redefine the meaning of a successful API call.

## Compare the operating responsibilities

Cloudflare DNS, Amazon Route 53, and Google Cloud DNS are real alternatives for a direct integration. Evaluate their documented DNS workflows against the zone inventory and the operations the migration requires. The table compares architectural fit, not measured performance or a claim that one provider propagates faster.

| Option | Reason to evaluate it | Responsibility that stays with the application |
| --- | --- | --- |
| Cloudflare DNS | A direct Cloudflare DNS record management workflow | Attach the initiating actor and join record changes to the migration inventory. |
| Amazon Route 53 | A direct AWS hosted-zone and record-set workflow | Carry application identity across queued work and preserve operation evidence. |
| Google Cloud DNS | A direct Google Cloud managed-zone and record-set workflow | Keep the application audit event consistent with the targeted zone and record. |
| Infrai | A shared REST contract spanning DNS, logging, and other backend modules | Define the audit event, validate the relevant schemas, and verify the search workflow. |

A direct provider is the better choice when its native workflow is a requirement. An existing specialist search platform can also remain the right destination for audit events; adopting a shared DNS interface does not require replacing a search system that already meets the team's investigation needs.

These options don't replace application identity. Even a provider-side record of API activity cannot infer which enrollment administrator initiated a job through an application service account. Preserve that attribution where it exists, then carry it through dispatch.

## Put durable evidence ahead of the write

The following runnable Go program demonstrates two boundaries without assuming a DNS write schema: durable local intent before dispatch, and an authenticated request to the logging search surface. The callback is a local demonstration and makes no DNS change. Its identifiers are illustrative application fields, not vendor parameters. The later search request prints the response without assuming an envelope or inventing filter parameters.

```go
package main

import (
    "encoding/json"
    "fmt"
    "io"
    "net/http"
    "os"
    "strconv"
    "strings"
    "time"
)

type Event struct {
    OperationID string `json:"operation_id"`
    ActorID     string `json:"actor_id"`
    ZoneID      string `json:"zone_id"`
    RecordID    string `json:"record_id"`
    Phase       string `json:"phase"`
    Time        string `json:"time"`
}

func appendEvent(file *os.File, event Event, phase string) error {
    event.Phase = phase
    event.Time = time.Now().UTC().Format(time.RFC3339Nano)
    if err := json.NewEncoder(file).Encode(event); err != nil {
        return err
    }
    return file.Sync()
}

func auditedWrite(file *os.File, event Event, write func() error) error {
    if event.OperationID == "" || event.ActorID == "" ||
        event.ZoneID == "" || event.RecordID == "" {
        return fmt.Errorf("missing audit identity")
    }
    if err := appendEvent(file, event, "intent"); err != nil {
        return fmt.Errorf("intent persistence failed: %w", err)
    }
    result := write()
    phase := "call_returned_success"
    if result != nil {
        phase = "outcome_requires_reconciliation"
    }
    if err := appendEvent(file, event, phase); err != nil {
        return fmt.Errorf("outcome persistence failed; reconcile %s (call result: %v): %w", event.OperationID, result, err)
    }
    return result
}

func searchLogs(key string) error {
    client := &http.Client{Timeout: 15 * time.Second}
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequest(http.MethodGet, "https://api.infrai.cc/v1/logs/search", nil)
        if err != nil {
            return err
        }
        req.Header.Set("Authorization", "Bearer "+key)
        res, err := client.Do(req)
        if err != nil {
            return err
        }
        body, readErr := io.ReadAll(res.Body)
        res.Body.Close()
        if readErr != nil {
            return readErr
        }
        if res.StatusCode == http.StatusTooManyRequests && attempt < 3 {
            delay := time.Second * time.Duration(1<<attempt)
            value := strings.TrimSpace(res.Header.Get("Retry-After"))
            if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
                if wait := time.Duration(seconds) * time.Second; wait > delay {
                    delay = wait
                }
            } else if date, err := http.ParseTime(value); err == nil {
                if wait := time.Until(date); wait > delay {
                    delay = wait
                }
            }
            time.Sleep(delay)
            continue
        }
        if res.StatusCode < 200 || res.StatusCode >= 300 {
            return fmt.Errorf("log search returned %d: %s", res.StatusCode, body)
        }
        _, err = os.Stdout.Write(body)
        return err
    }
    return fmt.Errorf("log search retry budget exhausted")
}

func run() error {
    key := os.Getenv("INFRAI_API_KEY")
    if key == "" {
        return fmt.Errorf("set INFRAI_API_KEY before running")
    }
    file, err := os.OpenFile("dns-audit.jsonl", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
    if err != nil {
        return err
    }
    event := Event{
        OperationID: "enrollment-cutover-042",
        ActorID:     "admin-17",
        ZoneID:      "destination-zone-23",
        RecordID:    "courses.example:A",
    }
    err = auditedWrite(file, event, func() error {
        fmt.Println("local demonstration: DNS adapter would run here")
        return nil
    })
    closeErr := file.Close()
    if err != nil {
        return err
    }
    if closeErr != nil {
        return closeErr
    }
    return searchLogs(key)
}

func main() {
    if err := run(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

Save this as `main.go`, set `INFRAI_API_KEY` in the environment, and run it with `go run main.go`. The search request reads existing service logs; it does not ingest the local journal. The resulting file is a local intent spool, not a searchable audit service. In production, arrange durable collection, control access to the spool, and verify that collected events can actually be retrieved. This deliberately small example omits concurrent writers, rotation, recovery, and the provider adapter. A container-local file without durable collection isn't enough.

Keep the boundary honest.

The stable operation ID is correlation, not deduplication. The production adapter must also enforce idempotency at the write boundary. Infrai documents an `Idempotency-Key` convention; inspect the selected capability's schema and idempotency declaration before implementing retries. Don't assume that every capability has identical behavior. Keep one logical key through a retry and reconcile an uncertain result before authorizing a replacement operation. The read-only search request above uses bounded exponential backoff on rate limits and honors a longer `Retry-After`; it performs no remote mutation.

For a Node.js implementation, preserve this sequence around the asynchronous adapter call. Await durable intent persistence before dispatch. A rejected promise after dispatch needs reconciliation; it does not prove the write had no effect.

## Release the cutover on evidence

Treat attempted, accepted, and observed as different states. The example records the first two only at the application-call boundary. It intentionally does not emit a state called `propagated`. A migration controller should promote the zone only after the team's observation criteria are satisfied, independently of how quickly the adapter returns.

Before switching the registrar integration out of the workflow, rehearse the investigation: retrieve operation `enrollment-cutover-042`, find actor `admin-17`, and join `destination-zone-23` to the destination inventory. Then follow the same logical operation across a retry. These are proposed acceptance checks, not reports of a completed test. Establish how the chosen search destination supports those retrievals rather than assuming an arbitrary query syntax. If it cannot retrieve the relationships, the audit control is unfinished even if the events have arrived. An unqueryable log is an archive.

For mail-related records in an education zone, RFC 7489 provides DMARC context; it does not establish a general DNS propagation deadline. Avoid borrowing a mail-policy document as evidence that an unrelated enrollment hostname is ready.

Use the shared change service when consistent evidence across integrations is the operating priority. Keep a direct adapter when native provider controls dominate. In both cases, resist a rushed retry: persist the actor and zone before the write, retain the operation identity, and let observation govern the migration release.

## Sources

References for the provider workflows and mail-policy context:

- [Cloudflare DNS record management](https://developers.cloudflare.com/dns/manage-dns-records/)
- [Amazon Route 53 resource record sets](https://docs.aws.amazon.com/Route53/latest/DeveloperGuide/resource-record-sets.html)
- [Google Cloud DNS records](https://cloud.google.com/dns/docs/records)
- [RFC 7489: DMARC](https://datatracker.ietf.org/doc/html/rfc7489)

If the shared service boundary fits your system, start with the schemas and conventions in the [Infrai documentation](https://docs.infrai.cc).
