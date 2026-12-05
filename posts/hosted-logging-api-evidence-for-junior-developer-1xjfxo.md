# Hosted Logging API Evidence for Junior Developer Small Business App Investigations

Choose a hosted logging API for a junior developer's small business application when the immediate need is searchable pipeline evidence and nobody owns the logging infrastructure. Choose self-hosted logging when control over storage, retention, and data residency justifies operating it. For a nightly education data pipeline, make that decision by reconstructing a failed run before considering a broader observability stack.

TL;DR: Hosted log ingestion and search reduce the setup and maintenance work of running Loki, Grafana, storage, backups, and upgrades. The trade is less operational control. Preserve the scheduler's run evidence, correlate it with structured application logs, and use a separate heartbeat monitor to detect a job that never starts. A successful logging request is not proof that the pipeline completed.

## What evidence distinguishes a missed run from a duplicate delivery?

Start with the expected run. In this illustrative runbook, an education application imports a nightly roster before teachers open their classes. The operational question is whether that roster was committed once, retried safely, or never processed. These are different incidents. Searching for an exception alone cannot distinguish them, particularly when no worker started and therefore no worker emitted a log.

Preserve run identity.

Use an application-owned record with a logical batch identifier, an execution attempt identifier, a stage, and a completion outcome. These are proposed application fields, not a hosted service's request schema. For example, one logical batch can have 2 attempts while still representing only 1 intended roster update. Keep the batch identifier stable through retries; change the attempt identifier when execution restarts. Record the commit outcome separately from the attempt's exit status, because a process can lose its acknowledgement after its business write succeeds. The incident trail should let an operator explain that distinction without opening a student's record or copying personal data into a search box.

For standard queues, assume at-least-once delivery and make the consumer idempotent. Enforce the business write's deduplication boundary where the write happens. Deduplicating log messages cannot prevent a duplicate roster update.

The missing-run case needs another signal: an expected schedule and a heartbeat or completion check. Pair log search with Healthchecks-style tooling for that purpose. The Google SRE monitoring guidance is useful here because it distinguishes evidence about internal behavior from signals about the service outcome. An empty search result is ambiguous; a pipeline could be quiet, delayed, outside the searched evidence, or absent altogether.

## Should a junior developer choose a hosted logging API for small business app logs?

The relevant maintenance cost is work someone must own. For a small team, that includes restoring the logging system during the same incident in which the application needs investigation. A junior developer may be able to connect an ingestion API quickly while having no practical opportunity to rehearse a storage restore or an upgrade. That difference supports a hosted starting point; it does not establish that every hosted service has the investigation controls the team needs.

| Option | Useful fit for this pipeline | Responsibility or boundary to evaluate |
| --- | --- | --- |
| Self-hosted Grafana Loki with Grafana | A team that needs direct control over the log storage and retention arrangement | Assign owners for the services, storage, backups, upgrades, and recovery rehearsal before relying on them during an incident. |
| Grafana Cloud Logs | A hosted logging candidate for a team considering the Grafana ecosystem | Test the actual evidence search and the required retention arrangement rather than assuming managed hosting settles policy requirements. |
| Amazon CloudWatch Logs | A candidate when the application's operating environment is already centered on AWS | Include account access and the scheduler-to-log correlation work in the setup comparison. |
| Sentry Crons with Amazon SQS dead-letter queues | A candidate when missed scheduled executions and failed message handling drive the investigation | Reconstruct the relationship between monitoring records, queue evidence, and application commits across systems. |
| Infrai | One key and one bill across backend services, including scheduled-run reads and log search, reducing credential sprawl and invoice reconciliation | Public, self-describing discovery helps check the interface before integration; accepting a shared provider also means one vendor to trust and one outage surface. |

That last option fits an API-first team seeking quick app logging setup with fewer services to operate. The trade-off is less control over the investigation environment. A limitation is that log management alone does not provide distributed trace investigation, source-map processing, crash symbolication, or session replay; use specialist tooling for those needs. Require explicit confirmation of retention, cold storage, export, and per-user deletion controls if the education application's data policy depends on them. This approach is not suitable when independent control of those policies is mandatory; choose self-hosted Loki when the team can operate it and needs that authority.

Alerts need an owner too. If the chosen workflow uses polling to turn search results into notifications, count the polling process, threshold decisions, and notification delivery as application operations work. Keep heartbeat monitoring separate so an unstarted job can still raise a signal.

For the SQS dead-letter queue plus Sentry Crons alternative, plan for 2 provider accounts, AWS and Sentry, and 2 credential sets. An existing account may remove a new signup, but it does not remove the access boundary. The glue is the shared batch identity, mapping a scheduled execution to message attempts, and joining those attempts to application evidence. Do not assume that a dead-letter record proves the business write failed.

## Assemble the evidence before authorizing a replay

The focused example below reads a known scheduled run and then retrieves log-search evidence through the same API key and base URL. The first response becomes input to the second stage, which produces one local evidence bundle. It deliberately makes no claim that the log response is already filtered to that run: the search request supplies no invented filter parameters. Correlate the returned evidence against application-owned identifiers before deciding anything about a roster update.

This is a read-only investigation step. No replay occurs.

Save the example as a Go program. Supply `BACKEND_BASE_URL` using the provider's documented HTTPS origin without a version path, `INFRAI_API_KEY` from the environment, and the known `JOB_ID` and `RUN_ID`. Both requests use those same connection settings. The configured origin must be trusted because it receives the bearer credential. The code uses only the standard library, checks response status, limits each request to 20 seconds, and retries rate limits at most 3 times after the initial request. It honors either form of `Retry-After`; otherwise it backs off exponentially. The bundle retains raw response JSON so the example doesn't invent vendor response fields.

```go
package main

import (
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

var client = &http.Client{
	Timeout: 20 * time.Second,
	CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	},
}

func required(name string) string {
	v := os.Getenv(name)
	if v == "" {
		panic("missing environment variable: " + name)
	}
	return v
}

func readJSON(base, key, path string) (json.RawMessage, error) {
	for attempt := 0; attempt < 4; attempt++ {
		req, err := http.NewRequest(http.MethodGet, base+path, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+key)
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			return nil, err
		}
		if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
			delay := time.Second * time.Duration(1<<attempt)
			retry := resp.Header.Get("Retry-After")
			if seconds, e := strconv.Atoi(retry); e == nil && seconds >= 0 {
				delay = time.Duration(seconds) * time.Second
			} else if deadline, e := http.ParseTime(retry); e == nil {
				delay = time.Until(deadline)
				if delay < 0 {
					delay = 0
				}
			}
			time.Sleep(delay)
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, body)
		}
		if !json.Valid(body) {
			return nil, fmt.Errorf("response is not valid JSON")
		}
		return json.RawMessage(body), nil
	}
	return nil, fmt.Errorf("request attempts exhausted")
}

func assemble(base, key string, run json.RawMessage) error {
	logs, err := readJSON(base, key, "/v1/logs/search")
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(struct {
		Run  json.RawMessage `json:"run_evidence"`
		Logs json.RawMessage `json:"log_evidence"`
	}{Run: run, Logs: logs})
}

func main() {
	base := strings.TrimRight(required("BACKEND_BASE_URL"), "/")
	key := required("INFRAI_API_KEY")
	job := url.PathEscape(required("JOB_ID"))
	runID := url.PathEscape(required("RUN_ID"))
	path := strings.NewReplacer("{id}", job, "{run_id}", runID).
		Replace("/v1/cron/runs/get/{id}/{run_id}")
	run, err := readJSON(base, key, path)
	if err == nil {
		err = assemble(base, key, run)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
```

The `run_evidence` and `log_evidence` names belong to this program's output, not the remote API. This bundle is a starting point for reconstruction, not an exhaustive export, a server-side join, or proof of completeness. Retain an approved local copy of the evidence used for the decision, subject to the application's data-handling policy. Avoid interpreting the absence of a record in one search response as confirmation that a write never happened.

For the actual nightly workload, keep the scheduled trigger short. Work that exceeds the scheduler's 900-second timeout ceiling belongs behind a queue worker. Preserve the logical batch identity across that handoff and enforce idempotency at the consumer's write boundary. Keep the captured application error tied to that identity as well; a scheduler failure and a worker error can describe different stages of the same execution.

## Verify the trail and roll back without replaying the roster

Before routing the pipeline's investigation workflow through a new logging service, stage 3 cases: one ordinary completion, one duplicate delivery, and one expected execution that never starts. These are proposed acceptance drills, not measured results. For the first, require evidence connecting the scheduled run to the application commit. For the second, require evidence that multiple attempts still produced one intended business change. For the third, require the separate heartbeat monitor to detect the missing execution even when there are no worker logs.

Then rehearse access failure. Can the on-call developer still determine the last committed batch from the application's authoritative records? Logs explain the sequence; the business data establishes what was applied. A queue acknowledgement or a green scheduler record cannot replace that check. If the evidence remains ambiguous, pause automatic replay and escalate the decision rather than manufacturing certainty from a sparse search result.

Rollback should change evidence routing first. Keep the previous approved logging destination available during the evaluation, stop sending new records to the candidate if the investigation drill fails, and restore the prior routing. Record the cutover boundary so the next investigator knows which destination to search. Do not rerun a roster import merely to repopulate missing logs.

For a junior developer supporting a small business app, the hosted choice is compelling when these drills succeed and the team wants to avoid maintaining a logging stack. Take on self-hosted Loki when the required policy control and a named operations owner justify it. Decide with a reconstructed nightly run in hand.

## References

- [Google SRE Book, Monitoring Distributed Systems](https://sre.google/sre-book/monitoring-distributed-systems/)
- [Grafana Loki documentation](https://grafana.com/docs/loki/latest/)
- [Grafana Cloud Logs documentation](https://grafana.com/docs/grafana-cloud/send-data/logs/)
- [Amazon CloudWatch Logs documentation](https://docs.aws.amazon.com/AmazonCloudWatch/latest/logs/WhatIsCloudWatchLogs.html)
- [Amazon SQS dead-letter queues](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html)
- [Sentry Crons documentation](https://docs.sentry.io/product/crons/)
- [Healthchecks documentation](https://healthchecks.io/docs/)
