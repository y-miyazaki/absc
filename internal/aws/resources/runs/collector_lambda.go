//revive:disable:comments-density reason: parser-focused collector code is intentionally compact.
package runs

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/cloudtrail"
	cloudtrailtypes "github.com/aws/aws-sdk-go-v2/service/cloudtrail/types"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	cloudwatchlogstypes "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs/types"
	resourcescore "github.com/y-miyazaki/absc/internal/aws/resources/core"
	"github.com/y-miyazaki/absc/internal/helpers"
)

const (
	lambdaFilterPatternPlatformReport               = "\"platform.report\""
	lambdaFilterPatternReportLine                   = "\"REPORT RequestId\""
	lambdaFloatBitSize                              = 64
	lambdaInitialSearchSpan                         = time.Minute
	lambdaKeepFirst                   lambdaRunKeep = 0
	lambdaKeepLast                    lambdaRunKeep = 1
	lambdaMillisecondsPerSecond                     = 1000.0
	lambdaPatternFetchMultiplier                    = 2
	lambdaPlatformReportType                        = "platform.report"
	lambdaSplitParts                                = 2
	lambdaStatusCompleted                           = "COMPLETED"
	lambdaStatusFailed                              = "FAILED"
)

var (
	lambdaDurationPattern  = regexp.MustCompile(`Duration:\s*(\d+(?:\.\d+)?)\s*ms`)
	lambdaErrorTypePattern = regexp.MustCompile(`Error Type:\s*([A-Za-z0-9._-]+)`)
	lambdaStatusPattern    = regexp.MustCompile(`Status:\s*([A-Za-z_]+)`)
)

// lambdaRunKeep selects which end of a time-ordered read is returned.
type lambdaRunKeep int

type lambdaCollector struct {
	caches *runCollectorCaches
	ctSvc  *cloudtrail.Client
	svc    *cloudwatchlogs.Client
}

type lambdaPlatformReport struct {
	Type   string                     `json:"type"`
	Record lambdaPlatformReportRecord `json:"record"`
}

type lambdaPlatformReportMetrics struct {
	DurationMs float64 `json:"durationMs"`
}

type lambdaPlatformReportRecord struct {
	ErrorType string                      `json:"errorType"`
	RequestID string                      `json:"requestId"`
	Status    string                      `json:"status"`
	Metrics   lambdaPlatformReportMetrics `json:"metrics"`
}

func newLambdaCollector(svc *cloudwatchlogs.Client, ctSvc *cloudtrail.Client, caches *runCollectorCaches) *lambdaCollector {
	return &lambdaCollector{caches: caches, ctSvc: ctSvc, svc: svc}
}

//nolint:gocritic // CollectOptions is shared as a value object across collectors.
func (c *lambdaCollector) Collect(ctx context.Context, schedule *resourcescore.Schedule, targetARN, runJobName string, hints TargetHints, opts resourcescore.CollectOptions) ([]resourcescore.Run, error) {
	_ = runJobName
	_ = hints
	description := fmt.Sprintf("Lambda function=%s", c.functionName(targetARN))
	runs, err := getCachedRunsForCollector(c.caches, c, schedule.TargetAction, targetARN, description, func() ([]resourcescore.Run, error) {
		return c.collectRuns(ctx, schedule.TargetAction, targetARN, opts.Since, opts.Until, opts.MaxResults)
	})
	if err != nil {
		return nil, fmt.Errorf("collect lambda runs for target %s: %w", targetARN, err)
	}
	return runs, nil
}

func (*lambdaCollector) Service() string { return "lambda" }

func (c *lambdaCollector) cloudTrailResourceIDs(functionTarget string) []string {
	trimmed := strings.TrimSpace(functionTarget)
	if trimmed == "" {
		return nil
	}
	ids := appendUniqueTrimmedResourceIDs(nil, trimmed)
	return appendUniqueTrimmedResourceIDs(ids, c.functionName(functionTarget))
}

func (c *lambdaCollector) collectCloudTrailRuns(ctx context.Context, targetAction, functionTarget string, since, until time.Time, maxResults int) ([]resourcescore.Run, error) {
	runs, err := collectCloudTrailRunsForResources(ctx, c.ctSvc, targetAction, c.cloudTrailResourceIDs(functionTarget), since, until, maxResults, c.caches, c.runsFromCloudTrailEvent)
	if err != nil {
		return nil, fmt.Errorf("collect lambda cloudtrail runs: %w", err)
	}
	return runs, nil
}

func (c *lambdaCollector) collectRuns(ctx context.Context, targetAction, functionTarget string, since, until time.Time, maxResults int) ([]resourcescore.Run, error) {
	if !isMeasurableAction(c.Service(), targetAction) {
		runs, err := c.collectCloudTrailRuns(ctx, targetAction, functionTarget, since, until, maxResults)
		if err != nil {
			return nil, fmt.Errorf("collect non-measurable lambda action via cloudtrail: %w", err)
		}
		return runs, nil
	}

	functionName := c.functionName(functionTarget)
	if functionName == "" {
		return make([]resourcescore.Run, 0), nil
	}

	// Use a map to deduplicate runs across both filter patterns.
	runsByID := make(map[string]resourcescore.Run)
	for _, filterPattern := range []string{lambdaFilterPatternReportLine, lambdaFilterPatternPlatformReport} {
		matchedRuns, err := c.collectRunsWithPattern(ctx, functionName, since, until, maxResults*lambdaPatternFetchMultiplier, filterPattern)
		if err != nil {
			return nil, fmt.Errorf("collect lambda runs with filter %s for %s: %w", filterPattern, functionName, err)
		}
		for runIndex := range matchedRuns {
			run := matchedRuns[runIndex]
			// RunID is the CloudWatch Logs event ID, or the event timestamp when the ID is absent.
			runsByID[run.RunID] = run
		}
	}

	runs := make([]resourcescore.Run, 0, len(runsByID))
	for runID := range runsByID {
		runs = append(runs, runsByID[runID])
	}

	slices.SortStableFunc(runs, func(left, right resourcescore.Run) int {
		return c.runSortTime(&right).Compare(c.runSortTime(&left))
	})
	if len(runs) > maxResults {
		return runs[:maxResults], nil
	}
	return runs, nil
}

// collectRunsWithPattern returns the newest runs of the window, up to maxResults.
// FilterLogEvents only reads forward in time, so when the first read fills the limit,
// the window is read again in slices that start at the end and double in length.
func (c *lambdaCollector) collectRunsWithPattern(ctx context.Context, functionName string, since, until time.Time, maxResults int, filterPattern string) ([]resourcescore.Run, error) {
	runs, err := c.filterRuns(ctx, functionName, since, until, since, maxResults, filterPattern, lambdaKeepFirst)
	if err != nil {
		return nil, fmt.Errorf("read lambda runs for %s: %w", functionName, err)
	}
	if len(runs) < maxResults {
		return runs, nil
	}

	end := until
	if end.IsZero() {
		end = time.Now()
	}
	newest := make([]resourcescore.Run, 0, maxResults)
	for span := lambdaInitialSearchSpan; len(newest) < maxResults && !end.Before(since); span *= 2 {
		start := end.Add(-span)
		if start.Before(since) {
			start = since
		}
		sliceRuns, sliceErr := c.filterRuns(ctx, functionName, start, end, since, maxResults-len(newest), filterPattern, lambdaKeepLast)
		if sliceErr != nil {
			return nil, fmt.Errorf("read newest lambda runs for %s: %w", functionName, sliceErr)
		}
		newest = append(sliceRuns, newest...)
		// Both bounds of FilterLogEvents are inclusive, in milliseconds.
		end = start.Add(-time.Millisecond)
	}
	return newest, nil
}

func (c *lambdaCollector) durationSec(message string) int64 {
	if report, ok := c.parsePlatformReport(message); ok {
		if report.Record.Metrics.DurationMs <= 0 {
			return 0
		}
		return int64(math.Ceil(report.Record.Metrics.DurationMs / lambdaMillisecondsPerSecond))
	}
	match := lambdaDurationPattern.FindStringSubmatch(message)
	if len(match) < lambdaSplitParts {
		return 0
	}
	milliseconds, err := strconv.ParseFloat(match[1], lambdaFloatBitSize)
	if err != nil || milliseconds <= 0 {
		return 0
	}
	return int64(math.Ceil(milliseconds / lambdaMillisecondsPerSecond))
}

func (*lambdaCollector) eventIDOrTime(eventID *string, timestamp time.Time) string {
	if eventID != nil && *eventID != "" {
		return *eventID
	}
	return helpers.FormatRFC3339NanoUTC(timestamp)
}

// filterRuns reads the log events between start and end in time order and returns the
// first or the last limit runs, as selected by keep.
func (c *lambdaCollector) filterRuns(ctx context.Context, functionName string, start, end, since time.Time, limit int, filterPattern string, keep lambdaRunKeep) ([]resourcescore.Run, error) {
	pageSize := pageSizeForLimit(limit, cloudWatchLogsFilterEventsPageSizeMax)
	input := &cloudwatchlogs.FilterLogEventsInput{LogGroupName: aws.String("/aws/lambda/" + functionName), StartTime: aws.Int64(start.UnixMilli()), FilterPattern: aws.String(filterPattern), Limit: &pageSize}
	if !end.IsZero() {
		input.EndTime = aws.Int64(end.UnixMilli())
	}
	p := cloudwatchlogs.NewFilterLogEventsPaginator(c.svc, input)
	runs := make([]resourcescore.Run, 0, limit)
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("filter lambda logs for %s: %w", functionName, err)
		}
		for eventIndex := range page.Events {
			run, ok := c.runFromLogEvent(page.Events[eventIndex], since)
			if !ok {
				continue
			}
			runs = append(runs, run)
			if keep == lambdaKeepFirst && len(runs) >= limit {
				return runs, nil
			}
		}
		if len(runs) > limit {
			runs = runs[len(runs)-limit:]
		}
	}
	return runs, nil
}

func (*lambdaCollector) functionName(functionTarget string) string {
	trimmed := strings.TrimSpace(functionTarget)
	if trimmed == "" {
		return ""
	}
	if strings.Contains(trimmed, ":function:") {
		parts := strings.SplitN(trimmed, ":function:", lambdaSplitParts)
		if len(parts) == lambdaSplitParts {
			return strings.SplitN(parts[1], ":", lambdaSplitParts)[0]
		}
	}
	if strings.Contains(trimmed, ":") {
		return helpers.ResourceNameFromARN(trimmed)
	}
	return trimmed
}

func (*lambdaCollector) parsePlatformReport(message string) (lambdaPlatformReport, bool) {
	var report lambdaPlatformReport
	if err := json.Unmarshal([]byte(strings.TrimSpace(message)), &report); err != nil {
		return lambdaPlatformReport{}, false
	}
	if !strings.EqualFold(strings.TrimSpace(report.Type), lambdaPlatformReportType) {
		return lambdaPlatformReport{}, false
	}
	return report, true
}

func (c *lambdaCollector) runFromLogEvent(event cloudwatchlogstypes.FilteredLogEvent, since time.Time) (resourcescore.Run, bool) {
	if event.Timestamp == nil || event.Message == nil {
		return resourcescore.Run{}, false
	}
	end := helpers.FromMillis(*event.Timestamp)
	if end.IsZero() || end.Before(since) {
		return resourcescore.Run{}, false
	}

	durationSec := c.durationSec(*event.Message)
	start := end
	if durationSec > 0 {
		start = end.Add(-time.Duration(durationSec) * time.Second)
	}

	run := resourcescore.Run{RunID: c.eventIDOrTime(event.EventId, end), Status: c.runStatus(*event.Message), StartAt: helpers.FormatRFC3339UTC(start), EndAt: helpers.FormatRFC3339UTC(end), SourceService: "lambda"}
	if durationSec > 0 {
		duration := durationSec
		run.DurationSec = &duration
	}
	return run, true
}

func (*lambdaCollector) runSortTime(run *resourcescore.Run) time.Time {
	if parsed, err := time.Parse(time.RFC3339, run.EndAt); err == nil {
		return parsed
	}
	if parsed, err := time.Parse(time.RFC3339, run.StartAt); err == nil {
		return parsed
	}
	return time.Time{}
}

func (c *lambdaCollector) runStatus(message string) string {
	if c.runStatusDetail(message) == lambdaStatusCompleted {
		return lambdaStatusCompleted
	}
	return lambdaStatusFailed
}

func (c *lambdaCollector) runStatusDetail(message string) string {
	if report, ok := c.parsePlatformReport(message); ok {
		return c.statusDetailFromFields(report.Record.Status, report.Record.ErrorType)
	}
	lower := strings.ToLower(message)
	if strings.Contains(lower, "task timed out") || strings.Contains(lower, "status: timeout") {
		return "TIMED_OUT"
	}
	if strings.Contains(lower, "outofmemory") || strings.Contains(lower, "out of memory") {
		return "OUT_OF_MEMORY"
	}
	if match := lambdaStatusPattern.FindStringSubmatch(message); len(match) == lambdaSplitParts {
		errorType := ""
		if errorMatch := lambdaErrorTypePattern.FindStringSubmatch(message); len(errorMatch) == lambdaSplitParts {
			errorType = errorMatch[1]
		}
		return c.statusDetailFromFields(match[1], errorType)
	}
	return lambdaStatusCompleted
}

func (*lambdaCollector) runsFromCloudTrailEvent(event *cloudtrailtypes.Event, since time.Time) []cloudTrailActionRun {
	runs := genericCloudTrailRunsFromEvent(
		event,
		since,
		lambdaCloudTrailRequestResourceKeys,
	)
	for runIndex := range runs {
		runs[runIndex].run.SourceService = "cloudtrail"
	}
	return runs
}

func (*lambdaCollector) statusDetailFromFields(status, errorType string) string {
	normalizedStatus := strings.ToUpper(strings.TrimSpace(status))
	normalizedErrorType := strings.ToUpper(strings.TrimSpace(errorType))
	if strings.Contains(normalizedErrorType, "OUTOFMEMORY") {
		return "OUT_OF_MEMORY"
	}
	switch normalizedStatus {
	case "TIMEOUT", "TIMED_OUT":
		return "TIMED_OUT"
	case "ERROR", "FAILURE", "FAILED":
		return lambdaStatusFailed
	}
	return lambdaStatusCompleted
}
