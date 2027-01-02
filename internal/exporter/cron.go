// Package exporter renders collected schedules into JSON, HTML, and CSV outputs.
//
//revive:disable:comments-density reason: data-shaping code is clearer without line-by-line commentary.
package exporter

import (
	"embed"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"html/template"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/y-miyazaki/absc/internal/aws/resources"
	"github.com/y-miyazaki/absc/internal/helpers"
	"github.com/y-miyazaki/go-common/pkg/utils"
)

const (
	awsCronFieldCount    = 6
	defaultDirPermission = 0o750
	errorsHTMLTemplate   = `<!doctype html>
<html lang="en">
<head>
	<meta charset="utf-8" />
	<meta name="viewport" content="width=device-width, initial-scale=1" />
	<title>ABSC Errors</title>
	<style>
		body { font-family: "Noto Sans", "Segoe UI", sans-serif; margin: 24px; color: #1d2730; }
		h1 { margin: 0 0 8px; }
		.meta { color: #5f6b76; margin-bottom: 14px; font-size: 13px; }
		.toplink { margin-bottom: 12px; }
		table { border-collapse: collapse; width: 100%; }
		th, td { border: 1px solid #d7e0e7; padding: 8px; text-align: left; vertical-align: top; }
		th { background: #f3f8f8; }
		.mono { font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", "Courier New", monospace; white-space: pre-wrap; }
	</style>
</head>
<body>
	<h1>ABSC Errors</h1>
	<div class="meta">Generated at {{ .GeneratedAt }} | Account: {{ if .AccountName }}{{ .AccountName }}({{ .AccountID }}){{ else }}{{ .AccountID }}{{ end }} | Timezone: {{ .Timezone }} | Count: {{ len .Errors }}</div>
	<div class="toplink"><a href="index.html">&larr; Back to timeline</a></div>
	{{ if .Errors }}
	<table>
		<tr><th>Service</th><th>Region</th><th>Message</th></tr>
		{{ range .Errors }}
		<tr>
			<td>{{ .Service }}</td>
			<td>{{ .Region }}</td>
			<td class="mono">{{ .Message }}</td>
		</tr>
		{{ end }}
	</table>
	{{ else }}
	<p>No errors.</p>
	{{ end }}
</body>
</html>`
	hourLabelStep                      = 1
	hoursPerDay                        = 24
	minutesPerSlot                     = 10
	outputVersion                      = "1.0"
	runInSlotCategoryNotObservable     = "not_observable_target"
	runInSlotCategoryNotScheduledToday = "not_scheduled_today"
	runInSlotCategoryObservable        = "observable"
	slotIssueCollectedRunsCapped       = "COLLECTED_RUNS_CAPPED"
	slotIssueNoRunInWindow             = "NO_RUN_IN_WINDOW"
	slotIssueRunNotAlignedToSlot       = "RUN_NOT_ALIGNED_TO_SLOT"
	slotLabelTimeLayout                = "15:04"
	slotMinutes                        = 10
	slotsPerHour                       = 6
	slotsPerTimelineDay                = 144
)

var (
	//go:embed html_template.html
	htmlTemplate string

	//go:embed assets/icons/*.svg
	iconAssets embed.FS

	observableTargetKinds = map[string]struct{}{
		"batch":         {},
		"ecs":           {},
		"glue":          {},
		"lambda":        {},
		"redshift":      {},
		"stepfunctions": {},
	}
)

// AlignmentIssue reports a collected run that could not be aligned with an expected slot.
//
//nolint:tagliatelle // AlignmentIssue is a stable external snake_case JSON schema.
type AlignmentIssue struct {
	ScheduleID   string `json:"schedule_id"`
	ScheduleName string `json:"schedule_name"`
	RunID        string `json:"run_id"`
	RunStartAt   string `json:"run_start_at"`
	RunEndAt     string `json:"run_end_at,omitempty"`
	Reason       string `json:"reason"`
}

// BuildOutputOptions controls optional output shaping behavior.
type BuildOutputOptions struct {
	IncludeNonSlotRuns bool
}

// ErrRecord is the rendered soft-error record emitted during collection.
//
//nolint:tagliatelle // ErrRecord is a stable external snake_case JSON schema.
type ErrRecord struct {
	Service string `json:"service"`
	Region  string `json:"region"`
	Message string `json:"message"`
}

// Output is the top-level serialized document consumed by the HTML viewer and JSON export.
//
//nolint:tagliatelle // Output is a stable external snake_case JSON schema.
type Output struct {
	Version     string           `json:"version"`
	GeneratedAt string           `json:"generated_at"`
	AccountName string           `json:"account_name,omitempty"`
	AccountID   string           `json:"account_id"`
	Timezone    string           `json:"timezone"`
	Schedules   []Schedule       `json:"schedules"`
	Alignment   []AlignmentIssue `json:"alignment_issues,omitempty"`
	Errors      []ErrRecord      `json:"errors"`
	Window      Window           `json:"window"`
}

// Run is the rendered execution record associated with a schedule.
//
//nolint:tagliatelle // Run is a stable external snake_case JSON schema.
type Run struct {
	RunID         string `json:"run_id"`
	Status        string `json:"status"`
	StartAt       string `json:"start_at,omitempty"`
	StartLabel    string `json:"start_label,omitempty"`
	EndAt         string `json:"end_at,omitempty"`
	EndLabel      string `json:"end_label,omitempty"`
	DurationSec   *int64 `json:"duration_sec,omitempty"`
	SourceService string `json:"source_service"`
}

// Schedule is the rendered schedule view model used by JSON and HTML outputs.
//
//nolint:tagliatelle // Schedule is a stable external snake_case JSON schema.
type Schedule struct {
	TargetAction               string         `json:"target_action,omitempty"`
	ID                         string         `json:"id"`
	Description                string         `json:"description,omitempty"`
	ScheduleGroupName          string         `json:"schedule_group_name,omitempty"`
	ScheduleName               string         `json:"schedule_name"`
	ScheduleExpression         string         `json:"schedule_expression"`
	ScheduleExpressionTimezone string         `json:"schedule_expression_timezone,omitempty"`
	ScheduleExpressionTZLabel  string         `json:"schedule_expression_timezone_label,omitempty"`
	NextInvocationAt           string         `json:"next_invocation_at,omitempty"`
	NextInvocationLabel        string         `json:"next_invocation_label,omitempty"`
	Service                    string         `json:"service"`
	TargetKind                 string         `json:"target_kind"`
	TargetID                   string         `json:"target_id,omitempty"`
	TargetName                 string         `json:"target_name,omitempty"`
	TargetService              string         `json:"target_service"`
	Region                     string         `json:"region"`
	TargetARN                  string         `json:"target_arn"`
	RunInSlotCategory          string         `json:"run_in_slot_category"`
	TriggerType                string         `json:"trigger_type"`
	TriggerLabel               string         `json:"trigger_label"`
	Runs                       []Run          `json:"runs"`
	SlotRunIssues              []SlotRunIssue `json:"slot_run_issues,omitempty"`
	DisplaySlots               []int          `json:"display_slots,omitempty"`
	Slots                      []int          `json:"slots"`
	ExpectedInWindow           bool           `json:"expected_in_window"`
	Enabled                    bool           `json:"enabled"`
	RunsCapped                 bool           `json:"runs_capped,omitempty"`
}

// SlotRunIssue describes a schedule slot that did not map cleanly to collected runs.
//
//nolint:tagliatelle // SlotRunIssue is a stable external snake_case JSON schema.
type SlotRunIssue struct {
	SlotLabel string `json:"slot_label"`
	Reason    string `json:"reason"`
	SlotIndex int    `json:"slot_index"`
}

// Window describes the rendered timeline range and slot labels.
//
//nolint:tagliatelle // Window is a stable external snake_case JSON schema.
type Window struct {
	Start       string   `json:"start"`
	End         string   `json:"end"`
	Label       string   `json:"label,omitempty"`
	HourLabels  []string `json:"hour_labels,omitempty"`
	SlotLabels  []string `json:"slot_labels,omitempty"`
	SlotMinutes int      `json:"slot_minutes"`
}

// BuildOutput renders the default output document for the given schedules and errors.
func BuildOutput(accountID string, now, since time.Time, loc *time.Location, schedules []resources.Schedule, errs []resources.ErrorRecord) Output {
	return BuildOutputWithOptions(accountID, now, since, loc, schedules, errs, BuildOutputOptions{})
}

// BuildOutputWithOptions renders the output document with optional view-model adjustments.
func BuildOutputWithOptions(accountID string, now, since time.Time, loc *time.Location, schedules []resources.Schedule, errs []resources.ErrorRecord, options BuildOutputOptions) Output {
	// Anchor the window to the local calendar day of `since` (lookback start).
	// With the default --days-ago 1, this shows the previous day's full timeline.
	sinceInLoc := since.In(loc)
	dayStart := time.Date(sinceInLoc.Year(), sinceInLoc.Month(), sinceInLoc.Day(), 0, 0, 0, 0, loc)
	windowEnd := dayStart.Add(hoursPerDay * time.Hour)
	out := Output{
		Version:     outputVersion,
		GeneratedAt: now.Format(time.RFC3339),
		AccountID:   accountID,
		Timezone:    loc.String(),
		Window: Window{
			Start:       dayStart.Format(time.RFC3339),
			End:         dayStart.Add(hoursPerDay * time.Hour).Format(time.RFC3339),
			Label:       dayStart.Format("2006-01-02 (Mon)"),
			SlotMinutes: slotMinutes,
			HourLabels:  buildHourLabels(dayStart),
			SlotLabels:  buildSlotLabels(dayStart),
		},
		Schedules: make([]Schedule, 0, len(schedules)),
		Alignment: make([]AlignmentIssue, 0),
		Errors:    make([]ErrRecord, 0, len(errs)),
	}

	for scheduleIndex := range schedules {
		s := schedules[scheduleIndex]
		displaySlots := remapFallbackSlots(s.Slots, dayStart, scheduleSourceLocation(s.ScheduleExpressionTimezone), loc)
		slots := scheduleSlotsInWindow(s.ScheduleExpression, s.ScheduleExpressionTimezone, s.Slots, dayStart, windowEnd, loc)
		windowRuns := make([]Run, 0, len(s.Runs))
		for runIndex := range s.Runs {
			r := s.Runs[runIndex]
			startAt := convertRFC3339ToLocation(r.StartAt, loc)
			endAt := convertRFC3339ToLocation(r.EndAt, loc)
			if !runOverlapsWindow(startAt, endAt, dayStart, windowEnd) {
				continue
			}
			windowRuns = append(windowRuns, Run{
				RunID:         r.RunID,
				Status:        r.Status,
				StartAt:       startAt,
				StartLabel:    formatDisplayTimestamp(startAt, loc),
				EndAt:         endAt,
				EndLabel:      formatDisplayTimestamp(endAt, loc),
				DurationSec:   r.DurationSec,
				SourceService: r.SourceService,
			})
		}

		// rate() slots are counted from 00:00, not from the real start time, so they can
		// neither hide a run nor show a missed one.
		isRate := strings.HasPrefix(strings.TrimSpace(s.ScheduleExpression), "rate(")
		alignedRuns := make([]Run, 0, len(windowRuns))
		misalignedRuns := make([]Run, 0)
		for runIndex := range windowRuns {
			run := windowRuns[runIndex]
			if isRate || runOverlapsScheduledSlots(&run, slots, dayStart) {
				alignedRuns = append(alignedRuns, run)
				continue
			}
			misalignedRuns = append(misalignedRuns, run)
		}

		runs := alignedRuns
		if options.IncludeNonSlotRuns {
			runs = windowRuns
		}

		isObservableTarget := isObservableTargetKind(s.TargetKind, observableTargetKinds)
		isEventTrigger := s.TriggerType == "event"
		expectedInWindow := isEventTrigger || scheduleExpectedInWindow(s.ScheduleExpression, s.ScheduleExpressionTimezone, dayStart, windowEnd)
		runInSlotCategory := runInSlotCategoryObservable
		if !isObservableTarget {
			runInSlotCategory = runInSlotCategoryNotObservable
		} else if !expectedInWindow {
			runInSlotCategory = runInSlotCategoryNotScheduledToday
		}
		emitSlotIssues := runInSlotCategory == runInSlotCategoryObservable
		var slotIssues []SlotRunIssue
		if s.Enabled && emitSlotIssues && !isRate {
			issueReason := slotIssueNoRunInWindow
			if s.RunsCapped {
				issueReason = slotIssueCollectedRunsCapped
			} else if len(windowRuns) > 0 {
				issueReason = slotIssueRunNotAlignedToSlot
			}
			slotIssues = buildSlotRunIssues(slots, windowRuns, dayStart, issueReason)
		}
		nextInvocationAt := convertRFC3339ToLocation(s.NextInvocationAt, loc)
		out.Schedules = append(out.Schedules, Schedule{
			ID:                         s.ID,
			Service:                    s.Service,
			Description:                s.Description,
			ScheduleGroupName:          s.ScheduleGroupName,
			ScheduleName:               s.ScheduleName,
			ScheduleExpression:         s.ScheduleExpression,
			ScheduleExpressionTimezone: s.ScheduleExpressionTimezone,
			ScheduleExpressionTZLabel:  scheduleTimezoneLabel(s.ScheduleExpressionTimezone, dayStart),
			Enabled:                    s.Enabled,
			Region:                     s.Region,
			TargetARN:                  s.TargetARN,
			TargetKind:                 s.TargetKind,
			TargetAction:               s.TargetAction,
			TargetService:              s.TargetService,
			TargetID:                   s.TargetID,
			TargetName:                 s.TargetName,
			NextInvocationAt:           nextInvocationAt,
			NextInvocationLabel:        formatDisplayTimestamp(nextInvocationAt, loc),
			DisplaySlots:               displaySlots,
			Slots:                      slots,
			SlotRunIssues:              slotIssues,
			ExpectedInWindow:           expectedInWindow,
			RunInSlotCategory:          runInSlotCategory,
			RunsCapped:                 s.RunsCapped,
			TriggerType:                s.TriggerType,
			TriggerLabel:               s.TriggerLabel,
			Runs:                       runs,
		})

		for runIndex := range misalignedRuns {
			run := misalignedRuns[runIndex]
			out.Alignment = append(out.Alignment, AlignmentIssue{
				ScheduleID:   s.ID,
				ScheduleName: s.ScheduleName,
				RunID:        run.RunID,
				RunStartAt:   run.StartAt,
				RunEndAt:     run.EndAt,
				Reason:       "run does not overlap any scheduled slot in the displayed window",
			})
		}
	}

	seenErrors := make(map[string]struct{}, len(errs))
	for errorIndex := range errs {
		e := errs[errorIndex]
		key := e.Service + "|" + e.Region + "|" + e.Message
		if _, ok := seenErrors[key]; ok {
			continue
		}
		seenErrors[key] = struct{}{}
		out.Errors = append(out.Errors, ErrRecord{Service: e.Service, Region: e.Region, Message: e.Message})
	}

	return out
}

// WriteErrorsHTML writes the error report page for a rendered output document.
func WriteErrorsHTML(path string, out *Output) (retErr error) {
	tpl, err := template.New("errors").Parse(errorsHTMLTemplate)
	if err != nil {
		return fmt.Errorf("parse errors html template: %w", err)
	}

	cleanPath := filepath.Clean(path)
	f, err := os.Create(cleanPath) // #nosec G304 -- validated application output path
	if err != nil {
		return fmt.Errorf("create errors html file: %w", err)
	}
	defer func() {
		if closeErr := f.Close(); closeErr != nil && retErr == nil {
			retErr = fmt.Errorf("close errors html file: %w", closeErr)
		}
	}()

	if execErr := tpl.Execute(f, out); execErr != nil {
		return fmt.Errorf("render errors html file: %w", execErr)
	}

	return nil
}

// WriteHTML writes the interactive HTML timeline for a rendered output document.
func WriteHTML(path string, out *Output) (retErr error) {
	//nolint:errchkjson // Keep explicit error handling to satisfy the project rule that errors must not be ignored.
	b, err := json.Marshal(out)
	if err != nil {
		return fmt.Errorf("marshal html payload: %w", err)
	}

	html := htmlTemplate
	html = strings.ReplaceAll(html, "@@INDEX_TITLE@@", "ABSC Cron Timeline")
	html = strings.ReplaceAll(html, "@@PAYLOAD@@", string(b))

	cleanPath := filepath.Clean(path)
	f, err := os.Create(cleanPath) // #nosec G304 -- validated application output path
	if err != nil {
		return fmt.Errorf("create html file: %w", err)
	}
	defer func() {
		if closeErr := f.Close(); closeErr != nil && retErr == nil {
			retErr = fmt.Errorf("close html file: %w", closeErr)
		}
	}()

	if _, writeErr := f.WriteString(html); writeErr != nil {
		return fmt.Errorf("write html file: %w", writeErr)
	}

	if iconErr := writeIconAssets(filepath.Dir(cleanPath)); iconErr != nil {
		return fmt.Errorf("write html assets: %w", iconErr)
	}

	return nil
}

// WriteJSON writes the JSON representation of a rendered output document.
func WriteJSON(path string, out *Output) (retErr error) {
	cleanPath := filepath.Clean(path)
	f, err := os.Create(cleanPath) // #nosec G304 -- validated application output path
	if err != nil {
		return fmt.Errorf("create json file: %w", err)
	}
	defer func() {
		if closeErr := f.Close(); closeErr != nil && retErr == nil {
			retErr = fmt.Errorf("close json file: %w", closeErr)
		}
	}()

	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	if encodeErr := enc.Encode(out); encodeErr != nil {
		return fmt.Errorf("encode json: %w", encodeErr)
	}
	return nil
}

// WriteSlotRunIssuesCSV writes slot/run mismatch diagnostics as CSV.
func WriteSlotRunIssuesCSV(path string, out *Output) (retErr error) {
	cleanPath := filepath.Clean(path)
	f, err := os.Create(cleanPath) // #nosec G304 -- validated application output path
	if err != nil {
		return fmt.Errorf("create slot run issues csv file: %w", err)
	}
	defer func() {
		if closeErr := f.Close(); closeErr != nil && retErr == nil {
			retErr = fmt.Errorf("close slot run issues csv file: %w", closeErr)
		}
	}()

	w := csv.NewWriter(f)

	header := []string{"schedule_id", "schedule_name", "region", "target_service", "slot_index", "slot_label", "reason", "runs_capped"}
	if writeErr := w.Write(header); writeErr != nil {
		return fmt.Errorf("write csv header: %w", writeErr)
	}

	for i := range out.Schedules {
		s := out.Schedules[i]
		for j := range s.SlotRunIssues {
			issue := s.SlotRunIssues[j]
			row := []string{
				utils.EscapeCSVFormula(s.ID),
				utils.EscapeCSVFormula(s.ScheduleName),
				s.Region,
				utils.EscapeCSVFormula(s.TargetService),
				strconv.Itoa(issue.SlotIndex),
				issue.SlotLabel,
				issue.Reason,
				strconv.FormatBool(s.RunsCapped),
			}
			if writeErr := w.Write(row); writeErr != nil {
				return fmt.Errorf("write csv row: %w", writeErr)
			}
		}
	}

	w.Flush()
	if flushErr := w.Error(); flushErr != nil {
		return fmt.Errorf("flush csv writer: %w", flushErr)
	}

	return nil
}

func buildSlotRunIssues(slots []int, runs []Run, windowStart time.Time, reason string) []SlotRunIssue {
	if len(slots) != slotsPerTimelineDay {
		return nil
	}

	issues := make([]SlotRunIssue, 0)
	for idx, v := range slots {
		if v != 1 {
			continue
		}
		if slotHasRunOverlap(idx, runs, windowStart) {
			continue
		}
		issues = append(issues, SlotRunIssue{
			SlotIndex: idx,
			SlotLabel: buildSlotLabel(windowStart, idx),
			Reason:    reason,
		})
	}
	return issues
}

func isObservableTargetKind(targetKind string, observableKinds map[string]struct{}) bool {
	_, ok := observableKinds[strings.ToLower(strings.TrimSpace(targetKind))]
	return ok
}

// scheduleExpectedInWindow reports whether the expression can fire in the window.
// Only a parsable cron expression can rule the window out; rate(), at(), and malformed
// expressions are treated as expected so slot issues are not silently suppressed.
func scheduleExpectedInWindow(expression, expressionTimezone string, windowStart, windowEnd time.Time) bool {
	if _, ok := cronExpressionFields(expression); !ok {
		return true
	}
	return hasActiveSlot(scheduleSlotsInWindow(expression, expressionTimezone, nil, windowStart, windowEnd, windowStart.Location()))
}

// cronExpressionFields returns the fields of a well-formed cron() expression.
func cronExpressionFields(expression string) ([]string, bool) {
	expr := strings.TrimSpace(expression)
	if !strings.HasPrefix(expr, "cron(") || !strings.HasSuffix(expr, ")") {
		return nil, false
	}
	fields := strings.Fields(strings.TrimSuffix(strings.TrimPrefix(expr, "cron("), ")"))
	return fields, len(fields) == awsCronFieldCount
}

func matchAWSCronExpression(fields []string, t time.Time) bool {
	return helpers.MatchAWSCronExpression(fields, t)
}

func scheduleSlotsInWindow(expression, expressionTimezone string, fallbackSlots []int, windowStart, windowEnd time.Time, displayLoc *time.Location) []int {
	fields, ok := cronExpressionFields(expression)
	if !ok {
		return remapFallbackSlots(fallbackSlots, windowStart, scheduleSourceLocation(expressionTimezone), displayLoc)
	}

	windowStartInDisplay := windowStart.In(displayLoc)
	windowEndInDisplay := windowEnd.In(displayLoc)
	result := make([]int, slotsPerTimelineDay)
	for candidate := windowStartInDisplay; candidate.Before(windowEndInDisplay); candidate = candidate.Add(time.Minute) {
		if !matchAWSCronExpression(fields, candidate.In(scheduleSourceLocation(expressionTimezone))) {
			continue
		}
		idx := int(candidate.Sub(windowStartInDisplay) / (time.Duration(slotMinutes) * time.Minute))
		if idx >= 0 && idx < len(result) {
			result[idx] = 1
		}
	}

	return result
}

func hasActiveSlot(slots []int) bool {
	return slices.Contains(slots, 1)
}

func buildSlotLabel(windowStart time.Time, slotIndex int) string {
	start := windowStart.Add(time.Duration(slotIndex*slotMinutes) * time.Minute)
	end := start.Add(time.Duration(slotMinutes) * time.Minute)
	return start.Format(slotLabelTimeLayout) + " - " + end.Format(slotLabelTimeLayout)
}

// parseRunSpan parses the start and end of a run. A missing or invalid end means the
// run is treated as an instant at its start.
func parseRunSpan(startAt, endAt string) (start, end time.Time, ok bool) {
	start, err := time.Parse(time.RFC3339, strings.TrimSpace(startAt))
	if err != nil {
		return time.Time{}, time.Time{}, false
	}
	end = start
	if parsedEnd, parseErr := time.Parse(time.RFC3339, strings.TrimSpace(endAt)); parseErr == nil {
		end = parsedEnd
	}
	return start, end, true
}

func slotHasRunOverlap(slotIndex int, runs []Run, windowStart time.Time) bool {
	slotStart := windowStart.Add(time.Duration(slotIndex*slotMinutes) * time.Minute)
	slotEnd := slotStart.Add(time.Duration(slotMinutes) * time.Minute)
	for runIndex := range runs {
		start, end, ok := parseRunSpan(runs[runIndex].StartAt, runs[runIndex].EndAt)
		if ok && start.Before(slotEnd) && !end.Before(slotStart) {
			return true
		}
	}
	return false
}

func buildHourLabels(dayStart time.Time) []string {
	labels := make([]string, 0, hoursPerDay/hourLabelStep)
	for hour := 0; hour < hoursPerDay; hour += hourLabelStep {
		labels = append(labels, dayStart.Add(time.Duration(hour)*time.Hour).Format("15"))
	}
	return labels
}

func buildSlotLabels(dayStart time.Time) []string {
	labels := make([]string, 0, slotsPerTimelineDay)
	for i := range slotsPerTimelineDay {
		labels = append(labels, buildSlotLabel(dayStart, i))
	}
	return labels
}

func formatDisplayTimestamp(value string, loc *time.Location) string {
	v := strings.TrimSpace(value)
	if v == "" {
		return ""
	}
	t, err := time.Parse(time.RFC3339, v)
	if err != nil {
		return value
	}
	return t.In(loc).Format("2006-01-02 15:04:05 MST")
}

func runOverlapsWindow(startAt, endAt string, windowStart, windowEnd time.Time) bool {
	start, end, ok := parseRunSpan(startAt, endAt)
	if !ok {
		return true
	}
	return start.Before(windowEnd) && !end.Before(windowStart)
}

func runOverlapsScheduledSlots(run *Run, slots []int, windowStart time.Time) bool {
	if len(slots) != slotsPerTimelineDay {
		return true
	}
	start, end, ok := parseRunSpan(run.StartAt, run.EndAt)
	if !ok {
		return true
	}

	windowEnd := windowStart.Add(hoursPerDay * time.Hour)
	if end.Before(windowStart) || !start.Before(windowEnd) {
		return true
	}

	slotDuration := time.Duration(slotMinutes) * time.Minute
	clampedStart := start
	if clampedStart.Before(windowStart) {
		clampedStart = windowStart
	}
	clampedEnd := end
	if !clampedEnd.Before(windowEnd) {
		clampedEnd = windowEnd.Add(-time.Nanosecond)
	}

	startIdx := int(clampedStart.Sub(windowStart) / slotDuration)
	endIdx := int(clampedEnd.Sub(windowStart) / slotDuration)
	if startIdx < 0 {
		startIdx = 0
	}
	if endIdx >= slotsPerTimelineDay {
		endIdx = slotsPerTimelineDay - 1
	}
	if endIdx < startIdx {
		return true
	}

	for i := startIdx; i <= endIdx; i++ {
		if slots[i] == 1 {
			return true
		}
	}
	return false
}

// convertRFC3339ToLocation converts canonical UTC/offset timestamps into
// the user-selected CLI timezone for output rendering.
func convertRFC3339ToLocation(value string, loc *time.Location) string {
	return helpers.ConvertRFC3339ToLocation(value, loc)
}

// remapFallbackSlots converts a wall-clock slot template of srcLoc into the display
// window. Display slots are elapsed time from the window start, so each one looks up the
// source wall clock at its last instant. This also holds on daylight saving days.
func remapFallbackSlots(slots []int, windowStart time.Time, srcLoc, dstLoc *time.Location) []int {
	if len(slots) != slotsPerTimelineDay {
		return slots
	}

	result := make([]int, len(slots))
	dayStart := time.Date(windowStart.Year(), windowStart.Month(), windowStart.Day(), 0, 0, 0, 0, dstLoc)
	for i := range result {
		lastInstant := dayStart.Add(time.Duration((i+1)*slotMinutes)*time.Minute - time.Nanosecond).In(srcLoc)
		result[i] = slots[lastInstant.Hour()*slotsPerHour+lastInstant.Minute()/minutesPerSlot]
	}
	return result
}

func scheduleSourceLocation(exprTZ string) *time.Location {
	return helpers.LoadLocationOrUTC(exprTZ)
}

func scheduleTimezoneLabel(exprTZ string, reference time.Time) string {
	raw := strings.TrimSpace(exprTZ)
	loc := scheduleSourceLocation(raw)
	name := raw
	if name == "" {
		name = loc.String()
	}
	if name == "" {
		name = "UTC"
	}
	_, offsetSeconds := reference.In(loc).Zone()
	return name + " (" + formatUTCOffset(offsetSeconds) + ")"
}

func formatUTCOffset(offsetSeconds int) string {
	return helpers.FormatUTCOffset(offsetSeconds)
}

func writeIconAssets(baseDir string) error {
	iconsDir := filepath.Join(baseDir, "assets", "icons")
	if err := os.MkdirAll(iconsDir, defaultDirPermission); err != nil {
		return fmt.Errorf("create icons directory: %w", err)
	}

	entries, err := iconAssets.ReadDir("assets/icons")
	if err != nil {
		return fmt.Errorf("read embedded icons: %w", err)
	}

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		// embed.FS paths always use "/", so filepath.Join would break on Windows.
		embeddedPath := "assets/icons/" + entry.Name()
		b, readErr := iconAssets.ReadFile(embeddedPath)
		if readErr != nil {
			return fmt.Errorf("read embedded icon %s: %w", entry.Name(), readErr)
		}
		outPath := filepath.Join(iconsDir, entry.Name())
		if writeErr := writeIconFile(outPath, b); writeErr != nil {
			return fmt.Errorf("write icon file %s: %w", outPath, writeErr)
		}
	}

	return nil
}

// writeIconFile creates the icon like the other outputs, so the umask decides who can read it.
func writeIconFile(filePath string, content []byte) (retErr error) {
	f, err := os.Create(filepath.Clean(filePath)) // #nosec G304 -- validated application output path
	if err != nil {
		return fmt.Errorf("create: %w", err)
	}
	defer func() {
		if closeErr := f.Close(); closeErr != nil && retErr == nil {
			retErr = fmt.Errorf("close: %w", closeErr)
		}
	}()

	if _, writeErr := f.Write(content); writeErr != nil {
		return fmt.Errorf("write: %w", writeErr)
	}
	return nil
}
