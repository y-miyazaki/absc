//revive:disable:comments-density reason: table-driven tests are self-explanatory via subtest names.

package exporter

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/y-miyazaki/absc/internal/aws/resources"
)

func TestBuildOutput_WindowAnchoredToSinceDay(t *testing.T) {
	t.Parallel()

	loc, err := time.LoadLocation("Asia/Tokyo")
	if err != nil {
		t.Fatalf("time.LoadLocation() error = %v", err)
	}

	now := time.Date(2026, 3, 19, 11, 30, 0, 0, loc)
	since := now.Add(-24 * time.Hour)

	out := BuildOutput("123456789012", now, since, loc, nil, nil)

	wantStart := time.Date(2026, 3, 18, 0, 0, 0, 0, loc).Format(time.RFC3339)
	wantEnd := time.Date(2026, 3, 19, 0, 0, 0, 0, loc).Format(time.RFC3339)

	if out.Window.Start != wantStart {
		t.Fatalf("window.start = %q, want %q", out.Window.Start, wantStart)
	}
	if out.Window.End != wantEnd {
		t.Fatalf("window.end = %q, want %q", out.Window.End, wantEnd)
	}
}

func TestBuildOutput_PopulatesDisplayLabels(t *testing.T) {
	t.Parallel()

	loc := time.UTC
	now := time.Date(2026, 3, 19, 11, 30, 0, 0, loc)
	since := now.Add(-24 * time.Hour)

	out := BuildOutput(
		"123456789012",
		now,
		since,
		loc,
		[]resources.Schedule{{
			ScheduleName:               "example-schedule",
			ScheduleExpression:         "cron(30 0-12 * * ? *)",
			ScheduleExpressionTimezone: "UTC",
			NextInvocationAt:           "2026-03-19T05:30:00Z",
			Service:                    "eventbridge_scheduler",
			TargetKind:                 "stepfunctions",
			ID:                         "id-1",
			TargetService:              "Step Functions",
			TargetARN:                  "arn:aws:scheduler:::aws-sdk:sfn:startExecution",
			Enabled:                    true,
			Slots: func() []int {
				slots := make([]int, 144)
				slots[3] = 1
				return slots
			}(),
			Runs: []resources.Run{{
				RunID:         "run-1",
				Status:        "SUCCEEDED",
				StartAt:       "2026-03-18T00:30:30Z",
				EndAt:         "2026-03-18T00:37:19Z",
				SourceService: "stepfunctions",
			}},
		}},
		nil,
	)

	if got, want := len(out.Window.HourLabels), 24; got != want {
		t.Fatalf("len(window.hour_labels) = %d, want %d", got, want)
	}
	if got, want := len(out.Window.SlotLabels), 144; got != want {
		t.Fatalf("len(window.slot_labels) = %d, want %d", got, want)
	}
	if got, want := out.Window.Label, "2026-03-18 (Wed)"; got != want {
		t.Fatalf("window.label = %q, want %q", got, want)
	}
	if got, want := out.Window.SlotLabels[3], "00:30 - 00:40"; got != want {
		t.Fatalf("window.slot_labels[3] = %q, want %q", got, want)
	}

	if got, want := out.Schedules[0].NextInvocationLabel, "2026-03-19 05:30:00 UTC"; got != want {
		t.Fatalf("schedule.next_invocation_label = %q, want %q", got, want)
	}
	if got, want := out.Schedules[0].ScheduleExpressionTZLabel, "UTC (UTC+00:00)"; got != want {
		t.Fatalf("schedule.schedule_expression_timezone_label = %q, want %q", got, want)
	}
	if got, want := out.Schedules[0].Runs[0].StartLabel, "2026-03-18 00:30:30 UTC"; got != want {
		t.Fatalf("run.start_label = %q, want %q", got, want)
	}
	if got, want := out.Schedules[0].Runs[0].EndLabel, "2026-03-18 00:37:19 UTC"; got != want {
		t.Fatalf("run.end_label = %q, want %q", got, want)
	}
}

func TestBuildOutput_FiltersRunsOutsideWindow(t *testing.T) {
	t.Parallel()

	loc := time.UTC
	now := time.Date(2026, 3, 19, 5, 10, 0, 0, loc)
	since := now.Add(-24 * time.Hour)

	out := BuildOutput(
		"123456789012",
		now,
		since,
		loc,
		[]resources.Schedule{{
			ScheduleName:               "window-check-schedule",
			ScheduleExpression:         "cron(0 0-10 * * ? *)",
			ScheduleExpressionTimezone: "UTC",
			Service:                    "eventbridge_scheduler",
			TargetKind:                 "stepfunctions",
			ID:                         "id-window",
			TargetService:              "Step Functions",
			TargetARN:                  "arn:aws:scheduler:::aws-sdk:sfn:startExecution",
			Enabled:                    true,
			Slots: func() []int {
				slots := make([]int, 144)
				slots[36] = 1 // 06:00 - 06:10
				return slots
			}(),
			Runs: []resources.Run{
				{RunID: "in-window", Status: "SUCCEEDED", StartAt: "2026-03-18T06:00:49Z", EndAt: "2026-03-18T06:01:07Z", SourceService: "stepfunctions"},
				{RunID: "out-window-late", Status: "SUCCEEDED", StartAt: "2026-03-19T00:00:49Z", EndAt: "2026-03-19T00:01:00Z", SourceService: "stepfunctions"},
				{RunID: "out-window-early", Status: "SUCCEEDED", StartAt: "2026-03-17T23:50:00Z", EndAt: "2026-03-17T23:59:59Z", SourceService: "stepfunctions"},
			},
		}},
		nil,
	)

	if got, want := len(out.Schedules), 1; got != want {
		t.Fatalf("len(schedules) = %d, want %d", got, want)
	}
	if got, want := len(out.Schedules[0].Runs), 1; got != want {
		t.Fatalf("len(runs) = %d, want %d", got, want)
	}
	if got, want := out.Schedules[0].Runs[0].RunID, "in-window"; got != want {
		t.Fatalf("run_id = %q, want %q", got, want)
	}
	if got, want := len(out.Alignment), 0; got != want {
		t.Fatalf("len(alignment_issues) = %d, want %d", got, want)
	}
}

func TestBuildOutput_ReportsRunAlignmentIssues(t *testing.T) {
	t.Parallel()

	loc := time.UTC
	now := time.Date(2026, 3, 19, 1, 0, 0, 0, loc)
	since := now.Add(-24 * time.Hour)

	out := BuildOutput(
		"123456789012",
		now,
		since,
		loc,
		[]resources.Schedule{{
			ScheduleName:               "misaligned-schedule",
			ScheduleExpression:         "cron(0 0 * * ? *)",
			ScheduleExpressionTimezone: "UTC",
			Service:                    "eventbridge_scheduler",
			TargetKind:                 "stepfunctions",
			ID:                         "id-misaligned",
			TargetService:              "Step Functions",
			TargetARN:                  "arn:aws:scheduler:::aws-sdk:sfn:startExecution",
			Enabled:                    true,
			Slots:                      append([]int{1}, make([]int, 143)...),
			Runs: []resources.Run{{
				RunID:         "run-misaligned",
				Status:        "SUCCEEDED",
				StartAt:       "2026-03-18T00:20:00Z",
				EndAt:         "2026-03-18T00:21:00Z",
				SourceService: "stepfunctions",
			}},
		}},
		nil,
	)

	if got, want := len(out.Alignment), 1; got != want {
		t.Fatalf("len(alignment_issues) = %d, want %d", got, want)
	}
	if got, want := out.Alignment[0].ScheduleName, "misaligned-schedule"; got != want {
		t.Fatalf("alignment_issues[0].schedule_name = %q, want %q", got, want)
	}
	if got, want := out.Alignment[0].RunID, "run-misaligned"; got != want {
		t.Fatalf("alignment_issues[0].run_id = %q, want %q", got, want)
	}
}

func TestBuildOutputWithOptions_IncludeNonSlotRuns(t *testing.T) {
	t.Parallel()

	loc := time.UTC
	now := time.Date(2026, 3, 19, 1, 0, 0, 0, loc)
	since := now.Add(-24 * time.Hour)

	out := BuildOutputWithOptions(
		"123456789012",
		now,
		since,
		loc,
		[]resources.Schedule{{
			ScheduleName:               "misaligned-schedule",
			ScheduleExpression:         "cron(0 0 * * ? *)",
			ScheduleExpressionTimezone: "UTC",
			Service:                    "eventbridge_scheduler",
			TargetKind:                 "stepfunctions",
			ID:                         "id-misaligned",
			TargetService:              "Step Functions",
			TargetARN:                  "arn:aws:scheduler:::aws-sdk:sfn:startExecution",
			Enabled:                    true,
			Slots:                      append([]int{1}, make([]int, 143)...),
			Runs: []resources.Run{{
				RunID:         "run-misaligned",
				Status:        "SUCCEEDED",
				StartAt:       "2026-03-18T00:20:00Z",
				EndAt:         "2026-03-18T00:21:00Z",
				SourceService: "stepfunctions",
			}},
		}},
		nil,
		BuildOutputOptions{IncludeNonSlotRuns: true},
	)

	if got, want := len(out.Schedules), 1; got != want {
		t.Fatalf("len(schedules) = %d, want %d", got, want)
	}
	if got, want := len(out.Schedules[0].Runs), 1; got != want {
		t.Fatalf("len(runs) = %d, want %d", got, want)
	}
	if got, want := out.Schedules[0].Runs[0].RunID, "run-misaligned"; got != want {
		t.Fatalf("runs[0].run_id = %q, want %q", got, want)
	}
	if got, want := len(out.Alignment), 1; got != want {
		t.Fatalf("len(alignment_issues) = %d, want %d", got, want)
	}
}

func TestBuildOutput_RemapSlotsFromScheduleTimezoneToUTC(t *testing.T) {
	t.Parallel()

	loc := time.UTC
	now := time.Date(2026, 3, 19, 1, 0, 0, 0, loc)
	since := now.Add(-24 * time.Hour)

	jstSlots := make([]int, 144)
	// 09:00 JST should be rendered at 00:00 UTC.
	jstSlots[9*6] = 1

	out := BuildOutput(
		"123456789012",
		now,
		since,
		loc,
		[]resources.Schedule{{
			ScheduleName:               "jst-schedule",
			ScheduleExpression:         "cron(0 9 * * ? *)",
			ScheduleExpressionTimezone: "Asia/Tokyo",
			Service:                    "eventbridge_scheduler",
			TargetKind:                 "lambda",
			ID:                         "id-jst",
			TargetService:              "Lambda",
			TargetARN:                  "arn:aws:lambda:ap-northeast-1:123456789012:function:example",
			Enabled:                    true,
			Slots:                      jstSlots,
			Runs:                       nil,
		}},
		nil,
	)

	if got, want := len(out.Schedules), 1; got != want {
		t.Fatalf("len(schedules) = %d, want %d", got, want)
	}

	gotSlots := out.Schedules[0].Slots
	if got, want := gotSlots[0], 1; got != want {
		t.Fatalf("slots[0] = %d, want %d", got, want)
	}
	if got, want := out.Schedules[0].ScheduleExpressionTZLabel, "Asia/Tokyo (UTC+09:00)"; got != want {
		t.Fatalf("schedule_expression_timezone_label = %q, want %q", got, want)
	}
	if got, want := gotSlots[9*6], 0; got != want {
		t.Fatalf("slots[54] = %d, want %d", got, want)
	}
	// The collector slot template (09:00 JST) is remapped into display_slots.
	if got, want := out.Schedules[0].DisplaySlots[0], 1; got != want {
		t.Fatalf("display_slots[0] = %d, want %d", got, want)
	}
}

func TestBuildOutput_SlotRunIssues_NoRunInWindow(t *testing.T) {
	t.Parallel()

	loc := time.UTC
	now := time.Date(2026, 3, 19, 1, 0, 0, 0, loc)
	since := now.Add(-24 * time.Hour)

	out := BuildOutput(
		"123456789012",
		now,
		since,
		loc,
		[]resources.Schedule{{
			ScheduleName:               "no-run-schedule",
			ScheduleExpression:         "cron(30 0 * * ? *)",
			ScheduleExpressionTimezone: "UTC",
			Service:                    "eventbridge_rule",
			TargetKind:                 "lambda",
			ID:                         "id-no-run",
			TargetService:              "Lambda",
			TargetARN:                  "arn:aws:lambda:ap-northeast-1:123456789012:function:example",
			Enabled:                    true,
			Slots:                      append(append([]int(nil), 0, 0, 0, 1), make([]int, 140)...),
			Runs:                       nil,
		}},
		nil,
	)

	if got, want := len(out.Schedules), 1; got != want {
		t.Fatalf("len(schedules) = %d, want %d", got, want)
	}
	if got, want := len(out.Schedules[0].SlotRunIssues), 1; got != want {
		t.Fatalf("len(slot_run_issues) = %d, want %d", got, want)
	}
	if got, want := out.Schedules[0].SlotRunIssues[0].Reason, "NO_RUN_IN_WINDOW"; got != want {
		t.Fatalf("slot_run_issues[0].reason = %q, want %q", got, want)
	}
	if got, want := out.Schedules[0].RunInSlotCategory, "observable"; got != want {
		t.Fatalf("run_in_slot_category = %q, want %q", got, want)
	}
}

func TestBuildOutput_SlotRunIssues_RunNotAlignedToSlot(t *testing.T) {
	t.Parallel()

	loc := time.UTC
	now := time.Date(2026, 3, 19, 1, 0, 0, 0, loc)
	since := now.Add(-24 * time.Hour)

	out := BuildOutput(
		"123456789012",
		now,
		since,
		loc,
		[]resources.Schedule{{
			ScheduleName:               "misaligned-slot-schedule",
			ScheduleExpression:         "cron(30,50 0 * * ? *)",
			ScheduleExpressionTimezone: "UTC",
			Service:                    "eventbridge_rule",
			TargetKind:                 "lambda",
			ID:                         "id-misaligned-slot",
			TargetService:              "Lambda",
			TargetARN:                  "arn:aws:lambda:ap-northeast-1:123456789012:function:example",
			Enabled:                    true,
			Slots: func() []int {
				slots := make([]int, 144)
				slots[3] = 1
				slots[5] = 1
				return slots
			}(),
			Runs: []resources.Run{{
				RunID:         "run-only-one-slot",
				Status:        "COMPLETED",
				StartAt:       "2026-03-18T00:30:00Z",
				EndAt:         "2026-03-18T00:31:00Z",
				SourceService: "lambda",
			}},
		}},
		nil,
	)

	if got, want := len(out.Schedules), 1; got != want {
		t.Fatalf("len(schedules) = %d, want %d", got, want)
	}
	if got, want := len(out.Schedules[0].SlotRunIssues), 1; got != want {
		t.Fatalf("len(slot_run_issues) = %d, want %d", got, want)
	}
	if got, want := out.Schedules[0].SlotRunIssues[0].Reason, "RUN_NOT_ALIGNED_TO_SLOT"; got != want {
		t.Fatalf("slot_run_issues[0].reason = %q, want %q", got, want)
	}
}

func TestBuildOutput_SlotRunIssues_CollectedRunsCapped(t *testing.T) {
	t.Parallel()

	loc := time.UTC
	now := time.Date(2026, 3, 19, 1, 0, 0, 0, loc)
	since := now.Add(-24 * time.Hour)

	out := BuildOutput(
		"123456789012",
		now,
		since,
		loc,
		[]resources.Schedule{{
			ScheduleName:               "capped-schedule",
			ScheduleExpression:         "cron(30 0 * * ? *)",
			ScheduleExpressionTimezone: "UTC",
			Service:                    "eventbridge_rule",
			TargetKind:                 "lambda",
			ID:                         "id-capped",
			TargetService:              "Lambda",
			TargetARN:                  "arn:aws:lambda:ap-northeast-1:123456789012:function:example",
			Enabled:                    true,
			RunsCapped:                 true,
			Slots:                      append(append([]int(nil), 0, 0, 0, 1), make([]int, 140)...),
			Runs:                       nil,
		}},
		nil,
	)

	if got, want := len(out.Schedules), 1; got != want {
		t.Fatalf("len(schedules) = %d, want %d", got, want)
	}
	if got, want := len(out.Schedules[0].SlotRunIssues), 1; got != want {
		t.Fatalf("len(slot_run_issues) = %d, want %d", got, want)
	}
	if got, want := out.Schedules[0].SlotRunIssues[0].Reason, "COLLECTED_RUNS_CAPPED"; got != want {
		t.Fatalf("slot_run_issues[0].reason = %q, want %q", got, want)
	}
}

func TestBuildOutput_SlotRunIssues_DisabledSchedule_NoIssues(t *testing.T) {
	t.Parallel()

	loc := time.UTC
	now := time.Date(2026, 3, 19, 1, 0, 0, 0, loc)
	since := now.Add(-24 * time.Hour)

	out := BuildOutput(
		"123456789012",
		now,
		since,
		loc,
		[]resources.Schedule{{
			ScheduleName:               "disabled-no-run-schedule",
			ScheduleExpression:         "cron(30 0 * * ? *)",
			ScheduleExpressionTimezone: "UTC",
			Service:                    "eventbridge_rule",
			TargetKind:                 "lambda",
			ID:                         "id-disabled-no-run",
			TargetService:              "Lambda",
			TargetARN:                  "arn:aws:lambda:ap-northeast-1:123456789012:function:example",
			Enabled:                    false,
			Slots:                      append(append([]int(nil), 0, 0, 0, 1), make([]int, 140)...),
			Runs:                       nil,
		}},
		nil,
	)

	if got, want := len(out.Schedules), 1; got != want {
		t.Fatalf("len(schedules) = %d, want %d", got, want)
	}
	if got, want := len(out.Schedules[0].SlotRunIssues), 0; got != want {
		t.Fatalf("len(slot_run_issues) = %d, want %d", got, want)
	}
}

func TestBuildOutput_SlotRunIssues_NonObservableTarget_NoIssues(t *testing.T) {
	t.Parallel()

	loc := time.UTC
	now := time.Date(2026, 3, 19, 1, 0, 0, 0, loc)
	since := now.Add(-24 * time.Hour)

	out := BuildOutput(
		"123456789012",
		now,
		since,
		loc,
		[]resources.Schedule{{
			ScheduleName:               "ec2-start-schedule",
			ScheduleExpression:         "cron(0 21 ? * * *)",
			ScheduleExpressionTimezone: "UTC",
			Service:                    "eventbridge_scheduler",
			TargetKind:                 "other",
			TargetAction:               "ec2:startInstances",
			ID:                         "id-ec2-start",
			TargetService:              "EC2",
			TargetARN:                  "arn:aws:scheduler:::aws-sdk:ec2:startInstances",
			Enabled:                    true,
			Slots:                      append(append([]int(nil), make([]int, 126)...), append([]int{1}, make([]int, 17)...)...),
			Runs:                       nil,
		}},
		nil,
	)

	if got, want := len(out.Schedules), 1; got != want {
		t.Fatalf("len(schedules) = %d, want %d", got, want)
	}
	if got, want := len(out.Schedules[0].SlotRunIssues), 0; got != want {
		t.Fatalf("len(slot_run_issues) = %d, want %d", got, want)
	}
	if got, want := out.Schedules[0].RunInSlotCategory, "not_observable_target"; got != want {
		t.Fatalf("run_in_slot_category = %q, want %q", got, want)
	}
}

func TestBuildOutput_SlotRunIssues_WeeklyCronOutsideWindowDay_NoIssues(t *testing.T) {
	t.Parallel()

	loc := time.UTC
	now := time.Date(2026, 3, 19, 10, 0, 0, 0, loc)
	since := now.Add(-24 * time.Hour) // 2026-03-18 (Wednesday)

	out := BuildOutput(
		"123456789012",
		now,
		since,
		loc,
		[]resources.Schedule{{
			ScheduleName:               "weekly-sunday-schedule",
			ScheduleExpression:         "cron(0 23 ? * SUN *)",
			ScheduleExpressionTimezone: "UTC",
			Service:                    "eventbridge_rule",
			TargetKind:                 "lambda",
			ID:                         "id-weekly-sunday",
			TargetService:              "Lambda",
			TargetARN:                  "arn:aws:lambda:ap-northeast-1:123456789012:function:example",
			Enabled:                    true,
			Slots: func() []int {
				slots := make([]int, 144)
				slots[138] = 1
				return slots
			}(),
			Runs: nil,
		}},
		nil,
	)

	if got, want := len(out.Schedules), 1; got != want {
		t.Fatalf("len(schedules) = %d, want %d", got, want)
	}
	if got, want := len(out.Schedules[0].SlotRunIssues), 0; got != want {
		t.Fatalf("len(slot_run_issues) = %d, want %d", got, want)
	}
	if got, want := out.Schedules[0].RunInSlotCategory, "not_scheduled_today"; got != want {
		t.Fatalf("run_in_slot_category = %q, want %q", got, want)
	}
	if got, want := out.Schedules[0].ExpectedInWindow, false; got != want {
		t.Fatalf("expected_in_window = %v, want %v", got, want)
	}
	if got, want := activeSlotCount(out.Schedules[0].DisplaySlots), 1; got != want {
		t.Fatalf("display slot count = %d, want %d", got, want)
	}
	if got, want := activeSlotCount(out.Schedules[0].Slots), 0; got != want {
		t.Fatalf("active slot count = %d, want %d", got, want)
	}
}

func TestBuildOutput_SlotRunIssues_WeeklyCronOnWindowDay_Issue(t *testing.T) {
	t.Parallel()

	loc := time.UTC
	now := time.Date(2026, 3, 23, 10, 0, 0, 0, loc)
	since := now.Add(-24 * time.Hour) // 2026-03-22 (Sunday)

	out := BuildOutput(
		"123456789012",
		now,
		since,
		loc,
		[]resources.Schedule{{
			ScheduleName:               "weekly-sunday-schedule",
			ScheduleExpression:         "cron(0 23 ? * SUN *)",
			ScheduleExpressionTimezone: "UTC",
			Service:                    "eventbridge_rule",
			TargetKind:                 "lambda",
			ID:                         "id-weekly-sunday",
			TargetService:              "Lambda",
			TargetARN:                  "arn:aws:lambda:ap-northeast-1:123456789012:function:example",
			Enabled:                    true,
			Slots: func() []int {
				slots := make([]int, 144)
				slots[138] = 1
				return slots
			}(),
			Runs: nil,
		}},
		nil,
	)

	if got, want := len(out.Schedules), 1; got != want {
		t.Fatalf("len(schedules) = %d, want %d", got, want)
	}
	if got, want := len(out.Schedules[0].SlotRunIssues), 1; got != want {
		t.Fatalf("len(slot_run_issues) = %d, want %d", got, want)
	}
	if got, want := out.Schedules[0].SlotRunIssues[0].Reason, "NO_RUN_IN_WINDOW"; got != want {
		t.Fatalf("slot_run_issues[0].reason = %q, want %q", got, want)
	}
	if got, want := out.Schedules[0].RunInSlotCategory, "observable"; got != want {
		t.Fatalf("run_in_slot_category = %q, want %q", got, want)
	}
	if got, want := out.Schedules[0].ExpectedInWindow, true; got != want {
		t.Fatalf("expected_in_window = %v, want %v", got, want)
	}
}

func TestBuildOutput_SlotRunIssues_WraparoundMinuteRange_Issue(t *testing.T) {
	t.Parallel()

	loc := time.UTC
	now := time.Date(2026, 3, 19, 1, 0, 0, 0, loc)
	since := now.Add(-24 * time.Hour)

	out := BuildOutput(
		"123456789012",
		now,
		since,
		loc,
		[]resources.Schedule{{
			ScheduleName:               "wraparound-minute-schedule",
			ScheduleExpression:         "cron(50-10/10 0 * * ? *)",
			ScheduleExpressionTimezone: "UTC",
			Service:                    "eventbridge_rule",
			TargetKind:                 "lambda",
			ID:                         "id-wraparound-minute",
			TargetService:              "Lambda",
			TargetARN:                  "arn:aws:lambda:ap-northeast-1:123456789012:function:example",
			Enabled:                    true,
			Slots: func() []int {
				slots := make([]int, 144)
				slots[0] = 1
				slots[1] = 1
				slots[5] = 1
				return slots
			}(),
			Runs: nil,
		}},
		nil,
	)

	if got, want := len(out.Schedules), 1; got != want {
		t.Fatalf("len(schedules) = %d, want %d", got, want)
	}
	if got, want := len(out.Schedules[0].SlotRunIssues), 3; got != want {
		t.Fatalf("len(slot_run_issues) = %d, want %d", got, want)
	}
	if got, want := out.Schedules[0].RunInSlotCategory, "observable"; got != want {
		t.Fatalf("run_in_slot_category = %q, want %q", got, want)
	}
	if got, want := out.Schedules[0].ExpectedInWindow, true; got != want {
		t.Fatalf("expected_in_window = %v, want %v", got, want)
	}
}

func TestBuildOutput_SlotRunIssues_WraparoundWeekdayOnWindowDay_Issue(t *testing.T) {
	t.Parallel()

	loc := time.UTC
	now := time.Date(2026, 3, 23, 10, 0, 0, 0, loc)
	since := now.Add(-24 * time.Hour) // 2026-03-22 (Sunday)

	out := BuildOutput(
		"123456789012",
		now,
		since,
		loc,
		[]resources.Schedule{{
			ScheduleName:               "wraparound-weekday-schedule",
			ScheduleExpression:         "cron(0 23 ? * FRI-MON *)",
			ScheduleExpressionTimezone: "UTC",
			Service:                    "eventbridge_rule",
			TargetKind:                 "lambda",
			ID:                         "id-wraparound-weekday",
			TargetService:              "Lambda",
			TargetARN:                  "arn:aws:lambda:ap-northeast-1:123456789012:function:example",
			Enabled:                    true,
			Slots: func() []int {
				slots := make([]int, 144)
				slots[138] = 1
				return slots
			}(),
			Runs: nil,
		}},
		nil,
	)

	if got, want := len(out.Schedules), 1; got != want {
		t.Fatalf("len(schedules) = %d, want %d", got, want)
	}
	if got, want := len(out.Schedules[0].SlotRunIssues), 1; got != want {
		t.Fatalf("len(slot_run_issues) = %d, want %d", got, want)
	}
	if got, want := out.Schedules[0].SlotRunIssues[0].Reason, "NO_RUN_IN_WINDOW"; got != want {
		t.Fatalf("slot_run_issues[0].reason = %q, want %q", got, want)
	}
	if got, want := out.Schedules[0].RunInSlotCategory, "observable"; got != want {
		t.Fatalf("run_in_slot_category = %q, want %q", got, want)
	}
	if got, want := out.Schedules[0].ExpectedInWindow, true; got != want {
		t.Fatalf("expected_in_window = %v, want %v", got, want)
	}
}

func TestBuildOutput_SlotGeneration_RespectsWeekdayConstraints(t *testing.T) {
	t.Parallel()

	loc := time.UTC
	now := time.Date(2026, 3, 23, 10, 0, 0, 0, loc)
	since := now.Add(-24 * time.Hour) // 2026-03-22 (Sunday)

	out := BuildOutput(
		"123456789012",
		now,
		since,
		loc,
		[]resources.Schedule{{
			ScheduleName:               "weekday-schedule",
			ScheduleExpression:         "cron(0 1 ? * MON-FRI *)",
			ScheduleExpressionTimezone: "UTC",
			Service:                    "eventbridge_scheduler",
			TargetKind:                 "other",
			TargetAction:               "ec2:startInstances",
			ID:                         "id-weekday",
			TargetService:              "EC2",
			TargetARN:                  "arn:aws:scheduler:::aws-sdk:ec2:startInstances",
			Enabled:                    true,
			Slots: func() []int {
				slots := make([]int, 144)
				slots[6] = 1
				return slots
			}(),
			Runs: nil,
		}},
		nil,
	)

	if got, want := out.Schedules[0].ExpectedInWindow, false; got != want {
		t.Fatalf("expected_in_window = %v, want %v", got, want)
	}
	if got, want := activeSlotCount(out.Schedules[0].DisplaySlots), 1; got != want {
		t.Fatalf("display slot count = %d, want %d", got, want)
	}
	if got, want := activeSlotCount(out.Schedules[0].Slots), 0; got != want {
		t.Fatalf("active slot count = %d, want %d", got, want)
	}
	if got, want := out.Schedules[0].RunInSlotCategory, "not_observable_target"; got != want {
		t.Fatalf("run_in_slot_category = %q, want %q", got, want)
	}
}

func TestBuildOutput_SlotGeneration_RespectsDayMonthYearConstraints(t *testing.T) {
	t.Parallel()

	loc := time.UTC
	now := time.Date(2026, 3, 23, 10, 0, 0, 0, loc)
	since := now.Add(-24 * time.Hour) // 2026-03-22

	out := BuildOutput(
		"123456789012",
		now,
		since,
		loc,
		[]resources.Schedule{{
			ScheduleName:               "dated-schedule",
			ScheduleExpression:         "cron(0 12 23 3 ? 2026)",
			ScheduleExpressionTimezone: "UTC",
			Service:                    "eventbridge_rule",
			TargetKind:                 "lambda",
			ID:                         "id-dated",
			TargetService:              "Lambda",
			TargetARN:                  "arn:aws:lambda:ap-northeast-1:123456789012:function:example",
			Enabled:                    true,
			Slots: func() []int {
				slots := make([]int, 144)
				slots[72] = 1
				return slots
			}(),
			Runs: nil,
		}},
		nil,
	)

	if got, want := out.Schedules[0].ExpectedInWindow, false; got != want {
		t.Fatalf("expected_in_window = %v, want %v", got, want)
	}
	if got, want := activeSlotCount(out.Schedules[0].DisplaySlots), 1; got != want {
		t.Fatalf("display slot count = %d, want %d", got, want)
	}
	if got, want := activeSlotCount(out.Schedules[0].Slots), 0; got != want {
		t.Fatalf("active slot count = %d, want %d", got, want)
	}
	if got, want := len(out.Schedules[0].SlotRunIssues), 0; got != want {
		t.Fatalf("len(slot_run_issues) = %d, want %d", got, want)
	}
	if got, want := out.Schedules[0].RunInSlotCategory, "not_scheduled_today"; got != want {
		t.Fatalf("run_in_slot_category = %q, want %q", got, want)
	}
}

func activeSlotCount(slots []int) int {
	count := 0
	for i := range slots {
		if slots[i] == 1 {
			count++
		}
	}
	return count
}

func sampleOutput() *Output {
	return &Output{
		Version:     outputVersion,
		GeneratedAt: time.Date(2026, 3, 19, 10, 0, 0, 0, time.UTC).Format(time.RFC3339),
		AccountID:   "123456789012",
		Timezone:    "UTC",
		Window: Window{
			Start:      "2026-03-18T00:00:00Z",
			End:        "2026-03-19T00:00:00Z",
			HourLabels: []string{"00:00"},
			SlotLabels: []string{"00:00 - 00:10"},
		},
		Schedules: []Schedule{{
			ID:            "schedule-1",
			ScheduleName:  "sample",
			Region:        "ap-northeast-1",
			TargetService: "Lambda",
			SlotRunIssues: []SlotRunIssue{{
				SlotIndex: 3,
				SlotLabel: "00:30 - 00:40",
				Reason:    slotIssueNoRunInWindow,
			}},
		}},
		Errors: []ErrRecord{{
			Service: "eventbridge_rule",
			Region:  "ap-northeast-1",
			Message: "sample error",
		}},
	}
}

func TestWriteOutput(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		filename     string
		writeFn      func(string, *Output) error
		writeFnName  string
		wantContains string
	}{
		{
			name:         "json",
			filename:     "schedules.json",
			writeFn:      WriteJSON,
			writeFnName:  "WriteJSON",
			wantContains: `"account_id": "123456789012"`,
		},
		{
			name:         "errors html",
			filename:     "errors.html",
			writeFn:      WriteErrorsHTML,
			writeFnName:  "WriteErrorsHTML",
			wantContains: "sample error",
		},
		{
			name:         "html",
			filename:     "index.html",
			writeFn:      WriteHTML,
			writeFnName:  "WriteHTML",
			wantContains: "ABSC Cron Timeline",
		},
		{
			name:         "slot run issues csv",
			filename:     "slot_run_issues.csv",
			writeFn:      WriteSlotRunIssuesCSV,
			writeFnName:  "WriteSlotRunIssuesCSV",
			wantContains: "NO_RUN_IN_WINDOW",
		},
	}

	for i := range tests {
		tt := tests[i]
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			path := filepath.Join(dir, tt.filename)
			if err := tt.writeFn(path, sampleOutput()); err != nil {
				t.Fatalf("%s() error = %v", tt.writeFnName, err)
			}
			body, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("ReadFile() error = %v", err)
			}
			if !strings.Contains(string(body), tt.wantContains) {
				t.Fatalf("%s() body missing %q: %s", tt.writeFnName, tt.wantContains, body)
			}
		})
	}
}

func TestWriteSlotRunIssuesCSV_EscapesFormula(t *testing.T) {
	path := filepath.Join(t.TempDir(), "issues.csv")
	out := &Output{Schedules: []Schedule{{
		ID: "id-1", ScheduleName: "=1+1", Region: "us-east-1", TargetService: "ecs",
		SlotRunIssues: []SlotRunIssue{{SlotIndex: 1, SlotLabel: "00:10", Reason: "NO_RUN_IN_WINDOW"}},
	}}}

	if err := WriteSlotRunIssuesCSV(path, out); err != nil {
		t.Fatalf("WriteSlotRunIssuesCSV() error = %v", err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read csv: %v", err)
	}
	if want := "id-1,'=1+1,us-east-1,ecs,1,00:10,NO_RUN_IN_WINDOW,false\n"; !strings.HasSuffix(string(b), want) {
		t.Fatalf("csv = %q, want suffix %q", b, want)
	}
}

func TestScheduleExpectedInWindow(t *testing.T) {
	t.Parallel()

	start := time.Date(2026, 3, 21, 0, 0, 0, 0, time.UTC) // Saturday
	tests := []struct {
		name       string
		expression string
		want       bool
	}{
		{name: "rate", expression: "rate(5 minutes)", want: true},
		{name: "at", expression: "at(2026-03-21T01:00:00)", want: true},
		{name: "cron wrong field count", expression: "cron(0 1 * *)", want: true},
		{name: "cron firing in window", expression: "cron(0 1 * * ? *)", want: true},
		{name: "cron not firing in window", expression: "cron(0 1 ? * MON-FRI *)", want: false},
	}

	for i := range tests {
		tt := tests[i]
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := scheduleExpectedInWindow(tt.expression, "UTC", start, start.Add(24*time.Hour)); got != tt.want {
				t.Fatalf("scheduleExpectedInWindow(%q) = %v, want %v", tt.expression, got, tt.want)
			}
		})
	}
}

func TestHTMLTemplate_ListsNonFailureStatuses(t *testing.T) {
	t.Parallel()

	for _, status := range []string{"CREATE_REQUESTED", "UPDATE_REQUESTED", "DELETE_REQUESTED", "SUBMITTED", "RUNNABLE", "STARTING", "WAITING", "STOPPING", "ACTIVATING", "PENDING_REDRIVE"} {
		if !strings.Contains(htmlTemplate, `"`+status+`"`) {
			t.Errorf("html template does not handle status %s", status)
		}
	}
}

func TestBuildOutput_RateScheduleHasNoSlotIssues(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 3, 19, 1, 0, 0, 0, time.UTC)
	slots := make([]int, 144)
	slots[0] = 1

	out := BuildOutput("123456789012", now, now.Add(-24*time.Hour), time.UTC, []resources.Schedule{{
		ID:                 "rate",
		ScheduleExpression: "rate(1 day)",
		TargetKind:         "lambda",
		Enabled:            true,
		Slots:              slots,
	}}, nil)

	got := out.Schedules[0]
	if !got.ExpectedInWindow || got.RunInSlotCategory != runInSlotCategoryObservable {
		t.Fatalf("expected_in_window = %v, category = %q", got.ExpectedInWindow, got.RunInSlotCategory)
	}
	if len(got.SlotRunIssues) != 0 {
		t.Fatalf("slot_run_issues = %v, want none", got.SlotRunIssues)
	}
}

func TestWriteSlotRunIssuesCSV_FlushError(t *testing.T) {
	t.Parallel()

	const fullDevice = "/dev/full"
	if _, err := os.Stat(fullDevice); err != nil {
		t.Skip("/dev/full is not available")
	}

	if err := WriteSlotRunIssuesCSV(fullDevice, &Output{}); err == nil {
		t.Fatal("WriteSlotRunIssuesCSV() error = nil, want flush error")
	}
}

func TestWriteHTML_WritesIconAssets(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	if err := WriteHTML(filepath.Join(dir, "index.html"), &Output{}); err != nil {
		t.Fatalf("WriteHTML() error = %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "assets", "icons", "lambda.svg")); err != nil {
		t.Fatalf("icon asset not written: %v", err)
	}
}

func TestWriteHTML_EmbedsPayload(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		value string
	}{
		{name: "empty value", value: ""},
		{name: "closing script tag", value: `</script><script>alert(1)</script>`},
		{name: "event handler and quotes", value: `<img src=x onerror="alert('1')">`},
		{name: "japanese text", value: "日次バッチ & 集計"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			path := filepath.Join(t.TempDir(), "index.html")
			if err := WriteHTML(path, &Output{Schedules: []Schedule{{ScheduleName: tt.value, Description: tt.value}}}); err != nil {
				t.Fatalf("WriteHTML() error = %v", err)
			}
			b, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("os.ReadFile() error = %v", err)
			}
			page := string(b)
			if strings.Contains(page, "@@") {
				t.Fatal("WriteHTML() left a placeholder in the page")
			}
			// Read the payload the way a browser does: it ends at the first closing script tag.
			_, rest, _ := strings.Cut(page, `<script id="payload" type="application/json">`)
			payload, _, _ := strings.Cut(rest, "</script>")
			var got Output
			if err := json.Unmarshal([]byte(payload), &got); err != nil {
				t.Fatalf("json.Unmarshal(payload) error = %v", err)
			}
			if len(got.Schedules) != 1 || got.Schedules[0].ScheduleName != tt.value || got.Schedules[0].Description != tt.value {
				t.Fatalf("payload schedules = %+v, want name and description %q", got.Schedules, tt.value)
			}
		})
	}
}

func TestRemapFallbackSlots(t *testing.T) {
	t.Parallel()

	newYork, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatalf("time.LoadLocation() error = %v", err)
	}
	kathmandu, err := time.LoadLocation("Asia/Kathmandu")
	if err != nil {
		t.Fatalf("time.LoadLocation() error = %v", err)
	}
	springForward := time.Date(2026, 3, 8, 0, 0, 0, 0, newYork)

	tests := []struct {
		name       string
		start      time.Time
		src        *time.Location
		dst        *time.Location
		sourceSlot int
		want       []int
	}{
		{name: "same zone", start: time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC), src: time.UTC, dst: time.UTC, sourceSlot: 18, want: []int{18}},
		{name: "daylight saving day", start: springForward, src: newYork, dst: newYork, sourceSlot: 18, want: []int{12}},
		// 00:00 in Kathmandu (+05:45) is 18:15 UTC, which is in the 18:10 slot.
		{name: "45 minute offset", start: time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC), src: kathmandu, dst: time.UTC, sourceSlot: 0, want: []int{109}},
	}

	for i := range tests {
		tt := tests[i]
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			slots := make([]int, 144)
			slots[tt.sourceSlot] = 1
			got := make([]int, 0)
			for idx, v := range remapFallbackSlots(slots, tt.start, tt.src, tt.dst) {
				if v == 1 {
					got = append(got, idx)
				}
			}
			if !slices.Equal(got, tt.want) {
				t.Fatalf("remapFallbackSlots() set %v, want %v", got, tt.want)
			}
		})
	}
}

func TestBuildOutput_RateRunsAreNotHidden(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 3, 19, 1, 0, 0, 0, time.UTC)
	slots := make([]int, 144)
	slots[0] = 1

	out := BuildOutput("123456789012", now, now.Add(-24*time.Hour), time.UTC, []resources.Schedule{{
		ID:                 "rate",
		ScheduleExpression: "rate(1 day)",
		TargetKind:         "lambda",
		Enabled:            true,
		Slots:              slots,
		Runs:               []resources.Run{{RunID: "r1", Status: "FAILED", StartAt: "2026-03-18T13:05:00Z"}},
	}}, nil)

	if got := len(out.Schedules[0].Runs); got != 1 {
		t.Fatalf("len(runs) = %d, want 1", got)
	}
	if got := len(out.Alignment); got != 0 {
		t.Fatalf("len(alignment_issues) = %d, want 0", got)
	}
}
