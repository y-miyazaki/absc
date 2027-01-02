//revive:disable:comments-density reason: table-driven tests are self-explanatory via subtest names.
package resources

import (
	"testing"
	"time"
)

func TestBuildSlots(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		cronExpr string
		wantOn   []int
		wantOff  []int
	}{
		{
			name:     "cron wraparound hour range",
			cronExpr: "cron(0 21-2 * * ? *)",
			wantOn:   []int{0, 6, 12, 126, 132, 138},
			wantOff:  []int{18},
		},
		{
			name:     "cron wraparound minute step range",
			cronExpr: "cron(50-10/10 0 * * ? *)",
			wantOn:   []int{0, 1, 5},
			wantOff:  []int{2},
		},
	}

	for i := range tests {
		tt := tests[i]
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			slots := buildSlots(tt.cronExpr)
			for _, idx := range tt.wantOn {
				if slots[idx] != 1 {
					t.Fatalf("buildSlots(%q) slots[%d] = %d, want 1", tt.cronExpr, idx, slots[idx])
				}
			}
			for _, idx := range tt.wantOff {
				if slots[idx] != 0 {
					t.Fatalf("buildSlots(%q) slots[%d] = %d, want 0", tt.cronExpr, idx, slots[idx])
				}
			}
		})
	}
}

func TestDetectTargetKind(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name                   string
		arn                    string
		want                   string
		batchParametersPresent bool
	}{
		{name: "aws-sdk step functions", arn: "arn:aws:scheduler:::aws-sdk:sfn:startExecution", want: "stepfunctions"},
		{name: "aws-sdk batch", arn: "arn:aws:scheduler:::aws-sdk:batch:submitJob", want: "batch"},
		{name: "aws-sdk glue", arn: "arn:aws:scheduler:::aws-sdk:glue:startJobRun", want: "glue"},
		{name: "aws-sdk lambda", arn: "arn:aws:scheduler:::aws-sdk:lambda:invoke", want: "lambda"},
		{name: "aws-sdk ecs", arn: "arn:aws:scheduler:::aws-sdk:ecs:runTask", want: "ecs"},
		{name: "aws-sdk redshift", arn: "arn:aws:scheduler:::aws-sdk:redshift:pauseCluster", want: "redshift"},
		{name: "direct state machine", arn: "arn:aws:states:ap-northeast-1:123456789012:stateMachine:sample", want: "stepfunctions"},
		{name: "direct glue job", arn: "arn:aws:glue:ap-northeast-1:123456789012:job/sample-job", want: "glue"},
		{name: "batch parameters flag", arn: "arn:aws:events:ap-northeast-1:123456789012:rule/sample", batchParametersPresent: true, want: "batch"},
		{name: "unknown", arn: "arn:aws:sns:ap-northeast-1:123456789012:topic/sample", want: "other"},
	}

	for i := range tests {
		tt := tests[i]
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := detectTargetKind(tt.arn, tt.batchParametersPresent)
			if got != tt.want {
				t.Fatalf("detectTargetKind(%q, %v) = %q, want %q", tt.arn, tt.batchParametersPresent, got, tt.want)
			}
		})
	}
}

func TestDetectTargetService(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		arn  string
		want string
	}{
		{name: "empty", arn: "  ", want: "Other"},
		{name: "aws-sdk sfn", arn: "arn:aws:scheduler:::aws-sdk:sfn:startExecution", want: "Step Functions"},
		{name: "aws-sdk unknown", arn: "arn:aws:scheduler:::aws-sdk:sns:publish", want: "Other"},
		{name: "direct lambda", arn: "arn:aws:lambda:ap-northeast-1:123456789012:function:sample", want: "Lambda"},
		{name: "direct unknown", arn: "arn:aws:sns:ap-northeast-1:123456789012:topic/sample", want: "Other"},
	}

	for i := range tests {
		tt := tests[i]
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := detectTargetService(tt.arn)
			if got != tt.want {
				t.Fatalf("detectTargetService(%q) = %q, want %q", tt.arn, got, tt.want)
			}
		})
	}
}

func TestFormatRFC3339UTC_Zero(t *testing.T) {
	t.Parallel()

	if got := formatRFC3339UTC(time.Time{}); got != "" {
		t.Fatalf("formatRFC3339UTC(zero) = %q, want empty", got)
	}
}

func TestDetectTargetAction(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		arn  string
		want string
	}{
		{name: "direct resource is empty", arn: "arn:aws:lambda:ap-northeast-1:123456789012:function:sample", want: ""},
		{name: "aws-sdk sfn", arn: "arn:aws:scheduler:::aws-sdk:sfn:startExecution", want: "sfn:startExecution"},
		{name: "aws-sdk incomplete", arn: "arn:aws:scheduler:::aws-sdk:sfn", want: ""},
	}

	for i := range tests {
		tt := tests[i]
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := detectTargetAction(tt.arn)
			if got != tt.want {
				t.Fatalf("detectTargetAction(%q) = %q, want %q", tt.arn, got, tt.want)
			}
		})
	}
}
