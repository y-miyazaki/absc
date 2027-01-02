//revive:disable:comments-density reason: table-driven tests are self-explanatory via subtest names.
package runs

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"

	"github.com/aws/aws-sdk-go-v2/aws"
	cloudtrailtypes "github.com/aws/aws-sdk-go-v2/service/cloudtrail/types"
	resourcescore "github.com/y-miyazaki/absc/internal/aws/resources/core"
)

func TestLambdaCollector_Service(t *testing.T) {
	t.Parallel()

	collector := &lambdaCollector{}
	if got, want := collector.Service(), "lambda"; got != want {
		t.Fatalf("Service() = %q, want %q", got, want)
	}
}

func TestLambdaRunStatus(t *testing.T) {
	t.Parallel()
	collector := &lambdaCollector{}

	tests := []struct {
		name    string
		message string
		want    string
	}{
		{
			name:    "success status maps to completed",
			message: "REPORT RequestId: abc Duration: 12.34 ms Status: success",
			want:    lambdaStatusCompleted,
		},
		{
			name:    "timeout status maps to failed",
			message: "REPORT RequestId: abc Duration: 120000.00 ms Status: timeout",
			want:    lambdaStatusFailed,
		},
		{
			name:    "oom error maps to failed",
			message: "REPORT RequestId: abc Duration: 12.34 ms Status: error Error Type: Runtime.OutOfMemory",
			want:    lambdaStatusFailed,
		},
		{
			name:    "task timed out message maps to failed",
			message: "REPORT RequestId: abc Task timed out after 3.00 seconds",
			want:    lambdaStatusFailed,
		},
		{
			name:    "legacy report without status remains completed",
			message: "REPORT RequestId: abc Duration: 12.34 ms Billed Duration: 100 ms",
			want:    lambdaStatusCompleted,
		},
		{
			name:    "platform report success maps to completed",
			message: `{"time":"2026-03-19T00:00:00.000Z","type":"platform.report","record":{"requestId":"abc","status":"success","metrics":{"durationMs":12.34}}}`,
			want:    lambdaStatusCompleted,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := collector.runStatus(tt.message)
			if got != tt.want {
				t.Fatalf("runStatus() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestLambdaRunStatusDetail(t *testing.T) {
	t.Parallel()
	collector := &lambdaCollector{}

	tests := []struct {
		name    string
		message string
		want    string
	}{
		{
			name:    "status timeout returns timed out detail",
			message: "REPORT RequestId: abc Duration: 120000.00 ms Status: timeout",
			want:    "TIMED_OUT",
		},
		{
			name:    "status error with oom returns out of memory detail",
			message: "REPORT RequestId: abc Duration: 12.34 ms Status: error Error Type: Runtime.OutOfMemory",
			want:    "OUT_OF_MEMORY",
		},
		{
			name:    "status error without known type returns failed detail",
			message: "REPORT RequestId: abc Duration: 12.34 ms Status: error Error Type: Runtime.SomeError",
			want:    lambdaStatusFailed,
		},
		{
			name:    "status success returns completed detail",
			message: "REPORT RequestId: abc Duration: 12.34 ms Status: success",
			want:    lambdaStatusCompleted,
		},
		{
			name:    "platform report timeout returns timed out detail",
			message: `{"time":"2026-03-19T00:00:00.000Z","type":"platform.report","record":{"requestId":"abc","status":"timeout","metrics":{"durationMs":120000}}}`,
			want:    "TIMED_OUT",
		},
		{
			name:    "platform report oom returns out of memory detail",
			message: `{"time":"2026-03-19T00:00:00.000Z","type":"platform.report","record":{"requestId":"abc","status":"error","errorType":"Runtime.OutOfMemory","metrics":{"durationMs":12.34}}}`,
			want:    "OUT_OF_MEMORY",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := collector.runStatusDetail(tt.message)
			if got != tt.want {
				t.Fatalf("runStatusDetail() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestLambdaDurationSec(t *testing.T) {
	t.Parallel()
	collector := &lambdaCollector{}

	tests := []struct {
		name    string
		message string
		want    int64
	}{
		{
			name:    "plain report rounds up duration seconds",
			message: "REPORT RequestId: abc Duration: 1500.00 ms Status: success",
			want:    2,
		},
		{
			name:    "platform report rounds up duration seconds",
			message: `{"time":"2026-03-19T00:00:00.000Z","type":"platform.report","record":{"requestId":"abc","status":"success","metrics":{"durationMs":1500}}}`,
			want:    2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := collector.durationSec(tt.message)
			if got != tt.want {
				t.Fatalf("durationSec() = %d, want %d", got, tt.want)
			}
		})
	}
}

// newLogsServer serves FilterLogEvents for the given event timestamps (Unix milliseconds).
// Both filter patterns match the same events, and the event ID is the timestamp.
func newLogsServer(t *testing.T, timestamps []int64, calls *atomic.Int32) *cloudwatchlogs.Client {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var input struct {
			StartFromHead *bool  `json:"startFromHead"`
			StartTime     int64  `json:"startTime"`
			EndTime       int64  `json:"endTime"`
			Limit         int    `json:"limit"`
			NextToken     string `json:"nextToken"`
		}
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
			t.Errorf("decode request: %v", err)
		}
		matched := make([]map[string]any, 0)
		for _, ts := range timestamps {
			if ts >= input.StartTime && ts <= input.EndTime {
				matched = append(matched, map[string]any{"eventId": strconv.FormatInt(ts, 10), "timestamp": ts, "message": "REPORT RequestId: a Duration: 1.00 ms"})
			}
		}
		if input.StartFromHead != nil && !*input.StartFromHead {
			slices.Reverse(matched)
		}
		offset, _ := strconv.Atoi(input.NextToken)
		end := min(offset+input.Limit, len(matched))
		output := map[string]any{"events": matched[offset:end]}
		if end < len(matched) {
			output["nextToken"] = strconv.Itoa(end)
		}
		w.Header().Set("Content-Type", "application/x-amz-json-1.1")
		if err := json.NewEncoder(w).Encode(output); err != nil {
			t.Errorf("encode response: %v", err)
		}
	}))
	t.Cleanup(server.Close)
	return cloudwatchlogs.New(cloudwatchlogs.Options{
		BaseEndpoint: aws.String(server.URL),
		Region:       "ap-northeast-1",
		Credentials:  aws.AnonymousCredentials{},
	})
}

func TestLambdaCollector_CollectRunsKeepsNewestUniqueRuns(t *testing.T) {
	t.Parallel()

	since := time.Date(testYear, testMonth, testDay, 0, 0, 0, 0, time.UTC)
	until := since.Add(24 * time.Hour)
	// One run per minute for the first ten hours of the window.
	timestamps := make([]int64, 600)
	for i := range timestamps {
		timestamps[i] = since.Add(time.Duration(i) * time.Minute).UnixMilli()
	}

	tests := []struct {
		name       string
		maxResults int
		wantLen    int
	}{
		{name: "under the limit", maxResults: 1000, wantLen: 600},
		{name: "over the limit", maxResults: 5, wantLen: 5},
	}

	for i := range tests {
		tt := tests[i]
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var calls atomic.Int32
			collector := &lambdaCollector{svc: newLogsServer(t, timestamps, &calls)}
			got, err := collector.collectRuns(context.Background(), "", testMyFunction, since, until, tt.maxResults)
			if err != nil {
				t.Fatalf("collectRuns() error = %v", err)
			}
			if len(got) != tt.wantLen {
				t.Fatalf("len(runs) = %d, want %d", len(got), tt.wantLen)
			}
			// One page per filter pattern, however many events the window holds.
			if n := calls.Load(); n != 2 {
				t.Fatalf("FilterLogEvents calls = %d, want 2", n)
			}
			for j := range got {
				want := strconv.FormatInt(timestamps[len(timestamps)-1-j], 10)
				if got[j].RunID != want {
					t.Fatalf("runs[%d].RunID = %s, want %s", j, got[j].RunID, want)
				}
			}
		})
	}
}

func TestLambdaCollector_FunctionNameExtraction(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		functionTarget string
		want           string
	}{
		{
			name:           "arn_format",
			functionTarget: "arn:aws:lambda:us-east-1:123456789012:function:my-function",
			want:           testMyFunction,
		},
		{
			name:           "arn_with_version",
			functionTarget: "arn:aws:lambda:us-east-1:123456789012:function:my-function:1",
			want:           testMyFunction,
		},
		{
			name:           "simple_name",
			functionTarget: testMyFunction,
			want:           testMyFunction,
		},
		{
			name:           "empty",
			functionTarget: "",
			want:           "",
		},
		{
			name:           "name with qualifier",
			functionTarget: "my-func:prod",
			want:           "my-func",
		},
		{
			name:           "whitespace",
			functionTarget: "  ",
			want:           "",
		},
	}

	collector := &lambdaCollector{}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := collector.functionName(tt.functionTarget)
			if got != tt.want {
				t.Fatalf("functionName(%q) = %q, want %q", tt.functionTarget, got, tt.want)
			}
		})
	}
}

func TestLambdaCloudTrailResourceIDs(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		functionTarget string
		want           []string
	}{
		{
			name:           "arn target includes arn and name",
			functionTarget: "arn:aws:lambda:ap-northeast-1:123456789012:function:my-function",
			want:           []string{"arn:aws:lambda:ap-northeast-1:123456789012:function:my-function", testMyFunction},
		},
		{
			name:           "name target includes only name",
			functionTarget: testMyFunction,
			want:           []string{testMyFunction},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := (&lambdaCollector{}).cloudTrailResourceIDs(tt.functionTarget)
			if len(got) != len(tt.want) {
				t.Fatalf("len(resourceIDs) = %d, want %d", len(got), len(tt.want))
			}
			for idx := range tt.want {
				if got[idx] != tt.want[idx] {
					t.Fatalf("resourceIDs[%d] = %q, want %q", idx, got[idx], tt.want[idx])
				}
			}
		})
	}
}

func TestLambdaEventIDOrTime(t *testing.T) {
	t.Parallel()

	collector := &lambdaCollector{}
	eventID := "request-id"
	if got, want := collector.eventIDOrTime(&eventID, time.Time{}), "request-id"; got != want {
		t.Fatalf("eventIDOrTime() = %q, want %q", got, want)
	}

	ts := time.Date(testYear, testMonth, testDay19, 0, 0, 0, 0, time.UTC)
	if got, want := collector.eventIDOrTime(nil, ts), "2026-03-19T00:00:00Z"; got != want {
		t.Fatalf("eventIDOrTime() = %q, want %q", got, want)
	}
}

func TestLambdaRunsFromCloudTrailEvent(t *testing.T) {
	t.Parallel()

	eventTime := time.Date(testYear, testMonth, testDay24, testHour2, 0, 0, 0, time.UTC)
	event := cloudtrailtypes.Event{
		EventName: aws.String("Invoke"),
		EventTime: aws.Time(eventTime),
		CloudTrailEvent: aws.String(`{
			"eventID":"lambda-invoke-event",
			"requestParameters":{"functionName":"my-function"}
		}`),
	}

	runs := (&lambdaCollector{}).runsFromCloudTrailEvent(&event, eventTime.Add(-time.Minute))
	if got, want := len(runs), 1; got != want {
		t.Fatalf(testFmtLenRuns, got, want)
	}
	if got, want := runs[0].run.SourceService, "cloudtrail"; got != want {
		t.Fatalf("source_service = %q, want %q", got, want)
	}
}

func TestLambdaRunSortTime(t *testing.T) {
	t.Parallel()

	collector := &lambdaCollector{}
	earlier := resourcescore.Run{StartAt: "2026-03-18T00:00:00Z"}
	later := resourcescore.Run{StartAt: "2026-03-18T01:00:00Z"}
	if !collector.runSortTime(&later).After(collector.runSortTime(&earlier)) {
		t.Fatal("runSortTime() did not order later run after earlier run")
	}
}
