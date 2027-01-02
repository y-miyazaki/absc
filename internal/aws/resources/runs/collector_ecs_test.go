//revive:disable:comments-density reason: table-driven tests are self-explanatory via subtest names.
package runs

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/ecs"

	ecstypes "github.com/aws/aws-sdk-go-v2/service/ecs/types"

	"github.com/aws/aws-sdk-go-v2/aws"
	cloudtrailtypes "github.com/aws/aws-sdk-go-v2/service/cloudtrail/types"
	resourcescore "github.com/y-miyazaki/absc/internal/aws/resources/core"
)

func TestECSCollector_Service(t *testing.T) {
	t.Parallel()

	collector := &ecsCollector{}
	if got, want := collector.Service(), "ecs"; got != want {
		t.Fatalf("Service() = %q, want %q", got, want)
	}
}

func TestECSCloudTrailRunsFromEvent(t *testing.T) {
	t.Parallel()

	eventTime := time.Date(testYear, testMonth, testDay, testHour, testMinute, testSecond, 0, time.UTC)
	event := cloudtrailtypes.Event{
		CloudTrailEvent: aws.String(`{
			"eventID":"0c2ac9ce-51d2-4d55-bf47-aab1402cfc54",
			"userIdentity":{
				"arn":"arn:aws:sts::582064665348:assumed-role/prd-recommend-batch-st-cw-role/7e02e4908f2a387186ba93a70d47232d",
				"sessionContext":{"sessionIssuer":{"arn":"arn:aws:iam::582064665348:role/prd-recommend-batch-st-cw-role"}}
			},
			"requestParameters":{
				"cluster":"arn:aws:ecs:ap-northeast-1:582064665348:cluster/prd-recommend-cluster",
				"startedBy":"events-rule/prd-recommend-batch-even",
				"taskDefinition":"arn:aws:ecs:ap-northeast-1:582064665348:task-definition/prd-recommend-batch-td:31"
			},
			"responseElements":{
				"tasks":[{
					"clusterArn":"arn:aws:ecs:ap-northeast-1:582064665348:cluster/prd-recommend-cluster",
					"lastStatus":"PROVISIONING",
					"startedBy":"events-rule/prd-recommend-batch-even",
					"taskArn":"arn:aws:ecs:ap-northeast-1:582064665348:task/prd-recommend-cluster/15be4726daa84b7fb2f3c51d13a79455",
					"taskDefinitionArn":"arn:aws:ecs:ap-northeast-1:582064665348:task-definition/prd-recommend-batch-td:31"
				}]
			}
		}`),
		EventTime: aws.Time(eventTime),
	}
	collector := &ecsCollector{}
	runs := collector.cloudTrailRunsFromEvent(&event, eventTime.Add(-time.Minute))

	if got, want := len(runs), 1; got != want {
		t.Fatalf(testFmtLenRuns, got, want)
	}
	if got, want := runs[0].callerARN, "arn:aws:iam::582064665348:role/prd-recommend-batch-st-cw-role"; got != want {
		t.Fatalf("callerARN = %q, want %q", got, want)
	}
	if got, want := runs[0].startedBy, "events-rule/prd-recommend-batch-even"; got != want {
		t.Fatalf("startedBy = %q, want %q", got, want)
	}
	if got, want := runs[0].run.RunID, "15be4726daa84b7fb2f3c51d13a79455"; got != want {
		t.Fatalf("run_id = %q, want %q", got, want)
	}
	if got, want := runs[0].run.Status, ecsRunStatusStarted; got != want {
		t.Fatalf(testFmtStatus, got, want)
	}
	if got, want := runs[0].run.StartAt, "2026-03-18T17:00:49Z"; got != want {
		t.Fatalf("start_at = %q, want %q", got, want)
	}
}

func TestFilterECSCloudTrailRuns(t *testing.T) {
	t.Parallel()

	allRuns := []ecsCloudTrailRun{
		{
			callerARN:         "arn:aws:iam::582064665348:role/prd-step-functions-role",
			clusterARN:        "arn:aws:ecs:ap-northeast-1:582064665348:cluster/prd-recommend-cluster",
			startedBy:         "AWS Step Functions",
			taskDefinitionARN: "arn:aws:ecs:ap-northeast-1:582064665348:task-definition/prd-recommend-batch-td:31",
			run:               resourcescore.Run{RunID: "step-functions", StartAt: "2026-03-18T23:33:54Z", Status: ecsRunStatusStarted, SourceService: "cloudtrail"},
		},
		{
			callerARN:         "arn:aws:iam::582064665348:role/prd-recommend-batch-st-cw-role",
			clusterARN:        "arn:aws:ecs:ap-northeast-1:582064665348:cluster/prd-recommend-cluster",
			startedBy:         "events-rule/prd-recommend-batch-even",
			taskDefinitionARN: "arn:aws:ecs:ap-northeast-1:582064665348:task-definition/prd-recommend-batch-td:31",
			run:               resourcescore.Run{RunID: "eventbridge", StartAt: "2026-03-18T17:00:49Z", Status: ecsRunStatusStarted, SourceService: "cloudtrail"},
		},
	}

	hints := &TargetHints{
		ECSRoleARN:           "arn:aws:iam::582064665348:role/prd-recommend-batch-st-cw-role",
		ECSTaskDefinitionARN: "arn:aws:ecs:ap-northeast-1:582064665348:task-definition/prd-recommend-batch-td",
	}
	collector := &ecsCollector{}
	filtered := collector.filterCloudTrailRuns(allRuns, "arn:aws:ecs:ap-northeast-1:582064665348:cluster/prd-recommend-cluster", hints, testPageLimit10)

	if got, want := len(filtered), 1; got != want {
		t.Fatalf("len(filtered) = %d, want %d", got, want)
	}
	if got, want := filtered[0].RunID, "eventbridge"; got != want {
		t.Fatalf("run_id = %q, want %q", got, want)
	}
}

func TestMergeECSRunsPrefersDetailedRuns(t *testing.T) {
	t.Parallel()

	collector := &ecsCollector{}
	merged := collector.mergeRuns(
		[]resourcescore.Run{{RunID: "same-task", StartAt: "2026-03-18T17:00:55Z", EndAt: "2026-03-18T17:05:00Z", Status: "STOPPED", SourceService: "ecs"}},
		[]resourcescore.Run{{RunID: "same-task", StartAt: "2026-03-18T17:00:49Z", Status: ecsRunStatusStarted, SourceService: "cloudtrail"}},
		testPageLimit10,
	)

	if got, want := len(merged), 1; got != want {
		t.Fatalf("len(merged) = %d, want %d", got, want)
	}
	if got, want := merged[0].EndAt, "2026-03-18T17:05:00Z"; got != want {
		t.Fatalf("end_at = %q, want %q", got, want)
	}
	if got, want := merged[0].SourceService, "ecs"; got != want {
		t.Fatalf("source_service = %q, want %q", got, want)
	}
}

func TestNormalizeTaskDefinitionARN(t *testing.T) {
	t.Parallel()

	collector := &ecsCollector{}
	if got, want := collector.normalizeTaskDefinitionARN("arn:aws:ecs:ap-northeast-1:582064665348:task-definition/prd-recommend-batch-td:31"), "arn:aws:ecs:ap-northeast-1:582064665348:task-definition/prd-recommend-batch-td"; got != want {
		t.Fatalf("normalizeTaskDefinitionARN() = %q, want %q", got, want)
	}
}

func TestECSCloudTrailRequired(t *testing.T) {
	t.Parallel()

	collector := &ecsCollector{}
	since := time.Date(testYear, testMonth, testDay, 0, 0, 0, 0, time.UTC)

	tests := []struct {
		now  time.Time
		name string
		want bool
	}{
		{name: "recent window uses api", now: since.Add(2 * time.Hour), want: false},
		{name: "old window uses cloudtrail", now: since.Add(48 * time.Hour), want: true},
	}

	for i := range tests {
		tt := tests[i]
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := collector.cloudTrailRequired(since, tt.now); got != tt.want {
				t.Fatalf("cloudTrailRequired() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestFilterECSCloudTrailRunsMatchesFamilyName(t *testing.T) {
	t.Parallel()

	runs := []ecsCloudTrailRun{{
		clusterARN:        "c",
		taskDefinitionARN: "arn:aws:ecs:ap-northeast-1:123456789012:task-definition/fam:3",
		run:               resourcescore.Run{RunID: "r1"},
	}}
	got := (&ecsCollector{}).filterCloudTrailRuns(runs, "c", &TargetHints{ECSTaskDefinitionARN: "fam"}, 10)
	if len(got) != 1 {
		t.Fatalf("filterCloudTrailRuns() = %+v, want 1 run", got)
	}
}

func TestECSCloudTrailResourceIDs(t *testing.T) {
	t.Parallel()

	collector := &ecsCollector{}
	clusterARN := "arn:aws:ecs:ap-northeast-1:123:cluster/prd-cluster"
	hints := &TargetHints{
		ECSService:           "prd-api",
		ECSTaskDefinitionARN: "arn:aws:ecs:ap-northeast-1:123:task-definition/prd-api:31",
	}

	got := collector.cloudTrailResourceIDs(clusterARN, hints)
	want := []string{
		clusterARN,
		"prd-cluster",
		"prd-api",
		"arn:aws:ecs:ap-northeast-1:123:task-definition/prd-api:31",
		"arn:aws:ecs:ap-northeast-1:123:task-definition/prd-api",
	}
	if len(got) != len(want) {
		t.Fatalf("len(resourceIDs) = %d, want %d", len(got), len(want))
	}
	for idx := range want {
		if got[idx] != want[idx] {
			t.Fatalf("resourceIDs[%d] = %q, want %q", idx, got[idx], want[idx])
		}
	}
}

func TestECSCollector_TaskStatus(t *testing.T) {
	t.Parallel()

	exit := func(code int32) ecstypes.Container { return ecstypes.Container{ExitCode: &code} }
	tests := []struct {
		name       string
		stopCode   ecstypes.TaskStopCode
		containers []ecstypes.Container
		want       string
	}{
		{name: "success", stopCode: ecstypes.TaskStopCodeEssentialContainerExited, containers: []ecstypes.Container{exit(0)}, want: "STOPPED"},
		{name: "error exit", stopCode: ecstypes.TaskStopCodeEssentialContainerExited, containers: []ecstypes.Container{exit(1)}, want: "FAILED"},
		{name: "sidecar stopped after success", stopCode: ecstypes.TaskStopCodeEssentialContainerExited, containers: []ecstypes.Container{exit(0), exit(143)}, want: "STOPPED"},
		{name: "killed", stopCode: ecstypes.TaskStopCodeEssentialContainerExited, containers: []ecstypes.Container{exit(137)}, want: "FAILED"},
		{name: "user stop", stopCode: ecstypes.TaskStopCodeUserInitiated, containers: []ecstypes.Container{exit(143)}, want: "STOPPED"},
		{name: "failed to start", stopCode: ecstypes.TaskStopCodeTaskFailedToStart, want: "FAILED"},
		{name: "out of memory", containers: []ecstypes.Container{{Reason: aws.String("OutOfMemoryError: killed")}, exit(0)}, want: "FAILED"},
		{name: "no containers", want: "STOPPED"},
	}

	for i := range tests {
		tt := tests[i]
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			task := ecstypes.Task{LastStatus: aws.String("STOPPED"), StopCode: tt.stopCode, Containers: tt.containers}
			if got := (&ecsCollector{}).taskStatus(&task); got != tt.want {
				t.Fatalf("taskStatus() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestECSCollector_CollectRunsFromAPIListsTaskThatFailedToStart(t *testing.T) {
	t.Parallel()

	since := time.Date(testYear, testMonth, testDay, 0, 0, 0, 0, time.UTC)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := `{"taskArns":["arn:aws:ecs:ap-northeast-1:123456789012:task/c/t1"]}`
		if strings.HasSuffix(r.Header.Get("X-Amz-Target"), ".DescribeTasks") {
			body = fmt.Sprintf(`{"tasks":[{"taskArn":"arn:aws:ecs:ap-northeast-1:123456789012:task/c/t1","lastStatus":"STOPPED","stopCode":"TaskFailedToStart","createdAt":%d}]}`, since.Add(time.Hour).Unix())
		}
		if err := json.NewEncoder(w).Encode(json.RawMessage(body)); err != nil {
			t.Errorf("write response: %v", err)
		}
	}))
	t.Cleanup(server.Close)
	collector := &ecsCollector{ecsSvc: ecs.New(ecs.Options{
		BaseEndpoint: aws.String(server.URL),
		Region:       "ap-northeast-1",
		Credentials:  aws.AnonymousCredentials{},
	})}

	got, err := collector.collectRunsFromAPI(context.Background(), "c", "", "", since, since.Add(24*time.Hour), 10)
	if err != nil {
		t.Fatalf("collectRunsFromAPI() error = %v", err)
	}
	// The same ARN is listed for both desired statuses.
	if len(got) == 0 || got[0].Status != "FAILED" || got[0].StartAt != "2026-03-18T01:00:00Z" {
		t.Fatalf("collectRunsFromAPI() = %+v", got)
	}
}

func TestECSCollector_CollectRunsFromAPIMatchesTaskDefinitionForms(t *testing.T) {
	t.Parallel()

	since := time.Date(testYear, testMonth, testDay, 0, 0, 0, 0, time.UTC)
	const arnPrefix = "arn:aws:ecs:ap-northeast-1:123456789012:task-definition/"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := `{"taskArns":["arn:aws:ecs:ap-northeast-1:123456789012:task/c/t1"]}`
		if strings.HasSuffix(r.Header.Get("X-Amz-Target"), ".DescribeTasks") {
			body = fmt.Sprintf(`{"tasks":[{"taskArn":"arn:aws:ecs:ap-northeast-1:123456789012:task/c/t1","taskDefinitionArn":"%sfam:3","startedAt":%d}]}`, arnPrefix, since.Add(time.Hour).Unix())
		}
		if err := json.NewEncoder(w).Encode(json.RawMessage(body)); err != nil {
			t.Errorf("write response: %v", err)
		}
	}))
	t.Cleanup(server.Close)
	collector := &ecsCollector{ecsSvc: ecs.New(ecs.Options{
		BaseEndpoint: aws.String(server.URL),
		Region:       "ap-northeast-1",
		Credentials:  aws.AnonymousCredentials{},
	})}

	tests := []struct {
		name       string
		configured string
		match      bool
	}{
		{name: "same revision", configured: arnPrefix + "fam:3", match: true},
		{name: "other revision", configured: arnPrefix + "fam:2", match: true},
		{name: "arn without revision", configured: arnPrefix + "fam", match: true},
		{name: "family", configured: "fam", match: true},
		{name: "family and revision", configured: "fam:3", match: true},
		{name: "other family", configured: "fa", match: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := collector.collectRunsFromAPI(context.Background(), "c", tt.configured, "", since, since.Add(24*time.Hour), 10)
			if err != nil {
				t.Fatalf("collectRunsFromAPI() error = %v", err)
			}
			if (len(got) > 0) != tt.match {
				t.Fatalf("collectRunsFromAPI(%q) = %+v, want match %v", tt.configured, got, tt.match)
			}
		})
	}
}
