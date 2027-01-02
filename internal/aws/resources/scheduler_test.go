//revive:disable:comments-density reason: table-driven tests are self-explanatory via subtest names.

package resources

import (
	"time"
	"slices"
	"io"
	"fmt"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/aws/aws-sdk-go-v2/service/sfn"
	"github.com/aws/aws-sdk-go-v2/service/ecs"
)

func TestSchedulerCollector_Name(t *testing.T) {
	t.Parallel()

	collector := &SchedulerCollector{}
	if got, want := collector.Name(), "eventbridge_scheduler"; got != want {
		t.Fatalf("Name() = %q, want %q", got, want)
	}
}

func TestGetStringFromJSON(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		raw  string
		want string
		keys []string
	}{
		{name: "empty raw", raw: "  ", keys: []string{"key"}, want: ""},
		{name: "invalid json", raw: "{", keys: []string{"key"}, want: ""},
		{name: "first matching key", raw: `{"JobName":"sample","Other":"x"}`, keys: []string{"Missing", "JobName"}, want: "sample"},
		{name: "non-string value", raw: `{"count":1}`, keys: []string{"count"}, want: ""},
	}

	for i := range tests {
		tt := tests[i]
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := getStringFromJSON(tt.raw, tt.keys...); got != tt.want {
				t.Fatalf("getStringFromJSON() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestGetStringSliceFromJSON(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		raw  string
		keys []string
		want []string
	}{
		{name: "empty raw", raw: "", keys: []string{"InstanceIds"}, want: nil},
		{name: "invalid json", raw: "{", keys: []string{"InstanceIds"}, want: nil},
		{name: "string slice", raw: `{"InstanceIds":["i-aaa","i-bbb"]}`, keys: []string{"InstanceIds"}, want: []string{"i-aaa", "i-bbb"}},
		{name: "skips empty strings", raw: `{"InstanceIds":["i-aaa","  "]}`, keys: []string{"InstanceIds"}, want: []string{"i-aaa"}},
		{name: "non-array value", raw: `{"InstanceIds":"i-aaa"}`, keys: []string{"InstanceIds"}, want: nil},
	}

	for i := range tests {
		tt := tests[i]
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := getStringSliceFromJSON(tt.raw, tt.keys...)
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("getStringSliceFromJSON() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestResolveSchedulerRunTarget_BatchFallback(t *testing.T) {
	t.Parallel()

	got := resolveSchedulerRunTarget(
		"arn:aws:batch:ap-northeast-1:123456789012:job-queue/sample",
		"",
	)
	if !got.hasBatchParameters {
		t.Fatal("hasBatchParameters = false, want true")
	}
}

func TestAwsSDKServiceFromARN(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		arn  string
		want string
	}{
		{name: "rds", arn: "arn:aws:scheduler:::aws-sdk:rds:startDBCluster", want: "rds"},
		{name: "ec2", arn: "arn:aws:scheduler:::aws-sdk:ec2:startInstances", want: "ec2"},
		{name: "sfn", arn: "arn:aws:scheduler:::aws-sdk:sfn:startExecution", want: "sfn"},
		{name: "non sdk arn", arn: "arn:aws:lambda:ap-northeast-1:123456789012:function:my-func", want: ""},
	}

	for i := range tests {
		tt := tests[i]
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := awsSDKServiceFromARN(strings.ToLower(tt.arn))
			if got != tt.want {
				t.Fatalf("awsSDKServiceFromARN(%q) = %q, want %q", tt.arn, got, tt.want)
			}
		})
	}
}

func TestResolveSchedulerTargetName(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		targetARN    string
		input        string
		runTargetARN string
		want         string
	}{
		{
			name:      "rds cluster identifier",
			targetARN: "arn:aws:scheduler:::aws-sdk:rds:startDBCluster",
			input:     `{"DbClusterIdentifier":"prd-db"}`,
			want:      "prd-db",
		},
		{
			name:      "ec2 single instance id",
			targetARN: "arn:aws:scheduler:::aws-sdk:ec2:startInstances",
			input:     `{"InstanceIds":["i-0a5f7021e8eee6d2a"]}`,
			want:      "i-0a5f7021e8eee6d2a",
		},
		{
			name:      "ec2 multiple instance ids fallback",
			targetARN: "arn:aws:scheduler:::aws-sdk:ec2:startInstances",
			input:     `{"InstanceIds":["i-aaa","i-bbb"]}`,
			want:      "startInstances",
		},
		{
			name:         "sfn state machine",
			targetARN:    "arn:aws:scheduler:::aws-sdk:sfn:startExecution",
			input:        `{"StateMachineArn":"arn:aws:states:ap-northeast-1:123:stateMachine:prd-flow"}`,
			runTargetARN: "arn:aws:states:ap-northeast-1:123:stateMachine:prd-flow",
			want:         "prd-flow",
		},
		{
			name:         "lambda function name",
			targetARN:    "arn:aws:scheduler:::aws-sdk:lambda:invoke",
			input:        `{"FunctionName":"my-func"}`,
			runTargetARN: "my-func",
			want:         "my-func",
		},
		{
			name:         "batch job name",
			targetARN:    "arn:aws:scheduler:::aws-sdk:batch:submitJob",
			input:        `{"JobQueue":"arn:aws:batch:ap-northeast-1:123:job-queue/prd-queue","JobName":"prd-job"}`,
			runTargetARN: "arn:aws:batch:ap-northeast-1:123:job-queue/prd-queue",
			want:         "prd-job",
		},
		{
			name:         "ecs service and task definition",
			targetARN:    "arn:aws:scheduler:::aws-sdk:ecs:runTask",
			input:        `{"Cluster":"arn:aws:ecs:ap-northeast-1:123:cluster/prd-cluster","Service":"prd-api","TaskDefinition":"arn:aws:ecs:ap-northeast-1:123:task-definition/prd-api:31"}`,
			runTargetARN: "arn:aws:ecs:ap-northeast-1:123:cluster/prd-cluster",
			want:         "prd-api (prd-api:31)",
		},
		{
			name:         "ecs service only",
			targetARN:    "arn:aws:scheduler:::aws-sdk:ecs:runTask",
			input:        `{"Cluster":"arn:aws:ecs:ap-northeast-1:123:cluster/prd-cluster","Service":"prd-api"}`,
			runTargetARN: "arn:aws:ecs:ap-northeast-1:123:cluster/prd-cluster",
			want:         "prd-api",
		},
		{
			name:         "ecs task definition only",
			targetARN:    "arn:aws:scheduler:::aws-sdk:ecs:runTask",
			input:        `{"Cluster":"arn:aws:ecs:ap-northeast-1:123:cluster/prd-cluster","TaskDefinition":"arn:aws:ecs:ap-northeast-1:123:task-definition/prd-api:31"}`,
			runTargetARN: "arn:aws:ecs:ap-northeast-1:123:cluster/prd-cluster",
			want:         "prd-api:31",
		},
		{
			name:      "redshift cluster identifier",
			targetARN: "arn:aws:scheduler:::aws-sdk:redshift:executeStatement",
			input:     `{"ClusterIdentifier":"prd-cluster","Database":"mydb","Sql":"SELECT 1"}`,
			want:      "prd-cluster",
		},
	}

	for i := range tests {
		tt := tests[i]
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := resolveSchedulerTargetName(tt.targetARN, tt.input, tt.runTargetARN)
			if got != tt.want {
				t.Fatalf("resolveSchedulerTargetName() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestResolveSchedulerRunTarget_RedshiftClusterIdentifier(t *testing.T) {
	t.Parallel()

	got := resolveSchedulerRunTarget(
		"arn:aws:scheduler:::aws-sdk:redshift:pauseCluster",
		`{"ClusterIdentifier":"prd-cluster"}`,
	)

	if len(got.hints.RedshiftClusterIDs) != 1 || got.hints.RedshiftClusterIDs[0] != "prd-cluster" {
		t.Fatalf("RedshiftClusterIDs = %#v, want [\"prd-cluster\"]", got.hints.RedshiftClusterIDs)
	}
}

func TestSchedulerCollector_CollectWithoutTarget(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := `{"Name":"no-target","GroupName":"default","State":"ENABLED","ScheduleExpression":"rate(1 day)"}`
		if r.URL.Path == "/schedules" {
			body = `{"Schedules":[{"Name":"no-target","GroupName":"default"}]}`
		}
		if err := json.NewEncoder(w).Encode(json.RawMessage(body)); err != nil {
			t.Errorf("write response: %v", err)
		}
	}))
	t.Cleanup(server.Close)
	collector := &SchedulerCollector{region: "ap-northeast-1", svc: scheduler.New(scheduler.Options{
		BaseEndpoint: aws.String(server.URL),
		Region:       "ap-northeast-1",
		Credentials:  aws.AnonymousCredentials{},
	})}

	schedules, errs := collector.Collect(context.Background(), CollectOptions{})
	if len(errs) != 0 || len(schedules) != 1 {
		t.Fatalf("Collect() = %d schedules, errors %v", len(schedules), errs)
	}
	if got := schedules[0]; got.TargetKind != "other" || got.TargetService != "Other" {
		t.Fatalf("target = %q / %q", got.TargetKind, got.TargetService)
	}
}

func TestSchedulerCollector_CollectResolvesTemplatedTargets(t *testing.T) {
	t.Parallel()

	const (
		cluster = "arn:aws:ecs:ap-northeast-1:123456789012:cluster/c"
		taskDef = "arn:aws:ecs:ap-northeast-1:123456789012:task-definition/mine:1"
		alias   = "arn:aws:states:ap-northeast-1:123456789012:stateMachine:flow:live"
		role    = "arn:aws:iam::123456789012:role/r"
	)
	since := time.Now().UTC().Truncate(time.Hour)
	tests := []struct {
		name       string
		target     string
		wantRunIDs []string
	}{
		{
			name:       "ecs runs are limited to the task definition",
			target:     `{"Arn":"` + cluster + `","RoleArn":"` + role + `","EcsParameters":{"TaskDefinitionArn":"` + taskDef + `"}}`,
			wantRunIDs: []string{"mine"},
		},
		{
			name:       "state machine alias arn is kept",
			target:     `{"Arn":"` + alias + `","RoleArn":"` + role + `"}`,
			wantRunIDs: []string{alias},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				operation := r.Header.Get("X-Amz-Target")
				var body string
				switch {
				case r.URL.Path == "/schedules":
					body = `{"Schedules":[{"Name":"s","GroupName":"default"}]}`
				case strings.HasSuffix(operation, ".ListTasks"):
					body = `{"taskArns":["task/c/mine","task/c/other"]}`
					if request, err := io.ReadAll(r.Body); err != nil || strings.Contains(string(request), "RUNNING") {
						body = `{"taskArns":[]}`
					}
				case strings.HasSuffix(operation, ".DescribeTasks"):
					body = fmt.Sprintf(`{"tasks":[{"taskArn":"task/c/mine","taskDefinitionArn":"%s","startedAt":%d},{"taskArn":"task/c/other","taskDefinitionArn":"task-definition/other:1","startedAt":%d}]}`, taskDef, since.Unix(), since.Unix())
				case strings.HasSuffix(operation, ".ListExecutions"):
					// Echo the requested ARN so the test can see which one was asked for.
					request, err := io.ReadAll(r.Body)
					if err != nil {
						t.Errorf("read request: %v", err)
					}
					var input struct {
						StateMachineArn string `json:"stateMachineArn"`
					}
					if err := json.Unmarshal(request, &input); err != nil {
						t.Errorf("decode request: %v", err)
					}
					body = fmt.Sprintf(`{"executions":[{"name":"%s","startDate":%d,"status":"SUCCEEDED"}]}`, input.StateMachineArn, since.Unix())
				default:
					body = `{"Name":"s","GroupName":"default","State":"ENABLED","ScheduleExpression":"rate(1 day)","Target":` + tt.target + `}`
				}
				if err := json.NewEncoder(w).Encode(json.RawMessage(body)); err != nil {
					t.Errorf("write response: %v", err)
				}
			}))
			t.Cleanup(server.Close)
			endpoint := aws.String(server.URL)
			const region = "ap-northeast-1"
			creds := aws.AnonymousCredentials{}
			collector := &SchedulerCollector{
				region:  region,
				svc:     scheduler.New(scheduler.Options{BaseEndpoint: endpoint, Region: region, Credentials: creds}),
				ecsSvc:  ecs.New(ecs.Options{BaseEndpoint: endpoint, Region: region, Credentials: creds}),
				stepSvc: sfn.New(sfn.Options{BaseEndpoint: endpoint, Region: region, Credentials: creds}),
			}

			schedules, errs := collector.Collect(context.Background(), CollectOptions{MaxResults: 10, Since: since, Until: since.Add(time.Hour)})
			if len(errs) != 0 || len(schedules) != 1 {
				t.Fatalf("Collect() = %d schedules, errors %v", len(schedules), errs)
			}
			got := make([]string, 0, len(schedules[0].Runs))
			for _, run := range schedules[0].Runs {
				got = append(got, run.RunID)
			}
			if !slices.Equal(got, tt.wantRunIDs) {
				t.Fatalf("run ids = %v, want %v", got, tt.wantRunIDs)
			}
		})
	}
}
