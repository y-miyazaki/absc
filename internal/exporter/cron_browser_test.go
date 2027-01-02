// Browser tests of the generated page. They use no extra module: headless Chromium runs the steps and prints the DOM.
package exporter

import (
	"context"
	"encoding/json"
	"html"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestWriteHTML_InBrowser(t *testing.T) {
	t.Parallel()

	slots := make([]int, slotsPerTimelineDay)
	slots[6] = 1
	run := func(status string) []Run {
		return []Run{{RunID: "r1", Status: status, StartAt: "2026-03-18T01:00:10Z", StartLabel: "2026-03-18 01:00:10 UTC", EndAt: "2026-03-18T01:25:00Z", EndLabel: "2026-03-18 01:25:00 UTC"}}
	}
	schedules := []Schedule{
		{ID: "1", ScheduleName: "prd-ok", Region: "ap-northeast-1", TargetName: "fn-ok", Runs: run("SUCCEEDED"), Slots: slots, DisplaySlots: slots, ExpectedInWindow: true, Enabled: true},
		{ID: "2", ScheduleName: "prd-failed", Region: "ap-northeast-1", TargetName: "fn-failed", Runs: run("FAILED"), Slots: slots, DisplaySlots: slots, ExpectedInWindow: true, Enabled: true},
		{ID: "3", ScheduleName: "<img src=x onerror=alert(1)>", Region: "us-east-1", Slots: slots, DisplaySlots: slots},
	}

	tests := []struct {
		name      string
		schedules []Schedule
		steps     string
	}{
		{
			name:      "runs on the timeline and untrusted values",
			schedules: schedules,
			steps: `
				check("rows", rows().length === 3);
				check("succeeded run covers its slots", row("prd-ok").querySelectorAll(".cell.run-ok").length === 3);
				check("failed run", row("prd-failed").querySelectorAll(".cell.run-fail").length === 3);
				check("failure mark is visible", row("prd-failed").querySelector(".status-alert") !== null);
				check("timeline is visible", timeline.getBoundingClientRect().right - row("prd-ok").querySelector(".trigger-col").getBoundingClientRect().right > 600);
				check("markup in a value is text", row("<img src=x onerror=alert(1)>") !== undefined);`,
		},
		{
			name:      "failed button, search and clear",
			schedules: schedules,
			steps: `
				const failed = document.getElementById("failedSummary");
				check("failed count", failed.textContent === "! Failed: 1");
				failed.click();
				check("only failed", rows().length === 1 && row("prd-failed") !== undefined);
				const search = document.getElementById("scheduleSearch");
				search.value = "fn-ok";
				search.dispatchEvent(new Event("input"));
				check("message for no match", document.querySelector(".empty-state") !== null);
				document.querySelector(".empty-state button").click();
				check("clear filters", rows().length === 3);`,
		},
		{
			name:      "sort and detail panel",
			schedules: schedules,
			steps: `
				const sort = () => document.querySelector('[data-sort="region"]').click();
				sort();
				sort();
				check("descending sort", rows()[0].textContent.includes("us-east-1"));
				row("prd-failed").querySelector(".detail-button").click();
				const detail = document.getElementById("detail");
				check("run in the panel", !detail.hidden && detail.textContent.includes("FAILED") && detail.textContent.includes("2026-03-18 01:00:10 UTC"));
				document.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape" }));
				check("escape closes", detail.hidden);`,
		},
		{
			name:  "no schedule",
			steps: `check("message", document.querySelector(".empty-state").textContent === "No schedules were collected.");`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			path := filepath.Join(t.TempDir(), "index.html")
			out := &Output{Timezone: "UTC", Schedules: tt.schedules, Window: Window{Start: "2026-03-18T00:00:00Z", End: "2026-03-19T00:00:00Z", SlotMinutes: slotMinutes}}
			if out.Schedules == nil {
				out.Schedules = []Schedule{}
			}
			if err := WriteHTML(path, out); err != nil {
				t.Fatalf("WriteHTML() error = %v", err)
			}
			const helpers = `
				const rows = () => [...document.querySelectorAll(".row:not(.head)")];
				const row = (name) => rows().find((r) => r.querySelector(".schedule-link").textContent === name);`
			if failures := runInBrowser(t, path, helpers+tt.steps); len(failures) > 0 {
				t.Fatalf("failed checks = %q, want none", failures)
			}
		})
	}
}

// runInBrowser opens the page from disk in headless Chromium, runs the steps, and returns the failed checks.
// The steps call check(name, condition). Without a browser the test is skipped, except in CI.
func runInBrowser(t *testing.T, pagePath, steps string) []string {
	t.Helper()

	if _, err := exec.LookPath("chromium"); err != nil {
		if os.Getenv("CI") != "" {
			t.Fatalf("exec.LookPath(chromium) error = %v, want a browser in CI", err)
		}
		t.Skip("chromium is not installed")
	}

	page, err := os.ReadFile(pagePath)
	if err != nil {
		t.Fatalf("os.ReadFile(%q) error = %v", pagePath, err)
	}
	const before = `<script>
const failures = [];
const check = (name, ok) => { if (!ok) failures.push(name); };
addEventListener("error", (e) => failures.push("uncaught error: " + e.message));
</script>`
	after := `<script>
addEventListener("load", () => {
	try { ` + steps + ` } catch (e) { failures.push("step error: " + e.message); }
	document.body.dataset.e2e = JSON.stringify(failures);
});
</script>`
	test := strings.Replace(string(page), "<head>", "<head>"+before, 1) + after
	testPath := filepath.Join(filepath.Dir(pagePath), "e2e.html")
	if err := os.WriteFile(testPath, []byte(test), 0o600); err != nil {
		t.Fatalf("os.WriteFile(%q) error = %v", testPath, err)
	}

	// The browser can still write to its profile while it exits, so t.TempDir() cleanup would be flaky.
	profile, err := os.MkdirTemp("", "e2e-profile-")
	if err != nil {
		t.Fatalf("os.MkdirTemp() error = %v", err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(profile); err != nil {
			t.Logf("os.RemoveAll(%q) error = %v", profile, err)
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	// The page is our own, and the browser sandbox does not start in most containers.
	cmd := exec.CommandContext(ctx, "chromium", "--headless", "--no-sandbox", "--disable-gpu", "--disable-dev-shm-usage",
		"--user-data-dir="+profile, "--window-size=1440,900", "--dump-dom", "file://"+testPath)
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("browser error = %v", err)
	}
	_, rest, found := strings.Cut(string(out), `data-e2e="`)
	if !found {
		t.Fatal("runInBrowser() got no result from the page")
	}
	result, _, _ := strings.Cut(rest, `"`)
	var failures []string
	if err := json.Unmarshal([]byte(html.UnescapeString(result)), &failures); err != nil {
		t.Fatalf("json.Unmarshal(%q) error = %v", result, err)
	}
	return failures
}
