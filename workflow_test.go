package hands_test

import (
	"os"
	"regexp"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// The release pipeline is YAML and shell, but its contract is testable
// like code (D15): the workflow parses, every PR passes the blocking
// release-level gate (pinky/ring/index via branch prefix or label)
// before the test job, release is the pipeline's final stage gated on a
// green test job and the default branch, tags are v-prefixed with the
// per-line finger arithmetic (D14), every bot commit carries [skip ci],
// and the docs name the install path the tags exist to serve. These
// tests pin that contract so a workflow edit cannot silently drop a
// stage or un-v a tag — the Go module proxy only serves vX.Y.Z, so
// `go install @latest` dies with a bare tag.
//
// Phase-2 gate set for the merge-to-thumb release task; the change
// touches no Go code, so the assertions are structural over
// .github/workflows/test.yml, specs/001-bootstrap.md (D14/D15), and
// README.md.

const (
	workflowPath = ".github/workflows/test.yml"
	specPath     = "specs/001-bootstrap.md"
	readmePath   = "README.md"
)

// stepDoc is one workflow step; With and Env stay raw nodes so steps
// without them decode to zero nodes instead of failing.
type stepDoc struct {
	Uses string    `yaml:"uses"`
	If   string    `yaml:"if"`
	Run  string    `yaml:"run"`
	With yaml.Node `yaml:"with"`
	Env  yaml.Node `yaml:"env"`
}

// jobDoc is one workflow job: what it waits for, where it fires, what
// it may touch, and its steps.
type jobDoc struct {
	Needs       yaml.Node   `yaml:"needs"`
	If          string      `yaml:"if"`
	Permissions yaml.Node   `yaml:"permissions"`
	Steps       []yaml.Node `yaml:"steps"`
}

// loadWorkflow parses test.yml and returns the raw text plus the job
// map. It fails the test on unreadable file or invalid YAML — the
// cheapest gate there is: GitHub refuses a workflow that does not
// parse, so validity is the release pipeline's first stage.
func loadWorkflow(t *testing.T) (string, map[string]jobDoc) {
	t.Helper()
	data, err := os.ReadFile(workflowPath)
	if err != nil {
		t.Fatalf("read %s: %v", workflowPath, err)
	}
	text := string(data)
	root := rootMap(t, text)
	jobsNode, ok := root["jobs"]
	if !ok {
		t.Fatalf("%s defines no jobs", workflowPath)
	}
	var jobs map[string]jobDoc
	if err := jobsNode.Decode(&jobs); err != nil {
		t.Fatalf("%s jobs do not decode: %v", workflowPath, err)
	}
	return text, jobs
}

// rootMap parses a workflow document, keeping every root value as a raw
// node. Keys go through `any` because YAML 1.1 resolvers may type the
// bare `on` trigger key as a boolean; go-yaml v3 keeps it a string, and
// both spellings are covered at lookup.
func rootMap(t *testing.T, data string) map[any]yaml.Node {
	t.Helper()
	root := map[any]yaml.Node{}
	if err := yaml.Unmarshal([]byte(data), &root); err != nil {
		t.Fatalf("%s is not valid YAML: %v", workflowPath, err)
	}
	return root
}

// rootKey fetches a top-level workflow key; the bare `on` trigger is
// additionally looked up under its YAML 1.1 boolean typing.
func rootKey(t *testing.T, data, key string) yaml.Node {
	t.Helper()
	root := rootMap(t, data)
	if n, ok := root[key]; ok {
		return n
	}
	if key == "on" {
		if n, ok := root[true]; ok {
			return n
		}
	}
	t.Fatalf("%s has no %q key", workflowPath, key)
	return yaml.Node{}
}

// stringMap decodes a mapping node into string keys and values.
func stringMap(t *testing.T, n yaml.Node, what string) map[string]string {
	t.Helper()
	if n.Kind != yaml.MappingNode {
		t.Fatalf("%s: %s is not a mapping", workflowPath, what)
	}
	var m map[string]string
	if err := n.Decode(&m); err != nil {
		t.Fatalf("%s: %s does not decode to a string map: %v", workflowPath, what, err)
	}
	return m
}

// needsJobs names the jobs a job's `needs` lists, scalar or sequence.
func needsJobs(t *testing.T, n yaml.Node, job string) []string {
	t.Helper()
	var got []string
	if n.Kind == yaml.ScalarNode {
		got = []string{n.Value}
	} else if n.Kind == yaml.SequenceNode {
		for i := range n.Content {
			got = append(got, n.Content[i].Value)
		}
	} else {
		t.Fatalf("%s: job %s has an unparsable needs", workflowPath, job)
	}
	return got
}

// stepByUses returns the step invoking the given action.
func stepByUses(t *testing.T, job jobDoc, jobName, uses string) stepDoc {
	t.Helper()
	for _, sn := range job.Steps {
		var s stepDoc
		if err := sn.Decode(&s); err != nil {
			t.Fatalf("%s: job %s has an undecodable step: %v", workflowPath, jobName, err)
		}
		if s.Uses == uses {
			return s
		}
	}
	t.Fatalf("%s: job %s has no step using %s", workflowPath, jobName, uses)
	return stepDoc{}
}

// stepWhoseRun returns the first step whose run body contains marker.
func stepWhoseRun(t *testing.T, job jobDoc, jobName, marker string) stepDoc {
	t.Helper()
	for _, sn := range job.Steps {
		var s stepDoc
		if err := sn.Decode(&s); err != nil {
			t.Fatalf("%s: job %s has an undecodable step: %v", workflowPath, jobName, err)
		}
		if strings.Contains(s.Run, marker) {
			return s
		}
	}
	t.Fatalf("%s: job %s has no run step containing %q", workflowPath, jobName, marker)
	return stepDoc{}
}

// wantString fails unless got is exactly the wanted value.
func wantString(t *testing.T, what, got, want string) {
	t.Helper()
	if got != want {
		t.Errorf("%s = %q, want %q", what, got, want)
	}
}

// wantSubstrings fails naming every missing token.
func wantSubstrings(t *testing.T, what, body string, want ...string) {
	t.Helper()
	var missing []string
	for _, w := range want {
		if !strings.Contains(body, w) {
			missing = append(missing, w)
		}
	}
	if len(missing) > 0 {
		t.Errorf("%s is missing %s", what, strings.Join(missing, ", "))
	}
}

// specSection returns one `### ` section of the design spec, heading
// inclusive, up to the next heading.
func specSection(t *testing.T, spec, heading string) string {
	t.Helper()
	lines := strings.Split(spec, "\n")
	start := -1
	for i, ln := range lines {
		if strings.HasPrefix(ln, "### "+heading) {
			start = i
			break
		}
	}
	if start < 0 {
		t.Fatalf("%s has no %q section", specPath, heading)
	}
	end := len(lines)
	for i := start + 1; i < len(lines); i++ {
		if strings.HasPrefix(lines[i], "### ") {
			end = i
			break
		}
	}
	return strings.Join(lines[start:end], "\n")
}

// The module ships exactly one CI pipeline: the joined test→release
// workflow. A second file under .github/workflows is by definition a
// second trigger path and the drift the joined design (Q3) exists to
// prevent.
func TestWorkflowDirCarriesExactlyTheJoinedPipeline(t *testing.T) {
	entries, err := os.ReadDir(".github/workflows")
	if err != nil {
		t.Fatalf("read .github/workflows: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != "test.yml" {
		names := make([]string, len(entries))
		for i, e := range entries {
			names[i] = e.Name()
		}
		t.Fatalf(".github/workflows holds [%s], want exactly [test.yml] — the release job is absorbed there",
			strings.Join(names, ", "))
	}
	if info, err := entries[0].Info(); err != nil || !info.Mode().IsRegular() {
		t.Fatalf(".github/workflows/test.yml is not a regular file (mode %v, err %v)", info, err)
	}
}

// The workflow parses, fires on push to thumb and on PRs, and its
// top-level permissions stay least-privilege: both jobs opt up to
// write individually, the workflow itself only reads.
func TestWorkflowParsesAndStaysLeastPrivilege(t *testing.T) {
	data, _ := loadWorkflow(t)

	push := rootKey(t, data, "on")
	if push.Kind != yaml.MappingNode {
		t.Fatalf("%s: the on: trigger is not a mapping", workflowPath)
	}
	triggers := map[string]yaml.Node{}
	if err := push.Decode(&triggers); err != nil {
		t.Fatalf("%s: on: does not decode: %v", workflowPath, err)
	}
	pn, ok := triggers["push"]
	if !ok {
		t.Fatalf("%s: no push trigger — the release stage only exists on the thumb push path", workflowPath)
	}
	var pushCfg struct {
		Branches []string `yaml:"branches"`
	}
	if err := pn.Decode(&pushCfg); err != nil {
		t.Fatalf("%s: push trigger does not decode: %v", workflowPath, err)
	}
	// On the push-branches-thumb trigger GITHUB_REF_NAME is always
	// thumb, which is what the badge pushes rely on.
	if len(pushCfg.Branches) != 1 || pushCfg.Branches[0] != "thumb" {
		t.Errorf("push branches = %v, want [thumb]", pushCfg.Branches)
	}
	pnPR, ok := triggers["pull_request"]
	if !ok {
		t.Errorf("%s: the pull_request trigger vanished — PRs no longer test", workflowPath)
	}
	// labeled/unlabeled ride the PR trigger so the release-level gate
	// re-runs when a label changes; without them a label-added PR would
	// keep its stale red gate.
	prCfg := struct {
		Types []string `yaml:"types"`
	}{}
	if ok {
		if err := pnPR.Decode(&prCfg); err != nil {
			t.Fatalf("%s: pull_request trigger does not decode: %v", workflowPath, err)
		}
	}
	wantSubstrings(t, "pull_request types", strings.Join(prCfg.Types, " "),
		"opened", "synchronize", "reopened", "labeled", "unlabeled")

	// PR runs of the same ref supersede each other (a pushed-again PR
	// cancels its predecessor); thumb push runs never cancel — a
	// cancelled release would leave a green merge untagged.
	conc := stringMap(t, rootKey(t, data, "concurrency"), "concurrency")
	wantString(t, "concurrency group", conc["group"], "ci-${{ github.ref }}")
	wantString(t, "concurrency cancel-in-progress", conc["cancel-in-progress"], "${{ github.event_name == 'pull_request' }}")

	perms := stringMap(t, rootKey(t, data, "permissions"), "workflow permissions")
	wantString(t, "workflow permissions", perms["contents"], "read")
	if len(perms) != 1 {
		t.Errorf("workflow permissions = %v, want only contents: read", perms)
	}
}

// Release is the pipeline's final stage, structurally: it needs the
// test job (green-before-tag is needs:, not hope), fires only on the
// default branch, carries its own write permissions, and checks out
// the landed commit with full history for the tag arithmetic.
func TestReleaseJobIsFinalStage(t *testing.T) {
	_, jobs := loadWorkflow(t)
	rel, ok := jobs["release"]
	if !ok {
		t.Fatalf("%s defines no release job", workflowPath)
	}
	test, ok := jobs["test"]
	if !ok {
		t.Fatalf("%s defines no test job", workflowPath)
	}

	needs := needsJobs(t, rel.Needs, "release")
	if len(needs) == 0 || needs[0] != "test" {
		t.Errorf("release needs = %v, want [test] — a tag must only follow a green run", needs)
	}
	wantString(t, "release job if", rel.If, "github.ref == 'refs/heads/thumb'")

	relPerms := stringMap(t, rel.Permissions, "release job permissions")
	wantString(t, "release contents permission", relPerms["contents"], "write")
	wantString(t, "release pull-requests permission", relPerms["pull-requests"], "read")
	if len(relPerms) != 2 {
		t.Errorf("release permissions = %v, want exactly contents: write + pull-requests: read", relPerms)
	}
	testPerms := stringMap(t, test.Permissions, "test job permissions")
	wantString(t, "test contents permission", testPerms["contents"], "write")
	if len(testPerms) != 1 {
		t.Errorf("test permissions = %v, want only contents: write (the badge push)", testPerms)
	}

	// The tag is computed from the landed commit: full history (every
	// existing v-tag of the line) at exactly the merged SHA — never a
	// stale default-branch checkout.
	co := stepByUses(t, rel, "release", "actions/checkout@v4")
	with := stringMap(t, co.With, "release checkout with")
	wantString(t, "release checkout fetch-depth", with["fetch-depth"], "0")
	wantString(t, "release checkout ref", with["ref"], "${{ github.sha }}")
}

// The preflight gate: every PR passes through the release-level check
// and fails it when neither the branch prefix nor exactly one label
// declares a level (D14/D15). The test job chains behind the gate, so
// the failing check keeps the PR unmergeable once "test / release-level"
// is a required status check in branch protection.
func TestReleaseLevelGateBlocksPRs(t *testing.T) {
	_, jobs := loadWorkflow(t)
	gate, ok := jobs["release-level"]
	if !ok {
		t.Fatalf("%s defines no release-level gate job", workflowPath)
	}
	test, ok := jobs["test"]
	if !ok {
		t.Fatalf("%s defines no test job", workflowPath)
	}
	needs := needsJobs(t, test.Needs, "test")
	if len(needs) == 0 || needs[0] != "release-level" {
		t.Errorf("test needs = %v, want [release-level] — the gate must precede any test", needs)
	}

	if len(gate.Steps) != 1 {
		t.Fatalf("release-level has %d steps, want exactly 1", len(gate.Steps))
	}
	step := stepWhoseRun(t, gate, "release-level", "BRANCH")
	// The step skips on thumb pushes (no PR context) so the gate job
	// succeeds no-op and the needs chain to test is not broken; on PRs
	// it is the blocking check itself.
	wantString(t, "gate step if", step.If, "github.event_name == 'pull_request'")
	env := stringMap(t, step.Env, "gate step env")
	wantString(t, "gate LABELS source", env["LABELS"], "${{ toJSON(github.event.pull_request.labels.*.name) }}")
	wantString(t, "gate BRANCH source", env["BRANCH"], "${{ github.event.pull_request.head.ref }}")
	// The branch prefix is the default signal, the same-named labels the
	// fallback: exactly one of pinky, ring, index.
	wantSubstrings(t, "gate level vocabulary", step.Run,
		`pinky/*|ring/*|index/*)`,
		`select(. == "pinky" or . == "ring" or . == "index")`,
	)
	// Zero declared levels and multiple both fail the check — exit 1 is
	// what turns the gate red and blocks the merge.
	if !regexp.MustCompile(`(?s)0\) echo "no release level.*exit 1`).MatchString(step.Run) {
		t.Error("gate: the zero-level case does not fail the check (exit 1)")
	}
	if !regexp.MustCompile(`(?s)\*\) echo "multiple release labels.*exit 1`).MatchString(step.Run) {
		t.Error("gate: the multiple-level case does not fail the check (exit 1)")
	}
}

// The release job resolves the merged branch the push event no longer
// names: one API call against the landed commit, first association
// wins, the pinky/ring/index branch prefix is the default signal, the
// same-named label the fallback, and a direct non-PR push releases as
// pinky — the floor bump.
func TestReleaseResolvesTheReleaseLevel(t *testing.T) {
	_, jobs := loadWorkflow(t)
	rel, ok := jobs["release"]
	if !ok {
		t.Fatalf("%s defines no release job", workflowPath)
	}
	level := stepWhoseRun(t, rel, "release", "commits/$SHA/pulls")

	env := stringMap(t, level.Env, "level step env")
	wantString(t, "level step GH_TOKEN", env["GH_TOKEN"], "${{ github.token }}")
	wantString(t, "level step REPO", env["REPO"], "${{ github.repository }}")
	wantString(t, "level step SHA", env["SHA"], "${{ github.sha }}")

	wantSubstrings(t, "level resolution",
		level.Run,
		// First association wins — merge and squash both land one.
		`gh api "repos/$REPO/commits/$SHA/pulls"`,
		// D14's three fingers as short prefixes, prefix arm first.
		`pinky/*|ring/*|index/*) level=${branch%%/*}`,
		// Label fallback over the same three names.
		`select(. == "pinky" or . == "ring" or . == "index")`,
		// The direct-push floor: pinky by default.
		"level=pinky",
		// The step publishes its choice to the tag step.
		`echo "level=$level" >> "$GITHUB_OUTPUT"`,
	)
}

// Tags are v-prefixed and the arithmetic stays inside the level's own
// finger line: the start version when the line is empty, the line's
// highest v-tag plus one otherwise, claimed through exactly one
// `gh release create` behind a re-fetch retry (idempotent on an
// already-tagged HEAD), and the release targets the landed commit —
// never a literal, never a bare tag.
func TestReleaseTagsAreVPrefixedPerFingerLine(t *testing.T) {
	_, jobs := loadWorkflow(t)
	rel, ok := jobs["release"]
	if !ok {
		t.Fatalf("%s defines no release job", workflowPath)
	}
	tag := stepWhoseRun(t, rel, "release", "gh release create")

	env := stringMap(t, tag.Env, "tag step env")
	wantString(t, "tag LEVEL source", env["LEVEL"], "${{ steps.level.outputs.level }}")
	wantString(t, "tag SHA source", env["SHA"], "${{ github.sha }}")

	// Per-line starts: a line's first release is its floor.
	wantSubstrings(t, "finger line starts", tag.Run, `start="v0.0.1"`, `start="v0.1.0"`, `start="v1.0.0"`)
	// Per-line case arms: the level maps to its line, start and pattern
	// together — a pinky bump never reads a ring tag.
	for _, m := range []struct{ level, line, start, pat string }{
		{"pinky", "0.0", "v0.0.1", `^v0\.0\.([0-9]+)$`},
		{"ring", "0.1", "v0.1.0", `^v0\.1\.([0-9]+)$`},
		{"index", "1.0", "v1.0.0", `^v1\.0\.([0-9]+)$`},
	} {
		re := regexp.MustCompile(regexp.QuoteMeta(m.level) + `\)\s*line="` + regexp.QuoteMeta(m.line) +
			`";\s*start="` + regexp.QuoteMeta(m.start) + `";\s*pat='` + regexp.QuoteMeta(m.pat) + `'`)
		if !re.MatchString(tag.Run) {
			t.Errorf("level %s: no line=%q start=%q pat=%q arm found in the tag step", m.level, m.line, m.start, m.pat)
		}
	}
	// The arithmetic reads only its own line's tags, newest first, and
	// bumps BASH_REMATCH[1] from the start version when the line is empty.
	wantSubstrings(t, "finger tag listing", tag.Run, `git tag -l "v$line.*"`, `--sort=-v:refname`)
	wantSubstrings(t, "finger bump arithmetic", tag.Run, `tag="$start"`, `BASH_REMATCH[1] + 1`)

	// Idempotent re-run plus the tag-claim retry: an already-tagged HEAD
	// exits done, a claimed name is re-fetched and recomputed, bounded
	// at three attempts.
	wantSubstrings(t, "tag claim retry", tag.Run,
		"for attempt in 1 2 3", "git fetch --tags origin", "git tag --points-at HEAD",
	)

	// The one release invocation goes through the computed v-tag and
	// targets the merged commit.
	if !strings.Contains(tag.Run, `gh release create "$tag" --target "$SHA"`) {
		t.Error(`tag step: no gh release create "$tag" --target "$SHA" line`)
	}
	if n := strings.Count(tag.Run, "gh release create"); n != 1 {
		t.Errorf("%d `gh release create` invocations in the tag step, want exactly 1", n)
	}
	// The release badge is fully dynamic: README points at shields.io's
	// live GitHub-release badge, so the release job stamps no SVG and
	// commits nothing to thumb — the tag-claim retry is the job's whole
	// tail. A reintroduced badge step would fight the thumb ruleset for
	// a signal the URL already serves.
	for _, sn := range rel.Steps {
		var s stepDoc
		if err := sn.Decode(&s); err != nil {
			t.Fatalf("%s: job release has an undecodable step: %v", workflowPath, err)
		}
		if strings.Contains(s.Run, "release.svg") || strings.Contains(s.Run, "git commit") {
			t.Error("release job still carries a badge step — the release badge is a shields.io URL in README now, no bot commits")
		}
	}
}

// The bot's one commit — the coverage badge — carries [skip ci] and
// pushes land on the branch the run fired for. The loop guard: a badge
// commit must never retrigger the pipeline that just ran.
func TestEveryBotCommitCarriesSkipCI(t *testing.T) {
	data, _ := loadWorkflow(t)
	var commits, pushes int
	for _, ln := range strings.Split(data, "\n") {
		if strings.Contains(ln, "git commit -m") {
			commits++
			if !strings.Contains(ln, "[skip ci]") {
				t.Errorf("bot commit line lacks [skip ci]: %q", strings.TrimSpace(ln))
			}
		}
		if strings.Contains(ln, "git push") {
			pushes++
			if !strings.Contains(ln, `git push origin "HEAD:${GITHUB_REF_NAME}"`) {
				t.Errorf("push does not target the fired branch verbatim: %q", strings.TrimSpace(ln))
			}
		}
	}
	if commits < 1 {
		t.Errorf("%d bot commits in the workflow, want the coverage badge commit", commits)
	}
	if pushes < 1 {
		t.Errorf("%d pushes in the workflow, want the coverage badge push", pushes)
	}
}

// The coverage badge is the repo's one bot commit: it refreshes its
// self-contained SVG on thumb after a green run, warning-not-failing
// if the thumb ruleset rejects the bot push (the 80% gate is the real
// signal). The release badge is gone entirely — README points at
// shields.io's live release badge, so a merge commits nothing.
func TestCoverageBadgePushesThumb(t *testing.T) {
	_, jobs := loadWorkflow(t)
	test, ok := jobs["test"]
	if !ok {
		t.Fatalf("%s defines no test job", workflowPath)
	}
	cov := stepWhoseRun(t, test, "test", "coverage.svg")
	wantString(t, "coverage badge step if", cov.If, "github.ref == 'refs/heads/thumb'")
	wantSubstrings(t, "coverage badge push", cov.Run, `git push origin "HEAD:${GITHUB_REF_NAME}" || echo "::warning::`)
	// On the push-branches-thumb trigger GITHUB_REF_NAME is always
	// thumb, which is what the badge push relies on.
}

// The docs carry the contract the tags serve: D15 names the final-stage
// release, the v-prefix and its per-line starts, and the install path;
// D14 keeps the finger scheme the workflow maps; the README tells the
// consumer how to install and pin.
func TestDocsPinTheReleaseContract(t *testing.T) {
	spec, err := os.ReadFile(specPath)
	if err != nil {
		t.Fatalf("read %s: %v", specPath, err)
	}
	d15 := specSection(t, string(spec), "D15 — Semver is a GitHub workflow")
	// final stage of the thumb pipeline, named as such; the v-prefix is
	// the Go module proxy requirement; the three tokens are the
	// per-line starts; the gate is the prefix-or-label declaration; the
	// install path is what the tags serve.
	wantSubstrings(t, "D15",
		d15,
		"needs: test",
		"final stage",
		"v-prefixed",
		"v0.0.1", "v0.1.0", "v1.0.0",
		"branch prefix",
		"label",
		"release-level",
		"go install github.com/daedalus-garage/hands@latest",
	)
	d14 := specSection(t, string(spec), "D14 — Finger branching")
	wantSubstrings(t, "D14", d14, "the default branch", "`pinky/", "`ring/", "`index/")

	readme, err := os.ReadFile(readmePath)
	if err != nil {
		t.Fatalf("read %s: %v", readmePath, err)
	}
	wantSubstrings(t, "README install section", string(readme),
		"go install github.com/daedalus-garage/hands@latest",
		// Pinning by exact tag stays documented (the @v tag shape the
		// pipeline produces).
		"github.com/daedalus-garage/hands@v0.1.0",
	)
}
