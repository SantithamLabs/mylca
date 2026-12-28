package github

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/dkh/mylca/internal/config"
)

const (
	testSecret   = "webhook-fixture-secret"
	testBotLogin = "dev-helper"
	testOrgID    = 42
	testRepoID   = 9_007_199_254_740_993
	deliveryID   = "test-delivery-1"
	testCommon   = `"organization":{"id":42},
		"repository":{"id":9007199254740993,"full_name":"org/project","default_branch":"main"},
		"sender":{"login":"maintainer","id":123},`
)

func TestNormalizeWebhookEvents(t *testing.T) {
	bot := &User{Login: testBotLogin, ID: 456}
	author := &User{Login: "contributor", ID: 789}
	for _, test := range []struct {
		name      string
		eventType string
		action    string
		fields    string
		fromBot   bool
		want      Event
	}{
		{
			name: "assignment", eventType: "issues", action: "assigned",
			fields: `"issue":{"number":17,"assignees":[{"login":"other-user"}]},"assignee":{"login":"dev-helper","id":456}`,
			want:   Event{IssueNumber: 17, Assignee: bot, BaseRef: "main"},
		},
		{
			name: "review request", eventType: "pull_request", action: "review_requested",
			fields: `"number":23,"pull_request":{"number":23,"base":{"ref":"release"},"user":{"login":"contributor","id":789}},"requested_reviewer":{"login":"dev-helper","id":456}`,
			want:   Event{PRNumber: 23, BaseRef: "release", PRAuthor: author, RequestedReviewer: bot},
		},
		{
			name: "team review request", eventType: "pull_request", action: "review_requested",
			fields: `"number":23,"pull_request":{"number":23},"requested_team":{"slug":"maintainers"}`,
			want:   Event{PRNumber: 23, RequestedTeam: "maintainers"},
		},
		{
			name: "human closes PR", eventType: "pull_request", action: "closed",
			fields: `"number":23,"pull_request":{"number":23,"merged":false}`,
			want:   Event{PRNumber: 23},
		},
		{
			name: "bot merges PR", eventType: "pull_request", action: "closed", fromBot: true,
			fields: `"number":23,"pull_request":{"number":23,"merged":true}`,
			want:   Event{PRNumber: 23},
		},
		{
			name: "submitted review", eventType: "pull_request_review", action: "submitted",
			fields: `"pull_request":{"number":23},"review":{"id":231,"state":"CHANGES_REQUESTED"}`,
			want:   Event{PRNumber: 23, ReviewID: 231, ReviewState: "changes_requested"},
		},
		{
			name: "inline review reply", eventType: "pull_request_review_comment", action: "created",
			fields: `"pull_request":{"number":23},"comment":{"id":333,"in_reply_to_id":222,"pull_request_review_id":231,"body":"Café with @DEV-HELPER, please.","user":{"login":"contributor","id":789}}`,
			want:   Event{PRNumber: 23, ReviewID: 231, Comment: &Comment{ID: 333, ThreadRootID: 222, MentionsBot: true, Author: author}},
		},
		{
			name: "standalone inline comment", eventType: "pull_request_review_comment", action: "created",
			fields: `"pull_request":{"number":23},"comment":{"id":222,"body":"Please address this."}`,
			want:   Event{PRNumber: 23, Comment: &Comment{ID: 222}},
		},
		{
			name: "PR conversation with model request", eventType: "issue_comment", action: "created",
			fields: `"issue":{"number":23,"pull_request":{"url":"https://api.github.com/repos/org/project/pulls/23"}},"comment":{"id":444,"body":"@dev-helper /model gemini-4-neon\nPlease investigate.","user":{"login":"contributor","id":789}}`,
			want:   Event{PRNumber: 23, Comment: &Comment{ID: 444, MentionsBot: true, RequestedModel: "gemini-4-neon", Author: author}},
		},
		{
			name: "ordinary issue comment", eventType: "issue_comment", action: "created",
			fields: `"issue":{"number":23},"comment":{"id":444,"body":"@dev-helper /model gemini-4-neon"}`,
			want:   Event{IssueNumber: 23, Comment: &Comment{ID: 444, MentionsBot: true}},
		},
		{
			name: "workflow completed by bot", eventType: "workflow_run", action: "completed", fromBot: true,
			fields: `"workflow_run":{"id":555,"event":"pull_request","conclusion":"cancelled","head_repository":{"id":311},"head_branch":"mylca/issue-17","head_sha":"92ab1d8c59e95c5d1c11aee9981c2216adadcf80","pull_requests":[]}`,
			want:   Event{WorkflowRun: &WorkflowRun{ID: 555, Trigger: "pull_request", HeadRepoID: 311, HeadBranch: "mylca/issue-17", HeadSHA: "92ab1d8c59e95c5d1c11aee9981c2216adadcf80"}},
		},
		{
			name: "workflow with deleted head repo", eventType: "workflow_run", action: "completed",
			fields: `"workflow_run":{"id":555,"event":"push","head_repository":null}`,
			want:   Event{WorkflowRun: &WorkflowRun{ID: 555, Trigger: "push"}},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			body := testPayload(test.action, test.fields)
			want := test.want
			want.DeliveryID, want.EventType, want.Action = deliveryID, test.eventType, test.action
			want.RepoID, want.RepoFullName = testRepoID, "org/project"
			want.Sender = &User{Login: "maintainer", ID: 123}
			if test.fromBot {
				body = strings.Replace(body, `"login":"maintainer","id":123`, `"login":"dev-helper","id":456`, 1)
				want.Sender = bot
			}
			got, decision := normalizeFixture(test.eventType, body)
			if decision != Accepted || !reflect.DeepEqual(got, want) {
				gotJSON, _ := json.Marshal(got)
				wantJSON, _ := json.Marshal(want)
				t.Fatalf("decision = %v, event = %s, want Accepted and %s", decision, gotJSON, wantJSON)
			}
		})
	}
}

func TestBotLoginPerDeployment(t *testing.T) {
	first := testFilter(testSecret, "Dev-Helper")
	second := testFilter(testSecret, "other-bot")
	body := testPayload("created", `"issue":{"number":23,"pull_request":{}},"comment":{"id":444,"body":"@DEV-HELPER please check"}`)
	body = strings.Replace(body, `"login":"maintainer"`, `"login":"mylca"`, 1)
	headers := signedHeaders("issue_comment", body)
	for _, test := range []struct {
		filter    *WebhookFilter
		mentioned bool
	}{
		{first, true},
		{second, false},
	} {
		event, decision := test.filter.Normalize(headers, []byte(body))
		if decision != Accepted || event.Comment == nil || event.Comment.MentionsBot != test.mentioned {
			t.Fatalf("login %q: decision = %v, comment = %+v", test.filter.botLogin, decision, event.Comment)
		}
	}

	body = strings.Replace(body, `"login":"mylca"`, `"login":"dev-helper"`, 1)
	headers = signedHeaders("issue_comment", body)
	if _, decision := first.Normalize(headers, []byte(body)); decision != Ignored {
		t.Error("first deployment accepted its own comment")
	}
	if _, decision := second.Normalize(headers, []byte(body)); decision != Accepted {
		t.Error("second deployment filtered another account's comment")
	}
}

func TestNormalizeWebhookFilters(t *testing.T) {
	assigned := testPayload("assigned", `"issue":{"number":17}`)
	botSender := strings.Replace(assigned, `"login":"maintainer"`, `"login":"DEV-HELPER"`, 1)
	for _, test := range []struct {
		name      string
		eventType string
		body      string
	}{
		{"missing organization", "issues", strings.Replace(assigned, `"organization":{"id":42},`, "", 1)},
		{"missing organization ID", "issues", strings.Replace(assigned, `"organization":{"id":42}`, `"organization":{}`, 1)},
		{"wrong organization", "issues", strings.Replace(assigned, `"organization":{"id":42}`, `"organization":{"id":43}`, 1)},
		{"unsupported event", "check_suite", testPayload("completed", `"check_suite":{"id":1}`)},
		{"unsupported action", "pull_request", testPayload("synchronize", `"pull_request":{"number":23}`)},
		{"edited comment", "issue_comment", testPayload("edited", `"issue":{"number":23},"comment":{"id":444}`)},
		{"bot assignment", "issues", botSender},
		{"bot review request", "pull_request", strings.Replace(botSender, `"assigned"`, `"review_requested"`, 1)},
		{"bot review", "pull_request_review", strings.Replace(botSender, `"assigned"`, `"submitted"`, 1)},
		{"bot inline comment", "pull_request_review_comment", strings.Replace(botSender, `"assigned"`, `"created"`, 1)},
		{"bot issue comment", "issue_comment", strings.Replace(botSender, `"assigned"`, `"created"`, 1)},
	} {
		t.Run(test.name, func(t *testing.T) {
			event, decision := normalizeFixture(test.eventType, test.body)
			if decision != Ignored || !reflect.DeepEqual(event, Event{}) {
				t.Fatalf("decision = %v, event = %+v, want Ignored and no event", decision, event)
			}
		})
	}
}

func TestNormalizeWebhookSignatures(t *testing.T) {
	body := testPayload("assigned", `"issue":{"number":17}`)
	valid := signedHeaders("issues", body)
	digest := valid.Get("X-Hub-Signature-256")
	for _, test := range []struct {
		name       string
		body       string
		secret     string
		signatures []string
	}{
		{"missing", body, testSecret, nil},
		{"malformed", body, testSecret, []string{"invalid"}},
		{"nonhex", body, testSecret, []string{"sha256=" + strings.Repeat("z", 64)}},
		{"wrong algorithm", body, testSecret, []string{"sha1=" + strings.TrimPrefix(digest, "sha256=")}},
		{"truncated", body, testSecret, []string{digest[:len(digest)-2]}},
		{"duplicate", body, testSecret, []string{digest, digest}},
		{"wrong secret", body, "different-secret", []string{digest}},
		{"empty secret", body, "", []string{signature(body, "")}},
		{"tampered whitespace", body + "\n", testSecret, []string{digest}},
		{"tampered organization", strings.Replace(body, `"id":42`, `"id":43`, 1), testSecret, []string{digest}},
		{"tampered JSON", "{", testSecret, []string{digest}},
	} {
		t.Run(test.name, func(t *testing.T) {
			headers := valid.Clone()
			headers.Del("X-Hub-Signature-256")
			headers.Set("X-Hub-Signature", digest) // The legacy header is never read.
			for _, sig := range test.signatures {
				headers.Add("X-Hub-Signature-256", sig)
			}
			event, decision := testFilter(test.secret, testBotLogin).Normalize(headers, []byte(test.body))
			if decision != InvalidSignature || !reflect.DeepEqual(event, Event{}) {
				t.Fatalf("decision = %v, event = %+v, want InvalidSignature and no event", decision, event)
			}
		})
	}
}

func TestNormalizeWebhookMalformedPayloads(t *testing.T) {
	for _, test := range []struct {
		name          string
		eventType     string
		body          string
		missingHeader string
	}{
		{name: "malformed signed JSON", eventType: "issues", body: `{"organization":`},
		{name: "incomplete assignment", eventType: "issues", body: testPayload("assigned", `"issue":null`)},
		{name: "invalid detail type", eventType: "issues", body: testPayload("assigned", `"issue":true`)},
		{name: "incomplete review", eventType: "pull_request_review", body: testPayload("submitted", `"pull_request":{"number":23}`)},
		{name: "conflicting PR numbers", eventType: "pull_request", body: testPayload("closed", `"number":1,"pull_request":{"number":2}`)},
		{name: "missing delivery ID", eventType: "pull_request", body: testPayload("closed", `"number":23`), missingHeader: "X-Github-Delivery"},
		{name: "missing event type", eventType: "pull_request", body: testPayload("closed", `"number":23`), missingHeader: "X-Github-Event"},
		{name: "invalid repository ID", eventType: "pull_request", body: strings.Replace(testPayload("closed", `"number":23`), `9007199254740993`, `0`, 1)},
	} {
		t.Run(test.name, func(t *testing.T) {
			headers := signedHeaders(test.eventType, test.body)
			headers.Del(test.missingHeader)
			event, decision := testFilter(testSecret, testBotLogin).Normalize(headers, []byte(test.body))
			if decision != InvalidPayload || !reflect.DeepEqual(event, Event{}) {
				t.Fatalf("decision = %v, event = %+v, want InvalidPayload and no event", decision, event)
			}
		})
	}
}

func TestNormalizeWebhookRepositoryRename(t *testing.T) {
	body := testPayload("closed", `"number":23`)
	before, first := normalizeFixture("pull_request", body)
	after, second := normalizeFixture("pull_request", strings.Replace(body, "org/project", "org/renamed", 1))
	if first != Accepted || second != Accepted || before.RepoID != testRepoID || after.RepoID != testRepoID ||
		before.RepoFullName != "org/project" || after.RepoFullName != "org/renamed" || before.PRNumber != 23 || after.PRNumber != 23 {
		t.Fatalf("rename results = (%+v, %v), (%+v, %v)", before, first, after, second)
	}
}

func TestNormalizeWebhookCommentSignals(t *testing.T) {
	for _, test := range []struct {
		body    string
		mention bool
		model   string
	}{
		{"(@Dev-Helper), please check.\n/model\tgemini-4-neon", true, "gemini-4-neon"},
		{"@mylca please check.", false, ""},
		{"@dev-helper-helper @dev-helper/team maintainer@dev-helper.example \\@dev-helper", false, ""},
		{"@dev-helper /models list", true, ""},
		{"@dev-helper /model\nfollow-up text", true, ""},
	} {
		t.Run(test.body, func(t *testing.T) {
			encodedBody, err := json.Marshal(test.body)
			if err != nil {
				t.Fatal(err)
			}
			body := testPayload("created", `"issue":{"number":23,"pull_request":{}},"comment":{"id":444,"body":`+string(encodedBody)+`}`)
			event, decision := normalizeFixture("issue_comment", body)
			if decision != Accepted || event.Comment == nil || event.Comment.MentionsBot != test.mention || event.Comment.RequestedModel != test.model {
				t.Fatalf("decision = %v, comment = %+v, want mention %v and model %q", decision, event.Comment, test.mention, test.model)
			}
		})
	}
}

func TestNormalizedJSONOmitsRawPayload(t *testing.T) {
	body := testPayload("created", `"issue":{"number":23,"title":"PRIVATE_TITLE","pull_request":{}},
		"comment":{"id":444,"body":"@dev-helper /model gemini-4-neon PRIVATE_COMMENT"},
		"installation":{"id":789,"token":"PRIVATE_TOKEN"}`)
	event, decision := normalizeFixture("issue_comment", body)
	if decision != Accepted {
		t.Fatalf("decision = %v, want Accepted", decision)
	}
	encoded, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), "PRIVATE_") {
		t.Errorf("normalized JSON retained unrelated payload fields: %s", encoded)
	}
	var decoded Event
	if err := json.Unmarshal(encoded, &decoded); err != nil || !reflect.DeepEqual(decoded, event) {
		t.Fatalf("normalized event failed JSON round trip: %v", err)
	}
}

func testPayload(action, fields string) string {
	return `{` + testCommon + `"action":"` + action + `",` + fields + `}`
}

func testFilter(secret, login string) *WebhookFilter {
	return NewWebhookFilter(config.Config{
		GitHubWebhookSecret: secret,
		GitHubOrgID:         testOrgID,
		GitHubBotLogin:      login,
	})
}

func normalizeFixture(eventType, body string) (Event, Decision) {
	return testFilter(testSecret, testBotLogin).Normalize(signedHeaders(eventType, body), []byte(body))
}

func signedHeaders(eventType, body string) http.Header {
	headers := make(http.Header)
	headers.Set("X-Hub-Signature-256", signature(body, testSecret))
	headers.Set("X-Github-Event", eventType)
	headers.Set("X-Github-Delivery", deliveryID)
	return headers
}

func signature(body, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(body))
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}
