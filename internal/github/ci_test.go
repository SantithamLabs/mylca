package github

import (
	"strings"
	"testing"

	"github.com/dkh/mylca/internal/connectors"
	"github.com/dkh/mylca/internal/testgithub"
)

func TestRequiredChecks(t *testing.T) {
	g := testgithub.New(t)
	api, err := Connect(t.Context(), connectors.Gateway{Transport: g}, g.Config)
	if err != nil {
		t.Fatal(err)
	}
	target := CITarget{12, 44, 7, "mylca/issue-1", "head"}
	pass := testgithub.JobCheck("build", "SUCCESS", true, 31)
	optional := testgithub.JobCheck("extra", "FAILURE", false, 32)
	protected := func(response string) string {
		return strings.Replace(response, `"branchProtectionRule":null`, `"branchProtectionRule":{"requiresStatusChecks":true,"requiredStatusChecks":[{"context":"deploy"}]}`, 1)
	}
	for _, tc := range []struct{ name, reply, state, commit string }{
		{"optional", testgithub.Checks("head", "", pass, optional), "satisfied", "head"},
		{"missing", testgithub.Checks("head", "", optional), "pending", "head"},
		{"protection", protected(testgithub.Checks("head", "", pass)), "pending", "head"},
		{"status", protected(testgithub.Checks("head", "", pass, `{"id":"status","context":"deploy","isRequired":true,"state":"ERROR"}`)), "failing", "head"},
		{"merge", testgithub.Checks("head", "merge", testgithub.JobCheck("build", "FAILURE", true, 31)), "failing", "merge"},
		{"wrong source", testgithub.Checks("head", "", strings.Replace(pass, "15368", "1234", 1)), "", ""},
		{"missing policy", strings.Replace(testgithub.Checks("head", "", pass), `,"branchProtectionRule":null`, "", 1), "", ""},
		{"partial", `{"errors":[{"message":"denied"}]}`, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g.SetRoute("graphql", tc.reply)
			g.SetRoute("repos/org/current/rules/branches/trunk", testgithub.BuildRule)
			report, err := api.RequiredChecks(t.Context(), target)
			if (err != nil) != (tc.state == "") || err == nil && (report.State != tc.state || report.Commit != tc.commit) {
				t.Fatalf("report=%+v, err=%v", report, err)
			}
		})
	}
}
