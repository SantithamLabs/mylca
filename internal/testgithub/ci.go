package testgithub

import (
	"fmt"
	"strings"
)

const BuildRule = `[{"type":"required_status_checks","parameters":{"required_status_checks":[{"context":"build","integration_id":15368}]}}]`

func Checks(head, merge string, nodes ...string) string {
	rollup := fmt.Sprintf(`"rollup":{"contexts":{"totalCount":%d,"nodes":[%s]}}`, len(nodes), strings.Join(nodes, ","))
	test := "null"
	if merge != "" {
		test = fmt.Sprintf(`{"oid":%q,"statusCheckRollup":{"contexts":{"totalCount":%d}},%s}`, merge, len(nodes), rollup)
		rollup = `"rollup":null`
	}
	return fmt.Sprintf(`{"data":{"repository":{"databaseId":12,"pullRequest":{
 "state":"OPEN","author":{"login":"helper"},"headRefName":"mylca/issue-1","headRefOid":%q,
 "headRepository":{"databaseId":44},"baseRef":{"name":"trunk","branchProtectionRule":null},
 "potentialMergeCommit":%s,"commits":{"nodes":[{"commit":{"oid":%q,%s}}]}
 }}}}`, head, test, head, rollup)
}

func JobCheck(name, conclusion string, required bool, job int) string {
	return fmt.Sprintf(`{"id":"check-%d","name":%q,"status":"COMPLETED","conclusion":%q,"isRequired":%t,
 "detailsUrl":"https://github.com/org/current/actions/runs/20/job/%d","checkSuite":{"app":{"databaseId":15368}}}`, job, name, conclusion, required, job)
}

func (g *Gateway) Actions(head string, attempt int, conclusion string) {
	g.SetRoute("repos/org/current/actions/runs/20", fmt.Sprintf(`{"id":20,"run_attempt":%d,"repository":{"id":12},"head_repository":{"id":44},"head_branch":"mylca/issue-1","head_sha":%q,"event":"pull_request","status":"completed"}`, attempt, head))
	var jobs []string
	for i, name := range []string{"build", "test", "extra"} {
		jobs = append(jobs, fmt.Sprintf(`{"id":%d,"name":%q,"run_id":20,"head_sha":%q,"run_attempt":%d,"status":"completed","conclusion":%q,"steps":[{"number":1,"conclusion":"success"},{"number":2,"conclusion":%q}]}`, 31+i, name, head, attempt, conclusion, conclusion))
	}
	g.SetRoute(fmt.Sprintf("repos/org/current/actions/runs/20/attempts/%d/jobs", attempt), `{"total_count":3,"jobs":[`+strings.Join(jobs, ",")+`]}`)
}
