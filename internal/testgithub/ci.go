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
