package github

import (
	"context"
	"net/http"
	"strings"

	"github.com/dkh/mylca/internal/config"
)

// SelectModel accepts a directive from the live issue description on assignment,
// or from the original PR conversation comment on follow-up turns.
func (api *API) SelectModel(ctx context.Context, c config.Catalog, current string, t TurnContext, e Event) string {
	if current == "" {
		current = c.Default
	}
	if e.RepoID != t.Upstream.ID {
		return current
	}
	if e.EventType == "issues" && e.Action == "assigned" && e.IssueNumber > 0 && e.PRNumber == 0 {
		if alias := issueModel(t.Body); alias != "" {
			if _, ok := c.Models[alias]; ok && api.canSelectModel(ctx, t.Upstream, t.issueAuthor) {
				return alias
			}
		}
		return current
	}
	comment := e.Comment
	if e.EventType != "issue_comment" || e.Action != "created" || e.PRNumber <= 0 || comment == nil ||
		!comment.MentionsBot || comment.Author == nil || comment.Author.ID <= 0 || comment.ID <= 0 {
		return current
	}
	if _, ok := c.Models[comment.RequestedModel]; !ok {
		return current
	}
	for _, live := range t.Conversation {
		if live.ID != comment.ID {
			continue
		}
		match := modelCommand.FindStringSubmatch(live.Body)
		if live.AuthorID == comment.Author.ID && strings.EqualFold(live.Author, comment.Author.Login) &&
			match != nil && match[2] == comment.RequestedModel &&
			api.canSelectModel(ctx, t.Upstream, &User{ID: live.AuthorID, Login: live.Author}) {
			return comment.RequestedModel
		}
		break
	}
	return current
}

// A directive must occupy the first nonblank line, outside quoted or indented prose.
func issueModel(body string) string {
	for line := range strings.Lines(body) {
		line = strings.TrimRight(line, " \t\r\n")
		if line == "" {
			continue
		}
		if match := modelCommand.FindStringSubmatch(line); match != nil && match[0] == line && match[1] == "" {
			return match[2]
		}
		break
	}
	return ""
}

func (api *API) canSelectModel(ctx context.Context, repo Repository, author *User) bool {
	if author == nil || author.ID <= 0 || !validPart(author.Login) {
		return false
	}
	grant, resp, err := api.client.Repositories.GetPermissionLevel(ctx, repo.Owner, repo.Name, author.Login)
	if err != nil && resp != nil && resp.StatusCode == http.StatusForbidden {
		// GitHub can require push access to inspect someone else's repository
		// role. An active organization owner has admin access to its repositories.
		member, _, err := api.client.Organizations.GetOrgMembership(ctx, author.Login, repo.Owner)
		return err == nil && member.GetState() == "active" && member.GetRole() == "admin" &&
			member.GetOrganization().GetID() == api.orgID && member.GetUser().GetID() == author.ID &&
			strings.EqualFold(member.GetUser().GetLogin(), author.Login)
	}
	if err != nil || grant.GetUser().GetID() != author.ID || !strings.EqualFold(grant.GetUser().GetLogin(), author.Login) {
		return false
	}
	switch grant.GetPermission() {
	case "write", "maintain", "admin":
		return true
	}
	return false
}
