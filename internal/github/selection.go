package github

import (
	"context"
	"strings"

	"github.com/dkh/mylca/internal/config"
)

// SelectModel accepts commands only from the original PR conversation
// comment. The webhook sender, PR author and review thread are not proxies
// for that commenter's current repository permission.
func (api *API) SelectModel(ctx context.Context, c config.Catalog, current string, t TurnContext, e Event) string {
	if current == "" {
		current = c.Default
	}
	comment := e.Comment
	if e.EventType != "issue_comment" || e.Action != "created" || e.PRNumber <= 0 || e.RepoID != t.Upstream.ID || comment == nil ||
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
		if live.AuthorID != comment.Author.ID || !validPart(live.Author) || !strings.EqualFold(live.Author, comment.Author.Login) ||
			match == nil || match[2] != comment.RequestedModel {
			return current
		}
		grant, _, err := api.client.Repositories.GetPermissionLevel(ctx, t.Upstream.Owner, t.Upstream.Name, live.Author)
		if err != nil || grant.GetUser().GetID() != live.AuthorID || !strings.EqualFold(grant.GetUser().GetLogin(), live.Author) {
			return current
		}
		switch grant.GetPermission() {
		case "write", "maintain", "admin":
			return comment.RequestedModel
		}
	}
	return current
}
