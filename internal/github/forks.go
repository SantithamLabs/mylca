package github

import (
	"context"
	"errors"
	"net/http"
	"strings"

	gh "github.com/google/go-github/v94/github"
)

var (
	ErrForkMissing  = errors.New("fork not found")
	ErrForkConflict = errors.New("fork name conflict or invalid request")
	ErrForkPending  = errors.New("fork objects not readable yet")
)

// VerifyFork uses a stored ID whenever one exists. Only a missing named
// destination may lead to creation. A missing stored ID cannot be replaced.
func (api *API) VerifyFork(ctx context.Context, up Repository, id int64, destination string) (int64, error) {
	fork, err := api.lookupFork(ctx, up, id, destination)
	if err != nil {
		return 0, err
	}
	owner, name := fork.GetOwner(), fork.GetName()
	if fork.GetDefaultBranch() == "" {
		return 0, ErrForkPending
	}
	branch := "heads/" + fork.GetDefaultBranch()
	ref, _, err := api.client.Git.GetRef(ctx, owner.GetLogin(), name, branch)
	if err != nil || ref.GetObject().GetSHA() == "" || ref.GetRef() != "refs/"+branch {
		return 0, ErrForkPending
	}
	sha := ref.GetObject().GetSHA()
	commit, _, err := api.client.Git.GetCommit(ctx, owner.GetLogin(), name, sha)
	if err != nil || commit.GetSHA() != sha {
		return 0, ErrForkPending
	}
	return fork.GetID(), nil
}

func (api *API) lookupFork(ctx context.Context, up Repository, id int64, destination string) (*gh.Repository, error) {
	var fork *gh.Repository
	var resp *gh.Response
	var err error
	if id > 0 {
		fork, resp, err = api.client.Repositories.GetByID(ctx, id)
	} else {
		owner, name, ok := strings.Cut(destination, "/")
		if !ok || !strings.EqualFold(owner, api.bot.GetLogin()) || !validPart(name) {
			return nil, Denied("invalid fork destination")
		}
		fork, resp, err = api.client.Repositories.Get(ctx, owner, name)
	}
	if err != nil {
		if resp != nil && resp.StatusCode == http.StatusNotFound {
			if id > 0 {
				return nil, Denied("stored fork missing or inaccessible")
			}
			return nil, ErrForkMissing
		}
		return nil, errors.New("fork lookup failed")
	}

	owner, name := fork.GetOwner(), fork.GetName()
	if fork.GetID() <= 0 || fork.GetID() == up.ID || (id > 0 && fork.GetID() != id) ||
		!strings.EqualFold(owner.GetLogin(), api.bot.GetLogin()) || !validPart(name) ||
		(api.bot.GetID() != 0 && owner.GetID() != api.bot.GetID()) ||
		(id == 0 && !strings.EqualFold(destination, owner.GetLogin()+"/"+name)) {
		return nil, Denied("fork identity or bot ownership mismatch")
	}
	if fork.GetParent().GetID() != up.ID {
		return nil, Denied("fork name collision or incorrect parent")
	}
	if fork.GetVisibility() != up.Visibility {
		return nil, Denied("fork visibility mismatch")
	}
	if !fork.GetPermissions().GetPush() {
		return nil, Denied("bot lacks fork write access")
	}
	return fork, nil
}

// RequestFork leaves Actions disabled and uses the authenticated user's
// namespace. A 202 is an acknowledgement, never proof of readiness.
func (api *API) RequestFork(ctx context.Context, up Repository) error {
	_, resp, err := api.client.Repositories.CreateFork(ctx, up.Owner, up.Name, gh.CreateForkRequest{})
	if resp != nil {
		switch resp.StatusCode {
		case http.StatusAccepted:
			return nil
		case http.StatusConflict, http.StatusUnprocessableEntity:
			return ErrForkConflict
		case http.StatusForbidden:
			var rate *gh.RateLimitError
			var abuse *gh.AbuseRateLimitError
			if !errors.As(err, &rate) && !errors.As(err, &abuse) {
				return Denied("fork creation denied by GitHub or connector policy")
			}
		}
	}
	if err != nil {
		return errors.New("fork request outcome unknown")
	}
	return nil
}
