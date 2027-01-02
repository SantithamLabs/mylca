//go:build integration

package scheduler

import "github.com/dkh/mylca/internal/github"

func member() *github.User {
	return &github.User{Login: "maintainer", ID: 123, Type: "User"}
}
