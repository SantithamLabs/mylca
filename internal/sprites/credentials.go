package sprites

import spritesdk "github.com/superfly/sprites-go/v2"

const (
	ControlTokenEnv    = "SPRITES_API_TOKEN"
	WorkerReadTokenEnv = "SPRITES_WORKER_READ_TOKEN"
)

type OrchestratorTokenSpec struct {
	Env    string
	Params spritesdk.TokenCreateParams
}

// OrchestratorTokenSpecs is the runtime credential policy shared by installation
// and rotation. The management credential never goes on the Sprite.
func OrchestratorTokenSpecs(orchestrator, template string) [2]OrchestratorTokenSpec {
	const ttl = int64(30 * 24 * 3600)
	return [2]OrchestratorTokenSpec{
		{ControlTokenEnv, spritesdk.TokenCreateParams{
			TTL:         spritesdk.Some(ttl),
			Description: spritesdk.Some("mylca orchestrator template fork token"),
			Sprites: spritesdk.Some(spritesdk.TokenSprites{
				orchestrator: {spritesdk.TokenActionRead},
				template:     {spritesdk.TokenActionRead, spritesdk.TokenActionFork},
				"*":          {spritesdk.TokenActionCreate},
			}),
		}},
		{WorkerReadTokenEnv, spritesdk.TokenCreateParams{
			TTL:         spritesdk.Some(ttl),
			Description: spritesdk.Some("mylca orchestrator Worker inspection token"),
			NamePrefix:  spritesdk.Some("wk-"),
			Sprites:     spritesdk.Some(spritesdk.TokenSprites{"*": {spritesdk.TokenActionRead}}),
		}},
	}
}
