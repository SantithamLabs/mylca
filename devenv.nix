{ pkgs, config, inputs, ... }:

let
  go = (import inputs.nixpkgs-go {
    system = pkgs.stdenv.hostPlatform.system;
    config = { };
    overlays = [ ];
  }).go_1_27;
  flyctl = (pkgs.flyctl.override {
    buildGoModule = pkgs.buildGoModule.override { inherit go; };
  }).overrideAttrs (finalAttrs: old: {
    version = "0.5.41";
    src = pkgs.fetchurl {
      url = "https://github.com/superfly/flyctl/archive/refs/tags/v${finalAttrs.version}.tar.gz";
      hash = "sha256-Sf1WBsJvLJwtQoTTzgKY+ZHYKoq+LjA6ipBhCQthoQM=";
    };
    vendorHash = "sha256-CX1RQtTHJUO/TUdl/+A9Tzqgzr/3pfJkk4oGHfi2Grs=";

    # Recreate the COMMIT file normally written by nixpkgs' Git checkout.
    postPatch = ''
      git get-tar-commit-id < <(gzip -dc "$src") > COMMIT
    '';
    # nixpkgs embeds its original flyctl version in the linker flags.
    ldflags = map (pkgs.lib.replaceStrings [ old.version ] [ finalAttrs.version ]) old.ldflags;
  });
in
{
  packages = with pkgs; [
    go
    flyctl
    gopls
    gh
    git
    python313
    uv
  ];

  env.GOTOOLCHAIN = "local";
  env.UV_PYTHON = "${pkgs.python313}/bin/python3";
  env.UV_PYTHON_DOWNLOADS = "never";
  env.MYLCA_AGENT_SERVER = "${config.devenv.root}/.venv/bin/agent-server";

  enterTest = ''
    uv sync --frozen
    MYLCA_TEST_AGENT_SERVER=1 go test -race -tags=integration ./...
  '';
}
