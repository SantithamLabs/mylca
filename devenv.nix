{ pkgs, config, inputs, ... }:

let
  go = (import inputs.nixpkgs-go {
    system = pkgs.stdenv.hostPlatform.system;
    config = { };
    overlays = [ ];
  }).go_1_27;
  flyctl =
    let
      assets = {
        aarch64-darwin = {
          platform = "macOS_arm64";
          hash = "sha256-4v/ej+xDA08rCxVyG/KeKjqKXBUvh7bzTOufd3GccxI=";
        };
        x86_64-linux = {
          platform = "Linux_x86_64";
          hash = "sha256-3ChGjkyZjjwvQNvSDLdqt4oA55MAYXcG609bvSWr0wM=";
        };
      };
      asset = assets.${pkgs.stdenv.hostPlatform.system};
    in
    pkgs.stdenvNoCC.mkDerivation (finalAttrs: {
      pname = "flyctl";
      version = "0.5.41";
      src = pkgs.fetchurl {
        url = "https://github.com/superfly/flyctl/releases/download/v${finalAttrs.version}/flyctl_${finalAttrs.version}_${asset.platform}.tar.gz";
        inherit (asset) hash;
      };

      sourceRoot = ".";
      dontConfigure = true;
      dontBuild = true;
      dontStrip = true;

      installPhase = ''
        runHook preInstall
        mkdir -p "$out/bin"
        install -m755 flyctl "$out/bin/flyctl"
        ln -s flyctl "$out/bin/fly"
        runHook postInstall
      '';
    });
in
{
  packages = with pkgs; [
    go
    gopls
    gh
    git
    python313
    uv
  ];

  profiles.operator.module = {
    packages = [ flyctl ];
    env.FLY_NO_UPDATE_CHECK = "1";
  };

  env.GOTOOLCHAIN = "local";
  env.UV_PYTHON = "${pkgs.python313}/bin/python3";
  env.UV_PYTHON_DOWNLOADS = "never";
  env.MYLCA_AGENT_SERVER = "${config.devenv.root}/.venv/bin/agent-server";

  enterTest = ''
    uv sync --frozen
    MYLCA_TEST_AGENT_SERVER=1 go test -race -tags=integration ./...
  '';
}
