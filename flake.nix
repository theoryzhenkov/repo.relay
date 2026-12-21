{
  description = "relay — harness- and orchestrator-agnostic multi-agent coordination daemon";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";
  };

  outputs =
    { self, nixpkgs }:
    let
      systems = [
        "aarch64-darwin"
        "x86_64-darwin"
        "x86_64-linux"
        "aarch64-linux"
      ];
      forAllSystems = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      packages = forAllSystems (
        pkgs:
        let
          relay = pkgs.rustPlatform.buildRustPackage {
            pname = "relay";
            version = "0.3.0";
            src = pkgs.lib.fileset.toSource {
              root = ./.;
              fileset = pkgs.lib.fileset.unions [
                ./Cargo.toml
                ./Cargo.lock
                ./config
                ./src
                ./tests
              ];
            };
            cargoLock = {
              lockFile = ./Cargo.lock;
              # rmcp comes from git until rust-sdk PR #1489 merges.
              allowBuiltinFetchGit = true;
            };
            nativeBuildInputs = [ pkgs.pkg-config ];
            buildInputs = [ pkgs.sqlite ];
            # Integration tests bind localhost sockets and spawn /bin/sh; keep Nix sandbox check clean.
            cargoTestFlags = [ "--lib" ];
            meta = with pkgs.lib; {
              description = "Harness- and orchestrator-agnostic agent coordination daemon";
              license = licenses.mit;
              mainProgram = "relay";
            };
          };

          antigravity-plugin = pkgs.runCommand "relay-antigravity-plugin" { } ''
            mkdir -p "$out/hooks" "$out/rules"
            cp ${./adapters/antigravity/plugin.json} "$out/plugin.json"
            cp ${./adapters/antigravity/rules/AGENTS.md} "$out/rules/AGENTS.md"
            install -m 0755 ${./adapters/antigravity/hooks/session-start.py} "$out/hooks/session-start.py"
            install -m 0755 ${./adapters/antigravity/hooks/pre-invocation.py} "$out/hooks/pre-invocation.py"
            install -m 0755 ${./adapters/antigravity/hooks/block-run-cmd.py} "$out/hooks/block-run-cmd.py"
            install -m 0755 ${./adapters/antigravity/hooks/block-internal-subagents.py} "$out/hooks/block-internal-subagents.py"
            substitute ${./adapters/antigravity/hooks.json} "$out/hooks.json" \
              --replace-fail "python3 ./hooks/" "${pkgs.python3}/bin/python3 ./hooks/"
          '';

          paseo-plugin = pkgs.runCommand "relay-paseo-plugin" { } ''
            mkdir -p "$out/client" "$out/server" "$out/shared"
            cp ${./adapters/paseo-relay/paseo-plugin.json} "$out/paseo-plugin.json"
            cp ${./adapters/paseo-relay/OVERVIEW.md} "$out/OVERVIEW.md"
            cp ${./adapters/paseo-relay/package.json} "$out/package.json"
            cp ${./adapters/paseo-relay/tsconfig.json} "$out/tsconfig.json"
            cp ${./adapters/paseo-relay/index.client.tsx} "$out/index.client.tsx"
            cp ${./adapters/paseo-relay/index.server.ts} "$out/index.server.ts"
            cp ${./adapters/paseo-relay/client/wait-store.ts} "$out/client/wait-store.ts"
            cp ${./adapters/paseo-relay/server/bridge.ts} "$out/server/bridge.ts"
            cp ${./adapters/paseo-relay/server/transport.ts} "$out/server/transport.ts"
            cp ${./adapters/paseo-relay/server/types.ts} "$out/server/types.ts"
            cp ${./adapters/paseo-relay/shared/wait-state.ts} "$out/shared/wait-state.ts"
          '';

          pi-extension = pkgs.runCommand "relay-pi-extension" { } ''
            mkdir -p "$out"
            cp ${./adapters/pi/relay-extension.ts} "$out/relay-extension.ts"
          '';
        in
        {
          default = relay;
          inherit
            relay
            antigravity-plugin
            paseo-plugin
            pi-extension
            ;
        }
      );

      devShells = forAllSystems (pkgs: {
        default = pkgs.mkShell {
          packages = with pkgs; [
            rustc
            cargo
            clippy
            rustfmt
            just
            jujutsu
          ];
        };
      });

      nixosModules = {
        hub =
          {
            config,
            lib,
            pkgs,
            ...
          }:
          let
            cfg = config.services.relay-hub;
            pkg = self.packages.${pkgs.stdenv.hostPlatform.system}.default;
          in
          {
            options.services.relay-hub = {
              enable = lib.mkEnableOption "relay central coordination hub";
              bind = lib.mkOption {
                type = lib.types.str;
                default = "0.0.0.0:7420";
              };
              dbPath = lib.mkOption {
                type = lib.types.path;
                default = "/var/lib/relay-hub/hub.db";
              };
              tokenFile = lib.mkOption {
                type = lib.types.nullOr lib.types.path;
                default = null;
                description = "Path to file containing RELAY_TOKEN bearer secret (required when binding to a non-loopback address unless allowUnauthenticated is true).";
              };
              allowUnauthenticated = lib.mkOption {
                type = lib.types.bool;
                default = false;
                description = "Allow binding to a non-loopback address without tokenFile (insecure).";
              };
            };

            config = lib.mkIf cfg.enable {
              systemd.services.relay-hub = {
                description = "Relay agent coordination hub";
                after = [ "network-online.target" ];
                wants = [ "network-online.target" ];
                wantedBy = [ "multi-user.target" ];
                serviceConfig = {
                  DynamicUser = true;
                  StateDirectory = "relay-hub";
                  Restart = "always";
                  RestartSec = "2s";
                  ExecStart = pkgs.writeShellScript "relay-hub-start" ''
                    set -euo pipefail
                    ${lib.optionalString (cfg.tokenFile != null) ''
                      export RELAY_TOKEN="$(cat ${lib.escapeShellArg (toString cfg.tokenFile)})"
                    ''}
                    exec ${lib.getExe pkg} hub \
                      --bind ${lib.escapeShellArg cfg.bind} \
                      --db ${lib.escapeShellArg (toString cfg.dbPath)} \
                      ${lib.optionalString cfg.allowUnauthenticated "--allow-unauthenticated"}
                  '';
                };
              };
            };
          };

        node =
          {
            config,
            lib,
            pkgs,
            ...
          }:
          let
            cfg = config.services.relay-node;
            pkg = self.packages.${pkgs.stdenv.hostPlatform.system}.default;
          in
          {
            options.services.relay-node = {
              enable = lib.mkEnableOption "relay local node daemon";
              user = lib.mkOption {
                type = lib.types.str;
              };
              bind = lib.mkOption {
                type = lib.types.str;
                default = "127.0.0.1:7421";
              };
              hubUrl = lib.mkOption {
                type = lib.types.str;
                description = "Remote hub URL, e.g. http://hub-host:7420";
              };
              tokenFile = lib.mkOption {
                type = lib.types.nullOr lib.types.path;
                default = null;
              };
            };

            config = lib.mkIf cfg.enable {
              systemd.services.relay-node = {
                description = "Relay local agent node";
                after = [ "network-online.target" ];
                wants = [ "network-online.target" ];
                wantedBy = [ "multi-user.target" ];
                serviceConfig = {
                  User = cfg.user;
                  Restart = "always";
                  RestartSec = "2s";
                  ExecStart = pkgs.writeShellScript "relay-node-start" ''
                    set -euo pipefail
                    ${lib.optionalString (cfg.tokenFile != null) ''
                      export RELAY_TOKEN="$(cat ${lib.escapeShellArg (toString cfg.tokenFile)})"
                    ''}
                    exec ${lib.getExe pkg} node \
                      --bind ${lib.escapeShellArg cfg.bind} \
                      --hub ${lib.escapeShellArg cfg.hubUrl}
                  '';
                };
              };
            };
          };
      };
    };
}
