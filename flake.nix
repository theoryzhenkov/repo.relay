{
  description = "relay — coordination service for coding agents";

  inputs = {
    theor-project.url = "github:theoryzhenkov/repo.nix_project";
    # Declared so that a flake using this one can override it.
    nixpkgs.follows = "theor-project/nixpkgs";
  };

  outputs =
    { self, theor-project, ... }:
    theor-project.lib.mkProject {
      inherit self;
      families = [ "rust" ];

      perSystem =
        { pkgs, ... }:
        let
          relay = pkgs.rustPlatform.buildRustPackage {
            pname = "relay";
            inherit ((pkgs.lib.importTOML ./Cargo.toml).package) version;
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
            # rustPlatform links libsqlite3-sys against the system library.
            nativeBuildInputs = [ pkgs.pkg-config ];
            buildInputs = [ pkgs.sqlite ];
            # Integration tests bind localhost sockets and start processes.
            cargoTestFlags = [ "--lib" ];
            meta = with pkgs.lib; {
              description = "Coordination service for coding agents";
              license = licenses.mit;
              mainProgram = "relay";
            };
          };
        in
        {
          packages = {
            inherit relay;
            default = relay;
          };
          checks = { inherit relay; };
        };

      flake = {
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
                enable = lib.mkEnableOption "relay hub, which connects the nodes of several machines";
                bind = lib.mkOption {
                  type = lib.types.str;
                  default = "0.0.0.0:7420";
                  description = "Address to listen on. Every request needs a node credential or token.";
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
                    StateDirectoryMode = "0700";
                    Restart = "always";
                    RestartSec = "2s";
                    ExecStart = "${lib.getExe pkg} --state-dir %S/relay-hub hub --bind ${lib.escapeShellArg cfg.bind}";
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
                enable = lib.mkEnableOption "relay node, which serves this machine's agents";
                user = lib.mkOption {
                  type = lib.types.str;
                  description = "User whose agents the node serves; its state lives in their ~/.local/state/relay.";
                };
                bind = lib.mkOption {
                  type = lib.types.str;
                  default = "127.0.0.1:7421";
                };
                hubUrl = lib.mkOption {
                  type = lib.types.nullOr lib.types.str;
                  default = null;
                  description = "Hub to connect to, e.g. http://hub-host:7420. Without one the node works alone.";
                };
                credentialFile = lib.mkOption {
                  type = lib.types.nullOr lib.types.path;
                  default = null;
                  description = "File holding this node's credential, minted at the hub with `relay token mint --node`.";
                };
              };

              config = lib.mkIf cfg.enable {
                assertions = [
                  {
                    assertion = (cfg.hubUrl == null) == (cfg.credentialFile == null);
                    message = "services.relay-node: set hubUrl and credentialFile together";
                  }
                ];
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
                      ${lib.optionalString (cfg.hubUrl != null) ''
                        RELAY_NODE_CREDENTIAL="$(cat ${lib.escapeShellArg (toString cfg.credentialFile)})"
                        export RELAY_NODE_CREDENTIAL RELAY_HUB=${lib.escapeShellArg cfg.hubUrl}
                      ''}
                      exec ${lib.getExe pkg} node --bind ${lib.escapeShellArg cfg.bind}
                    '';
                  };
                };
              };
            };
        };
      };
    };
}
