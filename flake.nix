{
  description = "Nix store plugin + daemon that tunnel the worker protocol over gRPC";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";
    # Plugins for the Nix releases in here also have to load into that Nix,
    # whose libstdc++ is older than the one in nixpkgs-unstable.
    nixpkgs-stable.url = "github:NixOS/nixpkgs/nixos-26.05";
    # Build farm mode (PLAN.md). Only the NixOS test uses it.
    niks3.url = "github:Mic92/niks3";
    niks3.inputs.nixpkgs.follows = "nixpkgs";
  };

  outputs =
    {
      self,
      nixpkgs,
      nixpkgs-stable,
      niks3,
    }:
    let
      lib = nixpkgs.lib;
      # The default build and the VM tests track NixOS/nix master. nixpkgs'
      # nixVersions.git lags behind, so pin master in nix-git.json (bumped
      # weekly by the update-nix-git effect) to see API breakage here first.
      nixGitPin = lib.importJSON ./nix-git.json;
      nixGitFor =
        pkgs:
        (
          (pkgs.nixVersions.nixComponents_git.overrideSource (
            pkgs.fetchFromGitHub {
              inherit (nixGitPin)
                owner
                repo
                rev
                hash
                ;
            }
          )).overrideScope
            (
              _final: prev: {
                inherit (nixGitPin) version;
                # The eval cache moved into libexpr. nixpkgs' packaging lags.
                nix-expr = prev.nix-expr.overrideAttrs (old: {
                  buildInputs = old.buildInputs ++ [ pkgs.sqlite ];
                });
                # The git pack tests build their fixtures with zlib. nixpkgs' packaging lags.
                nix-fetchers-tests = prev.nix-fetchers-tests.overrideAttrs (old: {
                  buildInputs = old.buildInputs ++ [ pkgs.zlib ];
                });
                # nixpkgs' --gtest_filter replaces nix's default, which skips the root-only tests.
                nix-util-tests = prev.nix-util-tests.overrideAttrs (old: {
                  excludedTestPatterns = old.excludedTestPatterns ++ [ "Root*" ];
                });
              }
            )
        ).nix-everything;
      nixPackagesFor =
        pkgs:
        let
          nix-everything = nixGitFor pkgs;
        in
        {
          inherit (nix-everything.libs) nix-store nix-util;
          inherit nix-everything;
        };
      stablePluginsFor =
        pkgs:
        lib.attrValues
          (nixpkgs-stable.legacyPackages.${pkgs.stdenv.hostPlatform.system}.callPackage ./nix/packages {
            nixPackages = { };
          }).versionPlugins;
      packageSetFor =
        pkgs:
        pkgs.callPackage ./nix/packages {
          inherit (pkgs) nix nix-eval-jobs nix-fast-build;
          nixPackages = nixPackagesFor pkgs;
          niks3 = niks3.packages.${pkgs.stdenv.hostPlatform.system}.niks3 or null;
          stablePlugins = stablePluginsFor pkgs;
          # For the multi-arch image merge.
          scopeFor = system: packageSetFor nixpkgs.legacyPackages.${system};
        };
      forAllSystems = lib.genAttrs [
        "x86_64-linux"
        "aarch64-linux"
        "aarch64-darwin"
      ];
    in
    {
      packages = forAllSystems (
        system:
        let
          scope = packageSetFor nixpkgs.legacyPackages.${system};
        in
        {
          inherit (scope)
            default
            nix-with-plugin
            nix-tools-with-plugin
            nix-fast-build-with-plugin
            jwt-cpp
            plugin-dispatcher
            fuzzers
            fuzzers-coverage
            ;
          # The nix the default plugin is built against, for manual testing.
          nix = nixGitFor nixpkgs.legacyPackages.${system};
        }
        // scope.versionPlugins
        // lib.optionalAttrs (lib.hasSuffix "-linux" system) {
          inherit (scope)
            harmonia-gc
            regctl
            docker
            docker-lb
            docker-client
            docker-multiarch
            docker-lb-multiarch
            docker-client-multiarch
            ;
          # Benchmarks, intentionally not in `checks` so CI skips them.
          bench-closure = nixpkgs.legacyPackages.${system}.callPackage ./tests/bench-closure.nix { };
          bench-transport = import ./tests/nixos-test.nix {
            pkgs = nixpkgs.legacyPackages.${system};
            nixPkgs = nixPackagesFor nixpkgs.legacyPackages.${system};
            module = self.nixosModules.default;
            e2eTests = nixpkgs.legacyPackages.${system}.callPackage ./tests/e2e { };
            mockOidc = niks3.packages.${system}.mock-oidc-server;
            phase = "bench";
          };
          bench-latency = import ./tests/latency-test.nix {
            pkgs = nixpkgs.legacyPackages.${system};
            nixPkgs = nixPackagesFor nixpkgs.legacyPackages.${system};
            module = self.nixosModules.default;
            e2eTests = nixpkgs.legacyPackages.${system}.callPackage ./tests/e2e { };
          };
        }
      );

      dashboards.farm = ./deploy/helm/nix-grpc-farm/files/farm.json;

      # nix-grpc-store.lib.wrapNix pkgs pkgs.nix: that nix with the plugin loaded.
      lib.wrapNix = pkgs: (packageSetFor pkgs).wrapNix;

      # nix-grpc-store.lib.nixToolsWithPlugin pkgs: { nix, nix-eval-jobs,
      # nix-fast-build } from pkgs, with the plugin loaded in all of them.
      lib.nixToolsWithPlugin =
        pkgs:
        let
          tools = (packageSetFor pkgs).nix-tools-with-plugin;
        in
        {
          inherit (tools) nix nix-eval-jobs nix-fast-build;
        };

      nixosModules = {
        server = ./nixos/server.nix;
        lb = ./nixos/lb.nix;
        client =
          { pkgs, ... }:
          {
            imports = [ ./nixos/client.nix ];
            programs.nix-grpc-store.stablePlugins = stablePluginsFor pkgs;
          };
        default.imports = [
          self.nixosModules.server
          self.nixosModules.client
          self.nixosModules.lb
        ];
      };

      darwinModules.default = ./nixos/darwin.nix;

      # Run the daemon via flakelet (https://github.com/Mic92/flakelet), see
      # services.nix-grpc-daemon.flakelet.enable.
      flakelets.daemon = import ./nix/flakelet-daemon.nix { inherit niks3; };

      herculesCI = import ./nix/effects.nix { inherit nixpkgs; };

      checks = forAllSystems (
        system:
        import ./nix/checks.nix {
          pkgs = nixpkgs.legacyPackages.${system};
          packages = self.packages.${system};
          stableNix = nixpkgs-stable.legacyPackages.${system}.nix;
          nixPackages = nixPackagesFor nixpkgs.legacyPackages.${system};
          nixosModule = self.nixosModules.default;
          nixToolsWithPlugin = self.lib.nixToolsWithPlugin;
          inherit niks3;
          flakeletDaemon = self.flakelets.daemon;
        }
      );

      devShells = forAllSystems (system: {
        default =
          nixpkgs.legacyPackages.${system}.mkShell.override
            { stdenv = nixpkgs.legacyPackages.${system}.clangStdenv; }
            {
              inputsFrom = [ self.packages.${system}.default ];
              packages = [
                nixpkgs.legacyPackages.${system}.llvmPackages_latest.clang-tools
                (nixGitFor nixpkgs.legacyPackages.${system})
              ];
            };
      });
    };
}
