{
  description = "Agent Traffic Control: persistent terminal and ACP agent session daemon and GPUI frontend";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

    tools = {
      url = "github:larry0x/tools";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs =
    {
      self,
      nixpkgs,
      tools,
    }:
    let
      systems = [
        "aarch64-darwin"
        "aarch64-linux"
        "x86_64-linux"
      ];

      forEachSystem = f: nixpkgs.lib.genAttrs systems f;

      toolsFiles = [
        ".editorconfig"
        ".envrc"
        ".gitignore"
        ".markdownlint-cli2.yaml"
        ".yamlfmt.yaml"
        ".yamllint.yaml"
        {
          from = "justfile";
          to = "base.just";
        }
        {
          from = "rustfmt.toml";
          nightly = true;
        }
        "tombi.toml"
      ];
    in
    {
      checks = forEachSystem (system: {
        tools = tools.lib.check {
          pkgs = nixpkgs.legacyPackages.${system};
          src = self;
          files = toolsFiles;
        };
      });

      apps = forEachSystem (system: {
        sync-tools = tools.lib.sync {
          pkgs = nixpkgs.legacyPackages.${system};
          files = toolsFiles;
        };
      });

      devShells = forEachSystem (
        system:
        let
          pkgs = nixpkgs.legacyPackages.${system};
        in
        {
          default = pkgs.mkShell {
            packages = tools.lib.packages pkgs ++ [
              (pkgs.rustfmt.override { asNightly = true; })
              pkgs.cargo
              pkgs.clippy
              pkgs.git
              pkgs.rustc
              pkgs.svgo
            ];
          };
        }
      );
    };
}
