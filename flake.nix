{
  description = "rust-im-gateway：IM 出口代理（单进程网关 + WebUI）";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs = {
    self,
    nixpkgs,
    rust-overlay
  }: let
    lib = nixpkgs.lib;
    systems = [
      "x86_64-linux"
      "aarch64-linux"
      "x86_64-darwin"
      "aarch64-darwin"
    ];

    # 从 Cargo.toml 读取包名、版本与二进制名，避免 flake 与 crate 元数据漂移。
    cargoToml = builtins.fromTOML (builtins.readFile ./Cargo.toml);
    inherit (cargoToml.package) name version;
    binName = (builtins.head cargoToml.bin).name;

    forAllSystems = lib.genAttrs systems;

    pkgsFor = system:
      import nixpkgs {
        inherit system;
        overlays = [(import rust-overlay)];
      };

    # 开发环境与构建产物共用 rust-overlay 的 stable 工具链，保证 rustc 与 cargo 版本一致。
    rustToolchainFor = pkgs: pkgs.rust-bin.stable.latest.default;

    rustPlatformFor = pkgs:
      pkgs.makeRustPlatform {
        cargo = rustToolchainFor pkgs;
        rustc = rustToolchainFor pkgs;
      };
  in {
    packages = forAllSystems (system: let
      pkgs = pkgsFor system;
      rustPlatform = rustPlatformFor pkgs;
    in {
      default = rustPlatform.buildRustPackage {
        pname = name;
        inherit version;

        # 二进制名来自 Cargo.toml 的 [[bin]]，与 package.name（pname）解耦。
        src = ./.;
        cargoLock.lockFile = ./Cargo.lock;

        buildInputs = [pkgs.sqlite];
        nativeBuildInputs = [pkgs.pkg-config];

        meta = {
          description = "IM egress gateway: services use one WebSocket API, the gateway owns upstream channel credentials and sessions";
          license = [lib.licenses.mit];
          mainProgram = binName;
          platforms = lib.platforms.linux ++ lib.platforms.darwin;
        };
      };
    });

    # NixOS 用户导入这个模块后可用 services.rust-im-gateway.enable 声明式托管。
    nixosModules.default = {pkgs, ...}: {
      imports = [./nix/nixos-module.nix];
      services.rust-im-gateway.package = lib.mkDefault self.packages.${pkgs.stdenv.hostPlatform.system}.default;
    };

    apps = forAllSystems (system: {
      default = {
        type = "app";
        program = "${self.packages.${system}.default}/bin/${binName}";
      };
    });

    devShells = forAllSystems (system: let
      pkgs = pkgsFor system;
      rustToolchain = (rustToolchainFor pkgs).override {
        extensions = ["rust-src" "clippy" "rustfmt"];
      };
    in {
      default = pkgs.mkShell {
        # cargo/rustc 由上面的工具链提供（default profile）；不再装 nixpkgs cargo，避免两套版本争抢 PATH。
        packages = [
          rustToolchain
          pkgs.sqlite
          pkgs.pkg-config
          pkgs.cacert
          pkgs.just
        ];

        shellHook = ''
          export RUST_BACKTRACE=1
          export SSL_CERT_FILE="${pkgs.cacert}/etc/ssl/certs/ca-bundle.crt"
          APP_DIR="''${XDG_CONFIG_HOME:-$HOME/.config}/rust-im-gateway"
          [[ "$APP_DIR" == /* ]] || APP_DIR="$HOME/.config/rust-im-gateway"
          mkdir -p "$APP_DIR"
          chmod 0700 "$APP_DIR"
          echo ""
          echo "rust-im-gateway 开发环境（Rust stable，含 clippy/rustfmt/rust-src）"
          echo "  配置与数据目录: $APP_DIR"
          echo "  cargo run -- server                      启动网关服务（默认 127.0.0.1:7080）"
          echo "  cargo run -- check                       打印解析后的配置"
          echo "  cargo run -- client-token list          列出下游客户端 token"
          echo "  cargo test                               运行测试"
          echo "  cargo clippy --all-targets -- -D warnings"
          echo "  cargo fmt --all --check"
          echo ""
        '';
      };
    });

    # 让 nix flake check 直接构建发布产物，避免只做结构求值。
    checks = forAllSystems (system: {
      default = self.packages.${system}.default;
    });
  };
}
