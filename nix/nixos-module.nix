# NixOS 模块：把网关作为系统服务托管。
# 由 flake.nix 暴露为 nixosModules.default；package 默认值在 flake 层注入。
{
  config,
  lib,
  pkgs,
  ...
}: let
  cfg = config.services.rust-im-gateway;

  # 配置里的 SQLite URL 与 master key 路径都拼成绝对路径，避免依赖进程工作目录。
  dataDir = lib.removeSuffix "/" cfg.dataDir;

  # ProtectHome 会屏蔽整个 /home 和 /root，只对这两个树的直接路径做断言。
  isUnderProtectedHome = path:
    path == "/home"
    || path == "/root"
    || lib.hasPrefix "/home/" path
    || lib.hasPrefix "/root/" path;

  toml = pkgs.formats.toml {};

  # 只放可公开的默认值；密钥、密码和 bootstrap token 必须通过 environmentFile 注入。
  defaultSettings = {
    server.http_addr = "127.0.0.1:7080";
    database = {
      url = "sqlite://${dataDir}/im-gateway.db?mode=rwc";
      auto_migrate = true;
    };
    gateway.master_key_file = "${dataDir}/master.key";
  };

  settings = lib.recursiveUpdate defaultSettings cfg.settings;
  generatedConfig = toml.generate "rust-im-gateway.toml" settings;
  configSource =
    if cfg.configFile != null
    then cfg.configFile
    else generatedConfig;
in {
  options.services.rust-im-gateway = {
    enable = lib.mkEnableOption "rust-im-gateway IM egress gateway";

    package = lib.mkOption {
      type = lib.types.package;
      description = ''
        rust-im-gateway 包；默认使用本 flake 的 packages.default。
      '';
    };

    settings = lib.mkOption {
      type = toml.type;
      default = {};
      description = ''
        生成的 TOML 配置，会与模块默认值递归合并。
        这里不要放密钥、密码或 bootstrap token；它们应通过 {option}`environmentFile` 注入。
      '';
      example = lib.literalExpression ''
        {
          server.http_addr = "127.0.0.1:7080";
          channels = [
            {
              platform = "mock";
              account = "mock-a";
              display_name = "Mock A";
              adapter = "mock";
              enabled = true;
            }
          ];
        }
      '';
    };

    configFile = lib.mkOption {
      type = lib.types.nullOr lib.types.path;
      default = null;
      description = ''
        直接使用完整的 TOML 配置文件，而不是由 {option}`settings` 生成。
        与 {option}`settings` 互斥。文件会被复制到 `/etc/rust-im-gateway.toml`；
        相对路径按 {option}`dataDir` 解析，建议显式写绝对路径。
        不要把密钥写进这个文件，因为 Nix store 中的文件对其他用户可读。
      '';
    };

    environmentFile = lib.mkOption {
      type = lib.types.nullOr lib.types.str;
      default = null;
      description = ''
        运行时环境变量文件路径，例如 `/run/secrets/rust-im-gateway.env`。
        这里是运行时路径字符串，不会复制进 Nix store，适合放 `IM_GATEWAY_MASTER_KEY`、
        `IM_GATEWAY_ADMIN_PASSWORD_HASH` 等敏感值。
        文件必须对服务用户可读。
      '';
      example = "/run/secrets/rust-im-gateway.env";
    };

    dataDir = lib.mkOption {
      type = lib.types.str;
      default = "/var/lib/rust-im-gateway";
      description = ''
        持久化目录，保存 SQLite 数据库、master key 和运行期文件。
        必须是绝对路径，且不能位于 `/home` 或 `/root`，因为服务启用了 ProtectHome。
      '';
    };

    user = lib.mkOption {
      type = lib.types.str;
      default = "rust-im-gateway";
      description = ''
        运行服务的系统用户。保留默认值时会自动创建用户和同名用户组；
        改成其他用户时，需要自行保证用户和组已存在。
      '';
    };

    group = lib.mkOption {
      type = lib.types.str;
      default = "rust-im-gateway";
      description = ''
        运行服务的用户组。保留默认值时会自动创建；改成其他组时需自行创建。
      '';
    };
  };

  config = lib.mkIf cfg.enable {
    assertions = [
      {
        assertion = cfg.configFile == null || cfg.settings == {};
        message = "services.rust-im-gateway: configFile 与 settings 不能同时设置";
      }
      {
        assertion = lib.hasPrefix "/" cfg.dataDir && cfg.dataDir != "/";
        message = "services.rust-im-gateway.dataDir 必须是非根目录的绝对路径";
      }
      {
        assertion = !(isUnderProtectedHome cfg.dataDir);
        message = "services.rust-im-gateway.dataDir 不能位于 /home 或 /root，否则 ProtectHome 会阻止写入";
      }
      {
        assertion = cfg.environmentFile == null || lib.hasPrefix "/" cfg.environmentFile;
        message = "services.rust-im-gateway.environmentFile 必须是运行时绝对路径";
      }
      {
        assertion = !(cfg.settings ? gateway && cfg.settings.gateway ? master_key);
        message = "不要在 settings 中设置 gateway.master_key；请用 environmentFile 注入 IM_GATEWAY_MASTER_KEY";
      }
      {
        assertion = !(cfg.settings ? gateway && cfg.settings.gateway ? bootstrap_client_token);
        message = "不要在 settings 中设置 gateway.bootstrap_client_token；请用 environmentFile 注入 IM_GATEWAY_CLIENT_TOKEN";
      }
      {
        assertion = !(cfg.settings ? webui && cfg.settings.webui ? admin_password);
        message = "不要在 settings 中设置 webui.admin_password；请用 environmentFile 注入 IM_GATEWAY_ADMIN_PASSWORD";
      }
    ];

    users.groups = lib.mkIf (cfg.group == "rust-im-gateway") {
      rust-im-gateway = {};
    };

    users.users = lib.mkIf (cfg.user == "rust-im-gateway") {
      rust-im-gateway = {
        isSystemUser = true;
        group = cfg.group;
        home = dataDir;
        homeMode = "0700";
        description = "rust-im-gateway service user";
      };
    };

    # 稳定路径便于用 CLI 管理 token；文件只给 root 和服务组读。
    environment.etc."rust-im-gateway.toml" = {
      source = configSource;
      mode = "0440";
      group = cfg.group;
    };

    # 安装二进制与管理入口；包装器固定模块配置与 dataDir 工作目录，
    # 相对数据库路径和服务解析到同一处；配置了 environmentFile 时按
    # systemd 的字面量语义逐行导出，读取失败直接退出，避免退回默认库。
    environment.systemPackages = [
      cfg.package
      (pkgs.writeShellScriptBin "im-gateway-cli" ''
        cd ${dataDir} || exit 1
        ${lib.optionalString (cfg.environmentFile != null) ''
          envfile=${cfg.environmentFile}
          n=0
          while IFS= read -r line || [ -n "$line" ]; do
            n=$((n + 1))
            # 先去掉行首空白再判断空行与注释，缩进注释和纯空白行才不会误判。
            line=''${line#"''${line%%[![:space:]]*}"}
            case "$line" in ""|\#*) continue ;; esac
            # 键必须是合法 shell 标识符。错误只报文件与行号，不回显行内容，
            # 避免把密钥写进日志。
            case "$line" in
              *=*) ;;
              *)
                echo "im-gateway-cli: $envfile:$n: invalid environment line" >&2
                exit 1
                ;;
            esac
            key=''${line%%=*}
            case "$key" in
              *[!A-Za-z0-9_]*|""|[0-9]*)
                echo "im-gateway-cli: $envfile:$n: invalid environment line" >&2
                exit 1
                ;;
            esac
            value=''${line#*=}
            value=''${value#"''${value%%[![:space:]]*}"}
            value=''${value%"''${value##*[![:space:]]}"}
            # systemd 语义的受限子集：值可整体加单/双引号，引号内是字面量；
            # 部分引号、值内引号与反斜杠转义不受支持，遇到即拒绝。
            case "$value" in
              \"*\")
                value=''${value#\"}
                value=''${value%\"}
                case "$value" in *\"*|*\\*)
                  echo "im-gateway-cli: $envfile:$n: unsupported environment line format" >&2
                  exit 1
                  ;;
                esac
                ;;
              \'*\')
                value=''${value#\'}
                value=''${value%\'}
                case "$value" in *\'*)
                  echo "im-gateway-cli: $envfile:$n: unsupported environment line format" >&2
                  exit 1
                  ;;
                esac
                ;;
              *\"*|*\'*|*\\*)
                echo "im-gateway-cli: $envfile:$n: unsupported environment line format" >&2
                exit 1
                ;;
            esac
            export "$key=$value" 2>/dev/null || exit 1
          done < "$envfile" || exit 1
        ''}
        exec ${cfg.package}/bin/im-gateway --config /etc/rust-im-gateway.toml "$@"
      '')
    ];

    systemd.tmpfiles.rules = [
      "d ${dataDir} 0700 ${cfg.user} ${cfg.group} -"
    ];

    systemd.services.rust-im-gateway = {
      description = "rust-im-gateway IM egress gateway";
      wantedBy = ["multi-user.target"];
      after = ["network.target"];
      unitConfig.RequiresMountsFor = [dataDir];
      restartTriggers = [configSource cfg.package];

      serviceConfig =
        {
          Type = "simple";
          User = cfg.user;
          Group = cfg.group;
          WorkingDirectory = dataDir;
          ExecStart = "${cfg.package}/bin/im-gateway --config /etc/rust-im-gateway.toml server";
          Restart = "on-failure";
          RestartSec = 3;
          TimeoutStopSec = 10;
          UMask = "0077";

          # 进程只需要网络、SQLite 和自身数据目录，按最小权限收紧。
          NoNewPrivileges = true;
          PrivateTmp = true;
          PrivateDevices = true;
          ProtectSystem = "strict";
          ProtectHome = true;
          ProtectKernelTunables = true;
          ProtectKernelModules = true;
          ProtectControlGroups = true;
          ReadWritePaths = [dataDir];
          RestrictAddressFamilies = ["AF_INET" "AF_INET6" "AF_UNIX"];
          CapabilityBoundingSet = "";
          AmbientCapabilities = "";
          LockPersonality = true;
          RestrictNamespaces = true;
          SystemCallArchitectures = "native";
        }
        // lib.optionalAttrs (cfg.environmentFile != null) {
          EnvironmentFile = cfg.environmentFile;
        };
    };
  };
}
