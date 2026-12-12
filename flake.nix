{
  description = "Relay — native media for Discord";
  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

  outputs = {nixpkgs, ...}: let
    system = "x86_64-linux";
    pkgs = nixpkgs.legacyPackages.${system};
    # The davey crate does not ship its license.
    daveyLicense = pkgs.fetchurl {
      url = "https://raw.githubusercontent.com/Snazzah/davey/64689408b1040e9f0bab584f92541a3225af0cd8/LICENSE";
      hash = "sha256-kHYABrbmx2pnR23jm+4l5C5YRnnqxdYIdlNV1dVOivo=";
    };
    # PipeWire 1.6.9 predates the merged keepalive fix in !3096.
    pipewire = pkgs.pipewire.overrideAttrs (old: {
      patches = (old.patches or [ ]) ++ [ (pkgs.fetchpatch {
        url = "https://gitlab.freedesktop.org/pipewire/pipewire/-/commit/2604cfebeabae8589132e6b1d406575c22e6abac.patch";
        hash = "sha256-LvnhZD7lUJVQ5WSCWkIzzqRk5VWMdr2S/2AtCUgD+lI=";
      }) ./pipewire-keepalive.patch ];
    });
    runtimeLibraries = with pkgs; [dbus gst_all_1.gstreamer gst_all_1.gst-plugins-base gst_all_1.gst-plugins-bad pkgs.pipewire];
    pluginPath = pkgs.lib.makeSearchPath "lib/gstreamer-1.0" (with pkgs.gst_all_1; [
      (pkgs.lib.getLib gstreamer) gst-plugins-base gst-plugins-good gst-plugins-ugly gst-plugins-bad pipewire
    ]);
    companion = pkgs.rustPlatform.buildRustPackage {
      pname = "relay";
      version = "0.1.0";
      src = pkgs.lib.fileset.toSource {
        root = ./.;
        fileset = pkgs.lib.fileset.unions [./Cargo.toml ./Cargo.lock ./build.rs ./src];
      };
      cargoLock.lockFile = ./Cargo.lock;
      nativeBuildInputs = [pkgs.pkg-config pkgs.makeBinaryWrapper pkgs.rustPlatform.bindgenHook];
      buildInputs = runtimeLibraries;
      doCheck = false;
      postInstall = ''
        install -Dm644 ${daveyLicense} "$out/share/licenses/relay/davey"
        install -Dm644 "$cargoDeps"/aws-lc-sys-*/LICENSE "$out/share/licenses/relay/aws-lc-sys"
      '';
      postFixup = ''
        mkdir -p $out/libexec
        mv $out/bin/relay $out/libexec/relay
        makeWrapper $out/libexec/relay $out/bin/relay --prefix GST_PLUGIN_SYSTEM_PATH_1_0 : ${pluginPath}
      '';
      meta.mainProgram = "relay";
    };
    plugin = pkgs.runCommand "relay-plugin" {nativeBuildInputs = [pkgs.typescript];} ''
      mkdir -p $out
      cp ${./plugin/index.ts} $out/index.ts
      cp ${./plugin/share.tsx} $out/share.tsx
      cp ${./plugin/share.css} $out/share.css
      cp ${./plugin}/{playback,audio-bridge,stream-audio,video-worker}.ts .
      tsc --declaration --strict false --skipLibCheck --target ES2024 --module ESNext --lib ES2024,DOM,DOM.Iterable \
        --outDir $out playback.ts
      tsc --target ES2024 --module ESNext --lib ES2024,DOM,DOM.Iterable \
        --outDir $out audio-bridge.ts stream-audio.ts video-worker.ts
    '';
  in {
    packages.${system} = {default = companion; inherit companion plugin;};
    devShells.${system}.default = pkgs.mkShell {
      GST_PLUGIN_SYSTEM_PATH_1_0 = pluginPath;
      packages = [pkgs.cargo pkgs.rustc pkgs.rustfmt pkgs.clippy pkgs.pkg-config pkgs.nodejs pkgs.typescript];
      nativeBuildInputs = [pkgs.rustPlatform.bindgenHook];
      buildInputs = runtimeLibraries;
    };
    nixosModules.default = {config, lib, ...}: let
      cfg = config.services.relay;
    in {
      options.services.relay = {
        enable = lib.mkEnableOption "Relay's native media companion";
        package = lib.mkOption {type = lib.types.package; default = companion; description = "Companion package";};
      };
      config = lib.mkIf cfg.enable {
        environment.systemPackages = [cfg.package];
        systemd.user.services.relay = {
          description = "Relay media companion";
          wantedBy = ["graphical-session.target"];
          after = ["graphical-session.target" "pipewire.service"];
          partOf = ["graphical-session.target"];
          serviceConfig = {
            ExecStart = lib.getExe cfg.package;
            Restart = "on-failure";
            RestartSec = 2;
            UMask = "0077";
          };
        };
      };
    };
  };
}
