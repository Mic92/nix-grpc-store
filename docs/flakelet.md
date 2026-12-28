# Update the daemon without a system rebuild

With [flakelet](https://github.com/Mic92/flakelet) on a NixOS host, the
daemon can run from this flake instead of the host's system closure. The
host then gets a new daemon without a rebuild of its system.

```nix
imports = [ flakelet.nixosModules.flakelet ];
services.nix-grpc-daemon.flakelet.enable = true;
# optional: follow main
services.flakelets.services.nix-grpc-daemon.autoUpdate.enable = true;
```

The other `services.nix-grpc-daemon` options stay as they are and become
the flakelet's settings. `package` and `niks3.package` are ignored
because the flakelet builds both. `[Service]` settings that used to go
into `systemd.services.nix-grpc-daemon.serviceConfig` go into
`services.flakelets.services.nix-grpc-daemon.settings.serviceConfig`.

| Command | Effect |
|---|---|
| `flakelet update nix-grpc-daemon` | Drains the builder and starts the new version. |
| `systemctl reload nix-grpc-daemon` | Drains the builder and starts it again, for a changed `nix.conf`. |
| `flakelet disable nix-grpc-daemon` | Takes the node out of the farm until `flakelet enable`. This state survives rebuilds and reboots. |
