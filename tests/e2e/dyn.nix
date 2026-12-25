# Derivations for farm::ca: a dynamic derivation as a lock-file fetcher
# makes one. `nix` is the store path of a Nix with `nix derivation add`.
{ tag, nix }:
let
  system = builtins.currentSystem;
  nixBin = builtins.storePath nix;
  ca =
    name: attrs: script:
    derivation (
      {
        inherit name system;
        builder = "/bin/sh";
        args = [
          "-c"
          script
        ];
        __contentAddressed = true;
        outputHashMode = "recursive";
        outputHashAlgo = "sha256";
      }
      // attrs
    );
  # The producer writes the derivation `made` and submits it as its output.
  # Whole, the placeholder of `out` would name the producer's own output.
  producer = derivation {
    name = "dyn-made-${tag}.drv";
    inherit system;
    builder = "/bin/sh";
    args = [
      "-c"
      ''
        export NIX_CONFIG='extra-experimental-features = nix-command ca-derivations dynamic-derivations'
        out=/1rz4g4znpzjwh1xymhjpm42vipw92pr73vdgl6xs1hy
        out=''${out}cac8kf2n9
        drv=$(${nixBin}/bin/nix derivation add <<JSON
        {
          "name": "dyn-made-${tag}",
          "version": 4,
          "system": "${system}",
          "builder": "/bin/sh",
          "args": ["-c", "echo made-${tag} > \$out"],
          "env": {"out": "$out", "requiredSystemFeatures": "w2"},
          "inputs": {"drvs": {}, "srcs": []},
          "outputs": {"out": {"method": "nar", "hashAlgo": "sha256"}}
        }
        JSON
        )
        ${nixBin}/bin/nix store submit-output "$drv" out
      ''
    ];
    requiredSystemFeatures = [ "builder-rpc-v0" ];
    preferLocalBuild = true;
    __contentAddressed = true;
    outputHashMode = "text";
    outputHashAlgo = "sha256";
  };
  made = builtins.outputOf producer.outPath "out";
in
{
  # worker2 builds `made`, worker1 builds `top`, which reads it.
  top = ca "dyn-top-${tag}" {
    requiredSystemFeatures = [ "vip" ];
  } "read x < ${made}; echo top-$x > $out";
}
