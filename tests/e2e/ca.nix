# Derivations for farm::ca.
{ tag }:
let
  ca =
    name: script:
    derivation {
      inherit name;
      system = builtins.currentSystem;
      builder = "/bin/sh";
      args = [
        "-c"
        script
      ];
      __contentAddressed = true;
      outputHashMode = "recursive";
      outputHashAlgo = "sha256";
    };
in
rec {
  # b reads the output of a, both floating.
  a = ca "ca-a-${tag}" "echo a-${tag} > $out";
  b = ca "ca-b-${tag}" "read x < ${a}; echo b-$x > $out";
}
