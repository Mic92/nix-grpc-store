# Floating content-addressed derivations for farm/ca.rs.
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
  # b reads the output of a.
  a = ca "ca-a-${tag}" "echo a-${tag} > $out";
  b = ca "ca-b-${tag}" "read x < ${a}; echo b-$x > $out";
}
