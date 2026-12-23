# Derivations for farm::ca.
{
  tag,
  features ? [ ],
}:
let
  mk =
    name: attrs: script:
    derivation (
      {
        inherit name;
        system = builtins.currentSystem;
        builder = "/bin/sh";
        args = [
          "-c"
          script
        ];
      }
      // attrs
    );
  floating = {
    __contentAddressed = true;
    outputHashMode = "recursive";
    outputHashAlgo = "sha256";
  };
  ca = name: mk name floating;
  pinned = floating // {
    requiredSystemFeatures = features;
  };
in
rec {
  # b reads the output of a, both floating.
  a = ca "ca-a-${tag}" "echo a-${tag} > $out";
  b = ca "ca-b-${tag}" "read x < ${a}; echo b-$x > $out";

  # deferred is input-addressed and reads a floating output, so its own
  # path is known only after middle is built.
  static = mk "ca-static-${tag}" { } "echo static-${tag} > $out";
  middle = ca "ca-middle-${tag}" "read x < ${static}; echo middle-$x > $out";
  deferred = mk "ca-deferred-${tag}" { } "read x < ${middle}; echo deferred-$x > $out";

  # A second build of once gives another output.
  once = mk "ca-once-${tag}" pinned "echo BUILDING-once-${tag} >&2; read x < /proc/sys/kernel/random/uuid; echo $x > $out";
  again = mk "ca-again-${tag}" pinned "echo BUILDING-again-${tag} >&2; read x < ${once}; echo again-$x > $out";

  # fixed has its path whatever it reads, so above is static.
  fixed = mk "ca-fixed-${tag}" {
    outputHashMode = "flat";
    outputHashAlgo = "sha256";
    outputHash = "0c3071418e6356e614898c84ed064ca95e88551bc0811b534bdf1952ecdae534";
  } "read x < ${a}; echo fixed > $out";
  above = mk "ca-above-${tag}" { } "read x < ${fixed}; echo above-$x-${tag} > $out";

  broken = ca "ca-broken-${tag}" "echo BOOM-${tag} >&2; exit 1";
  afterBroken = ca "ca-after-broken-${tag}" "read x < ${broken}; echo $x > $out";
}
