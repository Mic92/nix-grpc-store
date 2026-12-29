# Floating content-addressed derivations for farm/ca.rs.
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
  # b reads the output of a.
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

  # checked has its path before the build and reads a floating output.
  checked = mk "ca-checked-${tag}" {
    outputHashMode = "flat";
    outputHashAlgo = "sha256";
    outputHash = "77c2ca150b61c7330da139378ffd3940d093f1bd74a1294689345d27e15b5124";
  } "echo BUILDING-checked-${tag} >&2; read x < ${a}; echo checked > $out";
  readsChecked = ca "ca-reads-checked-${tag}" "read x < ${checked}; echo reads-$x > $out";

  # Each on another builder, so the builder of lostUser fetches lost.
  lost = mk "ca-lost-${tag}" (
    floating // { requiredSystemFeatures = [ "vip" ]; }
  ) "echo lost-${tag} > $out";
  lostUser = mk "ca-lost-user-${tag}" (
    floating // { requiredSystemFeatures = [ "w2" ]; }
  ) "read x < ${lost}; echo user-$x > $out";

  # Two fixed-output derivations with one path, so bad and good
  # resolve to one derivation. They are on different builders, or twinBad
  # could take the output of twinGood.
  twin =
    feature:
    mk "ca-twin-${tag}" {
      outputHashMode = "flat";
      outputHashAlgo = "sha256";
      outputHash = "1fe866609435ec0da6f860365ed2962277e0fff2d44f2c67999f883210c3a2d1";
      requiredSystemFeatures = [ feature ];
    };
  sleep = "read -t 5 x < /dev/zero";
  twinBad = slow: twin "vip" "${if slow then sleep else ":"}; echo BOOM-twin-${tag} >&2; exit 1";
  twinGood = slow: twin "w2" "${if slow then sleep else ":"}; echo twin > $out";
  readsTwin = input: ca "ca-reads-twin-${tag}" "echo BUILDING-reads-twin-${tag} >&2; read x < ${input}; echo reads-$x > $out";
  badFirst = {
    bad = readsTwin (twinBad false);
    good = readsTwin (twinGood true);
  };
  goodFirst = {
    bad = readsTwin (twinBad true);
    good = readsTwin (twinGood false);
  };

  # Two derivations with one output, built on the same builder.
  same = salt: mk "ca-same-${tag}" (floating // { inherit salt; requiredSystemFeatures = [ "vip" ]; }) "echo same-${tag} > $out";
  same1 = same "1";
  same2 = same "2";

  # quick2 does not depend on slow.
  slow = ca "ca-slow-${tag}" "read -t 20 x < /dev/zero; echo DONE-slow-${tag} >&2; echo slow > $out";
  quick1 = ca "ca-quick1-${tag}" "echo quick1-${tag} > $out";
  quick2 = ca "ca-quick2-${tag}" "read x < ${quick1}; echo BUILDING-quick2-${tag} >&2; echo $x > $out";
  slowAndQuick = ca "ca-slow-and-quick-${tag}" "read x < ${slow}; read y < ${quick2}; echo $x-$y > $out";

  broken = ca "ca-broken-${tag}" "echo BOOM-${tag} >&2; exit 1";
  afterBroken = ca "ca-after-broken-${tag}" "read x < ${broken}; echo $x > $out";
}
