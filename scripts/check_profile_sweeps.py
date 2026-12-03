"""Fail unless the default test profile runs every [[check]] entry.

brokkr.toml routes `brokkr check` through `[test] default_profile`, whose
`sweeps` list decides which entries run. An entry added to `[[check]]` but not
to that list is silently never run, so this compares the two, order included.

Prints "profile sweeps ok" on success; anything else is a failure.
"""

import sys
import tomllib


def main(path="brokkr.toml"):
    with open(path, "rb") as fh:
        config = tomllib.load(fh)
    declared = [entry["name"] for entry in config.get("check", [])]
    test = config.get("test", {})
    profile_name = test.get("default_profile")
    if profile_name is None:
        print("brokkr.toml sets no [test] default_profile")
        return 1
    profile = test.get("profiles", {}).get(profile_name)
    if profile is None:
        print(f"default_profile {profile_name!r} has no [test.profiles] table")
        return 1
    listed = profile.get("sweeps", [])
    if listed != declared:
        missing = [name for name in declared if name not in listed]
        unknown = [name for name in listed if name not in declared]
        print(f"[test.profiles.{profile_name}] sweeps must equal the [[check]] names in order")
        print(f"  [[check]]: {declared}")
        print(f"  profile:   {listed}")
        if missing:
            print(f"  not run by the profile: {missing}")
        if unknown:
            print(f"  not a [[check]] entry: {unknown}")
        return 1
    print("profile sweeps ok")
    return 0


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:]))
