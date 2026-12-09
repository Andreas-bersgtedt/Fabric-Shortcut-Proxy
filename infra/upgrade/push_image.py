"""Push an already-tested local image; export its registry digest."""

import argparse
import os
import re
import subprocess

from runner import SEMVER


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("kind", choices=("python", "cpp"))
    kind = parser.parse_args().kind
    version = os.environ["VERSION"]
    if not SEMVER.fullmatch(version):
        raise ValueError("Invalid image version")
    # OCI tags cannot contain SemVer build-metadata '+' characters.
    tag = version.replace("+", "_")
    image = f"ghcr.io/andreas-bersgtedt/fabric-shortcut-proxy-{kind}:{tag}"
    subprocess.run(["docker", "tag", f"fsp-{kind}:release-candidate", image], check=True)
    output = subprocess.check_output(["docker", "push", image], text=True)
    digests = re.findall(r"\bdigest: (sha256:[a-f0-9]{64})\b", output)
    if len(digests) != 1:
        raise ValueError("Registry returned no content digest")
    digest = digests[0]
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
        output.write(f"digest={digest}\n")


if __name__ == "__main__":
    main()
