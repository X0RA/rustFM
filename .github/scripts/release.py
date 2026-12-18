"""Publish the verified archives from a serialized main-branch build."""

import json
import os
import re
import subprocess
import tomllib
from pathlib import Path


def gh(*args):
    return subprocess.check_output(["gh", *args], text=True).strip()


def version_for(releases, sha, base):
    """Reuse a rerun's tag, or increment the highest patch with Cargo as a floor."""
    version = tuple(map(int, base.split(".")))
    for release in releases:
        match = re.fullmatch(r"v(\d+)\.(\d+)\.(\d+)", release["tag_name"])
        if not match:
            continue
        if release["target_commitish"] == sha:
            return release["tag_name"], "draft" if release["draft"] else "published"
        major, minor, patch = map(int, match.groups())
        version = max(version, (major, minor, patch + 1))
    return "v" + ".".join(map(str, version)), "new"


def main():
    repo = "repos/" + os.environ["GH_REPO"]
    sha = os.environ["GITHUB_SHA"]
    base = tomllib.loads(Path("Cargo.toml").read_text())["package"]["version"]
    pages = json.loads(gh("api", f"{repo}/releases?per_page=100", "--paginate", "--slurp"))
    tag, state = version_for((r for page in pages for r in page), sha, base)
    print(f"Publishing {tag} for {sha}", flush=True)

    if state == "new":
        gh(
            "release",
            "create",
            tag,
            "--draft",
            "--target",
            sha,
            "--title",
            f"rustfm {tag}",
            "--notes",
            f"Built from {sha}. Verify your download against SHA256SUMS. "
            "See the included README for setup.",
        )
    if state != "published":
        assets = sorted(str(path) for path in Path("dist").iterdir())
        gh("release", "upload", tag, "--clobber", *assets)
        # A previously failed build can be retried after a newer commit shipped.
        if any(not r["draft"] and not r["prerelease"] for page in pages for r in page):
            current = gh("api", f"{repo}/releases/latest", "--jq", ".tag_name")
            if gh("api", f"{repo}/compare/{current}...{sha}", "--jq", ".status") == "behind":
                gh("release", "edit", tag, "--draft=false", "--latest=false")
                return
        gh("release", "edit", tag, "--draft=false", "--latest")

    # Repair an interrupted tag update on rerun, but never roll latest back.
    elif gh("api", f"{repo}/releases/latest", "--jq", ".tag_name") != tag:
        return
    refs = json.loads(gh("api", f"{repo}/git/matching-refs/tags/latest"))
    if any(ref["ref"] == "refs/tags/latest" for ref in refs):
        gh(
            "api",
            "-X",
            "PATCH",
            f"{repo}/git/refs/tags/latest",
            "-f",
            f"sha={sha}",
            "-F",
            "force=true",
        )
    else:
        gh(
            "api",
            "-X",
            "POST",
            f"{repo}/git/refs",
            "-f",
            "ref=refs/tags/latest",
            "-f",
            f"sha={sha}",
        )


if __name__ == "__main__":
    main()
