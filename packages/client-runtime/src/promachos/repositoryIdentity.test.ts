import { describe, expect, it } from "@effect/vitest";

import { nextConfirmedRepositoryIdentityRoots } from "./repositoryIdentity.ts";

const repositoryIdentity = {
  canonicalKey: "github.com/example/repo",
  locator: {
    source: "git-remote" as const,
    remoteName: "origin",
    remoteUrl: "https://github.com/example/repo.git",
  },
};

describe("nextConfirmedRepositoryIdentityRoots", () => {
  const root = "/workspace/promachos";
  const pending = [{ workspaceRoot: root, repositoryIdentity: null }];
  const identified = [{ workspaceRoot: root, repositoryIdentity }];

  it("does not treat a null identity on an authoritative snapshot as settled", () => {
    expect(
      nextConfirmedRepositoryIdentityRoots(new Set([root]), pending, { kind: "authoritative" }),
    ).toEqual(new Set());
  });

  it("confirms a non-null identity, and a resolved null from enrichment", () => {
    const confirmed = nextConfirmedRepositoryIdentityRoots(undefined, identified, {
      kind: "authoritative",
    });
    expect(confirmed).toEqual(new Set([root]));
    expect(
      nextConfirmedRepositoryIdentityRoots(new Set(), pending, {
        kind: "resolved",
        roots: [root],
      }),
    ).toEqual(new Set([root]));
  });

  it("keeps a confirmed null when a later delta only fills another root", () => {
    const confirmedNull = nextConfirmedRepositoryIdentityRoots(new Set(), pending, {
      kind: "resolved",
      roots: [root],
    });
    const other = "/workspace/other";
    expect(
      nextConfirmedRepositoryIdentityRoots(
        confirmedNull,
        [...pending, { workspaceRoot: other, repositoryIdentity }],
        { kind: "fill" },
      ),
    ).toEqual(new Set([root, other]));
  });
});
