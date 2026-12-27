//! The model in process: trees and contents from a fixture, answering its needs.

use jj_lib::backend::TreeId;
use jj_lib::merge::Merge;
use jj_lib::repo_path::RepoPath;
use jj_lib::repo_path::RepoPathBuf;
use ok_proto::ok::okfs::v1 as pb;

use crate::acl;
use crate::acl_tests::extended;
use crate::acl_tests::minimal;
use crate::model::Kind;
use crate::model::Model;
use crate::model::Opened;
use crate::model::ROOT;
use crate::model::Stale;
use crate::model::Terms;
use crate::model::resolved_terms;
use crate::persist::MemLog;
use crate::testfix::Entry;
use crate::testfix::Fixture;
use crate::testfix::base_tree;
use crate::testfix::name;
use crate::testfix::path;

// Reading the base: listings, attributes, contents, symlinks, and the .jj link.
#[test]
fn reads_the_base() {
    let mut fx = Fixture::new();
    let base = base_tree(&mut fx);
    let (mut m, _) = fx.model(&base);
    assert_eq!(
        fx.names(&mut m, ""),
        [".jj", "README", "docs", "link", "run.sh", "src"]
    );
    assert_eq!(fx.names(&mut m, "src"), ["a.rs", "b.rs", "deep"]);
    assert_eq!(fx.read(&mut m, "src/deep/c.rs").unwrap(), b"fn c() {}\n");
    let run = fx.at(&mut m, "run.sh").unwrap();
    let a = fx.run(&mut m, |m| m.attr(run)).unwrap();
    assert_eq!(a.mode & 0o777, 0o755);
    assert_eq!(a.size, 10);
    let link = fx.at(&mut m, "link").unwrap();
    assert_eq!(fx.run(&mut m, |m| m.readlink(link)).unwrap(), b"README");
    let jj = fx.at(&mut m, ".jj").unwrap();
    assert_eq!(fx.run(&mut m, |m| m.readlink(jj)).unwrap(), b"/state/jj");
    assert_eq!(fx.at(&mut m, "src/a.rs"), fx.at(&mut m, "src/a.rs"));
    // Nothing is written: the root's overlay lists nothing.
    let root = fx.run(&mut m, |m| m.list_dir(RepoPath::root())).unwrap();
    assert!(root.entries.is_empty());
}

// Writing materializes a file with its old contents first; the snapshot listing shows it, its
// content ID known until it is written again; unwritten siblings stay derived.
#[test]
fn writing_materializes() {
    let mut fx = Fixture::new();
    let base = base_tree(&mut fx);
    let (mut m, _) = fx.model(&base);
    let a = fx.at(&mut m, "src/a.rs").unwrap();
    assert_eq!(
        fx.run(&mut m, |m| m.open(a, libc::O_RDWR)).unwrap(),
        Opened::Overlay
    );
    assert_eq!(
        fx.run(&mut m, |m| m.read_overlay(a, 0, 100)).unwrap(),
        b"fn a() {}\n"
    );
    let src = fx.run(&mut m, |m| m.list_dir(&path("src"))).unwrap();
    assert!(src.materialized);
    assert_eq!(src.entries.len(), 1);
    let e = &src.entries[0];
    assert_eq!(e.name, b"a.rs");
    assert_eq!(e.kind(), pb::dir_entry::Kind::File);
    assert!(
        !e.file_id.is_empty(),
        "a file materialized unchanged has its content ID"
    );
    fx.run(&mut m, |m| m.write(a, 3, b"x")).unwrap();
    m.release(a);
    assert_eq!(fx.read(&mut m, "src/a.rs").unwrap(), b"fn x() {}\n");
    let src = fx.run(&mut m, |m| m.list_dir(&path("src"))).unwrap();
    assert!(
        src.entries[0].file_id.is_empty(),
        "written since: its content ID is not known"
    );
    let root = fx.run(&mut m, |m| m.list_dir(RepoPath::root())).unwrap();
    assert_eq!(root.entries.len(), 1);
    assert_eq!(root.entries[0].kind(), pb::dir_entry::Kind::Dir);
    assert!(
        !fx.run(&mut m, |m| m.list_dir(&path("docs")))
            .unwrap()
            .materialized
    );
    fx.write(&mut m, "README", b"new");
    assert_eq!(fx.read(&mut m, "README").unwrap(), b"new");
}

// Creating, deleting (a whiteout over the source), and the rules of rmdir.
#[test]
fn creates_and_deletes() {
    let mut fx = Fixture::new();
    let base = base_tree(&mut fx);
    let (mut m, _) = fx.model(&base);
    fx.write(&mut m, "src/new.rs", b"new\n");
    assert_eq!(fx.names(&mut m, "src"), ["a.rs", "b.rs", "deep", "new.rs"]);
    let src = fx.at(&mut m, "src").unwrap();
    fx.run(&mut m, |m| m.unlink(src, name("b.rs"))).unwrap();
    assert_eq!(fx.at(&mut m, "src/b.rs"), None);
    assert_eq!(fx.names(&mut m, "src"), ["a.rs", "deep", "new.rs"]);
    let listing = fx.run(&mut m, |m| m.list_dir(&path("src"))).unwrap();
    let deleted: Vec<_> = listing
        .entries
        .iter()
        .filter(|e| e.kind() == pb::dir_entry::Kind::Deleted)
        .collect();
    assert_eq!(deleted.len(), 1);
    assert_eq!(deleted[0].name, b"b.rs");
    // Deleting a created file leaves no whiteout: the source never had it.
    fx.run(&mut m, |m| m.unlink(src, name("new.rs"))).unwrap();
    let listing = fx.run(&mut m, |m| m.list_dir(&path("src"))).unwrap();
    assert!(listing.entries.iter().all(|e| e.name != b"new.rs"));
    assert_eq!(
        fx.run(&mut m, |m| m.rmdir(src, name("deep"))),
        Err(libc::ENOTEMPTY)
    );
    let deep = fx.at(&mut m, "src/deep").unwrap();
    fx.run(&mut m, |m| m.unlink(deep, name("c.rs"))).unwrap();
    fx.run(&mut m, |m| m.rmdir(src, name("deep"))).unwrap();
    assert_eq!(fx.at(&mut m, "src/deep"), None);
    // A directory recreated where one was deleted starts empty.
    fx.run(&mut m, |m| {
        m.create(src, name("deep"), Kind::Dir, 0o755, b"")
    })
    .unwrap();
    assert!(fx.names(&mut m, "src/deep").is_empty());
    assert_eq!(
        fx.run(&mut m, |m| m.create(
            ROOT,
            name(".jj"),
            Kind::File,
            0o644,
            b""
        )),
        Err(libc::EPERM)
    );
    assert_eq!(
        fx.run(&mut m, |m| m.create(
            src,
            name("a.rs"),
            Kind::File,
            0o644,
            b""
        )),
        Err(libc::EEXIST)
    );
}

// Renaming moves a file's value without copying it, and a directory with its tree; the old
// name is whited out; renaming over a file replaces it; exchanging swaps.
#[test]
fn renames() {
    let mut fx = Fixture::new();
    let base = base_tree(&mut fx);
    let (mut m, _) = fx.model(&base);
    let src = fx.at(&mut m, "src").unwrap();
    let docs = fx.at(&mut m, "docs").unwrap();
    fx.run(&mut m, |m| {
        m.rename(src, name("a.rs"), docs, name("a.rs"), 0)
    })
    .unwrap();
    assert_eq!(fx.read(&mut m, "docs/a.rs").unwrap(), b"fn a() {}\n");
    assert_eq!(fx.at(&mut m, "src/a.rs"), None);
    let docs_listing = fx.run(&mut m, |m| m.list_dir(&path("docs"))).unwrap();
    let moved = docs_listing
        .entries
        .iter()
        .find(|e| e.name == b"a.rs")
        .unwrap();
    assert!(
        moved.value.is_some() && moved.overlay_path.is_empty(),
        "moved, not copied"
    );
    fx.run(&mut m, |m| {
        m.rename(src, name("deep"), ROOT, name("moved"), 0)
    })
    .unwrap();
    assert_eq!(fx.read(&mut m, "moved/c.rs").unwrap(), b"fn c() {}\n");
    assert_eq!(fx.at(&mut m, "src/deep"), None);
    fx.run(&mut m, |m| {
        m.rename(src, name("b.rs"), ROOT, name("README"), 0)
    })
    .unwrap();
    assert_eq!(fx.read(&mut m, "README").unwrap(), b"fn b() {}\n");
    let moved = fx.at(&mut m, "moved").unwrap();
    assert_eq!(
        fx.run(&mut m, |m| m.rename(
            ROOT,
            name("moved"),
            moved,
            name("x"),
            0
        )),
        Err(libc::EINVAL)
    );
    fx.run(&mut m, |m| {
        m.rename(ROOT, name("run.sh"), ROOT, name("README"), 2)
    })
    .unwrap();
    assert_eq!(fx.read(&mut m, "README").unwrap(), b"#!/bin/sh\n");
    assert_eq!(fx.read(&mut m, "run.sh").unwrap(), b"fn b() {}\n");
    assert_eq!(
        fx.run(&mut m, |m| m.rename(
            ROOT,
            name("run.sh"),
            ROOT,
            name("README"),
            1
        )),
        Err(libc::EEXIST)
    );
}

// Hard links share content; a mode change pins a file without copying it.
#[test]
fn links_and_modes() {
    let mut fx = Fixture::new();
    let base = base_tree(&mut fx);
    let (mut m, _) = fx.model(&base);
    let readme = fx.at(&mut m, "README").unwrap();
    let docs = fx.at(&mut m, "docs").unwrap();
    fx.run(&mut m, |m| m.link(readme, docs, name("readme-link")))
        .unwrap();
    assert_eq!(fx.at(&mut m, "docs/readme-link"), Some(readme));
    fx.run(&mut m, |m| m.write(readme, 0, b"R")).unwrap();
    assert_eq!(fx.read(&mut m, "docs/readme-link").unwrap(), b"Readme\n");
    fx.run(&mut m, |m| m.unlink(ROOT, name("README"))).unwrap();
    assert_eq!(fx.read(&mut m, "docs/readme-link").unwrap(), b"Readme\n");
    assert_eq!(fx.run(&mut m, |m| m.attr(readme)).unwrap().nlink, 1);
    let a = fx.at(&mut m, "src/a.rs").unwrap();
    fx.run(&mut m, |m| {
        m.setattr(
            a,
            &okfs_fuse::SetAttr {
                mode: Some(0o755),
                ..Default::default()
            },
        )
    })
    .unwrap();
    let listing = fx.run(&mut m, |m| m.list_dir(&path("src"))).unwrap();
    let e = listing.entries.iter().find(|e| e.name == b"a.rs").unwrap();
    assert!(e.value.as_ref().unwrap().executable);
    assert!(e.overlay_path.is_empty());
    assert_eq!(fx.run(&mut m, |m| m.attr(a)).unwrap().mode & 0o777, 0o755);
}

fn checkout(
    fx: &Fixture,
    m: &mut Model,
    recorded: &TreeId,
    new: &TreeId,
) -> (Vec<RepoPathBuf>, Vec<Stale>) {
    fx.run(m, |m| {
        m.check_out(
            resolved_terms(recorded.clone()),
            resolved_terms(new.clone()),
            &[],
        )
    })
    .unwrap()
}

// A checkout: written files the recorded tree holds come from the new tree; an untracked file
// stays, and where the new tree puts a file of its own it is skipped; what the new tree removes
// goes, and directories it empties with it.
#[test]
fn checks_out() {
    let mut fx = Fixture::new();
    let base = base_tree(&mut fx);
    let (mut m, _) = fx.model(&base);
    fx.write(&mut m, "README", b"edited\n");
    fx.write(&mut m, "notes.txt", b"mine\n");
    fx.run(&mut m, |m| {
        m.create(ROOT, name("build"), Kind::Dir, 0o755, b"")
    })
    .unwrap();
    fx.write(&mut m, "build/out", b"artifact\n");
    let src = |b: &'static [u8]| -> Entry<'static> {
        Entry::Dir(vec![
            ("a.rs", Entry::File(b"fn a() {}\n")),
            ("b.rs", Entry::File(b)),
            (
                "deep",
                Entry::Dir(vec![("c.rs", Entry::File(b"fn c() {}\n"))]),
            ),
        ])
    };
    let recorded = fx.tree(vec![
        ("README", Entry::File(b"edited\n")),
        ("run.sh", Entry::Exec(b"#!/bin/sh\n")),
        ("link", Entry::Link("README")),
        ("src", src(b"fn b() {}\n")),
        (
            "docs",
            Entry::Dir(vec![("guide.md", Entry::File(b"# guide\n"))]),
        ),
    ]);
    let new = fx.tree(vec![
        ("README", Entry::File(b"edited\n")),
        ("run.sh", Entry::Exec(b"#!/bin/sh\n")),
        ("link", Entry::Link("README")),
        ("notes.txt", Entry::File(b"theirs\n")),
        ("src", src(b"fn b2() {}\n")),
        ("new", Entry::Dir(vec![("x", Entry::File(b"x\n"))])),
    ]);
    let b_before = fx.at(&mut m, "src/b.rs").unwrap();
    let (skipped, stale) = checkout(&fx, &mut m, &recorded, &new);
    assert_eq!(skipped, [path("notes.txt")]);
    assert_eq!(fx.read(&mut m, "README").unwrap(), b"edited\n");
    assert_eq!(fx.read(&mut m, "notes.txt").unwrap(), b"mine\n");
    assert_eq!(fx.read(&mut m, "build/out").unwrap(), b"artifact\n");
    assert_eq!(fx.read(&mut m, "src/b.rs").unwrap(), b"fn b2() {}\n");
    assert_eq!(
        fx.at(&mut m, "src/b.rs"),
        Some(b_before),
        "a changed file keeps its inode"
    );
    assert!(stale.contains(&Stale::Inode(b_before)));
    assert_eq!(fx.at(&mut m, "docs"), None);
    assert_eq!(fx.read(&mut m, "new/x").unwrap(), b"x\n");
    assert_eq!(
        fx.names(&mut m, ""),
        [
            ".jj",
            "README",
            "build",
            "link",
            "new",
            "notes.txt",
            "run.sh",
            "src"
        ]
    );
    assert_eq!(m.base(), &resolved_terms(new));
}

// A file deleted and snapshotted, then checked out again (a change that removed it, left for one
// that has it): it is listed, and the kernel is told to drop the directory's listing, which it
// keeps for as long as the directory's inode lives (FOPEN_CACHE_DIR). Telling it only of the name
// left the cached listing without the file while a lookup by name found it.
#[test]
fn checkout_restoring_a_deleted_file_relists_its_directory() {
    let mut fx = Fixture::new();
    let base = base_tree(&mut fx);
    let (mut m, _) = fx.model(&base);
    let src = fx.at(&mut m, "src").unwrap();
    fx.run(&mut m, |m| m.unlink(src, name("b.rs"))).unwrap();
    assert_eq!(fx.names(&mut m, "src"), ["a.rs", "deep"]);
    let recorded = fx.tree(vec![
        ("README", Entry::File(b"readme\n")),
        ("run.sh", Entry::Exec(b"#!/bin/sh\n")),
        ("link", Entry::Link("README")),
        (
            "src",
            Entry::Dir(vec![
                ("a.rs", Entry::File(b"fn a() {}\n")),
                (
                    "deep",
                    Entry::Dir(vec![("c.rs", Entry::File(b"fn c() {}\n"))]),
                ),
            ]),
        ),
        (
            "docs",
            Entry::Dir(vec![("guide.md", Entry::File(b"# guide\n"))]),
        ),
    ]);
    let (skipped, stale) = checkout(&fx, &mut m, &recorded, &base);
    assert!(skipped.is_empty());
    assert_eq!(fx.names(&mut m, "src"), ["a.rs", "b.rs", "deep"]);
    assert_eq!(fx.read(&mut m, "src/b.rs").unwrap(), b"fn b() {}\n");
    assert!(stale.contains(&Stale::Entry(src, "b.rs".into())));
    assert!(
        stale.contains(&Stale::Inode(src)),
        "the directory's cached listing must be dropped"
    );
}

// A directory moved by a rename and snapshotted: a later checkout that changes a file under its
// new path shows the new tree's file there, not the moved tree's.
#[test]
fn checkout_through_a_moved_directory() {
    let mut fx = Fixture::new();
    let base = base_tree(&mut fx);
    let (mut m, _) = fx.model(&base);
    let src = fx.at(&mut m, "src").unwrap();
    fx.run(&mut m, |m| {
        m.rename(ROOT, name("src"), ROOT, name("lib"), 0)
    })
    .unwrap();
    assert_eq!(fx.at(&mut m, "lib"), Some(src));
    let lib = |a: &'static [u8]| -> Entry<'static> {
        Entry::Dir(vec![
            ("a.rs", Entry::File(a)),
            ("b.rs", Entry::File(b"fn b() {}\n")),
            (
                "deep",
                Entry::Dir(vec![("c.rs", Entry::File(b"fn c() {}\n"))]),
            ),
        ])
    };
    let top = |l: Entry<'static>| -> Vec<(&'static str, Entry<'static>)> {
        vec![
            ("README", Entry::File(b"readme\n")),
            ("run.sh", Entry::Exec(b"#!/bin/sh\n")),
            ("link", Entry::Link("README")),
            ("lib", l),
            (
                "docs",
                Entry::Dir(vec![("guide.md", Entry::File(b"# guide\n"))]),
            ),
        ]
    };
    let recorded = fx.tree(top(lib(b"fn a() {}\n")));
    let new = fx.tree(top(lib(b"fn a2() {}\n")));
    checkout(&fx, &mut m, &recorded, &new);
    assert_eq!(fx.read(&mut m, "lib/a.rs").unwrap(), b"fn a2() {}\n");
    assert_eq!(fx.read(&mut m, "lib/deep/c.rs").unwrap(), b"fn c() {}\n");
    assert_eq!(fx.at(&mut m, "src"), None);
}

// A conflict arrives materialized: a written file, marked so a snapshot keeps the conflict until
// it is edited.
#[test]
fn checkout_conflicts() {
    let mut fx = Fixture::new();
    let base = base_tree(&mut fx);
    let (mut m, _) = fx.model(&base);
    let text = b"<<<<<<< conflict\n%%%%%%%\n>>>>>>>\n".to_vec();
    fx.run(&mut m, |m| {
        m.check_out(
            resolved_terms(base.clone()),
            resolved_terms(base.clone()),
            &[crate::model::Conflict {
                path: path("src/a.rs"),
                contents: text.clone(),
                executable: false,
                marker_len: 7,
            }],
        )
    })
    .unwrap();
    assert_eq!(fx.read(&mut m, "src/a.rs").unwrap(), text);
    let listing = fx.run(&mut m, |m| m.list_dir(&path("src"))).unwrap();
    let e = listing.entries.iter().find(|e| e.name == b"a.rs").unwrap();
    assert!(e.checkout_conflict);
    assert_eq!(e.conflict_marker_len, 7);
    fx.write(&mut m, "src/a.rs", b"resolved\n");
    let listing = fx.run(&mut m, |m| m.list_dir(&path("src"))).unwrap();
    assert!(
        !listing
            .entries
            .iter()
            .find(|e| e.name == b"a.rs")
            .unwrap()
            .checkout_conflict
    );
}

// Everything survives a reload from the records: contents, whiteouts, moves, modes, and inode
// numbers.
#[test]
fn reloads() {
    let mut fx = Fixture::new();
    let base = base_tree(&mut fx);
    let (mut m, log) = fx.model(&base);
    fx.write(&mut m, "src/a.rs", b"edited\n");
    let src = fx.at(&mut m, "src").unwrap();
    fx.run(&mut m, |m| m.unlink(src, name("b.rs"))).unwrap();
    fx.run(&mut m, |m| {
        m.rename(src, name("deep"), ROOT, name("moved"), 0)
    })
    .unwrap();
    let run = fx.at(&mut m, "run.sh").unwrap();
    fx.run(&mut m, |m| {
        m.setattr(
            run,
            &okfs_fuse::SetAttr {
                mode: Some(0o700),
                ..Default::default()
            },
        )
    })
    .unwrap();
    let docs = fx.at(&mut m, "docs").unwrap();
    let a = fx.at(&mut m, "src/a.rs").unwrap();
    let overlay = m.overlay_path(0).parent().unwrap().to_owned();
    let records = log.0.lock().unwrap().clone();
    for (fresh, records) in [(false, records.clone()), (true, m.records())] {
        let mut m2 = Model::load(
            records,
            overlay.clone(),
            b"/state/jj".to_vec(),
            Box::new(MemLog::default()),
            crate::model::now,
            fresh,
        )
        .unwrap();
        assert_eq!(fx.read(&mut m2, "src/a.rs").unwrap(), b"edited\n");
        assert_eq!(fx.at(&mut m2, "src/a.rs"), Some(a));
        assert_eq!(fx.at(&mut m2, "src/b.rs"), None);
        assert_eq!(fx.read(&mut m2, "moved/c.rs").unwrap(), b"fn c() {}\n");
        assert_eq!(fx.at(&mut m2, "docs"), Some(docs));
        let run2 = fx.at(&mut m2, "run.sh").unwrap();
        assert_eq!(
            fx.run(&mut m2, |m| m.attr(run2)).unwrap().mode & 0o777,
            0o700
        );
        assert_eq!(
            fx.names(&mut m2, ""),
            [".jj", "README", "docs", "link", "moved", "run.sh", "src"]
        );
    }
}

// ACLs keep their semantics: an access ACL set on a base file pins it and sets its mode (an
// executable bit jj records), a chmod keeps the ACL in step, only a directory takes a default ACL,
// what is made under one inherits it, and an ACL once kept verbatim is reconciled on a reload.
#[test]
fn acls() {
    let mut fx = Fixture::new();
    let base = base_tree(&mut fx);
    let (mut m, _) = fx.model(&base);
    let access = name(acl::ACCESS);
    let a = fx.at(&mut m, "src/a.rs").unwrap();
    let mode = |m: &mut Model, ino| fx.run(m, |m| m.attr(ino)).unwrap().mode & 0o7777;
    fx.run(&mut m, |m| {
        m.setxattr(a, access, &minimal(7, 5, 5), 0, false)
    })
    .unwrap();
    assert_eq!(mode(&mut m, a), 0o755);
    assert_eq!(
        fx.run(&mut m, |m| m.getxattr(a, access)),
        Err(libc::ENODATA)
    );
    let listing = fx.run(&mut m, |m| m.list_dir(&path("src"))).unwrap();
    let e = listing.entries.iter().find(|e| e.name == b"a.rs").unwrap();
    assert!(e.value.as_ref().unwrap().executable);
    let e = extended(6, 4, 4, 4, 0);
    fx.run(&mut m, |m| m.setxattr(a, access, &e, 0, false))
        .unwrap();
    assert_eq!(mode(&mut m, a), 0o640);
    assert_eq!(fx.run(&mut m, |m| m.getxattr(a, access)), Ok(e));
    fx.run(&mut m, |m| {
        m.setattr(
            a,
            &okfs_fuse::SetAttr {
                mode: Some(0o750),
                ..Default::default()
            },
        )
    })
    .unwrap();
    assert_eq!(
        fx.run(&mut m, |m| m.getxattr(a, access)),
        Ok(extended(7, 4, 4, 5, 0))
    );
    assert_eq!(
        fx.run(&mut m, |m| m.setxattr(
            a,
            name(acl::DEFAULT),
            &minimal(7, 5, 5),
            0,
            false
        )),
        Err(libc::EACCES)
    );

    let src = fx.at(&mut m, "src").unwrap();
    let d = extended(7, 7, 5, 7, 5);
    fx.run(&mut m, |m| {
        m.setxattr(src, name(acl::DEFAULT), &d, 0, false)
    })
    .unwrap();
    let f = fx
        .run(&mut m, |m| {
            m.create_as(src, name("new.rs"), Kind::File, 0o666, 0o077)
        })
        .unwrap();
    assert_eq!(mode(&mut m, f), 0o664);
    assert_eq!(
        fx.run(&mut m, |m| m.getxattr(f, access)),
        Ok(extended(6, 7, 5, 6, 4))
    );
    let sub = fx
        .run(&mut m, |m| {
            m.create_as(src, name("sub"), Kind::Dir, 0o777, 0o077)
        })
        .unwrap();
    assert_eq!(mode(&mut m, sub), 0o775);
    assert_eq!(
        fx.run(&mut m, |m| m.getxattr(sub, name(acl::DEFAULT))),
        Ok(d)
    );
    let plain = fx
        .run(&mut m, |m| {
            m.create_as(ROOT, name("plain"), Kind::File, 0o666, 0o077)
        })
        .unwrap();
    assert_eq!(mode(&mut m, plain), 0o600);

    // new.rs as okfs kept it before: an ACL from before a chmod +x it did not follow.
    let mut records = m.records();
    for r in &mut records {
        if let Some(pb::record::Record::Inode(i)) = &mut r.record
            && i.ino == f
        {
            i.mode = 0o755;
            i.xattrs = vec![pb::Xattr {
                name: acl::ACCESS.as_bytes().to_vec(),
                value: minimal(6, 4, 4),
            }];
        }
    }
    let overlay = m.overlay_path(0).parent().unwrap().to_owned();
    let mut m2 = Model::load(
        records,
        overlay,
        b"/state/jj".to_vec(),
        Box::new(MemLog::default()),
        crate::model::now,
        true,
    )
    .unwrap();
    assert_eq!(mode(&mut m2, f), 0o755);
    assert_eq!(
        fx.run(&mut m2, |m| m.getxattr(f, access)),
        Err(libc::ENODATA)
    );
    assert_eq!(
        fx.run(&mut m2, |m| m.getxattr(a, access)),
        Ok(extended(7, 4, 4, 5, 0))
    );
}

// Sparse patterns hide what they exclude from the base, but never what was written.
#[test]
fn sparse() {
    let mut fx = Fixture::new();
    let base = base_tree(&mut fx);
    let (mut m, _) = fx.model(&base);
    fx.write(&mut m, "notes.txt", b"mine\n");
    fx.run(&mut m, |m| m.set_sparse(vec![path("src/deep")]))
        .unwrap();
    assert_eq!(fx.names(&mut m, ""), [".jj", "notes.txt", "src"]);
    assert_eq!(fx.names(&mut m, "src"), ["deep"]);
    assert_eq!(fx.read(&mut m, "src/deep/c.rs").unwrap(), b"fn c() {}\n");
    fx.run(&mut m, |m| m.set_sparse(vec![RepoPathBuf::root()]))
        .unwrap();
    assert_eq!(fx.names(&mut m, "src"), ["a.rs", "b.rs", "deep"]);
}

// A base whose root is a conflict of trees lists the merged directory: entries the sides agree
// on, and a directory whose sides are all trees.
#[test]
fn merged_base() {
    let mut fx = Fixture::new();
    let parent = fx.tree(vec![
        ("a", Entry::File(b"a\n")),
        ("d", Entry::Dir(vec![("x", Entry::File(b"x\n"))])),
    ]);
    let left = fx.tree(vec![
        ("a", Entry::File(b"a\n")),
        (
            "d",
            Entry::Dir(vec![("x", Entry::File(b"x\n")), ("l", Entry::File(b"l\n"))]),
        ),
    ]);
    let right = fx.tree(vec![
        ("a", Entry::File(b"a\n")),
        (
            "d",
            Entry::Dir(vec![("x", Entry::File(b"x\n")), ("r", Entry::File(b"r\n"))]),
        ),
    ]);
    let terms: Terms = Merge::from_vec(vec![Some(left), Some(parent), Some(right)]);
    let dir = fx.dir.as_ref().unwrap().path().join("merged");
    let mut m = Model::new(
        terms,
        dir,
        b"/j".to_vec(),
        Box::new(MemLog::default()),
        crate::model::now,
    )
    .unwrap();
    assert_eq!(fx.names(&mut m, ""), [".jj", "a", "d"]);
    assert_eq!(fx.names(&mut m, "d"), ["l", "r", "x"]);
}

// A checkout costs what the workspace holds, not the size of the change: a fresh workspace moved
// to a tree of 30,000 files reads only the root (all the kernel has looked into), and the files
// are there to read afterwards.
#[test]
fn a_large_checkout_reads_only_what_is_looked_at() {
    let mut fx = Fixture::new();
    let empty = fx.tree(Vec::new());
    let contents: Vec<Vec<u8>> = (0..30_000)
        .map(|i| format!("file {i}\n").into_bytes())
        .collect();
    let mut dirs = Vec::new();
    for d in 0..300 {
        let files: Vec<(String, usize)> = (0..100)
            .map(|f| (format!("f{f:03}"), d * 100 + f))
            .collect();
        dirs.push((format!("d{d:03}"), files));
    }
    let entries: Vec<(&str, Entry<'_>)> = dirs
        .iter()
        .map(|(d, files)| {
            (
                d.as_str(),
                Entry::Dir(
                    files
                        .iter()
                        .map(|(f, i)| (f.as_str(), Entry::File(&contents[*i])))
                        .collect(),
                ),
            )
        })
        .collect();
    let big = fx.tree(entries);
    let (mut m, _) = fx.model(&empty);
    let before = fx.trees_fetched.load(std::sync::atomic::Ordering::Relaxed);
    let started = std::time::Instant::now();
    let (skipped, _) = checkout(&fx, &mut m, &empty, &big);
    assert!(skipped.is_empty());
    // A bound for a pathological checkout, not a benchmark: a loaded CI machine passes it. That the
    // checkout fetches no tree per file is checked below.
    assert!(
        started.elapsed() < std::time::Duration::from_secs(30),
        "{:?}",
        started.elapsed()
    );
    assert!(
        fx.trees_fetched.load(std::sync::atomic::Ordering::Relaxed) - before <= 2,
        "{} trees read",
        fx.trees_fetched.load(std::sync::atomic::Ordering::Relaxed) - before
    );
    assert_eq!(fx.names(&mut m, "").len(), 301);
    assert_eq!(fx.read(&mut m, "d123/f045").unwrap(), b"file 12345\n");
    // Back to the empty tree, with one directory looked into: only what was looked at is read.
    let before = fx.trees_fetched.load(std::sync::atomic::Ordering::Relaxed);
    checkout(&fx, &mut m, &big, &empty);
    assert!(
        fx.trees_fetched.load(std::sync::atomic::Ordering::Relaxed) - before <= 3,
        "{} trees read",
        fx.trees_fetched.load(std::sync::atomic::Ordering::Relaxed) - before
    );
    assert_eq!(fx.names(&mut m, ""), [".jj"]);
}

// A presentation (docs/okfs.md, "ok's roles") shows no `.jj`, and a file a service puts
// at its root beside the commit's — replacing the commit's own of that name until it is dropped —
// survives nothing but its drop: a checkout keeps it, as an untracked file.
#[test]
fn a_presentation_shows_put_files_and_no_jj() {
    let mut fx = Fixture::new();
    let one = fx.tree(vec![
        ("a.txt", Entry::File(b"a\n")),
        ("ctx.json", Entry::File(b"the commit's\n")),
    ]);
    let two = fx.tree(vec![("b.txt", Entry::File(b"b\n"))]);
    let mut m = fx.presentation(&one);
    assert_eq!(fx.names(&mut m, ""), ["a.txt", "ctx.json"]);
    assert!(fx.at(&mut m, ".jj").is_none());

    fx.run(&mut m, |m| {
        m.put_file(std::ffi::OsStr::new("ctx.json"), b"the job's\n")
    })
    .unwrap();
    fx.run(&mut m, |m| {
        m.put_file(std::ffi::OsStr::new("new.json"), b"{}\n")
    })
    .unwrap();
    assert_eq!(fx.read(&mut m, "ctx.json").unwrap(), b"the job's\n");
    assert_eq!(fx.names(&mut m, ""), ["a.txt", "ctx.json", "new.json"]);

    // Dropped, the commit's own shows again; a name the commit lacks is gone.
    fx.run(&mut m, |m| m.drop_file(std::ffi::OsStr::new("ctx.json")))
        .unwrap();
    fx.run(&mut m, |m| m.drop_file(std::ffi::OsStr::new("new.json")))
        .unwrap();
    assert_eq!(fx.read(&mut m, "ctx.json").unwrap(), b"the commit's\n");
    assert_eq!(fx.names(&mut m, ""), ["a.txt", "ctx.json"]);

    // Moved to another commit, it shows that commit's tree.
    checkout(&fx, &mut m, &one, &two);
    assert_eq!(fx.names(&mut m, ""), ["b.txt"]);
    assert_eq!(fx.read(&mut m, "b.txt").unwrap(), b"b\n");
}

// Checking out a commit whose tree matches what was snapshotted (e.g. `jj sync` after a CL lands
// or `jj new`) drops verified matching overlay files, symlinks, and redundant whiteouts, demotes
// clean directories back to Content::Derived (including across WAL reload), and preserves files
// with post-snapshot writes or restrictive permissions.
#[test]
fn reconcile_demotes_clean_overlay_trees() {
    use jj_lib::backend::Tree as BackendTree;
    use jj_lib::backend::TreeValue;
    use jj_lib::repo_path::RepoPathComponent;
    use jj_lib::repo_path::RepoPathComponentBuf;

    let mut fx = Fixture::new();
    let base = fx.tree(vec![
        (
            "docs",
            Entry::Dir(vec![
                ("keep.md", Entry::File(b"keep\n")),
                ("drop.md", Entry::File(b"drop\n")),
            ]),
        ),
        (
            "src",
            Entry::Dir(vec![(
                "deep",
                Entry::Dir(vec![("c.rs", Entry::File(b"old\n"))]),
            )]),
        ),
    ]);
    let (mut m, _) = fx.model(&base);

    let src_ino = fx.at(&mut m, "src").unwrap();
    let deep_ino = fx.at(&mut m, "src/deep").unwrap();
    let docs_ino = fx.at(&mut m, "docs").unwrap();
    m.lookup_count(src_ino).unwrap();
    m.lookup_count(deep_ino).unwrap();
    m.lookup_count(docs_ino).unwrap();

    fx.run(&mut m, |m| m.unlink(docs_ino, name("drop.md")))
        .unwrap();
    fx.write(&mut m, "src/deep/c.rs", b"updated\n");
    let pkg_ino = fx
        .run(&mut m, |m| {
            m.create(ROOT, name("pkg"), Kind::Dir, 0o755, b"")
        })
        .unwrap();
    let sub_ino = fx
        .run(&mut m, |m| {
            m.create(pkg_ino, name("sub"), Kind::Dir, 0o755, b"")
        })
        .unwrap();
    fx.write(&mut m, "pkg/sub/file.txt", b"hello\n");
    fx.run(&mut m, |m| {
        m.create(sub_ino, name("sym"), Kind::Symlink, 0o777, b"file.txt")
    })
    .unwrap();
    fx.run(&mut m, |m| {
        m.create(sub_ino, name("sym_hash"), Kind::Symlink, 0o777, b"file.txt")
    })
    .unwrap();
    m.forget(sub_ino, 1);
    m.forget(pkg_ino, 1);

    let keep_dir = fx
        .run(&mut m, |m| {
            m.create(ROOT, name("keep"), Kind::Dir, 0o755, b"")
        })
        .unwrap();
    let sec_ino = fx
        .run(&mut m, |m| {
            m.create(keep_dir, name("secret"), Kind::File, 0o600, b"")
        })
        .unwrap();
    fx.run(&mut m, |m| m.write(sec_ino, 0, b"sec\n")).unwrap();
    let dirty_dir = fx
        .run(&mut m, |m| {
            m.create(ROOT, name("dirty"), Kind::Dir, 0o755, b"")
        })
        .unwrap();
    let dirty_ino = fx
        .run(&mut m, |m| {
            m.create(dirty_dir, name("f"), Kind::File, 0o644, b"")
        })
        .unwrap();
    fx.run(&mut m, |m| m.write(dirty_ino, 0, b"v1\n")).unwrap();

    let committed = fx.tree(vec![
        (
            "docs",
            Entry::Dir(vec![("keep.md", Entry::File(b"keep\n"))]),
        ),
        (
            "src",
            Entry::Dir(vec![(
                "deep",
                Entry::Dir(vec![("c.rs", Entry::File(b"updated\n"))]),
            )]),
        ),
        (
            "pkg",
            Entry::Dir(vec![(
                "sub",
                Entry::Dir(vec![
                    ("file.txt", Entry::File(b"hello\n")),
                    ("sym", Entry::Link("file.txt")),
                ]),
            )]),
        ),
        ("keep", Entry::Dir(vec![("secret", Entry::File(b"sec\n"))])),
        ("dirty", Entry::Dir(vec![("f", Entry::File(b"v1\n"))])),
    ]);
    let child_tree = |parent: &TreeId, n: &str| -> TreeId {
        match fx.trees[parent].value(RepoPathComponent::new(n).unwrap()) {
            Some(TreeValue::Tree(id)) => id.clone(),
            other => panic!("expected tree at {n}, got {other:?}"),
        }
    };
    let src_id = child_tree(&committed, "src");
    let deep_id = child_tree(&src_id, "deep");
    let pkg_id = child_tree(&committed, "pkg");
    let sub_id = child_tree(&pkg_id, "sub");
    let keep_id = child_tree(&committed, "keep");
    let dirty_id = child_tree(&committed, "dirty");

    {
        let real_sid = ok_store::symlink_id("file.txt");
        fx.symlinks.insert(real_sid.clone(), b"file.txt".to_vec());
        let mut entries: Vec<(RepoPathComponentBuf, TreeValue)> = fx.trees[&sub_id]
            .entries()
            .map(|e| (e.name().to_owned(), e.value().clone()))
            .collect();
        entries.push((
            RepoPathComponentBuf::new("sym_hash").unwrap(),
            TreeValue::Symlink(real_sid),
        ));
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        fx.trees.insert(
            sub_id.clone(),
            std::sync::Arc::new(BackendTree::from_sorted_entries(entries)),
        );
    }

    let child_file = |parent: &TreeId, n: &str| -> jj_lib::backend::FileId {
        match fx.trees[parent].value(RepoPathComponent::new(n).unwrap()) {
            Some(TreeValue::File { id, .. }) => id.clone(),
            other => panic!("expected file at {n}, got {other:?}"),
        }
    };
    let remember_entry = |m: &mut Model, dir: &str, fname: &str, tree: &TreeId| {
        let listing = fx.run(m, |m| m.list_dir(&path(dir))).unwrap();
        let e = listing
            .entries
            .iter()
            .find(|e| e.name == fname.as_bytes())
            .unwrap();
        m.remember(e.ino, e.version, child_file(tree, fname));
    };
    remember_entry(&mut m, "src/deep", "c.rs", &deep_id);
    remember_entry(&mut m, "pkg/sub", "file.txt", &sub_id);
    remember_entry(&mut m, "keep", "secret", &keep_id);
    remember_entry(&mut m, "dirty", "f", &dirty_id);
    if let Some(TreeValue::Symlink(sid)) =
        fx.trees[&sub_id].value(RepoPathComponent::new("sym").unwrap())
    {
        m.cache.symlinks.insert(sid.clone(), b"file.txt".to_vec());
    }

    fx.run(&mut m, |m| m.write(dirty_ino, 0, b"v2-uncommitted\n"))
        .unwrap();

    let (skipped, _) = checkout(&fx, &mut m, &committed, &committed);
    assert!(skipped.is_empty());

    for p in ["docs", "src", "src/deep", "pkg", "pkg/sub"] {
        let listing = fx.run(&mut m, |m| m.list_dir(&path(p))).unwrap();
        assert!(
            !listing.materialized,
            "{p} should be demoted out of overlay"
        );
        assert!(
            listing.entries.is_empty(),
            "{p} should have no overlay slots"
        );
    }
    assert_eq!(fx.at(&mut m, "src"), Some(src_ino));
    assert_eq!(fx.at(&mut m, "src/deep"), Some(deep_ino));
    assert_eq!(fx.at(&mut m, "docs"), Some(docs_ino));
    assert_ne!(fx.at(&mut m, "pkg"), Some(pkg_ino));
    assert_eq!(fx.read(&mut m, "src/deep/c.rs").unwrap(), b"updated\n");
    assert_eq!(fx.read(&mut m, "pkg/sub/file.txt").unwrap(), b"hello\n");
    let sym = fx.at(&mut m, "pkg/sub/sym").unwrap();
    assert_eq!(fx.run(&mut m, |m| m.readlink(sym)).unwrap(), b"file.txt");
    let sym_hash = fx.at(&mut m, "pkg/sub/sym_hash").unwrap();
    assert_eq!(
        fx.run(&mut m, |m| m.readlink(sym_hash)).unwrap(),
        b"file.txt"
    );

    assert!(
        fx.run(&mut m, |m| m.list_dir(&path("keep")))
            .unwrap()
            .materialized
    );
    assert_eq!(
        fx.run(&mut m, |m| m.attr(sec_ino)).unwrap().mode & 0o777,
        0o600
    );
    assert!(
        fx.run(&mut m, |m| m.list_dir(&path("dirty")))
            .unwrap()
            .materialized
    );
    assert_eq!(fx.read(&mut m, "dirty/f").unwrap(), b"v2-uncommitted\n");

    let overlay = m.overlay_path(0).parent().unwrap().to_owned();
    let mut m2 = Model::load(
        m.records(),
        overlay,
        b"/state/jj".to_vec(),
        Box::new(MemLog::default()),
        crate::model::now,
        true,
    )
    .unwrap();
    assert!(
        !fx.run(&mut m2, |m| m.list_dir(&path("pkg/sub")))
            .unwrap()
            .materialized
    );
    assert!(
        !fx.run(&mut m2, |m| m.list_dir(&path("src/deep")))
            .unwrap()
            .materialized
    );
    assert_eq!(fx.read(&mut m2, "dirty/f").unwrap(), b"v2-uncommitted\n");
}

#[test]
fn forget_reclaims_clean_derived_inodes_and_empty_ancestors() {
    let mut fx = Fixture::new();
    let base = fx.tree(vec![
        (
            "a",
            Entry::Dir(vec![(
                "b",
                Entry::Dir(vec![
                    ("one.txt", Entry::File(b"one")),
                    ("two.txt", Entry::File(b"two")),
                ]),
            )]),
        ),
        ("dirty", Entry::Dir(vec![("f.txt", Entry::File(b"orig"))])),
    ]);
    let (mut m, _) = fx.model(&base);
    let baseline = m.inode_count(); // ROOT + JJ

    let a_ino = fx
        .run(&mut m, |m| m.lookup(ROOT, name("a"), true))
        .unwrap()
        .unwrap();
    let b_ino = fx
        .run(&mut m, |m| m.lookup(a_ino, name("b"), true))
        .unwrap()
        .unwrap();
    let one_ino = fx
        .run(&mut m, |m| m.lookup(b_ino, name("one.txt"), true))
        .unwrap()
        .unwrap();
    let two_ino = fx
        .run(&mut m, |m| m.lookup(b_ino, name("two.txt"), true))
        .unwrap()
        .unwrap();
    assert_eq!(m.inode_count(), baseline + 4);

    // Forgetting directories while children remain loaded keeps ancestors alive.
    m.forget(a_ino, 1);
    m.forget(b_ino, 1);
    assert_eq!(m.inode_count(), baseline + 4);

    // Forgetting one.txt reclaims only one.txt because two.txt is still loaded under b.
    m.forget(one_ino, 1);
    assert_eq!(m.inode_count(), baseline + 3);

    // Forgetting two.txt reclaims two.txt, b, and a recursively.
    m.forget(two_ino, 1);
    assert_eq!(m.inode_count(), baseline);

    // Re-looking up the reclaimed path succeeds cleanly.
    assert_eq!(fx.read(&mut m, "a/b/one.txt").unwrap(), b"one");

    // Materialized / modified inodes are never reclaimed on forget.
    fx.write(&mut m, "dirty/f.txt", b"edited");
    let dirty_dir = fx.at(&mut m, "dirty").unwrap();
    let dirty_f = fx.at(&mut m, "dirty/f.txt").unwrap();
    m.lookup_count(dirty_dir).unwrap();
    m.lookup_count(dirty_f).unwrap();
    m.forget(dirty_f, 1);
    m.forget(dirty_dir, 1);
    assert_eq!(fx.read(&mut m, "dirty/f.txt").unwrap(), b"edited");
}

#[test]
fn bounded_model_caches_evict_past_capacity() {
    let mut fx = Fixture::new();
    let mut dirs = Vec::new();
    for i in 0..40u32 {
        let dir_name: &'static str = Box::leak(format!("d{i:02}").into_boxed_str());
        let file_name: &'static str = Box::leak(format!("f{i:02}.txt").into_boxed_str());
        let body: &'static [u8] = Box::leak(format!("body-{i}").into_bytes().into_boxed_slice());
        dirs.push((dir_name, Entry::Dir(vec![(file_name, Entry::File(body))])));
    }
    let base = fx.tree(dirs);
    let (mut m, _) = fx.model(&base);
    m.cache.trees.set_cap(8);
    m.cache.set_listings_cap(8);
    m.cache.sizes.set_cap(8);
    m.set_base_dirs_cap(8);

    for i in 0..40u32 {
        let p = format!("d{i:02}/f{i:02}.txt");
        let ino = fx.at(&mut m, &p).unwrap();
        let attr = fx.run(&mut m, |m| m.attr(ino)).unwrap();
        assert_eq!(attr.size, format!("body-{i}").len() as u64);
    }
    assert!(m.cache.trees.len() <= 8);
    assert!(m.cache.listings_len() <= 8);
    assert!(m.cache.sizes.len() <= 8);
    assert!(m.base_dirs_len() <= 8);
    // Evicted entries re-fetch cleanly on demand.
    assert_eq!(fx.read(&mut m, "d00/f00.txt").unwrap(), b"body-0");
}
