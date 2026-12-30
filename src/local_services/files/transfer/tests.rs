use super::*;

fn transfer(dir: &Path, input: Value) -> Reply {
    let mut request = input;
    request["cwd"] = json!(dir);
    let req = Request::new(&request, request.get("contents").is_some());
    req.validate()?;
    let mut paths = ServerPaths::from_state_dir(dir.join("state"))
        .with_database_dir(Some(dir.join("database")));
    paths.live_backup_dir = Some(dir.join("live"));
    req.execute(&paths)
}

#[test]
fn binary_round_trip_preserves_exact_bytes_and_ignores_old_bom() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    fs::write(path.join("input"), [0, 255, 209, 11, 5]).unwrap();
    fs::write(path.join("output"), "\u{feff}previous").unwrap();
    let read = transfer(path, json!({"relativePath":"input","encoding":"base64"})).unwrap();
    assert_eq!(
        read,
        json!({"relativePath":"input","contents":"AP/RCwU=","byteLength":5,"truncated":false})
    );
    let result = transfer(
        path,
        json!({"relativePath":"output","contents":read["contents"],"encoding":"base64"}),
    )
    .unwrap();
    assert_eq!(result, json!({"relativePath":"output"}));
    assert_eq!(fs::read(path.join("output")).unwrap(), [0, 255, 209, 11, 5]);
    for contents in ["not base64", "AA", "%%%="] {
        let err = transfer(
            path,
            json!({"relativePath":"output","contents":contents,"encoding":"base64"}),
        )
        .unwrap_err();
        assert_eq!(err["failure"], "operation_failed");
        assert_eq!(err["cause"]["cause"]["name"], "SchemaError");
        assert_eq!(fs::read(path.join("output")).unwrap(), [0, 255, 209, 11, 5]);
    }
    transfer(
        path,
        json!({"relativePath":"output","contents":"","encoding":"base64"}),
    )
    .unwrap();
    assert!(fs::read(path.join("output")).unwrap().is_empty());
}

#[test]
fn text_rejects_binary_and_round_trips_bom_and_utf16_revisions() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("doc");
    for bytes in [b"x\0".as_slice(), b"\xff"] {
        fs::write(&path, bytes).unwrap();
        let err = transfer(dir.path(), json!({"relativePath":"doc"})).unwrap_err();
        assert_eq!(err["failure"], "binary_file");
        assert_eq!(err["cause"]["name"], "WorkspaceBinaryFileError");
    }
    fs::write(&path, "\u{feff}💎").unwrap();
    let r = transfer(dir.path(), json!({"relativePath":"doc"})).unwrap();
    assert_eq!(r["contents"], "💎");
    assert_eq!(r["byteLength"], 7);
    assert!(revision("💎").starts_with("2:"));
    transfer(
        dir.path(),
        json!({"relativePath":"doc","contents":"after","ifRevisions":[revision("💎")]}),
    )
    .unwrap();
    assert_eq!(fs::read_to_string(&path).unwrap(), "\u{feff}after");
}

#[test]
fn read_limit_is_in_raw_bytes_and_incomplete_utf8_is_dropped_only_when_truncated() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("large");
    let mut bytes = vec![b'a'; READ_LIMIT as usize - 1];
    bytes.extend_from_slice("世".as_bytes());
    fs::write(&path, &bytes).unwrap();
    let text = transfer(dir.path(), json!({"relativePath":"large"})).unwrap();
    assert_eq!(
        text["contents"].as_str().unwrap().len(),
        READ_LIMIT as usize - 1
    );
    let encoded = transfer(
        dir.path(),
        json!({"relativePath":"large","encoding":"base64"}),
    )
    .unwrap();
    assert_eq!(encoded["byteLength"], bytes.len());
    assert_eq!(encoded["truncated"], true);
    let raw = general_purpose::STANDARD
        .decode(encoded["contents"].as_str().unwrap())
        .unwrap();
    assert_eq!(raw, bytes[..READ_LIMIT as usize]);
    fs::write(&path, raw).unwrap();
    assert_eq!(
        transfer(dir.path(), json!({"relativePath":"large"})).unwrap_err()["failure"],
        "binary_file"
    );
}

#[test]
fn compare_the_encoded_contents_and_allow_only_identical_retries() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let write = json!({"relativePath":"data","encoding":"base64","contents":"AP8=","ifRevisions":[revision("AA==")]});
    assert_eq!(
        transfer(path, write.clone()).unwrap_err()["failure"],
        "changed_on_disk"
    );
    fs::write(path.join("data"), [0]).unwrap();
    transfer(path, write.clone()).unwrap();
    transfer(path, write.clone()).unwrap();
    fs::write(path.join("data"), [1]).unwrap();
    assert_eq!(
        transfer(path, write).unwrap_err()["failure"],
        "changed_on_disk"
    );
    assert_eq!(fs::read(path.join("data")).unwrap(), [1]);
}

#[test]
fn protects_internal_state_git_paths_and_missing_optional_files() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    for name in [
        "state/secrets/a",
        "state/state.sqlite-wal",
        "database/data.sqlite",
        "database/ferrum-private.sqlite-shm",
        "state/backups/statev2-before-migration-133-to-185.sqlite",
        "state/backups/live/statev2.sqlite-wal",
        "live/ferrum-private.sqlite.partial",
    ] {
        let file = path.join(name);
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(&file, b"private").unwrap();
        let err = transfer(path, json!({"relativePath":file,"encoding":"base64"})).unwrap_err();
        assert_eq!(err["failure"], "workspace_path_outside_root");
    }
    for name in [
        "../outside",
        "dir/.git/config",
        "dir/GIT~1/hooks/pre-commit",
    ] {
        let err = transfer(
            path,
            json!({"relativePath":name,"contents":"AA==","encoding":"base64"}),
        )
        .unwrap_err();
        assert!(matches!(
            err["failure"].as_str(),
            Some("workspace_path_outside_root" | "resolved_path_outside_root")
        ));
    }
    let absent = transfer(
        path,
        json!({"relativePath":"nested/absent","encoding":"base64","allowMissing":true}),
    )
    .unwrap();
    assert_eq!(absent["exists"], false);
    assert_eq!(absent["byteLength"], 0);
}

#[cfg(unix)]
#[test]
fn links_cannot_grant_write_access_or_create_files_outside_the_workspace() {
    use std::os::unix::fs::symlink;
    let dir = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    fs::write(outside.path().join("note"), "abc").unwrap();
    symlink(outside.path(), dir.path().join("link")).unwrap();
    symlink(outside.path().join("absent"), dir.path().join("dangling")).unwrap();
    let read = transfer(
        dir.path(),
        json!({"relativePath":"link/note","encoding":"base64"}),
    )
    .unwrap();
    assert_eq!(read["readOnly"], true);
    for name in ["link/note", "link/absent", "dangling"] {
        assert!(transfer(
            dir.path(),
            json!({"relativePath":name,"contents":"QQ==","encoding":"base64"})
        )
        .is_err());
    }
    assert_eq!(fs::read(outside.path().join("note")).unwrap(), b"abc");
    assert!(!outside.path().join("absent").exists());
}

#[tokio::test]
async fn project_rpc_authorizes_writes_and_uses_the_workspace_codec() {
    use crate::{rpc::dispatch, rpc_protocol::Reply};
    let dir = tempfile::tempdir().unwrap();
    let state = crate::AppState::new(dir.path(), Vec::new()).await.unwrap();
    let outside = tempfile::tempdir().unwrap();
    let mut write = json!({"cwd":outside.path(),"relativePath":"nested/file","encoding":"base64","contents":"AP8="});
    let Reply::Failure(err) = dispatch(&state, "projects.writeFile", &write).await else {
        panic!("write to unknown root must fail")
    };
    assert_eq!(err["error"]["cause"]["name"], "UnknownWorkspaceError");
    assert!(!outside.path().join("nested").exists());
    assert!(matches!(
        dispatch(&state, "projects.ensureScratch", &json!({})).await,
        Reply::Success(_)
    ));
    let root = state
        .store
        .read()
        .await
        .projects
        .values()
        .next()
        .unwrap()
        .path
        .clone();
    write["cwd"] = json!(root);
    assert!(matches!(
        dispatch(&state, "projects.writeFile", &write).await,
        Reply::Success(_)
    ));
    assert_eq!(
        fs::read(Path::new(&root).join("nested/file")).unwrap(),
        [0, 255]
    );
    let Reply::Success(read) = dispatch(&state, "projects.readFile", &write).await else {
        panic!("read transfer")
    };
    assert_eq!(read["contents"], "AP8=");
}

#[tokio::test]
async fn concurrent_edits_based_on_the_same_revision_cannot_both_win() {
    let dir = tempfile::tempdir().unwrap();
    let paths = ServerPaths::from_state_dir(dir.path().join("state"));
    let path = dir.path().join("doc");
    fs::write(&path, [0]).unwrap();
    let edit = |data| {
        json!({"cwd":dir.path(),"relativePath":"doc","encoding":"base64",
        "contents":data,"ifRevisions":[revision("AA==")]})
    };
    let first = edit("AQ==");
    let second = edit("Ag==");
    let (left, right) = tokio::join!(write_file(&first, &paths), write_file(&second, &paths));
    let (left, right) = (left.unwrap(), right.unwrap());
    assert_ne!(left.is_ok(), right.is_ok());
    let expected = if left.is_ok() { 1 } else { 2 };
    assert_eq!(fs::read(path).unwrap(), [expected]);
    assert_eq!(
        left.err().or_else(|| right.err()).unwrap()["failure"],
        "changed_on_disk"
    );
}
