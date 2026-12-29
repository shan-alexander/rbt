use super::*;

async fn json_regression_register(
    ctx: &SessionContext,
    root: &Path,
    scan_path: &str,
    extra: &str,
) -> Result<()> {
    let sql = format!(
        "---\nsource_format: json\nscan_path: \"{scan_path}\"\n{extra}---\n\
         SELECT * FROM {{{{ source('bronze', 'people') }}}}\n"
    );
    let mut dag = ModelDag::new();
    dag.add_model("stg_people", &sql, Materialization::Table, "")?;
    dag.build_graph()?;
    let cfg = crate::core::project::RbtProjectConfig::default();
    register_bronze_sources_for_dag(ctx, &dag, root, &mut HashSet::new(), &cfg).await?;
    Ok(())
}

fn invalid_json_listing_cases() -> Vec<(&'static str, Vec<u8>)> {
    vec![
        ("malformed", b"not json".to_vec()),
        ("jsonl", b"{\"id\":1}\n{\"id\":2}\n".to_vec()),
        ("whitespace", b" \n\t\r ".to_vec()),
        ("trailing", b"[{\"id\":1}] garbage".to_vec()),
        ("second_array", b"[{\"id\":1}] [{\"id\":2}]".to_vec()),
        ("trailing_comma", b"[{\"id\":1},]".to_vec()),
        ("object_comma", b"[{\"id\":1,}]".to_vec()),
        ("object", b"{\"id\":1}".to_vec()),
        ("scalar", b"42".to_vec()),
        ("truncated", b"[{\"id\":1}".to_vec()),
        (
            "invalid_utf8",
            vec![
                b'[', b'{', b'"', b'i', b'd', b'"', b':', b'"', 0xff, b'"', b'}', b']',
            ],
        ),
        ("surrogate", br#"[{"id":"\uD800"}]"#.to_vec()),
    ]
}

async fn assert_invalid_json_listing(
    ctx: &SessionContext,
    root: &Path,
    scan_path: &str,
    file_name: &str,
) -> Result<()> {
    for extra in ["", "on_missing: empty\ncolumns:\n  id: { dtype: int64 }\n"] {
        let table = TableReference::partial("bronze", "people");
        if ctx.table_exist(table.clone()).unwrap_or(false) {
            ctx.deregister_table(table)?;
        }
        let err = match json_regression_register(ctx, root, scan_path, extra).await {
            Ok(()) => anyhow::bail!("{scan_path} registered despite invalid JSON"),
            Err(e) => format!("{e:#}"),
        };
        assert!(err.contains("E_RBT_BRONZE_JSON"), "{scan_path}: {err}");
        assert!(err.contains(file_name), "{scan_path}: {err}");
        assert!(err.contains("stg_people"), "{scan_path}: {err}");
        assert!(
            !ctx.table_exist(TableReference::partial("bronze", "people"))
                .unwrap_or(false),
            "{scan_path}: invalid source was registered"
        );
        if err.contains("found a single object") {
            assert!(err.contains("expects an array"), "{err}");
        }
    }
    Ok(())
}

async fn json_regression_count(ctx: &SessionContext, root: &Path, scan: &str) -> Result<usize> {
    json_regression_register(ctx, root, scan, "").await?;
    let count = ctx.table("bronze.people").await?.count().await?;
    ctx.deregister_table(TableReference::partial("bronze", "people"))?;
    Ok(count)
}

#[tokio::test]
async fn local_json_listings_validate_every_file_before_registration() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    let ctx = SessionContext::new();
    for (name, body) in invalid_json_listing_cases() {
        write_bronze(root, &format!("{name}/a.json"), r#"[{"id":1}]"#)?;
        write_bronze(root, &format!("{name}/z-bad.json"), &body)?;
        write_bronze(root, &format!("{name}-hive/a.json"), r#"[{"id":1}]"#)?;
        write_bronze(root, &format!("{name}-hive/dt=1/z-bad.json"), &body)?;
        for scan in [
            format!("{name}/z-bad.json"),
            format!("{name}/"),
            format!("{name}-hive/"),
        ] {
            assert_invalid_json_listing(&ctx, root, &scan, "z-bad.json").await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn uri_json_listings_validate_every_file_before_registration() -> Result<()> {
    use datafusion::object_store::{memory::InMemory, path::Path as ObjectPath, ObjectStoreExt};
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    let store = Arc::new(InMemory::new());
    let ctx = SessionContext::new();
    let base = datafusion::datasource::listing::ListingTableUrl::parse("s3://bucket/")?;
    ctx.register_object_store(base.get_url(), store.clone());

    for (name, body) in invalid_json_listing_cases() {
        for (file, content) in [
            (format!("{name}/a.json"), br#"[{"id":1}]"#.to_vec()),
            (format!("{name}/z-bad.json"), body),
        ] {
            write_bronze(root, &file, &content)?;
            store.put(&ObjectPath::from(file), content.into()).await?;
        }
        for prefix in [
            format!("file://{}/", root.display()),
            "s3://bucket/".to_string(),
        ] {
            assert_invalid_json_listing(
                &ctx,
                root,
                &format!("{prefix}{name}/z-bad.json"),
                "z-bad.json",
            )
            .await?;
            assert_invalid_json_listing(&ctx, root, &format!("{prefix}{name}/"), "z-bad.json")
                .await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn json_listings_still_read_valid_arrays_and_skip_zero_byte_siblings() -> Result<()> {
    use datafusion::object_store::{memory::InMemory, path::Path as ObjectPath, ObjectStoreExt};
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    let store = Arc::new(InMemory::new());
    let ctx = SessionContext::new();
    let base = datafusion::datasource::listing::ListingTableUrl::parse("s3://bucket/")?;
    ctx.register_object_store(base.get_url(), store.clone());

    // Cross the local read buffer with a valid document containing nested values.
    let long = "x".repeat(70_000);
    let valid = format!(
        " \n[{{\"id\":1,\"s\":\"{long}\\n\\u00e9\",\"nested\":[1,2],\"child\":{{\"ok\":true,\"none\":null,\"n\":-2.5}}}},\
         {{\"id\":2}}]\n "
    );
    for (file, body) in [
        ("valid/a.json", valid.as_str()),
        ("valid/b.json", r#"[{"id":3}]"#),
        ("valid/zero.json", ""),
        ("valid/_log/ignored.json", "not json"),
        ("empty array/a.json", "[]"),
        ("upper/a.JSON", r#"[{"id":4}]"#),
    ] {
        write_bronze(root, file, body)?;
        store
            .put(&ObjectPath::from(file), body.as_bytes().to_vec().into())
            .await?;
    }
    for (scan, expected) in [
        ("valid/a.json", 2),
        ("valid/", 3),
        ("empty array/a.json", 0),
        ("empty array/", 0),
        ("upper/a.JSON", 1),
    ] {
        assert_eq!(
            json_regression_count(&ctx, root, scan).await?,
            expected,
            "{scan}"
        );
        let uri = datafusion::datasource::listing::ListingTableUrl::parse(
            root.join(scan).to_str().context("utf8 path")?,
        )?;
        let mut uri = uri.get_url().to_string();
        if scan.ends_with('/') && !uri.ends_with('/') {
            uri.push('/');
        }
        assert_eq!(
            json_regression_count(&ctx, root, &uri).await?,
            expected,
            "{uri}"
        );
    }
    assert_eq!(
        json_regression_count(&ctx, root, "s3://bucket/valid/").await?,
        3
    );
    assert_eq!(
        json_regression_count(&ctx, root, "s3://bucket/valid/a.json").await?,
        2
    );

    // The scanner keeps accepting a single top-level object, as the listing error says.
    write_bronze(root, "object.json", r#"{"id":1}"#)?;
    assert_eq!(
        count_rows(root, "json", "object.json", "force_scan: true\n").await?,
        1
    );
    Ok(())
}
