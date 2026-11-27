
    /// Schema harness, appended to the `tests` module of the PREVIOUS release's
    /// `nodespaced-sync/src/sync_types.rs` by `scripts/check-previous-release.ts`. Two facts, as
    /// `COMPAT_SCHEMA {json}` lines: this release opens a database carrying what the next
    /// build declares at bind (`NEXT_BUILD_SCHEMA`) and reads a workspace at the wire level the
    /// next build needs as upgraded; and what this release itself declares is written to
    /// `PREVIOUS_RELEASE_SCHEMA_OUT` for the next build to open.
    #[tokio::test]
    async fn next_build_schema_against_this_release() {
        let fixture: Value = serde_json::from_str(
            &std::fs::read_to_string(std::env::var("NEXT_BUILD_SCHEMA").expect("NEXT_BUILD_SCHEMA")).unwrap(),
        )
        .unwrap();
        // A database as the next build leaves it, then opened here.
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        nodespace_core::schema::handle_create_schema(&ns, fixture["settings_schema"].clone())
            .await
            .unwrap();
        for entry in fixture["state_fields"].as_array().unwrap() {
            let field: SchemaField = serde_json::from_value(entry["field"].clone()).unwrap();
            nodespace_core::schema::declare_system_custom_fields(&ns, entry["schema"].as_str().unwrap(), vec![field])
                .await
                .unwrap();
        }
        crate::sync_settings::set_sync_enabled(&ns, true).await.unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("sync_state.json")).unwrap(),
        ));
        let opened = prepare_database(&ns, &state).await;
        let level = fixture["required_wire_level"].as_i64().unwrap();
        let standing = nodespace_sync::typed_wire::TypedWire::with_level(level).standing();
        println!(
            "COMPAT_SCHEMA {}",
            json!({
                "direction": "previous_opens_next",
                "opened": opened.is_ok(),
                "error": opened.as_ref().err().map(|e| e.to_string()),
                "wire_level_upgraded": format!("{standing:?}") == "Upgraded",
                "wire_level": level,
            })
        );

        // What this release leaves in a database, for the next build to open.
        let dir = tempfile::tempdir().unwrap();
        let ns = node_service(dir.path()).await;
        crate::sync_settings::set_sync_enabled(&ns, true).await.unwrap();
        let state = Arc::new(Mutex::new(
            SyncStateManager::load(dir.path().join("sync_state.json")).unwrap(),
        ));
        prepare_database(&ns, &state).await.unwrap();
        declare_state_fields(&ns).await.unwrap();
        let mut state_fields = Vec::new();
        for schema_id in ["collection"] {
            let schema = ns.get_schema_node(schema_id).await.unwrap().unwrap();
            for f in schema.custom_fields.iter().filter(|f| f.protection == SchemaProtectionLevel::System) {
                state_fields.push(json!({ "schema": schema_id, "field": f }));
            }
        }
        let settings = ns.get_schema_node("sync-database-settings").await.unwrap().unwrap();
        let fields: Vec<Value> = settings
            .fields
            .iter()
            .map(|f| json!({ "name": f.name, "type": f.field_type, "protection": f.protection, "indexed": f.indexed }))
            .collect();
        let out = json!({
            "state_fields": state_fields,
            "settings_schema": { "name": "sync-database-settings", "extends": fixture["settings_schema"]["extends"], "fields": fields },
            "required_wire_level": nodespace_sync::typed_wire::REQUIRED_LEVEL,
        });
        std::fs::write(
            std::env::var("PREVIOUS_RELEASE_SCHEMA_OUT").expect("PREVIOUS_RELEASE_SCHEMA_OUT"),
            serde_json::to_string_pretty(&out).unwrap(),
        )
        .unwrap();
    }
