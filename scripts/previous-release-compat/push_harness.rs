    /// Compatibility harness, appended to the `tests` module of the PREVIOUS release's
    /// `src/push/supabase.rs` by `scripts/check-previous-release.ts`. For each edge case of
    /// `NEXT_BUILD_ROWS` it asks that release's push path whether it would send the edge, in
    /// both directions of the live push (a created or updated edge, and a removed one), and
    /// prints one `COMPAT_PUSH {json}` line per case: a release that does not know a kind never
    /// sends it (it builds no row, and neither a created, changed nor removed edge of the kind
    /// makes its live push connect anywhere), so a device on the previous release cannot push,
    /// or delete in the workspace, a kind its cloud would refuse.
    #[tokio::test]
    async fn next_build_edges_pushed_by_this_release() {
        let path = std::env::var("NEXT_BUILD_ROWS").expect("NEXT_BUILD_ROWS");
        let rows: Vec<serde_json::Value> =
            serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        for case in rows.iter().filter(|c| c["kind"].as_str() == Some("edge")) {
            let row = &case["row"];
            let event = RelationshipEvent {
                id: "r".into(),
                from_id: format!("node:{}", row["in_node"].as_str().unwrap()),
                to_id: format!("node:{}", row["out_node"].as_str().unwrap()),
                relationship_type: row["relationship_type"].as_str().unwrap().to_string(),
                properties: row["properties"].clone(),
            };
            // The previous release's live push, pointed at a port nothing listens on: a change it
            // would send fails to connect (an error), one it does not send returns Ok.
            let consumer = test_consumer_with_state(
                "http://127.0.0.1:9",
                no_fetch as fn(String) -> GateFut,
                None,
            );
            let upsert_attempted = consumer
                .handle_rel_upsert(event.clone(), None)
                .await
                .is_err();
            let delete_attempted = consumer
                .handle_rel_delete(&event.from_id, &event.to_id, &event.relationship_type, None)
                .await
                .is_err();
            let out = serde_json::json!({
                "case": case["label"],
                "kind": row["relationship_type"],
                "builds_a_row": pushable_edge_row(&event).is_some(),
                "upsert_attempted": upsert_attempted,
                "delete_attempted": delete_attempted,
            });
            println!("COMPAT_PUSH {out}");
        }
    }
