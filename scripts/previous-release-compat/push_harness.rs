    /// Compatibility harness, appended to the `tests` module of the PREVIOUS release's
    /// `src/push/supabase.rs` by `scripts/check-previous-release.ts`. For each edge case of
    /// `NEXT_BUILD_ROWS` it asks that release's push path whether it would send the edge, in
    /// both directions of the live push (a created or updated edge, and a removed one), and
    /// prints one `COMPAT_PUSH {json}` line per case: a release that does not know a kind never
    /// sends it, so a device on the previous release cannot push a kind its cloud would refuse.
    #[test]
    fn next_build_edges_pushed_by_this_release() {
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
            let out = serde_json::json!({
                "case": case["label"],
                "kind": row["relationship_type"],
                "builds_a_row": pushable_edge_row(&event).is_some(),
            });
            println!("COMPAT_PUSH {out}");
        }
    }
