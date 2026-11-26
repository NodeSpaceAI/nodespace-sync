
    /// Compatibility harness, appended to the `tests` module of the PREVIOUS release's
    /// `nodespaced-sync/src/cloud_sync/apply.rs` by `scripts/previous-release-compat.ts`.
    /// It feeds the rows the next build writes (`NEXT_BUILD_ROWS`, a JSON array of
    /// `{label, declare_text_peerfield_first, row}`) to that release's apply code and prints one
    /// `COMPAT` line per fact: applied or parked, the parked-rows status, whether the pull halted,
    /// whether the stored node re-fingerprints equal to the row, what a push of it carries, what
    /// it carries after a local edit, and whether a replay of the same row halts.
    #[tokio::test]
    async fn next_build_rows_against_this_release() {
        let path = std::env::var("NEXT_BUILD_ROWS").expect("NEXT_BUILD_ROWS");
        let rows: Vec<serde_json::Value> =
            serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        for per_row in [false, true] {
            for case in &rows {
                let label = case["label"].as_str().unwrap().to_string();
                let declare_text_field = case["declare_text_peerfield_first"].as_bool().unwrap_or(false);
                let (mut apply, _dir) = daemon_apply(0).await;
                apply.order_cache = Arc::new(Mutex::new(EdgeCache::persistent(&apply.sync_state).await));
                if declare_text_field {
                    declare_peerfield(&apply.ns).await;
                }
                let node: nodespace_sync::pull::supabase::SupabaseNode =
                    serde_json::from_value(case["row"].clone()).unwrap();
                let id = node.id.clone();
                let change = RemoteApply::NodeUpsert { node: Box::new(node.clone()) };
                let (pe, oc) = (apply.pending_edges.clone(), apply.order_cache.clone());
                let halted = if per_row {
                    apply_change(&apply.ns, &pe, &oc, change.clone()).await.is_err()
                } else {
                    apply_node_upserts_batched(&apply.ns, &pe, &oc, &[change.clone()]).await.halted
                };
                let stored = apply.ns.get_node(&id).await.unwrap();
                {
                    let st = apply.sync_state.lock().await;
                    println!(
                        "COMPAT per_row={per_row} case={label} halted={halted} applied={} parked={} status={:?} stored_props={}",
                        stored.is_some(),
                        st.parked_rows().len(),
                        st.parked_fields_summary(),
                        stored.as_ref().map(|n| n.properties.to_string()).unwrap_or_default(),
                    );
                }
                if let Some(n) = &stored {
                    let local_fp = nodespace_sync::merge::fingerprint_of_node(n);
                    let cloud_fp = nodespace_sync::merge::content_fingerprint(
                        &node.node_type, &node.content, &node.properties, &node.lifecycle_status);
                    println!("COMPAT per_row={per_row} case={label} fingerprint_equal={}", local_fp == cloud_fp);
                    let row = nodespace_sync::migration::push::node_row(n);
                    println!("COMPAT per_row={per_row} case={label} push_props={}", row["properties"]);
                    // A person edits the note on the old device, then it is pushed again.
                    let edited = apply
                        .ns
                        .update_node(
                            &id,
                            n.version,
                            nodespace_core::NodeUpdate {
                                content: Some("edited on the old device".into()),
                                ..Default::default()
                            },
                        )
                        .await;
                    match edited {
                        Ok(after) => println!(
                            "COMPAT per_row={per_row} case={label} after_edit_push_props={}",
                            nodespace_sync::migration::push::node_row(&after)["properties"]
                        ),
                        Err(e) => println!("COMPAT per_row={per_row} case={label} edit_failed={e}"),
                    }
                }
                let again = apply_node_upserts_batched(&apply.ns, &pe, &oc, &[change]).await;
                println!("COMPAT per_row={per_row} case={label} replay_halted={}", again.halted);
            }
        }
    }
