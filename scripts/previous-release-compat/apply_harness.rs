    /// Compatibility harness, appended to the `tests` module of the PREVIOUS release's
    /// `nodespaced-sync/src/cloud_sync/apply.rs` by `scripts/check-previous-release.ts`.
    /// It feeds the rows the next build writes (`NEXT_BUILD_ROWS`, a JSON array of
    /// `{label, kind, declare_text_peerfield_first, row, baseline_row}`) to that release's
    /// apply code, each row and its baseline (the same row without the new data), through the
    /// batched apply and the single-row apply, and prints one `COMPAT {json}` line per
    /// (mode, case, variant): applied, rows parked, the parked-rows status text, whether the
    /// pull halted, whether the stored node re-fingerprints equal to the row, what a push of
    /// it carries, what it carries after a local edit, and whether a replay halts.
    #[tokio::test]
    async fn next_build_rows_against_this_release() {
        let path = std::env::var("NEXT_BUILD_ROWS").expect("NEXT_BUILD_ROWS");
        let rows: Vec<serde_json::Value> =
            serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        for per_row in [false, true] {
            for case in &rows {
                for variant in ["new", "baseline"] {
                    let label = case["label"].as_str().unwrap().to_string();
                    let is_edge = case["kind"].as_str() == Some("edge");
                    let declare_text_field =
                        case["declare_text_peerfield_first"].as_bool().unwrap_or(false);
                    let row = if variant == "new" { &case["row"] } else { &case["baseline_row"] };
                    let (mut apply, _dir) = daemon_apply(0).await;
                    apply.order_cache =
                        Arc::new(Mutex::new(EdgeCache::persistent(&apply.sync_state).await));
                    if declare_text_field {
                        declare_peerfield(&apply.ns).await;
                    }
                    let (pe, oc) = (apply.pending_edges.clone(), apply.order_cache.clone());
                    let mut out = serde_json::json!({
                        "per_row": per_row, "case": label, "variant": variant, "kind": case["kind"],
                    });
                    let change = if is_edge {
                        for end in ["in_node", "out_node"] {
                            apply
                                .ns
                                .create_node(Node::new_with_id(
                                    row[end].as_str().unwrap().to_string(),
                                    "text".into(),
                                    "c".into(),
                                    serde_json::json!({}),
                                ))
                                .await
                                .unwrap();
                        }
                        RemoteApply::RelUpsert {
                            rel: Box::new(serde_json::from_value(row.clone()).unwrap()),
                        }
                    } else {
                        let node: nodespace_sync::pull::supabase::SupabaseNode =
                            serde_json::from_value(row.clone()).unwrap();
                        RemoteApply::NodeUpsert { node: Box::new(node) }
                    };
                    let halted = if per_row {
                        let r = apply_change(&apply.ns, &pe, &oc, change.clone()).await;
                        if let Err(e) = &r {
                            out["error"] = format!("{e:?}").into();
                        }
                        r.is_err()
                    } else {
                        apply_node_upserts_batched(&apply.ns, &pe, &oc, &[change.clone()])
                            .await
                            .halted
                    };
                    out["halted"] = halted.into();
                    {
                        let st = apply.sync_state.lock().await;
                        out["parked"] = st.parked_rows().len().into();
                        out["status"] = st.parked_fields_summary().into();
                    }
                    if is_edge {
                        let parent = row["in_node"].as_str().unwrap();
                        let child = row["out_node"].as_str().unwrap();
                        out["applied"] = if row["relationship_type"] == "has_child" {
                            apply
                                .ns
                                .get_children(parent)
                                .await
                                .unwrap_or_default()
                                .iter()
                                .any(|c| c.id == child)
                                .into()
                        } else {
                            serde_json::Value::Null
                        };
                    } else {
                        let node: nodespace_sync::pull::supabase::SupabaseNode =
                            serde_json::from_value(row.clone()).unwrap();
                        let id = node.id.clone();
                        let stored = apply.ns.get_node(&id).await.unwrap();
                        out["applied"] = stored.is_some().into();
                        if let Some(n) = &stored {
                            let local_fp = nodespace_sync::merge::fingerprint_of_node(n);
                            let cloud_fp = nodespace_sync::merge::content_fingerprint(
                                &node.node_type,
                                &node.content,
                                &node.properties,
                                &node.lifecycle_status,
                            );
                            out["fingerprint_equal"] = (local_fp == cloud_fp).into();
                            out["stored_props"] = n.properties.clone();
                            out["push_props"] =
                                nodespace_sync::migration::push::node_row(n)["properties"].clone();
                            // A person edits the note on the old device, then it is pushed again.
                            match apply
                                .ns
                                .update_node(
                                    &id,
                                    n.version,
                                    nodespace_core::NodeUpdate {
                                        content: Some("edited on the old device".into()),
                                        ..Default::default()
                                    },
                                )
                                .await
                            {
                                Ok(after) => {
                                    out["after_edit_push_props"] =
                                        nodespace_sync::migration::push::node_row(&after)
                                            ["properties"]
                                            .clone()
                                }
                                Err(e) => out["edit_failed"] = e.to_string().into(),
                            }
                        }
                    }
                    let again = apply_node_upserts_batched(&apply.ns, &pe, &oc, &[change])
                        .await;
                    out["replay_halted"] = again.halted.into();
                    println!("COMPAT {out}");
                }
            }
        }
    }
