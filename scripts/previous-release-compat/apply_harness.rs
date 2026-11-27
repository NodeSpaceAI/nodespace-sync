    /// Does the store hold the edge `row` describes? A generic relationship query that works
    /// for any kind: the stored source (`in_node`, the end the declaration names) and the
    /// target are read back through the traversal, except a membership (stored member ->
    /// collection) and a parent link (children of the parent).
    async fn edge_held(ns: &Arc<NodeService>, row: &serde_json::Value) -> bool {
        let (a, b) = (row["in_node"].as_str().unwrap(), row["out_node"].as_str().unwrap());
        match row["relationship_type"].as_str().unwrap() {
            "has_child" => ns
                .get_children(a)
                .await
                .unwrap_or_default()
                .iter()
                .any(|c| c.id == b),
            "member_of" => ns
                .get_related_nodes_with_edges(b, "member_of", "out")
                .await
                .unwrap_or_default()
                .iter()
                .any(|(n, _)| n.id == a),
            kind => ns
                .get_related_nodes_with_edges(a, kind, "out")
                .await
                .unwrap_or_default()
                .iter()
                .any(|(n, _)| n.id == b),
        }
    }

    /// Compatibility harness, appended to the `tests` module of the PREVIOUS release's
    /// `nodespaced-sync/src/cloud_sync/apply.rs` by `scripts/check-previous-release.ts`.
    /// It feeds the rows the next build writes (`NEXT_BUILD_ROWS`, a JSON array of
    /// `{label, kind, expect, in_type, out_type, source_content, declare_text_peerfield_first, row, baseline_row}`) to that release's
    /// apply code, each row and its baseline (the same row without the new data), through the
    /// batched apply and the single-row apply, and prints one `COMPAT {json}` line per
    /// (mode, case, variant): applied, rows parked, the parked-rows status text, whether the
    /// pull halted, whether the stored node re-fingerprints equal to the row, what a push of
    /// it carries, what it carries after a local edit, and whether a replay halts.
    ///
    /// An edge case is read back from the store by a generic relationship query (any kind),
    /// not only the parent link, and carries `expect`: `applied` (the previous release makes
    /// the edge) or `ignored_by_old_build` (it does not know the kind and drops it without a
    /// park or a status, which is an explicit, recorded outcome: a change in either direction
    /// fails the gate). After the apply, a person edits both ends on the old device, and the
    /// harness reads the edge back again and records what the old device would push of the two
    /// ends (it holds none of the new edges, so it can only re-send the ends).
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
                            // The source of a `mentions` edge holds the marker of its target,
                            // so the edge is one the apply really makes.
                            let content = match case["source_content"].as_str() {
                                Some(c) if end == "in_node" => c.replace(
                                    "{target}",
                                    row["out_node"].as_str().unwrap(),
                                ),
                                _ => "c".to_string(),
                            };
                            let ty = case[if end == "in_node" { "in_type" } else { "out_type" }]
                                .as_str()
                                .unwrap_or("text");
                            apply
                                .ns
                                .create_node(Node::new_with_id(
                                    row[end].as_str().unwrap().to_string(),
                                    ty.into(),
                                    content,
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
                        out["expect"] = case["expect"].clone();
                        out["applied"] = edge_held(&apply.ns, row).await.into();
                        // A person edits both ends on the old device.
                        let mut pushed_ends = Vec::new();
                        for end in ["in_node", "out_node"] {
                            let id = row[end].as_str().unwrap();
                            let n = apply.ns.get_node(id).await.unwrap().unwrap();
                            let after = apply
                                .ns
                                .update_node(
                                    id,
                                    n.version,
                                    nodespace_core::NodeUpdate {
                                        // Appended, so a mention's marker stays in the text.
                                        content: Some(format!("{} (edited on the old device)", n.content)),
                                        ..Default::default()
                                    },
                                )
                                .await;
                            if let Ok(after) = after {
                                pushed_ends.push(
                                    nodespace_sync::migration::push::node_row(&after)["properties"]
                                        .clone(),
                                );
                            }
                        }
                        out["after_edit_applied"] = edge_held(&apply.ns, row).await.into();
                        out["after_edit_end_props"] = pushed_ends.into();
                        // The workspace removes the edge: once with the whole row, then (the
                        // edge made again) with only its id, which is what realtime delivers.
                        out["expect_remove"] = case["expect_remove"].clone();
                        let removed = apply_change(
                            &apply.ns,
                            &pe,
                            &oc,
                            RemoteApply::RelDelete {
                                rel: Box::new(serde_json::from_value(row.clone()).unwrap()),
                            },
                        )
                        .await;
                        out["delete_halted"] = removed.is_err().into();
                        out["after_delete_held"] = edge_held(&apply.ns, row).await.into();
                        let _ = apply_change(
                            &apply.ns,
                            &pe,
                            &oc,
                            RemoteApply::RelUpsert {
                                rel: Box::new(serde_json::from_value(row.clone()).unwrap()),
                            },
                        )
                        .await;
                        let by_id = apply_change(
                            &apply.ns,
                            &pe,
                            &oc,
                            RemoteApply::RelDeleteById {
                                id: row["id"].as_str().unwrap().to_string(),
                            },
                        )
                        .await;
                        out["delete_by_id_halted"] = by_id.is_err().into();
                        out["after_delete_by_id_held"] = edge_held(&apply.ns, row).await.into();
                        out["status_after_delete"] =
                            apply.sync_state.lock().await.parked_fields_summary().into();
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
