//! Per-item push primitives shared by the live push and the connect-heal sweep: the
//! row builder, the single-node insert and the `has_child` edge fan-out. Every local
//! node is written into the owner's collection through the atomic
//! `insert_node_with_member_of` RPC.

pub mod push;

pub use push::{node_row, push_children_edges_limited, push_node};
