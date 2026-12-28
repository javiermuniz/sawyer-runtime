// The old rules of tool_list.qnt: one module for each fault.
// tool_list_gen.py writes this file. Do not change it by hand.
//
// These modules are not in tool_list.qnt, because the Quint tool sends each
// module of a model file, and of each file that the model imports, to the
// checker. That text has a size limit: see specs/one_main.py.
// The controller kept the list of the start of the run.
module tool_list_first_list { import tool_list_protocol(FAULT="first_list").* from "./tool_list" }
// A nested call had the list at the dispatch of its parent call.
module tool_list_parent_list { import tool_list_protocol(FAULT="parent_list").* from "./tool_list" }
// The controller changed its list with no commit of the kernel. An answer from before the change started a call.
module tool_list_unfenced { import tool_list_protocol(FAULT="unfenced").* from "./tool_list" }
// A new owner after a restart had the first list.
module tool_list_restart_first_list { import tool_list_protocol(FAULT="restart_first_list").* from "./tool_list" }
// Each refusal of the list had the cause of a name that no list has.
module tool_list_unknown_cause { import tool_list_protocol(FAULT="unknown_cause").* from "./tool_list" }
// The controller found the tool of a dispatch in its last list, not in the list of the grant.
module tool_list_latest_at_start { import tool_list_protocol(FAULT="latest_at_start").* from "./tool_list" }
// The controller started a call with a grant that did not bind the session: after a change of the list, or after a steer.
module tool_list_stale_start { import tool_list_protocol(FAULT="stale_start").* from "./tool_list" }
// The controller ignored the seal at entry.
module tool_list_ignore_seal { import tool_list_protocol(FAULT="ignore_seal").* from "./tool_list" }
// The controller checked the seal only at reservation.
module tool_list_reserve_only { import tool_list_protocol(FAULT="reserve_only").* from "./tool_list" }
// The controller lost the receipt of a sealed call.
module tool_list_lose_sealed { import tool_list_protocol(FAULT="lose_sealed").* from "./tool_list" }
// The controller gave no result for a call that it did not start.
module tool_list_hold_unrun { import tool_list_protocol(FAULT="hold_unrun").* from "./tool_list" }
// A call that did not run got the end of a tool error.
module tool_list_not_run_as_error { import tool_list_protocol(FAULT="not_run_as_error").* from "./tool_list" }
// After a change, the controller started a call that ran one more time.
module tool_list_restart_on_change { import tool_list_protocol(FAULT="restart_on_change").* from "./tool_list" }
// Each model request had the tool declarations of the first list.
module tool_list_old_declarations { import tool_list_protocol(FAULT="old_declarations").* from "./tool_list" }
// The system text changed in a second call of the host.
module tool_list_split_text { import tool_list_protocol(FAULT="split_text").* from "./tool_list" }
// A name that an earlier list did not have stayed refused.
module tool_list_sticky_removal { import tool_list_protocol(FAULT="sticky_removal").* from "./tool_list" }
// A call to a tool that the list did not have waited for a list with that tool.
module tool_list_hold_absent { import tool_list_protocol(FAULT="hold_absent").* from "./tool_list" }
