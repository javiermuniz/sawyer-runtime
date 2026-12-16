// The old rules of unknown_successor.qnt that have a search for a
// counterexample. One module for each fault.
//
// These modules are not in unknown_successor.qnt. The Quint tool sends each
// module of a model file to the checker, and that text has a size limit. See
// specs/one_main.py.
//
// The successor wrote the result message of a call with no list of its
// nested calls. Only the commit of a pair wrote the list.
module unknown_successor_drop_list { import unknown_successor_protocol(PAIR_ONLY_UNKNOWN=false,ARCHIVE_AS_DONE=false,REPEAT_PROJECTION=false,REPLAY_ARCHIVED=false,ALLOW_OLD_MESSAGE=false,EARLY_PROJECTION=false,DROP_NESTED=false,DROP_LIST=true).* from "./unknown_successor" }
