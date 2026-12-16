// Vocabulary shared by the protocol projections. Numbers are opaque IDs, not
// counters inferred from a host transcript. Budgets and operation IDs differ.
module runtime_types {
  // Quint 0.33.1: do not apply a list helper to the list parameter of a lambda
  // passed to that same helper. Use native indices().exists/forall instead.
  // Example: [[1,1],[1,2]].listAll(a=>a.listAll(b=>b==1)) evaluates incorrectly.
  pure def listAll(xs, pred) = xs.indices().forall(i => pred(xs[i]))
  pure def listAny(xs, pred) = xs.indices().exists(i => pred(xs[i]))
  pure def listMap(xs, f) = xs.foldl([], (ys, x) => ys.append(f(x)))
  type Ticket = {owner: int, runId: int, operation: int}
  pure val NO_TICKET: Ticket = {owner: 0, runId: 0, operation: 0}
  pure val STEER = 1
  pure val FOLLOW_UP = 2
  pure val PAUSE = 3
  pure val RESUME = 4
  pure val CANCEL = 5
  pure val OBSERVATION = 6
  pure def isMessage(kind: int): bool = kind == STEER or kind == FOLLOW_UP
}
