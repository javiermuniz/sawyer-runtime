// -*- mode: Bluespec; -*-
// Sawyer's Responses WebSocket transport: one session, one connection.
//
// Actors: the client (Sawyer's `Continuation` and the driver in `ws.rs`) and
// the server's connection-local state (the public WebSocket mode: the
// connection holds the context of its latest response only).
//
// Faults: a refused `previous_response_id`, a refusal of any frame (the
// connection limit), a request that ends with no completion after the server
// answered it (disconnect, cancel, timeout), a completion sent two times, a
// server that loses its state while idle, and a process restart.
module continuation {
  // Fixed design: a request that does not complete drops its socket, and a
  // request accepts only the completion of its own response.
  const STRICT: bool
  // Fixed design: after a refusal the request goes again one time only.
  const RETRY_ONCE: bool

  pure val MAX_LEN = 4
  pure val MAX_REQ = 4
  pure val MAX_ID = 4
  pure val IDS = 1.to(MAX_ID)

  // `id == -1` means none.
  type Base = { settings: int, input: List[int], id: int }
  type Resp = { req: int, id: int, output: List[int] }
  pure val NONE: Base = { settings: -1, input: [], id: -1 }

  // --- the client: `Continuation` in continuation.rs
  var baseline: Base
  var baselineLen: int
  var pending: bool
  var retried: bool
  // The plan of the last frame: -1 is full context, else the delta start.
  var planFrom: int

  // --- what the agent layer holds; it sends the client no signal
  var history: List[int]
  var settings: int

  // --- the request in flight
  var req: int
  var phase: str            // "idle", "sent", "refused", "answered"
  var planPrev: int         // the frame's previous_response_id, or -1
  var sends: int

  // --- the server: the state of this connection
  var held: Base
  var nextId: int
  // Completions on the socket that the client did not read yet.
  var wire: List[Resp]

  // --- what the invariants read
  var executed: int -> int  // response id -> times its tools ran
  var usage: int -> int     // response id -> times its usage counted
  var terminals: int        // terminal events accepted for the request in flight
  var unsound: bool         // the server saw a context that is not the client's input
  var foreign: bool         // the client accepted the completion of another request

  pure def isPrefix(a: List[int], b: List[int]): bool =
    length(a) <= length(b) and b.slice(0, length(a)) == a

  action init = all {
    baseline' = NONE, baselineLen' = -1, pending' = false, retried' = false, planFrom' = -1,
    history' = [], settings' = 0,
    req' = 0, phase' = "idle", planPrev' = -1, sends' = 0,
    held' = NONE, nextId' = 1, wire' = [],
    executed' = IDS.mapBy(_ => 0), usage' = IDS.mapBy(_ => 0),
    terminals' = 0, unsound' = false, foreign' = false,
  }

  action clientKeeps = all {
    baseline' = baseline, baselineLen' = baselineLen, pending' = pending,
    retried' = retried, planFrom' = planFrom,
  }
  action flightKeeps = all { req' = req, phase' = phase, planPrev' = planPrev, sends' = sends }
  action serverKeeps = all { held' = held, nextId' = nextId, wire' = wire }
  action ghostsKeep = all {
    executed' = executed, usage' = usage, terminals' = terminals,
    unsound' = unsound, foreign' = foreign,
  }

  // A new user message or a tool result.
  action Append = {
    nondet value = Set(0, 1).oneOf()
    all {
      phase == "idle", length(history) < MAX_LEN,
      history' = history.append(value), settings' = settings,
      clientKeeps, flightKeeps, serverKeeps, ghostsKeep,
    }
  }

  // Compaction, a history edit, or a branch.
  action Rewrite = {
    nondet value = Set(0, 1).oneOf()
    all {
      phase == "idle",
      history' = [value], settings' = settings,
      clientKeeps, flightKeeps, serverKeeps, ghostsKeep,
    }
  }

  // A change of model, tools, reasoning, or instructions.
  action Setting = {
    nondet s = Set(0, 1).oneOf()
    all {
      phase == "idle",
      settings' = s, history' = history,
      clientKeeps, flightKeeps, serverKeeps, ghostsKeep,
    }
  }

  // `Continuation::begin`, and the frame goes out.
  action Begin = {
    val continues = baseline.id != -1 and baseline.settings == settings
      and isPrefix(baseline.input, history)
    all {
      phase == "idle", req < MAX_REQ,
      baseline' = NONE, baselineLen' = -1, pending' = true, retried' = false,
      planFrom' = if (continues) length(baseline.input) else -1,
      planPrev' = if (continues) baseline.id else -1,
      req' = req + 1, phase' = "sent", sends' = 1,
      history' = history, settings' = settings,
      serverKeeps,
      executed' = executed, usage' = usage, terminals' = 0,
      unsound' = unsound, foreign' = foreign,
    }
  }

  // The server reads the frame. It refuses a `previous_response_id` that it
  // does not hold. `limit` refuses any frame (the connection limit).
  action ServerAnswer = {
    nondet produced = Set(0, 1).oneOf()
    nondet dup = Set(true, false).oneOf()
    nondet limit = Set(true, false).oneOf()
    val refuses = limit or (planPrev != -1 and held.id != planPrev)
    val delta = if (planFrom == -1) history else history.slice(planFrom, length(history))
    val context = if (planPrev == -1) delta else held.input.concat(delta)
    val output = if (produced == 1) [9] else []
    val response = { req: req, id: nextId, output: output }
    all {
      phase == "sent", nextId <= MAX_ID,
      if (refuses) all {
        phase' = "refused", serverKeeps, unsound' = unsound,
      } else all {
        phase' = "answered",
        held' = { settings: 0, input: context.concat(output), id: nextId },
        nextId' = nextId + 1,
        wire' = if (dup) wire.append(response).append(response) else wire.append(response),
        unsound' = (unsound or context != history),
      },
      req' = req, planPrev' = planPrev, sends' = sends,
      history' = history, settings' = settings, clientKeeps,
      executed' = executed, usage' = usage, terminals' = terminals, foreign' = foreign,
    }
  }

  // The client reads a completion: `Continuation::completed`. The tools of
  // the response run and its usage counts. The agent appends the output.
  action Complete = {
    val first = wire[0]
    all {
      phase == "sent" or phase == "answered", length(wire) > 0,
      not(STRICT) or (phase == "answered" and first.req == req),
      baseline' = { settings: settings, input: history.concat(first.output), id: first.id },
      baselineLen' = length(history) + length(first.output),
      pending' = false, retried' = retried, planFrom' = planFrom,
      history' = history.concat(first.output), settings' = settings,
      req' = req, phase' = "idle", planPrev' = -1, sends' = sends,
      held' = held, nextId' = nextId, wire' = wire.slice(1, length(wire)),
      executed' = executed.setBy(first.id, n => n + 1),
      usage' = usage.setBy(first.id, n => n + 1),
      terminals' = terminals + 1,
      unsound' = unsound, foreign' = (foreign or first.req != req),
    }
  }

  // The fixed client drops a frame of another response.
  action Skip = all {
    STRICT, length(wire) > 0, wire[0].req != req or phase == "idle",
    phase != "refused",
    wire' = wire.slice(1, length(wire)), held' = held, nextId' = nextId,
    history' = history, settings' = settings,
    clientKeeps, flightKeeps, ghostsKeep,
  }

  // `Continuation::refused`. The retry uses a new connection.
  action Refuse = all {
    phase == "refused",
    if (RETRY_ONCE and retried) all {
      baseline' = NONE, baselineLen' = -1, pending' = false, retried' = false, planFrom' = -1,
      phase' = "idle", planPrev' = -1, sends' = sends,
    } else all {
      baseline' = NONE, baselineLen' = -1, pending' = true, retried' = true, planFrom' = -1,
      phase' = "sent", planPrev' = -1, sends' = sends + 1,
    },
    req' = req, held' = NONE, nextId' = nextId, wire' = [],
    history' = history, settings' = settings, ghostsKeep,
  }

  // An error, a cancel, a timeout, or a closed socket: `Continuation::reset`.
  // The fixed client drops the socket, and the server state with it.
  action Fail = all {
    phase != "idle",
    baseline' = NONE, baselineLen' = -1, pending' = false, retried' = false, planFrom' = -1,
    req' = req, phase' = "idle", planPrev' = -1, sends' = sends,
    held' = if (STRICT) NONE else held, nextId' = nextId,
    wire' = if (STRICT) [] else wire,
    history' = history, settings' = settings, ghostsKeep,
  }

  // The server loses its state while the connection is idle.
  action Evict = all {
    phase == "idle",
    held' = NONE, nextId' = nextId, wire' = wire,
    history' = history, settings' = settings,
    clientKeeps, flightKeeps, ghostsKeep,
  }

  // The process ends and resumes the saved session.
  action Restart = all {
    phase == "idle",
    baseline' = NONE, baselineLen' = -1, pending' = false, retried' = false, planFrom' = -1,
    held' = NONE, nextId' = nextId, wire' = [],
    history' = history, settings' = settings,
    flightKeeps, ghostsKeep,
  }

  action step = any {
    Append, Rewrite, Setting, Begin, ServerAnswer, Complete, Skip, Refuse, Fail, Evict, Restart,
  }

  // The server never builds a context that differs from the client's input.
  val deltaSound = not(unsound)
  // The tools of a response run one time at most.
  val toolsOnce = IDS.forall(id => executed.get(id) <= 1)
  // The usage of a response counts one time at most.
  val usageOnce = IDS.forall(id => usage.get(id) <= 1)
  // A request accepts one terminal event at most.
  val oneTerminal = terminals <= 1
  // A request accepts only the completion of its own response.
  val acceptedIsOwn = not(foreign)
  // A request is sent two times at most.
  val sendsBounded = sends <= 2
  // While a request is in flight the client holds no baseline.
  val noBaselineInFlight = phase != "idle" implies baseline == NONE
  // A baseline that names the response the server holds has its context.
  val baselineMatchesServer =
    (baseline.id != -1 and held.id == baseline.id) implies held.input == baseline.input

  // Reachability witnesses. Each must be violated, or the model is vacuous.
  val neverContinues = not(phase == "answered" and planFrom > 0)
  val neverRecovers = not(phase == "answered" and retried)
  val neverReadsTwoResponses = usage.keys().filter(id => usage.get(id) == 1).size() < 2

  val safe = deltaSound and toolsOnce and usageOnce and oneTerminal and acceptedIsOwn
    and sendsBounded and noBaselineInFlight and baselineMatchesServer
}

module fixed {
  import continuation(STRICT = true, RETRY_ONCE = true).*
}

// The socket of a failed request stays in use, and any completion is accepted.
module oldReuse {
  import continuation(STRICT = false, RETRY_ONCE = true).*
}

// A refused request goes again with no limit.
module oldRetry {
  import continuation(STRICT = true, RETRY_ONCE = false).*
}
