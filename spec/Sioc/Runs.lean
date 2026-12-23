import Sioc.Name

/-!
# What holds over whole runs

Order and delivery, progress, and the step from one namespace to any number.
-/

namespace Sioc

variable {E : Type}

/-- What a run did so far. `calm` says that nothing went wrong: no lost
connection, no server that ended or refused the namespace, and no packet left
behind before the server confirmed the socket. -/
structure Log (E : Type) where
  accepted : List (Msg E) := []
  served : List (Msg E) := []
  calm : Bool := true

def Log.add (log : Log E) (σ : State E) : Label E → Log E
  | .emit reply body =>
    { log with accepted := log.accepted ++ σ.socket.toList.map (⟨·, reply, body⟩) }
  | .serve accept => match σ.up, σ.member with
    | .msg m :: _, .joined _ => { log with served := log.served ++ [m] }
    | .connect _ :: _, _ => { log with calm := log.calm && accept }
    | _, _ => log
  | .leave => { log with calm := log.calm && (σ.unsent.isEmpty || σ.wire matches .connected) }
  | .lose | .kick => { log with calm := false }
  | _ => log

inductive Run : State E → Log E → Prop
  | init : Run {} {}
  | step {σ σ' log l} : Run σ log → step σ l = some σ' → Run σ' (log.add σ l)

def Up.msgs : Up E → List (Msg E)
  | .msg m => [m]
  | _ => []

/-- Accepted packets on their way to the server, the oldest first. -/
def State.pending (σ : State E) : List (Msg E) :=
  σ.up.flatMap Up.msgs ++ (match σ.wire with | .flushing q => q | _ => []) ++ σ.unsent

def Trouble (σ : State E) : Prop :=
  σ.member = .ended ∨ ∃ d ∈ σ.down, (∃ s, d = .refuse s) ∨ ∃ s, d = .disconnect s

theorem run_reachable {σ : State E} {log : Log E} (h : Run σ log) : Reachable σ := by
  induction h with
  | init => exact .init
  | step _ e ih => exact ih.step e

/-- The server handles packets in the order that the application sent them,
each at most once, whatever fails in between. -/
theorem in_order_at_most_once {σ : State E} {log : Log E} (h : Run σ log) :
    (log.served ++ σ.pending).Sublist log.accepted := by
  induction h with
  | init => simp [State.pending]
  | @step σ σ' log l _ e ih =>
    obtain ⟨socket, unsent, wire, up, member, down⟩ := σ
    cases l
    case emit reply body =>
      simp [step, Option.bind_eq_some_iff] at e
      obtain ⟨s, rfl, _, rfl⟩ := e
      simpa [Log.add, State.pending] using ih.append (.refl [⟨s, reply, body⟩])
    all_goals
      refine .trans (?_ : List.Sublist _ (log.served ++ State.pending ⟨_, _, _, _, _, _⟩))
        (ih.trans (by simp only [Log.add]; (repeat' split) <;> exact .refl _))
    all_goals simp only [step] at e
    case lose =>
      cases e
      simp only [Log.add, State.pending, List.flatMap_nil, List.nil_append, List.append_assoc]
      refine .append (.refl _) (.trans List.filter_sublist ?_)
      rw [← List.append_assoc]
      exact List.sublist_append_right ..
    case leave =>
      simp [Option.bind_eq_some_iff] at e
      obtain ⟨s, rfl, rfl⟩ := e
      cases wire <;> simp [Log.add, State.pending]
    case serve =>
      cases member <;> (repeat' split at e) <;> cases e <;> simp [Log.add, State.pending, Up.msgs]
    case deliver =>
      (repeat' split at e) <;> cases e <;> simp_all [Log.add, State.pending, State.close]
    all_goals
      (repeat' split at e) <;> cases e <;> simp [Log.add, State.pending, Up.msgs]

/-- Without trouble, nothing is missing. -/
theorem nothing_lost {σ : State E} {log : Log E} (h : Run σ log) (calm : log.calm) :
    log.served ++ σ.pending = log.accepted ∧ ¬Trouble σ := by
  induction h with
  | init => simp [State.pending, Trouble]
  | @step σ σ' log l hr e ih =>
    have hs := safe (run_reachable hr)
    have before : log.calm := by
      cases l <;> simp only [Log.add] at calm <;> (repeat' split at calm) <;> simp_all
    obtain ⟨eq, ht⟩ := ih before
    obtain ⟨socket, unsent, wire, up, member, down⟩ := σ
    simp only [Trouble, not_or, not_exists, not_and] at ht
    cases l <;> simp only [step] at e
    case emit reply body =>
      simp [Option.bind_eq_some_iff] at e
      obtain ⟨s, rfl, _, rfl⟩ := e
      simp_all [Log.add, State.pending, Trouble, ← List.append_assoc]
    case lose | kick => simp [Log.add] at calm
    case leave =>
      simp [Option.bind_eq_some_iff] at e
      obtain ⟨s, rfl, rfl⟩ := e
      cases wire <;> simp_all [Log.add, State.pending, Trouble]
    case serve accept =>
      have := hs.msg
      cases accept <;> cases member <;> (repeat' split at e) <;> cases e <;>
        simp_all [Log.add, State.pending, Up.msgs, Trouble]
    all_goals
      (repeat' split at e) <;> cases e <;>
        simp_all [Log.add, State.pending, Up.msgs, Trouble]

/-! ## Progress -/

/-- Steps that follow without anyone asking for more. -/
def Label.progress : Label E → Bool
  | .submit | .deliver | .receipt | .serve _ | .forget => true
  | _ => false

def Up.work : Up E → Nat
  | .connect _ => 2 | .msg _ => 1 | .disconnect => 3

def State.work (σ : State E) : Nat :=
  2 * σ.unsent.length + (σ.up.map Up.work).sum + σ.down.length
  + (match σ.wire with
    | .abandoned => 4
    | .flushing q => 4 + 2 * q.length
    | _ => 0)
  + (match σ.wire, σ.socket with
    | .connecting, _ | .connected, _ | _, none => 0
    | _, some _ => 3)
  + (match σ.member with | .leaving _ => 2 | .done => 1 | _ => 0)

/-- Progress runs out, in any order and for any queue. -/
theorem progress_ends {σ σ' : State E} {l : Label E} (hl : l.progress) (e : step σ l = some σ') :
    σ'.work < σ.work := by
  obtain ⟨socket, unsent, wire, up, member, down⟩ := σ
  cases l <;> simp only [Label.progress, Bool.false_eq_true] at hl
  all_goals simp only [step, State.close] at e
  case submit =>
    split at e <;> cases e <;> simp [State.work, Up.work] <;> (repeat' split) <;> simp_all <;> omega
  case receipt => split at e <;> cases e; cases socket <;> simp [State.work]
  case forget => split at e <;> cases e; simp [State.work]
  case serve =>
    (repeat' split at e) <;> cases e <;> simp [State.work, Up.work] <;> (repeat' split) <;> omega
  case deliver =>
    (repeat' split at e) <;> cases e <;> simp_all [State.work] <;> (repeat' split) <;> omega

/-- When no progress is left, everything accepted has reached the server, and
the server and the client agree on who is connected. -/
theorem settled {σ : State E} (h : Reachable σ)
    (stuck : ∀ l : Label E, l.progress → step σ l = none) :
    σ.up = [] ∧ σ.down = [] ∧ σ.pending = [] ∧
    match σ.socket with
    | some s => σ.wire = .connected ∧ σ.member = .joined s
    | none => σ.wire = .idle ∧ (σ.member = .absent ∨ σ.member = .ended) := by
  obtain ⟨hs, t, h, ho⟩ := h.inv
  obtain ⟨socket, unsent, wire, up, member, down⟩ := σ
  have submit := stuck .submit rfl
  have deliver := stuck .deliver rfl
  have receipt := stuck .receipt rfl
  have serve := stuck (.serve true) rfl
  have forget := stuck .forget rfl
  simp only at hs h ho
  obtain rfl : up = [] := by
    simp only [step] at serve
    (repeat' split at serve) <;> simp_all
  obtain rfl : down = [] := by
    simp only [step] at deliver
    (repeat' split at deliver) <;> simp_all
  have : ∀ q, wire ≠ .flushing q := by
    rintro (_ | _) rfl <;> simp [step] at submit
  have : socket = none → unsent = [] := by
    rintro rfl
    exact List.eq_nil_iff_forall_not_mem.2 fun m hm => by simpa using hs m hm
  cases wire <;> cases socket <;> cases unsent <;> cases member <;>
    simp_all [step, Session, Wire.phase, Free, Live, Owner, State.pending]

/-! ## Any number of namespaces

Namespaces share a connection, so one step may move several of them: a lost
connection moves all. Each one still only takes its own steps, so what holds
for one holds for all of them. The checker confirms this on the real core. -/

inductive Many {N : Type} : (N → State E) → Prop
  | init : Many fun _ => {}
  | step {σ σ' : N → State E} : Many σ →
    (∀ n, σ' n = σ n ∨ ∃ l, step (σ n) l = some (σ' n)) → Many σ'

theorem Many.each {N : Type} {σ : N → State E} (h : Many σ) (n : N) : Reachable (σ n) := by
  induction h with
  | init => exact .init
  | step _ e ih =>
    rcases e n with e | ⟨l, e⟩
    · rw [e]; exact ih
    · exact ih.step e

/-- How far `n` is behind `turn` when `N` names submit in a circle. -/
def behind (N turn n : Nat) : Nat := if turn < n then n - turn else n + N - turn

/-- The core picks the first ready name after `turn`. Each time it picks
another name than `n`, `n` comes closer, so fewer than `N` others go first. -/
theorem turn_comes {N turn n pick : Nat} (hn : n < N) (hp : pick < N) (ht : turn < N)
    (first : behind N turn pick ≤ behind N turn n) (other : pick ≠ n) :
    behind N pick n < behind N turn n ∧ behind N turn n ≤ N := by
  grind [behind]

end Sioc
