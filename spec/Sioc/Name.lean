/-!
# One namespace, for any queue and any number of namespaces

`step` says what one namespace may do between the application, the client's
wire state and a server, as `docs/spec.md` describes it. The queues have no
limit, and a server may kick, refuse or defer DISCONNECT at any time. The
client only learns what `deliver` shows it. The rest of the state records who
sent what, so the theorems can say who gets it.

`checker.rs` in the manager writes every step of the real core, and
`Refine.lean` looks each one up in `step`.
-/

namespace Sioc

/-- An accepted packet of a socket. Replies die with their connection. -/
structure Msg (E : Type) where
  socket : Nat
  reply : Bool
  body : E
deriving DecidableEq, Repr

/-- What the server was told, like `Wire` in `core.rs`. -/
inductive Wire (E : Type)
  | idle | connecting | connected | abandoned
  | flushing (rest : List (Msg E))
  | disconnecting
deriving DecidableEq, Repr

inductive Up (E : Type)
  | connect (s : Nat) | msg (m : Msg E) | disconnect
deriving DecidableEq, Repr

inductive Down
  | connect (s : Nat) | refuse (s : Nat) | disconnect (s : Nat) | event (s : Nat)
deriving DecidableEq, Repr

/-- The server's side. `ended` means it ended the namespace on its own, and
`done` that the engine may report the receipt of DISCONNECT. -/
inductive Member
  | absent | ended | joined (s : Nat) | leaving (s : Nat) | done
deriving DecidableEq, Repr

structure State (E : Type) where
  socket : Option Nat := none
  unsent : List (Msg E) := []
  wire : Wire E := .idle
  up : List (Up E) := []
  member : Member := .absent
  down : List Down := []
deriving DecidableEq, Repr

inductive Label (E : Type)
  | connect (s : Nat) | emit (reply : Bool) (body : E) | leave
  | submit | deliver | receipt | lose
  | serve (accept : Bool) | forget | kick | push
deriving DecidableEq, Repr

variable {E : Type}

def Down.socket : Down → Nat
  | .connect s | .refuse s | .disconnect s | .event s => s

def Up.below (s : Nat) : Up E → Bool
  | .connect t => t < s
  | .msg m => m.socket < s
  | .disconnect => true

/-- Whether `s` is newer than every socket that is still mentioned. -/
def State.below (σ : State E) (s : Nat) : Bool :=
  σ.down.all (·.socket < s) && σ.up.all (·.below s) &&
  (match σ.member with | .joined t | .leaving t => decide (t < s) | _ => true) &&
  (match σ.wire with | .flushing q => q.all (·.socket < s) | _ => true)

/-- The server ended the socket. -/
def State.close (σ : State E) : State E :=
  { σ with socket := none, unsent := [], wire := .idle }

def step (σ : State E) : Label E → Option (State E)
  | .connect s =>
    if σ.socket = none ∧ σ.below s then some { σ with socket := some s } else none
  | .emit reply body => do
    let s ← σ.socket
    if reply && !(σ.wire matches .connected) then none
    else some { σ with unsent := σ.unsent ++ [⟨s, reply, body⟩] }
  | .leave => do
    let _ ← σ.socket
    let wire := match σ.wire with
      | .connecting => .abandoned
      | .connected => .flushing σ.unsent
      | wire => wire
    some { σ with socket := none, unsent := [], wire }
  | .submit => match σ.wire, σ.socket, σ.unsent with
    | .idle, some s, _ => some { σ with wire := .connecting, up := σ.up ++ [.connect s] }
    | .connected, some _, m :: rest => some { σ with unsent := rest, up := σ.up ++ [.msg m] }
    | .flushing (m :: rest), _, _ =>
      some { σ with wire := .flushing rest, up := σ.up ++ [.msg m] }
    | .flushing [], _, _ => some { σ with wire := .disconnecting, up := σ.up ++ [.disconnect] }
    | _, _, _ => none
  | .deliver => match σ.down with
    | [] => none
    | packet :: down =>
      let σ := { σ with down }
      match packet, σ.wire with
      | .connect _, .connecting => some { σ with wire := .connected }
      | .connect _, .abandoned => some { σ with wire := .flushing [] }
      | .refuse _, .connecting | .refuse _, .connected => some σ.close
      | .refuse _, .abandoned | .disconnect _, .flushing _ => some { σ with wire := .idle }
      | .disconnect _, .connected => some σ.close
      | _, _ => some σ
  | .receipt => match σ.wire, σ.member with
    | .disconnecting, .done => some { σ with wire := .idle, member := .absent }
    | _, _ => none
  | .lose => some { σ with
      unsent := σ.unsent.filter (!·.reply), wire := .idle, up := [], member := .absent, down := [] }
  | .serve accept => match σ.up with
    | [] => none
    | .connect s :: up =>
      if accept then some { σ with up, member := .joined s, down := σ.down ++ [.connect s] }
      else some { σ with up, member := .absent, down := σ.down ++ [.refuse s] }
    | .msg _ :: up => some { σ with up }
    | .disconnect :: up => match σ.member with
      | .joined s => some { σ with up, member := .leaving s }
      | _ => some { σ with up, member := .done }
  | .forget => match σ.member with
    | .leaving _ => some { σ with member := .done }
    | _ => none
  | .kick => match σ.member with
    | .joined s => some { σ with member := .ended, down := σ.down ++ [.disconnect s] }
    | _ => none
  | .push => match σ.member with
    | .joined s => some { σ with down := σ.down ++ [.event s] }
    | _ => none

/-! ## The protocol -/

/-- What the server may receive next, and what the client may take next. -/
structure Safe (σ : State E) : Prop where
  /-- CONNECT never comes for a namespace that the server still holds. -/
  connect : ∀ s up, σ.up = .connect s :: up → σ.member = .absent ∨ σ.member = .ended
  /-- A message reaches the server's side of its own socket, or one that the
  server ended. It never follows DISCONNECT. -/
  msg : ∀ m up, σ.up = .msg m :: up → σ.member = .joined m.socket ∨ σ.member = .ended
  disconnect : ∀ up, σ.up = .disconnect :: up → (∃ s, σ.member = .joined s) ∨ σ.member = .ended
  /-- What the client acts on was meant for the current socket. -/
  answer : ∀ s down, σ.wire = .connecting →
    σ.down = .connect s :: down ∨ σ.down = .refuse s :: down → σ.socket = some s
  packet : ∀ p down, σ.wire = .connected → σ.down = p :: down → σ.socket = some p.socket

/-- Left over from earlier sockets, which `t` ignores. -/
def Stale (t : Nat) (down : List Down) : Prop :=
  ∀ d ∈ down, d.socket < t ∧ (d = .event d.socket ∨ d = .disconnect d.socket)

/-- The server has nothing of the namespace but messages to ignore. -/
def Free (t : Nat) (up : List (Up E)) (m : Member) : Prop :=
  (m = .absent ∧ up = []) ∨ (m = .ended ∧ ∀ u ∈ up, ∃ m, u = .msg m ∧ m.socket < t)

/-- The rest of a confirmed connection. -/
def Live (t : Nat) (m : Member) (down : List Down) : Prop :=
  (m = .joined t ∧ ∀ d ∈ down, d = .event t) ∨
  (m = .ended ∧ ∃ rest, down = rest ++ [.disconnect t] ∧ ∀ d ∈ rest, d = .event t)

/-- What the wire state means for the queues and the server. -/
inductive Phase | free | asking | live | leaving

/-- What is on its way and what the server holds. The wire state belongs to the
socket `t`, or to nobody and every earlier socket is below `t`. -/
def Session (t : Nat) (up : List (Up E)) (m : Member) (down : List Down) : Phase → Prop
  | .free => Free t up m ∧ Stale t down
  | .asking =>
    (∃ rest, up = rest ++ [.connect t] ∧ Free t rest m ∧ Stale t down) ∨
    (up = [] ∧ m = .absent ∧ ∃ old, down = old ++ [.refuse t] ∧ Stale t old) ∨
    (up = [] ∧ ∃ old new, down = old ++ .connect t :: new ∧ Stale t old ∧ Live t m new)
  | .live => (∀ u ∈ up, ∃ m, u = .msg m ∧ m.socket = t) ∧ Live t m down
  | .leaving => Stale t down ∧
    ((up = [] ∧ (m = .done ∨ ∃ s, s < t ∧ m = .leaving s)) ∨
     ∃ rest, up = rest ++ [.disconnect] ∧ (m = .ended ∧ (∀ u ∈ rest, ∃ m, u = .msg m) ∨
      ∃ s, s < t ∧ m = .joined s ∧ ∀ u ∈ rest, ∃ m, u = .msg m ∧ m.socket = s))

def Wire.phase : Wire E → Phase
  | .idle => .free
  | .connecting | .abandoned => .asking
  | .connected | .flushing _ => .live
  | .disconnecting => .leaving

/-- The wire state belongs to the current socket or to an earlier one. -/
def Owner (t : Nat) (socket : Option Nat) : Wire E → Prop
  | .connecting | .connected => socket = some t
  | .idle | .disconnecting => ∀ s, socket = some s → t ≤ s
  | .flushing q => (∀ s, socket = some s → t < s) ∧ ∀ m ∈ q, m.socket = t
  | .abandoned => ∀ s, socket = some s → t < s

def Inv (σ : State E) : Prop :=
  (∀ m ∈ σ.unsent, σ.socket = some m.socket) ∧
  ∃ t, Session t σ.up σ.member σ.down σ.wire.phase ∧ Owner t σ.socket σ.wire

theorem cons_eq_snoc {α} {a b : α} {l r : List α} (h : a :: l = r ++ [b]) :
    (r = [] ∧ l = [] ∧ a = b) ∨ ∃ r', r = a :: r' ∧ l = r' ++ [b] := by
  cases r <;> simp_all

section Server
variable {t s : Nat} {up : List (Up E)} {m : Member} {down : List Down} {p : Phase}

theorem Live.push (h : Live t (.joined s) down) : Live t (.joined s) (down ++ [.event s]) := by
  grind [Live]

theorem Live.kick (h : Live t (.joined s) down) : Live t .ended (down ++ [.disconnect s]) := by
  grind [Live]

theorem Stale.push (h : Stale t down) (hs : s < t) : Stale t (down ++ [.event s]) := by
  grind [Stale, Down.socket]

theorem Stale.kick (h : Stale t down) (hs : s < t) : Stale t (down ++ [.disconnect s]) := by
  grind [Stale, Down.socket]

theorem session_push (h : Session t up (.joined s) down p) :
    Session t up (.joined s) (down ++ [.event s]) p := by
  cases p <;> simp [Session, Free] at h ⊢
  · obtain ⟨hu, old, new, rfl, ho, hn⟩ := h
    exact ⟨hu, old, new ++ [.event s], by simp, ho, hn.push⟩
  · exact ⟨h.1, h.2.push⟩
  · obtain ⟨hd, rest, hu, _, hs, rfl, hr⟩ := h
    exact ⟨hd.push hs, rest, hu, _, hs, rfl, hr⟩

theorem session_kick (h : Session t up (.joined s) down p) :
    Session t up .ended (down ++ [.disconnect s]) p := by
  cases p <;> simp [Session, Free] at h ⊢
  · obtain ⟨hu, old, new, rfl, ho, hn⟩ := h
    exact .inr ⟨hu, old, new ++ [.disconnect s], by simp, ho, hn.kick⟩
  · exact ⟨h.1, h.2.kick⟩
  · obtain ⟨hd, rest, hu, _, hs, rfl, hr⟩ := h
    exact ⟨hd.kick hs, rest, hu, fun u h => (hr u h).imp fun _ h => h.1⟩

theorem session_forget (h : Session t up (.leaving s) down p) : Session t up .done down p := by
  cases p <;> simp_all [Session, Free, Live]

theorem session_connect (h : Session t (.connect s :: up) m down p) :
    (m = .absent ∨ m = .ended) ∧
    Session t up (.joined s) (down ++ [.connect s]) p ∧
    Session t up .absent (down ++ [.refuse s]) p := by
  cases p <;> simp [Session] at h ⊢
  · simp [Free] at h
  · obtain ⟨rest, hu, hf, hd⟩ := h
    rcases cons_eq_snoc hu with ⟨rfl, rfl, h⟩ | ⟨rest, rfl, rfl⟩
    · cases h
      refine ⟨by grind [Free], .inr ⟨rfl, down, [], by simp, hd, by simp [Live]⟩, .inr (.inl ⟨rfl, down, by simp, hd⟩)⟩
    · simp [Free] at hf
  · obtain ⟨_, rest, hu, h⟩ := h
    rcases cons_eq_snoc hu with ⟨rfl, rfl, h⟩ | ⟨rest, rfl, rfl⟩ <;> simp_all

theorem session_msg {x : Msg E} (h : Session t (.msg x :: up) m down p) :
    (m = .joined x.socket ∨ m = .ended) ∧ Session t up m down p := by
  cases p <;> simp [Session] at h ⊢
  · grind [Free]
  · obtain ⟨rest, hu, hf, hd⟩ := h
    rcases cons_eq_snoc hu with ⟨rfl, rfl, h⟩ | ⟨rest, rfl, rfl⟩
    · cases h
    · simp [Free] at hf ⊢
      exact ⟨.inr hf.1, ⟨.inr ⟨hf.1, hf.2.2⟩, hd⟩⟩
  · grind [Live]
  · obtain ⟨hd, rest, hu, h⟩ := h
    rcases cons_eq_snoc hu with ⟨rfl, rfl, h⟩ | ⟨rest, rfl, rfl⟩
    · cases h
    · rcases h with ⟨rfl, h⟩ | ⟨s, hs, rfl, h⟩
      · exact ⟨.inr rfl, hd, .inr ⟨rest, rfl, .inl ⟨rfl, fun u hu => h u (.tail _ hu)⟩⟩⟩
      · obtain ⟨_, h', rfl⟩ := h _ (.head _)
        cases h'
        exact ⟨.inl rfl, hd, .inr ⟨rest, rfl, .inr ⟨_, hs, rfl, fun u hu => h u (.tail _ hu)⟩⟩⟩

theorem session_disconnect (h : Session t (.disconnect :: up) m down p) :
    (∃ s, m = .joined s ∧ Session t up (.leaving s) down p) ∨
    (m = .ended ∧ Session t up .done down p) := by
  cases p <;> simp [Session] at h ⊢
  · simp [Free] at h
  · obtain ⟨rest, hu, hf, _⟩ := h
    rcases cons_eq_snoc hu with ⟨rfl, rfl, h⟩ | ⟨rest, rfl, rfl⟩
    · cases h
    · simp [Free] at hf
  · obtain ⟨hd, rest, hu, h⟩ := h
    rcases cons_eq_snoc hu with ⟨rfl, rfl, h⟩ | ⟨rest, rfl, rfl⟩
    · grind
    · simp_all

end Server

section Client
variable {t : Nat} {up : List (Up E)} {m : Member} {d : Down} {down : List Down}

theorem Stale.mono {t' : Nat} (h : Stale t down) (le : t ≤ t') : Stale t' down := by
  grind [Stale]

theorem Free.mono {t' : Nat} (h : Free t up m) (le : t ≤ t') : Free t' up m := by
  grind [Free]

/-- What the client may take from the server while it waits for an answer. -/
theorem asking_deliver (h : Session t up m (d :: down) .asking) :
    (d = .connect t ∧ Session t up m down .live) ∨
    (d = .refuse t ∧ Session (t + 1) up m down .free) ∨
    ((d = .event d.socket ∨ d = .disconnect d.socket) ∧ Session t up m down .asking) := by
  rcases h with ⟨rest, hu, hf, hd⟩ | ⟨hu, hm, old, hd, ho⟩ | ⟨hu, old, new, hd, ho, hn⟩
  · exact .inr (.inr ⟨by grind [Stale], .inl ⟨rest, hu, hf, by grind [Stale]⟩⟩)
  · rcases cons_eq_snoc hd with ⟨rfl, rfl, h⟩ | ⟨old, rfl, rfl⟩
    · exact .inr (.inl ⟨h, by simp_all [Session, Free, Stale]⟩)
    · exact .inr (.inr ⟨by grind [Stale], .inr (.inl ⟨hu, hm, old, rfl, by grind [Stale]⟩)⟩)
  · cases old with
    | nil => simp at hd; exact .inl ⟨hd.1, by simp_all [Session]⟩
    | cons a old =>
      simp at hd
      exact .inr (.inr ⟨by grind [Stale], .inr (.inr ⟨hu, old, new, hd.2, by grind [Stale], hn⟩)⟩)

theorem live_deliver (h : Session t up m (d :: down) .live) :
    (d = .event t ∧ Session t up m down .live) ∨
    (d = .disconnect t ∧ Session (t + 1) up m down .free) := by
  obtain ⟨hu, ⟨hm, hd⟩ | ⟨hm, rest, hd, hr⟩⟩ := h
  · simp at hd
    exact .inl ⟨hd.1, hu, .inl ⟨hm, hd.2⟩⟩
  · rcases cons_eq_snoc hd with ⟨rfl, rfl, h⟩ | ⟨rest, rfl, rfl⟩
    · exact .inr ⟨h, .inr ⟨hm, by grind⟩, by simp [Stale]⟩
    · simp at hr
      exact .inl ⟨hr.1, hu, .inr ⟨hm, rest, rfl, hr.2⟩⟩

theorem free_deliver (h : Session t up m (d :: down) .free) :
    (d = .event d.socket ∨ d = .disconnect d.socket) ∧ Session t up m down .free := by
  grind [Session, Stale]

theorem leaving_deliver (h : Session t up m (d :: down) .leaving) :
    (d = .event d.socket ∨ d = .disconnect d.socket) ∧ Session t up m down .leaving := by
  grind [Session, Stale]

end Client

theorem inv_init : Inv ({} : State E) := by
  exact ⟨by simp, 0, by simp [Session, Free, Stale, Wire.phase], by simp [Owner]⟩

theorem inv_step {σ σ' : State E} {l : Label E} (h : Inv σ) (e : step σ l = some σ') : Inv σ' := by
  obtain ⟨socket, unsent, wire, up, member, down⟩ := σ
  obtain ⟨hs, t, h, ho⟩ := h
  simp only at hs h ho
  cases l
  case push | kick | forget =>
    cases member <;> simp [step] at e
    subst e
    first
      | exact ⟨hs, t, session_push h, ho⟩
      | exact ⟨hs, t, session_kick h, ho⟩
      | exact ⟨hs, t, session_forget h, ho⟩
  case serve accept =>
    simp only [step] at e
    split at e
    · cases e
    · obtain ⟨_, ha, hr⟩ := session_connect h
      split at e <;> cases e
      · exact ⟨hs, t, ha, ho⟩
      · exact ⟨hs, t, hr, ho⟩
    · cases e
      exact ⟨hs, t, (session_msg h).2, ho⟩
    · rcases session_disconnect h with ⟨s, rfl, h'⟩ | ⟨rfl, h'⟩ <;> cases e <;> exact ⟨hs, t, h', ho⟩
  case lose =>
    cases e
    exact ⟨by grind, 0, by simp [Session, Free, Stale, Wire.phase], by simp [Owner]⟩
  case receipt =>
    cases wire <;> cases member <;> simp [step] at e
    subst e
    exact ⟨hs, t, ⟨.inl ⟨rfl, by simp_all [Session, Wire.phase]⟩, h.1⟩, ho⟩
  case emit reply body =>
    simp [step, Option.bind_eq_some_iff] at e
    obtain ⟨s, rfl, _, rfl⟩ := e
    refine ⟨by grind, t, h, ?_⟩
    cases wire <;> exact ho
  case connect s =>
    simp only [step] at e
    split at e <;> cases e
    rename_i hf
    obtain ⟨rfl, hf⟩ := hf
    have hs : unsent = [] := List.eq_nil_iff_forall_not_mem.2 fun m hm => by simpa using hs m hm
    subst hs
    refine ⟨by simp, ?_⟩
    simp [State.below] at hf
    obtain ⟨⟨⟨hd, hu⟩, hm⟩, hq⟩ := hf
    cases wire <;> simp [Wire.phase, Owner] at h ho hq ⊢
    · refine ⟨s, ⟨?_, by grind [Session, Stale]⟩, by simp⟩
      rcases h.1 with h | ⟨h, hx⟩
      · exact .inl h
      · exact .inr ⟨h, fun u hu' => by
          obtain ⟨m, rfl, _⟩ := hx u hu'
          exact ⟨m, rfl, by simpa [Up.below] using hu _ hu'⟩⟩
    · refine ⟨t, h, ?_⟩
      rcases h with ⟨rest, rfl, _⟩ | ⟨_, _, old, rfl, _⟩ | ⟨_, old, new, rfl, _⟩
      · simpa [Up.below] using hu (.connect t) (by simp)
      · exact hd (.refuse t) (by simp)
      · exact hd (.connect t) (by simp)
    · refine ⟨t, h, ?_, ho⟩
      rcases h.2 with ⟨rfl, _⟩ | ⟨_, rest, rfl, _⟩
      · simpa using hm
      · exact hd (.disconnect t) (by simp)
    · refine ⟨s, ⟨by grind [Session, Stale], ?_⟩, by simp⟩
      rcases h.2 with ⟨hu, h' | ⟨t, _, rfl⟩⟩ | ⟨rest, hu, h' | ⟨t, _, rfl, h'⟩⟩
      · exact .inl ⟨hu, .inl h'⟩
      · exact .inl ⟨hu, .inr ⟨t, by simpa using hm, rfl⟩⟩
      · exact .inr ⟨rest, hu, .inl h'⟩
      · exact .inr ⟨rest, hu, .inr ⟨t, by simpa using hm, rfl, h'⟩⟩
  case leave =>
    simp [step, Option.bind_eq_some_iff] at e
    obtain ⟨s, rfl, rfl⟩ := e
    refine ⟨by simp, t, ?_⟩
    cases wire <;> simp_all [Wire.phase, Owner]
    exact fun m hm => (hs m hm).symm
  case submit =>
    simp only [step] at e
    split at e <;> cases e
    · rename_i s
      have le := ho s rfl
      exact ⟨hs, s, .inl ⟨up, rfl, h.1.mono le, h.2.mono le⟩, rfl⟩
    · rename_i s m rest
      cases ho
      have hm := hs m (.head _)
      refine ⟨fun m hm => hs m (.tail _ hm), _, ⟨?_, h.2⟩, rfl⟩
      have := h.1
      grind
    · rename_i m rest
      refine ⟨hs, t, ⟨?_, h.2⟩, ho.1, fun m hm => ho.2 m (.tail _ hm)⟩
      have := ho.2 m (.head _)
      have := h.1
      grind
    · refine ⟨hs, t + 1, ⟨?_, .inr ⟨up, rfl, ?_⟩⟩, ho.1⟩
      · grind [Session, Wire.phase, Live, Stale, Down.socket]
      · rcases h with ⟨hu, ⟨hm, _⟩ | ⟨hm, _⟩⟩
        · exact .inr ⟨t, by omega, hm, hu⟩
        · exact .inl ⟨hm, fun u h => (hu u h).imp fun _ h => h.1⟩
  case deliver =>
    cases down with
    | nil => simp [step] at e
    | cons d down =>
      cases wire <;> simp only [Wire.phase] at h
      case idle =>
        obtain ⟨hd | hd, h'⟩ := free_deliver h <;> rw [hd] at e <;> cases e <;> exact ⟨hs, t, h', ho⟩
      case disconnecting =>
        obtain ⟨hd | hd, h'⟩ := leaving_deliver h <;> rw [hd] at e <;> cases e <;>
          exact ⟨hs, t, h', ho⟩
      case connecting =>
        rcases asking_deliver h with ⟨rfl, h'⟩ | ⟨rfl, h'⟩ | ⟨hd | hd, h'⟩
        · cases e; exact ⟨hs, t, h', ho⟩
        · cases e; exact ⟨by simp [State.close], t + 1, h', by simp [State.close, Owner]⟩
        all_goals rw [hd] at e; cases e; exact ⟨hs, t, h', ho⟩
      case abandoned =>
        rcases asking_deliver h with ⟨rfl, h'⟩ | ⟨rfl, h'⟩ | ⟨hd | hd, h'⟩
        · cases e; exact ⟨hs, t, h', ho, by simp⟩
        · cases e; exact ⟨hs, t + 1, h', ho⟩
        all_goals rw [hd] at e; cases e; exact ⟨hs, t, h', ho⟩
      case connected =>
        rcases live_deliver h with ⟨rfl, h'⟩ | ⟨rfl, h'⟩
        · cases e; exact ⟨hs, t, h', ho⟩
        · cases e; exact ⟨by simp [State.close], t + 1, h', by simp [State.close, Owner]⟩
      case flushing q =>
        rcases live_deliver h with ⟨rfl, h'⟩ | ⟨rfl, h'⟩
        · cases e; exact ⟨hs, t, h', ho⟩
        · cases e; exact ⟨hs, t + 1, h', ho.1⟩

/-- States that one namespace can reach. -/
inductive Reachable : State E → Prop
  | init : Reachable {}
  | step {σ σ' l} : Reachable σ → step σ l = some σ' → Reachable σ'

theorem Reachable.inv {σ : State E} (h : Reachable σ) : Inv σ := by
  induction h with
  | init => exact inv_init
  | step _ e ih => exact inv_step ih e

/-- The rules of the protocol hold in every reachable state. -/
theorem safe {σ : State E} (h : Reachable σ) : Safe σ := by
  obtain ⟨_, t, h, ho⟩ := h.inv
  constructor
  · intro s up e; rw [e] at h; exact (session_connect h).1
  · intro m up e; rw [e] at h; exact (session_msg h).1
  · intro up e; rw [e] at h
    exact (session_disconnect h).imp (fun ⟨s, h, _⟩ => ⟨s, h⟩) (·.1)
  · intro s down hw e
    rw [hw] at h ho
    rcases e with e | e <;> rw [e] at h <;> rcases asking_deliver h with ⟨h, _⟩ | ⟨h, _⟩ | ⟨h | h, _⟩
      <;> cases h <;> exact ho
  · intro d down hw e
    rw [hw] at h ho; rw [e] at h
    rcases live_deliver h with ⟨rfl, _⟩ | ⟨rfl, _⟩ <;> exact ho

end Sioc
