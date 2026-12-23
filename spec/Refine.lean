import Sioc.Name

/-!
# The real core only takes steps of the specification

Reads a directory with the steps that `checker.rs` found, one per line: the kind
of the action, then the namespace before and after it, as numbers. Every line must be a step
of `Sioc.step`, or change nothing of the namespace.
-/

open Sioc

abbrev Parse := StateT (List Nat) Option

def number : Parse Nat := fun
  | n :: rest => some (n, rest)
  | [] => none

def many {α : Type} (item : Parse α) : Parse (List α) := do
  (← List.range <$> number).mapM fun _ => item

def msg : Parse (Msg Nat) := return ⟨← number, (← number) = 1, ← number⟩

def wire : Parse (Wire Nat) := do
  match ← number, ← many msg with
  | 0, [] => return .idle
  | 1, [] => return .connecting
  | 2, [] => return .connected
  | 3, [] => return .abandoned
  | 4, rest => return .flushing rest
  | 5, [] => return .disconnecting
  | _, _ => failure

def up : Parse (Up Nat) := do
  match ← number, ← msg with
  | 0, m => return .connect m.socket
  | 1, m => return .msg m
  | 2, _ => return .disconnect
  | _, _ => failure

def member : Parse Member := do
  match ← number, ← many number with
  | 0, [] => return .absent
  | 1, [] => return .ended
  | 2, [s] => return .joined s
  | 3, [s] => return .leaving s
  | 4, [] => return .done
  | _, _ => failure

def down : Parse Down := do
  match ← number, ← number with
  | 0, s => return .connect s
  | 1, s => return .refuse s
  | 2, s => return .disconnect s
  | 3, s => return .event s
  | _, _ => failure

def state : Parse (State Nat) := do
  let socket ← many number
  return {
    socket := socket.head?, unsent := ← many msg, wire := ← wire,
    up := ← many up, member := ← member, down := ← many down }

def edge : Parse (Nat × State Nat × State Nat) :=
  return (← number, ← state, ← state)

/-- A connection may end for good, and then the socket ends too. -/
def lost (σ σ' : State Nat) : Bool :=
  (step σ .lose).any fun τ => τ = σ' || step τ .leave = some σ'

def allowed (kind : Nat) (σ σ' : State Nat) : Bool :=
  let takes (l : Label Nat) := step σ l = some σ'
  match kind with
  | 1 => σ'.unsent.getLast?.any fun m => takes (.emit m.reply m.body)
  | 2 => takes (.serve true) || takes (.serve false)
  | _ => σ = σ' || σ'.socket.any (takes <| .connect ·) || lost σ σ' ||
    [Label.leave, .submit, .deliver, .receipt, .forget, .kick, .push].any (decide <| takes ·)

def main (args : List String) : IO UInt32 := do
  let [dir] := args | IO.eprintln "usage: refine <directory>"; return 1
  let mut count := 0
  for file in ← System.FilePath.readDir dir do
    for line in ← IO.FS.lines file.path do
      let numbers := line.splitOn " " |>.filterMap String.toNat?
      let some ((kind, σ, σ'), []) := edge.run numbers
        | IO.eprintln s!"unreadable: {line}"; return 1
      unless allowed kind σ σ' do
        IO.eprintln s!"{file.fileName}: not a step of the specification, kind {kind}\n{repr σ}\n{repr σ'}"
        return 1
      count := count + 1
  IO.println s!"{count} steps of the core are steps of the specification"
  return if count = 0 then 1 else 0
