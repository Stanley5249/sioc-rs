------------------------------- MODULE Client -------------------------------
(***************************************************************************)
(* The client seen from outside: what may be on its way between two        *)
(* namespaces and a server, and what must happen in the end.  This module  *)
(* was written from `docs/spec.md`, not from the code.  It asks what       *)
(* `Sioc/Name.lean` cannot: whether each namespace still moves on while    *)
(* the application keeps sending on both and one receiver is never read.   *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
  Turns,     \* Namespaces submit in turn, or else in any order.
  Deadline,  \* A receiver may stay full only for so long.
  Losses,    \* How often the connection may fail.
  Slots      \* What fits in each direction of the connection.

Slow == "slow"   \* Nobody has to read this namespace's receiver.
Quick == "quick"
Names == {Slow, Quick}
Other(n) == IF n = Slow THEN Quick ELSE Slow

VARIABLES
  socket,    \* Whether the application has a socket, per namespace.
  unsent,    \* Accepted events of that socket: "event" or the "marked" one.
  wire,      \* What the client told the server in this session.
  flush,     \* Events that a leaving socket still has to send.
  inbox,     \* Packets that the application has not read.
  turn,      \* The namespace that submitted last.
  open,      \* Whether there is a session.
  up, down,  \* What is on its way: <<namespace, packet>>.
  member,    \* The server's side.
  receipts,  \* Namespaces whose DISCONNECT the server is done with.
  losses,
  mark       \* Where the marked event is: "none", "sent", "served" or "lost".

vars == <<socket, unsent, wire, flush, inbox, turn, open, up, down, member,
          receipts, losses, mark>>

Room(queue) == Len(queue) < Slots
Has(queue, packet) == \E i \in DOMAIN queue : queue[i] = packet
Lost(queues) == \E q \in queues : Has(q, "marked")
Marks(queue) == {i \in DOMAIN queue : queue[i][2] = "marked"}

Init ==
  /\ socket = [n \in Names |-> FALSE]
  /\ unsent = [n \in Names |-> <<>>]
  /\ wire = [n \in Names |-> "idle"]
  /\ flush = [n \in Names |-> <<>>]
  /\ inbox = [n \in Names |-> 0]
  /\ turn = Slow
  /\ open = FALSE
  /\ up = <<>> /\ down = <<>>
  /\ member = [n \in Names |-> "absent"]
  /\ receipts = {}
  /\ losses = 0
  /\ mark = "none"

(***************************************************************************)
(* The application.  It may do any of this at any time, or nothing.        *)
(***************************************************************************)
Connect(n) ==
  /\ ~socket[n]
  /\ socket' = [socket EXCEPT ![n] = TRUE]
  /\ UNCHANGED <<unsent, wire, flush, inbox, turn, open, up, down, member,
                 receipts, losses, mark>>

Emit(n) ==
  /\ socket[n] /\ unsent[n] = <<>>
  /\ \/ /\ unsent' = [unsent EXCEPT ![n] = <<"event">>]
        /\ UNCHANGED mark
     \/ /\ mark = "none"
        /\ unsent' = [unsent EXCEPT ![n] = <<"marked">>]
        /\ mark' = "sent"
  /\ UNCHANGED <<socket, wire, flush, inbox, turn, open, up, down, member,
                 receipts, losses>>

\* The socket is gone at once.  What it sent on a confirmed connection still
\* goes out before DISCONNECT.
Leave(n) ==
  /\ socket[n]
  /\ socket' = [socket EXCEPT ![n] = FALSE]
  /\ inbox' = [inbox EXCEPT ![n] = 0]
  /\ unsent' = [unsent EXCEPT ![n] = <<>>]
  /\ wire' = [wire EXCEPT ![n] =
       CASE @ = "connecting" -> "abandoned"
         [] @ = "connected" -> "flushing"
         [] OTHER -> @]
  /\ flush' = [flush EXCEPT ![n] = IF wire[n] = "connected" THEN unsent[n] ELSE @]
  /\ mark' = IF wire[n] # "connected" /\ Lost({unsent[n]}) THEN "lost" ELSE mark
  /\ UNCHANGED <<turn, open, up, down, member, receipts, losses>>

Read(n) ==
  /\ inbox[n] > 0
  /\ inbox' = [inbox EXCEPT ![n] = @ - 1]
  /\ UNCHANGED <<socket, unsent, wire, flush, turn, open, up, down, member,
                 receipts, losses, mark>>

(***************************************************************************)
(* The client.                                                             *)
(***************************************************************************)
Ready(n) ==
  \/ wire[n] = "idle" /\ socket[n]
  \/ wire[n] = "connected" /\ unsent[n] # <<>>
  \/ wire[n] = "flushing"

Next(n) ==
  CASE wire[n] = "idle" -> "connect"
    [] wire[n] = "connected" -> Head(unsent[n])
    [] wire[n] = "flushing" ->
         IF flush[n] = <<>> THEN "disconnect" ELSE Head(flush[n])

Submit(n) ==
  /\ open /\ Room(up) /\ Ready(n)
  /\ Turns => (turn # n \/ ~Ready(Other(n)))
  /\ turn' = n
  /\ up' = Append(up, <<n, Next(n)>>)
  /\ wire' = [wire EXCEPT ![n] =
       CASE Next(n) = "connect" -> "connecting"
         [] Next(n) = "disconnect" -> "disconnecting"
         [] OTHER -> @]
  /\ unsent' = [unsent EXCEPT ![n] = IF wire[n] = "connected" THEN Tail(@) ELSE @]
  /\ flush' = [flush EXCEPT ![n] = IF @ = <<>> THEN @ ELSE Tail(@)]
  /\ UNCHANGED <<socket, inbox, open, down, member, receipts, losses, mark>>

\* The server ended the namespace.
End(n) ==
  /\ socket' = [socket EXCEPT ![n] = FALSE]
  /\ inbox' = [inbox EXCEPT ![n] = 0]
  /\ unsent' = [unsent EXCEPT ![n] = <<>>]
  /\ mark' = IF Lost({unsent[n]}) THEN "lost" ELSE mark
  /\ wire' = [wire EXCEPT ![n] = "idle"]
  /\ UNCHANGED flush

\* A packet for a full receiver holds back every later one.
Paused ==
  /\ down # <<>>
  /\ LET n == Head(down)[1] IN
       /\ inbox[n] = 1
       /\ Head(down)[2] = "event" /\ wire[n] = "connected"

Deliver ==
  /\ down # <<>> /\ ~Paused
  /\ down' = Tail(down)
  /\ LET n == Head(down)[1]
         packet == Head(down)[2]
         Still == UNCHANGED <<socket, unsent, wire, flush, inbox, mark>>
     IN CASE packet = "connect" /\ wire[n] \in {"connecting", "abandoned"} ->
               /\ wire' = [wire EXCEPT ![n] =
                    IF @ = "connecting" THEN "connected" ELSE "flushing"]
               /\ UNCHANGED <<socket, unsent, flush, inbox, mark>>
          [] packet = "refuse" /\ wire[n] = "connecting" -> End(n)
          [] packet = "disconnect" /\ wire[n] = "connected" -> End(n)
          [] packet = "refuse" /\ wire[n] = "abandoned" ->
               /\ wire' = [wire EXCEPT ![n] = "idle"]
               /\ UNCHANGED <<socket, unsent, flush, inbox, mark>>
          [] packet = "disconnect" /\ wire[n] = "flushing" ->
               /\ wire' = [wire EXCEPT ![n] = "idle"]
               /\ flush' = [flush EXCEPT ![n] = <<>>]
               /\ mark' = IF Lost({flush[n]}) THEN "lost" ELSE mark
               /\ UNCHANGED <<socket, unsent, inbox>>
          [] packet = "event" /\ wire[n] = "connected" ->
               /\ inbox' = [inbox EXCEPT ![n] = @ + 1]
               /\ UNCHANGED <<socket, unsent, wire, flush, mark>>
          [] OTHER -> Still
  /\ UNCHANGED <<turn, open, up, member, receipts, losses>>

\* The namespace of a receiver that stays full ends, so the others go on.
Expire ==
  /\ Deadline /\ Paused
  /\ Leave(Head(down)[1])

Receipt(n) ==
  /\ n \in receipts
  /\ receipts' = receipts \ {n}
  /\ wire' = [wire EXCEPT ![n] = "idle"]
  /\ UNCHANGED <<socket, unsent, flush, inbox, turn, open, up, down, member,
                 losses, mark>>

Wanted == \E n \in Names : socket[n] \/ wire[n] = "flushing"

Open ==
  /\ ~open /\ Wanted
  /\ open' = TRUE
  /\ UNCHANGED <<socket, unsent, wire, flush, inbox, turn, up, down, member,
                 receipts, losses, mark>>

\* A new session starts from nothing, but events that never left stay.
Reset ==
  /\ open' = FALSE /\ up' = <<>> /\ down' = <<>> /\ receipts' = {}
  /\ wire' = [n \in Names |-> "idle"]
  /\ flush' = [n \in Names |-> <<>>]
  /\ member' = [n \in Names |-> "absent"]
  /\ mark' = IF Marks(up) # {} \/ Lost({flush[n] : n \in Names}) THEN "lost" ELSE mark
  /\ UNCHANGED <<socket, unsent, inbox, turn>>

Close == open /\ ~Wanted /\ Reset /\ UNCHANGED losses

Lose == open /\ losses < Losses /\ losses' = losses + 1 /\ Reset

(***************************************************************************)
(* The server, which may end or refuse any namespace.                      *)
(***************************************************************************)
Answer(n, new, packet) ==
  /\ member' = [member EXCEPT ![n] = new]
  /\ down' = Append(down, <<n, packet>>)

Serve ==
  /\ up # <<>> /\ Room(down)
  /\ up' = Tail(up)
  /\ LET n == Head(up)[1]
         packet == Head(up)[2]
     IN CASE packet = "connect" ->
               /\ Answer(n, "joined", "connect") \/ Answer(n, "absent", "refuse")
               /\ UNCHANGED <<receipts, mark>>
          [] packet = "disconnect" /\ member[n] = "joined" ->
               /\ member' = [member EXCEPT ![n] = "leaving"]
               /\ UNCHANGED <<down, receipts, mark>>
          [] packet = "disconnect" /\ member[n] # "joined" ->
               /\ receipts' = receipts \cup {n}
               /\ UNCHANGED <<member, down, mark>>
          [] OTHER ->
               /\ mark' = IF packet # "marked" THEN mark
                          ELSE IF member[n] = "joined" THEN "served" ELSE "lost"
               /\ UNCHANGED <<member, down, receipts>>
  /\ UNCHANGED <<socket, unsent, wire, flush, inbox, turn, open, losses>>

\* Servers may finish a DISCONNECT later than they read it.
Forget(n) ==
  /\ member[n] = "leaving"
  /\ member' = [member EXCEPT ![n] = "absent"]
  /\ receipts' = receipts \cup {n}
  /\ UNCHANGED <<socket, unsent, wire, flush, inbox, turn, open, up, down,
                 losses, mark>>

Push(n) ==
  /\ member[n] = "joined" /\ Room(down)
  /\ Answer(n, "joined", "event") \/ Answer(n, "ended", "disconnect")
  /\ UNCHANGED <<socket, unsent, wire, flush, inbox, turn, open, up, receipts,
                 losses, mark>>

-----------------------------------------------------------------------------
Step ==
  \/ \E n \in Names :
       Connect(n) \/ Emit(n) \/ Leave(n) \/ Read(n) \/ Submit(n) \/ Receipt(n)
       \/ Forget(n) \/ Push(n)
  \/ Deliver \/ Expire \/ Open \/ Close \/ Lose \/ Serve

\* Only what the client, the network and the server owe.  The application owes
\* reads on one receiver and nothing else.
Fairness ==
  /\ WF_vars(\E n \in Names : Submit(n))
  /\ WF_vars(Deliver) /\ WF_vars(Expire) /\ WF_vars(Open) /\ WF_vars(Close)
  /\ SF_vars(Serve)  \* It reads on, however much it sends.
  /\ \A n \in Names : WF_vars(Receipt(n)) /\ WF_vars(Forget(n))
  /\ WF_vars(Read(Quick))

Spec == Init /\ [][Step]_vars /\ Fairness

(***************************************************************************)
(* What the server may rely on.                                            *)
(***************************************************************************)
Protocol ==
  up # <<>> =>
    LET n == Head(up)[1] IN
      IF Head(up)[2] = "connect" THEN member[n] \in {"absent", "ended"}
      ELSE member[n] \in {"joined", "ended"}

Session == ~open => up = <<>> /\ down = <<>> /\ \A n \in Names : wire[n] = "idle"

(***************************************************************************)
(* What the application may rely on, however busy both namespaces are.     *)
(***************************************************************************)
\* An accepted event reaches the server unless something ends first.
Arrives == mark = "sent" ~> mark \in {"served", "lost"}
\* A socket connects, or ends.
Connects == \A n \in Names : socket[n] ~> (wire[n] = "connected" \/ ~socket[n])
\* A namespace that was left becomes free for its next socket.
Released == \A n \in Names :
  wire[n] \in {"abandoned", "flushing", "disconnecting"} ~>
    wire[n] \notin {"abandoned", "flushing", "disconnecting"}
\* A full receiver never stops the others for good.
Resumes == Paused ~> ~Paused
\* An unused connection closes.
Closes == (open /\ ~Wanted) ~> (~open \/ Wanted)
=============================================================================
