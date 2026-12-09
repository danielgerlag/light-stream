--------------------------- MODULE LeaseCommands ---------------------------
EXTENDS Integers, Sequences, FiniteSets, TLC, Json
CONSTANT KeepHint
VARIABLES state, plan, step, history
vars == <<state, plan, step, history>>
Min(a,b) == IF a < b THEN a ELSE b
Max(a,b) == IF a > b THEN a ELSE b
None == 2
EmptyLease == [status |-> "unused", first |-> 0, last |-> 0, expires |-> 0,
               hard |-> 0, generation |-> 0, bytes |-> 0]
EmptyReceipt == [body |-> <<>>, result |-> "missing"]
Initial == [floor |-> 0, cursor |-> 0, retained |-> {0,1},
            lower |-> 0, upper |-> 0, budget |-> 0, count |-> 0,
            leases |-> [i \in 1..2 |-> EmptyLease],
            receipts |-> [i \in 1..9 |-> EmptyReceipt],
            fenced |-> FALSE, hint |-> None]
Cmd(op,id,lease,first,last,duration,cap,target,time,expected) ==
    [op |-> op, id |-> id, lease |-> lease, first |-> first, last |-> last,
     duration |-> duration, cap |-> cap, target |-> target,
     lo |-> time, hi |-> time, expected |-> expected,
     records |-> 1, byteLimit |-> 3]
A(id,l,f,t,d,cap,time) == Cmd("admit",id,l,f,t,d,cap,0,time,0)
R(id,l,d,time) == Cmd("renew",id,l,0,0,d,0,0,time,0)
D(id,l,time) == Cmd("release",id,l,0,0,0,0,0,time,0)
F(id,target,time) == Cmd("floor",id,1,0,0,0,0,target,time,0)
M(expected,time) == Cmd("maintain",1,1,0,0,0,0,0,time,expected)
MB(expected,time,records,bytes) ==
    [M(expected,time) EXCEPT !.records = records, !.byteLimit = bytes]
Fence == Cmd("fence",1,1,0,0,0,0,0,0,0)
Unfence == Cmd("unfence",1,1,0,0,0,0,0,0,0)
Restart == Cmd("restart",1,1,0,0,0,0,0,0,0)

\* Finite scenario families, not an exhaustive model of all client histories.
Plans ==
    {<<A(1,1,p.first,p.last,2,3,0), F(2,2,0), M(0,0), Fence,
       D(3,1,1), Restart, Unfence, M(0,1), M(1,1)>> :
        p \in {[first |-> 0,last |-> 1], [first |-> 0,last |-> 2],
               [first |-> 1,last |-> 2]}}
    \cup
    {<<A(1,1,0,2,2,cap,0), A(1,1,0,2,2,cap,0),
       A(1,1,0,1,2,cap,0), R(2,1,3,1), Restart,
       F(3,2,1), M(0,1), D(4,1,2), M(0,2), M(1,2)>> :
        cap \in {1,3}}
    \cup
    {<<A(1,1,0,2,2,3,0), A(2,2,1,2,2,3,0), F(3,2,0),
       M(0,0), D(4,1,1), M(0,1), M(1,1), Restart,
       M(1,3), M(0,3), M(1,3)>>}
    \cup
    {<<A(1,1,0,1,2,3,0), F(2,2,0), M(0,0), Fence,
       A(3,2,0,1,2,3,3), Restart, Unfence, M(0,3), M(1,3)>>}
    \cup
    {<<A(1,1,0,1,2,3,0), R(2,1,1000000,1), R(3,1,1,0),
       F(4,2,0), M(1,3), M(0,3), M(1,3), Restart>>}
    \cup
    {<<A(1,1,0,2,2,3,0), F(2,2,0), M(0,0), M(2,3),
       F(2,1,0), Restart, M(0,3), M(1,3)>>}
    \cup
    {<<A(1,1,0,2,2,cap,0), Restart, F(2,2,0), D(3,1,1),
       Restart, A(1,1,0,2,2,cap,0), M(0,3), M(1,3)>> :
        cap \in {1,3}}
    \cup
    {<<A(1,1,0,1,2,3,0), R(2,1,3,1), D(3,1,0), Restart,
       A(4,2,1,2,60001,3,2), F(5,2,2), M(0,5), M(1,5)>>}
    \cup
    {<<F(1,2,0), MB(0,0,batch,bytes), Restart, M(1,0)>> :
        batch \in {1,2}, bytes \in {1,3}}
    \cup
    {<<A(1,1,0,1,2,3,0), F(2,2,0), MB(0,0,2,1), D(3,1,1),
       MB(0,1,2,1), Restart, M(1,3)>>}

Active(l,lo) == l.status = "active" /\ lo < l.expires /\ lo < l.hard
Bytes(f,t) == IF f = 0 THEN (IF t = 2 THEN 3 ELSE 1) ELSE 2
Body(c) == <<c.op,c.lease,c.first,c.last,c.duration,c.cap,c.target>>
Expire(s,c) ==
    LET lo == Max(s.lower,c.lo)
        dead == {i \in 1..2 : s.leases[i].status = "active" /\ ~Active(s.leases[i],lo)}
        rewind == IF dead = {} THEN None ELSE
            CHOOSE p \in 0..1 : p \in {s.leases[i].first : i \in dead}
                /\ \A i \in dead : p <= s.leases[i].first
        bytes == (IF 1 \in dead THEN s.leases[1].bytes ELSE 0)
               + (IF 2 \in dead THEN s.leases[2].bytes ELSE 0)
    IN [s EXCEPT
        !.leases = [i \in 1..2 |-> IF i \in dead
                     THEN [s.leases[i] EXCEPT !.status = "expired",
                           !.generation = @ + 1] ELSE s.leases[i]],
        !.budget = @ - bytes, !.count = @ - Cardinality(dead),
        !.cursor = IF s.fenced THEN @ ELSE Min(@,rewind),
        !.hint = IF s.fenced /\ KeepHint THEN Min(@,rewind) ELSE @]

Result(s,c) ==
    LET e == Expire(s,c)
        l == s.leases[c.lease]
        lo == Max(s.lower,c.lo)
        hi == Max(s.upper,c.hi)
    IN CASE c.hi < s.lower -> "clock"
       [] c.op = "floor" -> IF c.target > 2 THEN "range" ELSE "floor"
       [] c.op = "admit" ->
            IF c.first < s.floor THEN "expired_cursor"
            ELSE IF c.last > 2 \/ c.first >= c.last THEN "range"
            ELSE IF c.duration > 60000 \/ Bytes(c.first,c.last) > c.cap
                 \/ e.count >= 256
                 THEN "limit"
            ELSE "lease"
       [] ~Active(l,lo) -> "inactive"
       [] c.op = "renew" ->
            IF hi + c.duration <= l.expires \/ hi + c.duration > l.hard
            THEN "range" ELSE "lease"
       [] OTHER -> "lease"

Mutate(s,c) ==
    LET result == Result(s,c)
        e == IF c.op = "floor" \/ result = "clock" THEN s ELSE Expire(s,c)
        lo == Max(s.lower,c.lo)
        hi == Max(s.upper,c.hi)
        l == s.leases[c.lease]
        bytes == Bytes(c.first,c.last)
        updated ==
          CASE result = "floor" ->
               [e EXCEPT !.floor = Max(@,c.target), !.lower = lo, !.upper = hi]
          [] result # "lease" -> e
          [] c.op = "admit" ->
               [e EXCEPT !.leases[c.lease] =
                   [status |-> "active", first |-> c.first, last |-> c.last,
                    expires |-> hi+c.duration, hard |-> hi+900000,
                    generation |-> 1, bytes |-> bytes],
                !.budget = @+bytes, !.count = @+1, !.lower = lo, !.upper = hi]
          [] c.op = "renew" ->
               [e EXCEPT !.leases[c.lease].expires = hi+c.duration,
                !.leases[c.lease].generation = @+1, !.lower = lo, !.upper = hi]
          [] OTHER ->
               [e EXCEPT !.leases[c.lease].status = "released",
                !.leases[c.lease].generation = @+1,
                !.budget = @-l.bytes, !.count = @-1,
                !.cursor = IF s.fenced THEN @ ELSE Min(@,l.first),
                !.hint = IF s.fenced /\ KeepHint THEN Min(@,l.first) ELSE @,
                !.lower = lo, !.upper = hi]
    IN [new |-> [updated EXCEPT !.receipts[c.id] = [body |-> Body(c), result |-> result]],
        result |-> result]

\* The loop skips protected ranges, counts missing indexes, and permits one
\* oversized first record so a small byte budget cannot stall reclamation.
RECURSIVE Scan(_,_,_,_,_,_,_)
Scan(s,pos,left,lo,used,cap,examined) ==
    IF pos >= s.floor \/ left = 0 THEN [new |-> s, pos |-> pos]
    ELSE LET protect == {i \in 1..2 :
                    Active(s.leases[i],lo) /\ pos \in s.leases[i].first..(s.leases[i].last-1)}
         IN IF protect # {}
            THEN LET i == CHOOSE i \in protect : TRUE
                 IN Scan(s,Min(s.leases[i].last,s.floor),left,lo,used,cap,examined)
            ELSE IF pos \notin s.retained
                 THEN Scan(s,pos+1,left-1,lo,used,cap,examined+1)
            ELSE IF examined > 0 /\ used+Bytes(pos,pos+1) > cap
                 THEN [new |-> s,pos |-> pos]
            ELSE Scan([s EXCEPT !.retained = @ \ {pos}],pos+1,left-1,
                      lo,used+Bytes(pos,pos+1),cap,examined+1)

Apply(s,c) ==
    CASE c.op = "restart" -> [new |-> s, result |-> "restart"]
    [] c.op = "fence" -> [new |-> [s EXCEPT !.fenced = TRUE], result |-> "fence"]
    [] c.op = "unfence" ->
         [new |-> [s EXCEPT !.fenced = FALSE, !.cursor = Min(@,s.hint), !.hint = None],
          result |-> "unfence"]
    [] s.fenced /\ c.op \in {"floor","maintain"} ->
         [new |-> s, result |-> "fenced"]
    [] c.op = "maintain" ->
         IF c.expected # s.cursor THEN [new |-> s, result |-> "stale"]
         ELSE IF c.hi < s.lower THEN [new |-> s, result |-> "clock"]
         ELSE LET e == Expire(s,c)
                  scan == Scan(e,e.cursor,c.records,Max(s.lower,c.lo),0,c.byteLimit,0)
              IN [new |-> [scan.new EXCEPT !.cursor = scan.pos,
                           !.lower = Max(@,c.lo), !.upper = Max(@,c.hi)],
                  result |-> "maintained"]
    [] s.receipts[c.id].result # "missing" ->
         [new |-> s, result |-> IF s.receipts[c.id].body = Body(c)
                               THEN s.receipts[c.id].result ELSE "conflict"]
    [] OTHER -> Mutate(s,c)

Init == /\ state = Initial /\ plan \in Plans /\ step = 0 /\ history = <<>>
Next ==
    /\ step < Len(plan)
    /\ LET c == plan[step+1] a == Apply(state,c) IN
         /\ state' = a.new
         /\ history' = Append(history,[command |-> c, expected |-> a])
    /\ step' = step+1
    /\ UNCHANGED plan
Spec == Init /\ [][Next]_vars
TypeOK == /\ state.retained \subseteq {0,1}
          /\ state.cursor \in 0..state.floor /\ state.floor \in 0..2
          /\ state.budget >= 0 /\ state.count \in 0..2
BudgetExact ==
    /\ state.budget = (IF state.leases[1].status = "active" THEN state.leases[1].bytes ELSE 0)
                    + (IF state.leases[2].status = "active" THEN state.leases[2].bytes ELSE 0)
    /\ state.count = Cardinality({i \in 1..2 : state.leases[i].status = "active"})
Protected ==
    \A i \in 1..2 : Active(state.leases[i],state.lower) =>
        state.leases[i].first..(state.leases[i].last-1) \subseteq state.retained
ReclaimReachable ==
    \A r \in state.retained :
        r < state.floor /\ r < state.cursor =>
            (\E i \in 1..2 : Active(state.leases[i],state.lower)
               /\ r \in state.leases[i].first..(state.leases[i].last-1))
            \/ state.hint <= r
            \/ (\E i \in 1..2 : state.leases[i].status = "active"
               /\ r \in state.leases[i].first..(state.leases[i].last-1))
ExportTraces == IF step = Len(plan)
                THEN PrintT("TRACE_JSON:" \o ToJson(
                    [planCount |-> Cardinality(Plans), history |-> history])) ELSE TRUE
=============================================================================
