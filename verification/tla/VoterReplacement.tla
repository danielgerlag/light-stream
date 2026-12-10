------------------------- MODULE VoterReplacement --------------------------
EXTENDS Integers, FiniteSets
CONSTANT CheckLearners
VARIABLES phase, effective, committed, pending, leaders, retired, activated,
          prepared, running, crashes
vars == <<phase,effective,committed,pending,leaders,retired,activated,
          prepared,running,crashes>>
Groups == {"control","data"}
Old == [voters |-> {1,2,3}, learners |-> {}]
New == [voters |-> {1,2,4}, learners |-> {}]
Learner == [voters |-> {1,2,3}, learners |-> {4}]
Desired == IF phase = "aborting" THEN Old ELSE New
Exact(m,d) == m.voters = d.voters /\ (~CheckLearners \/ m.learners = {})
AllExact(d) == \A g \in Groups :
    Exact(effective[g],d) /\ Exact(committed[g],d)
Init ==
    /\ phase = "pending"
    /\ effective = [g \in Groups |-> Old]
    /\ committed = effective
    /\ pending = [g \in Groups |-> FALSE]
    /\ leaders = [g \in Groups |-> 3]
    /\ retired = FALSE /\ activated = FALSE /\ prepared = FALSE
    /\ running = TRUE /\ crashes = 1
Prepare ==
    /\ running /\ phase = "pending" /\ prepared' = TRUE
    /\ UNCHANGED <<phase,effective,committed,pending,leaders,retired,activated,
                  running,crashes>>
\* Effective membership includes an in-flight command before it commits.
Propose(g) ==
    /\ running /\ phase \in {"pending","aborting"} /\ ~pending[g]
    /\ leaders[g] \in effective[g].voters
    /\ ~Exact(effective[g],Desired)
    /\ phase = "aborting" \/ prepared
    /\ phase = "aborting" \/ leaders[g] # 3 \/ effective[g] = Old
    /\ effective' = [effective EXCEPT ![g] =
         IF phase = "aborting" THEN Old
         ELSE IF effective[g] = Old THEN Learner ELSE New]
    /\ pending' = [pending EXCEPT ![g] = TRUE]
    /\ UNCHANGED <<phase,committed,leaders,retired,activated,prepared,running,crashes>>
Commit(g) ==
    /\ running /\ pending[g]
    /\ committed' = [committed EXCEPT ![g] = effective[g]]
    /\ pending' = [pending EXCEPT ![g] = FALSE]
    /\ UNCHANGED <<phase,effective,leaders,retired,activated,prepared,running,crashes>>
Elect(g) ==
    /\ running
    /\ \E n \in committed[g].voters :
         leaders' = [leaders EXCEPT ![g] = n]
    /\ UNCHANGED <<phase,effective,committed,pending,retired,activated,prepared,running,crashes>>
Transfer(g) ==
    /\ running /\ leaders[g] = 3
    /\ leaders' = [leaders EXCEPT ![g] = 1]
    /\ UNCHANGED <<phase,effective,committed,pending,retired,activated,prepared,running,crashes>>
Abort ==
    /\ running /\ phase = "pending" /\ phase' = "aborting"
    /\ UNCHANGED <<effective,committed,pending,leaders,retired,activated,
                  prepared,running,crashes>>
Retire ==
    /\ running /\ phase = "pending" /\ AllExact(New)
    /\ retired' = TRUE
    /\ UNCHANGED <<phase,effective,committed,pending,leaders,activated,prepared,running,crashes>>
Activate ==
    /\ running /\ phase = "pending" /\ AllExact(New) /\ retired
    /\ activated' = TRUE
    /\ UNCHANGED <<phase,effective,committed,pending,leaders,retired,prepared,running,crashes>>
Finish ==
    /\ running
    /\ IF phase = "pending"
       THEN /\ AllExact(New) /\ retired /\ activated /\ phase' = "complete"
       ELSE /\ phase = "aborting" /\ AllExact(Old) /\ phase' = "aborted"
    /\ UNCHANGED <<effective,committed,pending,leaders,retired,activated,
                  prepared,running,crashes>>
Crash ==
    /\ running /\ crashes > 0
    /\ running' = FALSE /\ crashes' = crashes-1
    /\ UNCHANGED <<phase,effective,committed,pending,leaders,retired,activated,prepared>>
Restart ==
    /\ ~running /\ running' = TRUE
    /\ UNCHANGED <<phase,effective,committed,pending,leaders,retired,activated,prepared,crashes>>
Next == Prepare \/ Abort \/ Retire \/ Activate \/ Finish \/ Crash \/ Restart
        \/ (\E g \in Groups : Propose(g) \/ Commit(g) \/ Elect(g) \/ Transfer(g))
Spec == Init /\ [][Next]_vars
        /\ WF_vars(Restart) /\ WF_vars(Prepare) /\ WF_vars(Finish)
        /\ WF_vars(Retire) /\ WF_vars(Activate)
        /\ \A g \in Groups :
            SF_vars(Propose(g)) /\ WF_vars(Commit(g)) /\ SF_vars(Transfer(g))
TypeOK ==
    /\ phase \in {"pending","aborting","aborted","complete"}
    /\ effective \in [Groups -> {Old,Learner,New}]
    /\ committed \in [Groups -> {Old,Learner,New}]
    /\ pending \in [Groups -> BOOLEAN] /\ crashes \in 0..1
AbortIsClean ==
    phase = "aborted" =>
        \A g \in Groups : effective[g] = Old /\ committed[g] = Old
CompletionExact ==
    phase = "complete" =>
        retired /\ activated /\ \A g \in Groups : effective[g] = New /\ committed[g] = New
PendingIsVisible ==
    \A g \in Groups : ~pending[g] => effective[g] = committed[g]
EventuallySettled == <> (phase \in {"complete","aborted"})
=============================================================================
